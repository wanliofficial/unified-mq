# K-13 `isolation.level` / `read_committed` 设计（`docs/design/k13-kafka-isolation-level.md`）

状态：2026-12-13 起草并落地。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-13**（批次 D），依据 Fetch v11 的 `isolation_level` 字段与 `pegasus` §7.4.3 的事务隔离。改动集中在 `apps/broker_proto_kafka/src/kafka_conn.erl`（`handle_fetch/5` 与 `fetch_partition/5`），无协议版本变更、无存储改动。

## 1. 背景与要解决的问题

Fetch 请求自 v4 起带一个 `isolation_level` 字节：`0 = READ_UNCOMMITTED`（默认）、`1 = READ_COMMITTED`。Fetch 应答的**每个分区**在 `high_watermark` 之后带 `last_stable_offset`（LSO，int64）、之后带 `aborted_transactions`（可为 null 的数组）。Kafka 对这两个字段的承诺随级别变化：

- `read_uncommitted`：broker **不作稳定承诺**，LSO 填 `-1`（`INVALID_LAST_STABLE_OFFSET`）、`aborted_transactions` 为 `null`。
- `read_committed`：broker 只暴露到 **LSO**（最后一个已决事务边界），`aborted_transactions` 列出被跳过/中止的事务。

本适配器**从未解析 `isolation_level`**：`handle_fetch` 丢弃 `_Isolation`，LSO 恒等于 `high_watermark`，`aborted_transactions` 恒 `null`。对一个用 `read_committed` 的 Java 消费者，它拿到的 LSO 语义与 Kafka 不同（Kafka 会给 `-1`，我们给 HW），属于线级不一致。

## 2. 本适配器的现实约束：无事务

K-13 的依赖（K-02、K-05）已经确定本适配器的能力边界：

- **K-02**：任何带 `transactional_id` 的 `InitProducerId`/`Produce` 回 `INVALID_TXN_STATE(48)`，appends 什么都不。即**永远没有事务性写入**。
- **K-05**：幂等生产者去重只在**同一连接内**有效（每连接一个 producer id + epoch + 序列），不涉及事务标记。

因此本适配器**从未产生任何未提交/中止的记录**：每条被接受落盘的消息都已经是最终态。这决定了 K-13 的诚实范围——**线级 `isolation_level` 语义 + 如实 LSO/aborted 响应**，而不是真实事务。

## 3. 语义契约

因为数据集在两级别下本就相同（§2），隔离级别只改变「承诺」，不改变「数据」：

| 级别 | `last_stable_offset` | `aborted_transactions` | 记录 |
|------|----------------------|------------------------|------|
| `0` READ_UNCOMMITTED | `-1` | `null` | 到 HW 的全部记录 |
| `1` READ_COMMITTED | = `high_watermark` | `[]`（空数组） | 到 HW 的全部记录 |

`read_committed` 把 LSO 填成 HW 是**安全**的：既然每条记录都已提交，「稳定的最后一条」就是日志末尾，LSO=HW 成立。`aborted_transactions` 空数组表示「没有需要跳过的中止事务」——因为没有事务。

- **错误应答**（ACL 拒绝、未知分区、`OFFSET_OUT_OF_RANGE`）仍用 `INVALID_LAST_STABLE_OFFSET(-1)` 与 `null` aborted——与 Kafka 的错误应答一致（错误时 LSO 无意义），与级别无关。
- **非 1 的字节值**（含畸形/未来值）退化为 uncommitted 形态（LSO=-1、aborted=null）——lenient 处理，不因一个未知枚举直接拒绝整个 Fetch。
- **ListOffsets v2+** 也带 `isolation_level`，且其 `LATEST` 语义在 `read_committed` 下应为 LSO。本适配器无事务、HW=LSO，故 ListOffsets 的返回值在两种级别下**逐值相同**，未改动（`handle_list_offsets` 仍解析并忽略该字节）。

## 4. 代码路径（`kafka_conn.erl`）

- **`handle_fetch/5`**：`{Isolation, R5} = kafka_codec:get_int8(R4)`（原 `_Isolation`），把它作为第 4 个参数传给 `fetch_partition/5`。park 后 wake 时复用同一 `Body`/`Corr` 重入 `handle_fetch/5`，`Isolation` 随之保留。
- **`fetch_partition/5(Topic, {Partition, FetchOffset, MaxBytes}, RequestMax, Isolation, St)`**：成功分支的 LSO 由 `last_stable_offset(Total, Isolation)` 决定，aborted 由 `aborted_transactions(Isolation)` 决定（原为恒 `Total` / 恒 `null`）。
- **两个辅助函数**（紧跟 `fetch_error/2`）：
  - `last_stable_offset(HighWatermark, 1) -> HighWatermark; (_, _) -> -1.`
  - `aborted_transactions(1) -> []; (_) -> undefined.`
- **`fetch_error/4`** 不变：错误应答的 LSO 恒 `-1`、aborted 恒 `null`，与 Kafka 的错误形态一致。

## 5. 已知限制（协议对端可观察）

1. **没有真实事务**：`read_committed` 与 `read_uncommitted` 在**数据**上完全等价（都返回到 HW 的全部记录、无中止事务）。级别差异只体现在 LSO 与 `aborted_transactions` 两个稳定字段上。若未来要支持事务性 Produce（需 K-02 放开 `transactional_id`），LSO 过滤与 aborted 列表才需要真正生效——届时本契约被替换。
2. **无 LSO 截断**：因为不存在未提交数据，LSO 不需要低于 HW，`read_committed` 直接把 LSO 设为 HW。
3. **ListOffsets 的 isolation.level 被忽略**：无事务下 LATEST 在两级语义下相等，故不改（§3）。

## 6. 测试与门禁

- `kafka_conn_SUITE` +2（`parse_fetch_partition` 增 `lso`/`aborted` 两字段）：
  - `fetch_isolation_level_controls_stability_fields`：写 2 条后，`read_uncommitted` 得 `lso=-1, aborted=undefined, records=[a,b]`，`read_committed` 得 `lso=2, aborted=[], records=[a,b]`；并断言两级 `records` **逐条相等**（隔离级别只改承诺不改数据）。
  - `fetch_read_committed_on_empty_log_reports_stable_zero`：空分区 `read_committed` 得 `high=0, lso=0, aborted=[], records=[]`。
- **先红后绿**：仅回退 `kafka_conn.erl`（保留测试）后两例均红（uncommitted 级别 LSO 得到 0/2 而非 -1、空日志得到 lso=0 aborted=undefined 而非 `[]`），恢复后全绿。
- **门禁**：`rebar3 ct` **2972 passed / 0 skipped / 0 failed**（2970 基线 +2）；`dialyzer` 仅既有 `pulsar_conn.erl:255`；`rebar3 xref` 未变；`rebar3 as prod release` 装配成功；`rebar.lock` 提交前已还原。
