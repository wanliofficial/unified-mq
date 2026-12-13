# K-14 消费 Lag 观测设计（`docs/design/k14-kafka-consumer-lag.md`）

状态：2026-12-13 起草并落地。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-14**（批次 D），依据 `pegasus` §10（消费滞后/失效分区告警）与 `kafka_design.md` §4.3（监控告警）。改动集中在 `apps/broker_proto_kafka/src/kafka_lag.erl`（新模块）、`kafka_group.erl`、`broker_proto_kafka_sup.erl`、`apps/broker_metrics` 与 Grafana 面板。无协议版本变更、无存储改动。

## 1. 背景与要解决的问题

Kafka 的消费滞后是 `high watermark - committed offset`：提交到哪、日志长到哪，差值就是还没消费的记录数。原适配器**只在组协调器里保存提交位移**，从未把提交位移与日志末端相减，运维侧因此看不到「哪个组在积压」。

计划原文的落地口径是「`broker_metrics` 暴露每 `{Tenant, Group, Topic, Partition}` 的 lag」。这个口径与 [ADR-016 §16.2](../adr/016-observability-minimal-set.md) 冲突：维度（destination / group / partition）会进标签，正是 ADR-016 明令禁止的高基数指标。K-14 因此拆成两个面（用户 2026-12-13 明确选择「两者都做」）：

- **按组的明细**放进**查询 API**（`kafka_group:lag/3`），维度随查询参数走，不占指标键；
- **指标面**只保留一个**闭集标量** `kafka_consumer_lag_max`，即全节点最坏的 lag。

ISR / under-replicated 指标**不做**：本项目是单节点 broker、replication factor 恒为 1（K-16 已确认永久不立项，`docs/protocol-compatibility.md` §4.8 写死）。单副本下每个分区都天然 in-sync，不存在「副本落后」这一状态，报一个恒 0 或恒等于分区数的值只会误导告警。

## 2. 语义契约

### 2.1 high watermark 的来源

适配器的「日志末端」是 destination 相对计数：`kafka_topic_index:count(Partition, <<"kafka/", Topic>>)` 返回的下一个可读 offset（0 起的逻辑条数）。它与 Fetch 应答里的 `high_watermark` 同源，因此 lag 不需要另建索引。

索引冷启动时可能回 `{warming, P}`（只同步排空一个 chunk）。lag 查询对此**有限重试**（5 次 × 10 ms），仍拿不到就报 `undefined`，**绝不**用 0 或旧值冒充。lag 是诊断量，下一轮上报自会补上。

### 2.2 明细 API

```erlang
kafka_group:lag(Tenant, Group, all | [{Topic, [Partition]}]) ->
    [#{topic := binary(),
       partition := integer(),
       committed := integer(),   % >= 0
       high := integer() | undefined,
       lag := integer() | undefined}].
```

- `Topics` 与 `kafka_group:fetch_offsets/3` 同形：`all` 或 `[{Topic, [Partition]}]`。
- 只对**有提交位移**的分区出条目；`fetch_offsets` 对未提交分区返回 `-1`，没有可测的基准，直接略过。
- `lag = max(0, High - Committed)`：提交位移可能短暂领先 HW（比如索引尚未追上或日志被截断），负值没有意义，夹到 0。
- `high` / `lag` 在索引不可用时为 `undefined`，其余字段照常，调用方仍能看出「这个分区有提交、但当前测不了 lag」。

实现上 `kafka_group:lag/3` 只是 `kafka_lag:lag/3` 的转发：协调器持有提交位移，但**不持有日志**，HW 查询在**调用方进程**里跑，绝不进入 `kafka_group` 的 gen_server 消息循环（K-17 的串行瓶颈不能再被观测查询放大）。

### 2.3 指标面

`kafka_consumer_lag_max`（gauge，`broker_metrics` 已登记键）：

- 语义：全节点所有 `{Tenant, Group, Topic, Partition}` 提交位移里**最大的 lag**；无可测条目时为 `0`。
- 刷新：`kafka_lag` 这个 gen_server 每 `lag_report_interval_ms`（默认 5000，CT 里设 100）读一次 `kafka_group:all_committed/0`，逐条换算后取最大值，`broker_metrics:gauge/2` 写绝对值。
- 单键、无标签、闭集，符合 ADR-016 §16.2。`broker_metrics_SUITE` 的 `?KEYS` 与 `keys_are_stable`、Grafana 的 `every_exported_metric_is_visualized` 都已同步。
- 上报失败（metrics 服务未启动、索引瞬时失败）只影响本次 tick，`try ... catch` 吞掉并继续下一轮——观测不能把上报进程或节点带下去。

## 3. 代码路径

- **`kafka_lag.erl`（新）**：
  - `lag/3`：`kafka_group:fetch_offsets/3` → 逐条 `entry/3`；
  - `max_lag/0`：`kafka_group:all_committed/0` → `foldl(entry_max/2)`；
  - `high_watermark/2,3`：`kafka_topic_index:count/2`，`{warming, _}` 重试后 `undefined`，`exit:_` 捕获为 `undefined`；
  - gen_server：`init/1` 起 `send_after(tick)`，`handle_info(tick, ...)` 刷新 gauge 并续期。
- **`kafka_group.erl`**：导出 `lag/3`、`all_committed/0`；新增 `handle_call(all_committed, ...)` 把内部 `{{Tenant, Group}, Topic, Partition} => {Offset, Metadata}` 摊平成 `[{Tenant, Group, Topic, Partition, Offset}]`（租户无关，供节点级 gauge 使用）。
- **`broker_proto_kafka_sup.erl`**：在 `kafka_topics` 之后新增 `kafka_lag` child（`permanent`，`worker`），此时 `kafka_group` 与 `kafka_topic_index` 均已启动。
- **`broker_metrics.erl` / `broker_metrics_SUITE.erl`**：登记 `{kafka_consumer_lag_max, gauge}`，补 `?KEYS` 与 `kafka_consumer_lag_key_registered`。
- **Grafana `unified-mq.json`**：新增 panel id 19「Kafka consumer lag」，target 为 `kafka_consumer_lag_max`。

## 4. 已知限制（对端可观察）

1. **gauge 是全节点最坏值，不是每组建模**。单看它只能回答「有没有组在积压、最坏积压多少」，不能回答「是哪个组」。要定位到组，走 `kafka_group:lag/3`（或未来的 Admin API / CLI 暴露）。这是 ADR-016 与「每 dimension 一个指标」之间的取舍，不是实现遗漏。
2. **上报有间隔**。默认 5 s 一次，gauge 反映的是上一 tick 的采样；提交位移在两次 tick 之间变化不会立刻体现。明细 API 是实时查询，不受此限。
3. **HW 不可测时为 `undefined` / 跳过**。索引 warming 或分区不存在时，明细报 `undefined`，gauge 把该条略过（不按 0 计），避免把「测不到」误报成「没有积压」。
4. **ISR / under-replicated 永久缺席**。单副本（K-16），没有副本集合可报。这不是 K-14 的欠账，是部署形态决定的不适用项。
5. **无消费速率/预计清空时间**。只有瞬时 lag 差值，没有 `lag / consume_rate` 的 ETA；如需，属于后续增量。

## 5. 测试与门禁

- `kafka_conn_SUITE` +2：
  - `consumer_lag_tracks_committed_vs_high_watermark`：写 3 条、提交到 1，`lag/3` 得 `high=3, committed=1, lag=2`；`all` 同值；另一个租户查同组得 `[]`（租户隔离）。
  - `consumer_lag_gauge_reports_the_worst_group`：两个组分别滞后 3 与 1，等 `kafka_consumer_lag_max` 变成 3（`lag_report_interval_ms=100`）。
- `broker_metrics_SUITE` +1：`kafka_consumer_lag_key_registered` 断言键在 `keys/0` 且类型为 `gauge`。
- 既有 `broker_grafana_SUITE` 4 例（含 `every_exported_metric_is_visualized`）通过——新键有对应面板。
- **先红后绿**：把 `lag_value/2` 的减法改成直接返回 `Committed`、把 `entry_max/2` 的 `High - Committed` 改成 `Acc` 后，两个 lag 用例均红（`lag_gauge expected 3 got 0` 等）；恢复后全绿。
- **门禁**：`rebar3 ct` **2974 passed / 1 failed / 0 skipped**，唯一失败是既有的时序型 Go conformance 用例 `kafka_sarama_conformance_SUITE:consumer_group_two_members`（双成员 rebalance 在高负载下偶发漏一条），单跑该用例**通过**——与 K-14 改动无关；`dialyzer` 仅既有 `pulsar_conn.erl:255`；`rebar3 xref` 未变；`rebar3 as prod release` 装配成功（既有 pulsar 缺失调用告警不变）；`rebar.lock` 提交前已还原。