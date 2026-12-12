# K-08 设计稿：Kafka 逻辑 offset 索引（Fetch 去 O(n) 全扫）

> 状态：已落地（2026-12-12）　|　对应任务：`docs/kafka-remediation-plan.md` K-08
> 代码基线：`main`（K-06 `82f518d` 之后）　|　前置/后续：K-10（保留删除）、K-11（Admin 建删分区）

## 1. 问题

`broker_proto_kafka` 把 Kafka offset 定义成「该 topic 在该 broker 分区内的第几条记录」，
而 broker 分区被**所有 topic / 所有协议**共享。于是每次读写都要现场数：

| 调用点 | 现状 | 复杂度 |
|---|---|---|
| `kafka_conn:fetch_partition/5` | `topic_entries/3` 从物理 offset 0 翻页全扫，现场给匹配记录编号 | O(分区总记录数) |
| `kafka_conn:append_batches/5` | `topic_count_before/3` 再全扫一遍算 `base_offset` | O(分区总记录数) |
| `kafka_conn:append_batches/5`（空批） | `topic_count/2` 全扫 | O(分区总记录数) |
| `kafka_conn:offset_for_timestamp/4` | 全扫（`-3`/正时间戳） | O(分区总记录数) |

分区到 100 万条后，一次 `poll()`/一次 Produce 都线性劣化；而且逻辑 offset 是**派生值**
（当场数出来的），一旦 K-10 真的删除前缀，数出来的结果会整体前移，offset 不再稳定。

## 2. 目标与非目标

**目标**

1. Fetch / Produce base offset / latest offset 的读取量从「分区总记录数」降为
   「自上次查询以来的新增记录 + 本次返回记录附近的固定窗口」。
2. 逻辑 offset 由**单调递增的索引**分配，不再由每次全扫重新派生；为 K-10 的删除提供
   稳定基准（删除边界之前已分配的 offset 不回退、不错位）。
3. 不改变 Kafka 可观察语义：offset 仍是 destination 相对、异租户记录推进 offset 但不投递。

**非目标**

- 不实现保留删除本身（K-10）或建删分区（K-11）。
- 不把索引做成跨节点共享；多节点仍通过既有 `broker_queue` 路由读写。
- 不为 ListOffsets 的时间戳查询建立完整时间索引（见 §8 限制），本项只保证 Fetch 与
  latest/base offset 不再全扫。

## 3. 现有数据面与约束

- 追加：所有协议都走 `broker_queue:append/3` / `append_batch/3`；物理 offset 由单个
  `wal_writer` 按顺序分配，追加成功后才通知订阅者。
- 读取：`broker_queue:read_from(P, From, Limit)` 返回 `[{PhysicalOffset, #broker_message{}}]`
  与下一页 offset；`watermarks/1` 返回 `{Committed, High}`，`High` 是下一条物理 offset。
- 分区由所有 topic 共享，记录用 `#broker_message.destination` 区分 topic。
- **约束一**：`broker_storage` behavior 已被 ADR-011 §11.1 冻结，新增回调需要改 ADR；
  本项不碰它。
- **约束二**：非 Kafka 协议也在写同一分区，索引必须看到**全部**追加，不能只看 Kafka 自己的写。
- **约束三**：多节点下读取会经 `broker_queue` 的 router hook 转发，索引只能通过
  `broker_queue:read_from/3` 取数，不能直接读本地 WAL。

## 4. 方案比较

| 方案 | 做法 | 优点 | 缺点 |
|---|---|---|---|
| A. Kafka 侧惰性索引进程（**选定**） | 新增 `kafka_topic_index` gen_server，按物理顺序增量读取 `broker_queue:read_from`，维护 destination→逻辑 offset 锚点 | 不动冻结的 storage behavior；改动局限在 Kafka 适配器；其他协议零影响 | 多一个进程/一次同步调用；重启后需重建（冷启动 O(n) 一次） |
| B. 扩展 `broker_storage` 回调 | `wal_writer` 追加时同步维护索引，读侧直接查 | 索引与物理顺序天然一致、所有读者共享 | 改冻结 behavior + 两个后端 + ADR；影响面最大 |
| C. 索引持久化进日志 | 像 Kafka `.index` 一样把锚点写成日志记录 | 重启不重建、对删除友好 | 写放大、需要 compaction，和 K-10 深度耦合 |

选 A：K-08 的验收是「Fetch 不再随总量线性劣化」，A 用最小爆炸半径达成；B/C 的收益
（跨协议共享、免重建）可以等 K-10 真正需要删除时再评估。

## 5. 索引结构

单进程 `kafka_topic_index`，每节点一个，ETS 全部 `protected`/`public` 只读给查询方
（实际查询统一走 gen_server，不直接读表）：

```
cursor        :: {{Partition}, NextPhysicalOffset}          % 每个 broker 分区一条
count         :: {{Partition, Destination}, LogicalCount}    % 已扫到 cursor 的匹配数
anchors_log   :: ordered_set {{Partition, Destination, Logical}, Physical}
checkpoints   :: ordered_set {{Partition, Destination, Physical}, LogicalCount}
```

- `Logical` 从 0 开始；`count` 是「cursor 之前该 destination 的记录数」，即下一个可用
  logical offset。
- 锚点规则：每次匹配记录使 `count + 1`；当 `Logical rem ?ANCHOR_INTERVAL =:= 0` 时写
  `anchors_log[{P,D,Logical}] = Physical`。`?ANCHOR_INTERVAL = 256`：Fetch 最多回扫 255
  条匹配记录，1M 条日志约 3900 个锚点。
- 检查点规则：每 `?CHECKPOINT_INTERVAL = 256` 条**物理**记录，为分区内每个 destination
  写 `checkpoints[{P,D,C}] = Count`（`C` = 物理边界）。`count_before` 因此最多回扫一个
  物理区间，而不必依赖 destination 的疏密。
- 两张表一张按 logical 排序、一张按 physical 排序，分别服务 Fetch 与 base offset 的
  两个方向，都是 O(log n)。
- 索引只增不减；`advance_base/2` 供 K-10 在截断时把 `{BaseLogical, BasePhysical}` 前移
  （本项不调用，删除仍由 K-10 实现）。

## 6. 算法

### 6.1 追赶（drain）

所有查询先确保索引至少扫到需要的物理边界：

```
drain(P, Upto):
  High = watermarks(P).High
  Target = min(Upto, High)
  while cursor(P) < Target:
      read_from(P, cursor, 256)
      按物理顺序遍历记录：
          if Msg.destination =:= D:
              K = count[{P,D}]
              必要时写锚点 {P,D,K} -> Physical
              count[{P,D}] = K + 1
      cursor = Next
```

- 物理顺序由 `read_from` 保证；即使并发追加的通知乱序，索引也只按 cursor 顺序读，不会
  把后写的记录算到前面。
- 追赶读取记录一次即计入，之后不再重复扫描。
- 分区从未被读过时 cursor = 0；冷启动第一次查询做一次 O(n) 追赶（与今天相同），之后
  每次只读新增部分。

### 6.2 总数与 base offset

- `count(P, D)`：`drain(P, High)` 后返回 `count[{P,D}]`。
- `count_before(P, D, Physical)`（Produce 的 base offset）：
  - 若 `drain(P, Physical)` 后 `cursor =< Physical`：直接返回 `count[{P,D}]`（此时 count
    恰好是边界之前的数量）。
  - 否则（索引已经扫过边界）：用 `checkpoints` 找 `Physical` 之前最近的检查点，从该物理
    位置扫到 `Physical`，数 destination 匹配数（≤ `?CHECKPOINT_INTERVAL` 条）。
- 这样即使同一批写入并发、或索引落后，也只在物理边界之前计数，不会把本批/后批算进 base。

### 6.3 Fetch

`fetch_entries(P, D, Tenant, FromLogical, LimitBytes)`：

1. `drain(P, High)`，拿到 `Total`；若 `FromLogical < 0` 或 `> Total` 仍是
   `OFFSET_OUT_OF_RANGE`（语义不变）。
2. 用 `anchors_log` 找 `FromLogical` 之前最近的锚点（没有则从物理 `BasePhysical`），
   从锚点 physical 顺序扫描：
   - 匹配 D 时 `K + 1`；`K >= FromLogical` 且租户匹配则收进结果；
   - 租户不匹配时只推进 K，不投递（保持 ADR-036 语义）；
   - 按 `payload + 64` 估字节，达到 `LimitBytes` 且已至少返回一条就停止；
   - 跨页继续 `read_from`，直到本次结果满足或追上 High。
3. `K < FromLogical` 的匹配记录只用于对齐编号，最多 `?ANCHOR_INTERVAL` 条。

返回 `{ok, Total, [{K, #broker_message{}}]}`。响应编码、水位字段与错误码仍由
`kafka_conn:fetch_partition/5` 负责。

### 6.4 ListOffsets

- `-1`（latest）与 `-2`（earliest）：`count(P,D)` 与 `0`，走索引。
- `-3` / 正时间戳：**保留现有线性回退**（`topic_entries/3`），原因见 §8。它们不是
  consumer 轮询路径，且时间戳需要按租户过滤，索引化留待后续。

## 7. 一致性与生命周期

- **单进程串行**：所有查询是一次 gen_server 调用，`drain` 在进程内完成；查询方看到的
  是一个前缀快照（`cursor`），不会读到半个分区。
- **进程崩溃**：supervisor 重启后 ETS 清空、cursor 归 0；下一次查询重建，语义不变
  （派生 offset 与全扫算法一致，只是慢一次）。
- **降级**：`application:get_env(broker_proto_kafka, topic_index, true)` 为 `false`，或
  索引进程调用失败时，`kafka_conn` 回退到现有 `topic_entries/3` 全扫。降级只影响性能，
  不影响正确性；`kafka_conn` 用 `try ... catch exit:_ -> fallback` 包住索引调用。
- **冷启动有界**：一次 `gen_server` 调用最多 drain `?DRAIN_CHUNK = 4096` 条；未追上时回
  `{warming, P}`（不是阻塞到扫完），`kafka_conn` 把 `{warming, _}` 与进程不存在同等处理，
  本次请求走全扫（答案不变），同时索引用自消息按块在后台继续追赶（每条链上限
  `?DRAIN_CHAIN_MAX = 32` 块，防止追加速率高于 drain 速率时长期占满调度器；下一次查询会
  重启链）。这是 1M 记录冷启动实测触发的修正：旧实现把整段 drain 放在单个
  `handle_call` 里，超过 30s 调用超时并阻塞共享索引上的所有连接。
- **启动顺序**：`kafka_topic_index` 作为 `broker_proto_kafka_sup` 的静态子进程，先于
  listener；它不依赖 `kafka_group`，但依赖 `broker_queue`（app 依赖已保证）。

## 8. 已知限制

1. **冷启动一次 O(n)**：索引在内存里，节点重启后的第一次查询要重扫全日志。这是
   Kafka 重建 `.index` 的同形代价；稳态 Fetch 只读新增记录。冷启动被**切成有界块**：
   单次调用最多扫 `?DRAIN_CHUNK` 条就回 `{warming, P}` 并回退全扫，后台继续追，因此不会
   像旧实现那样阻塞共享进程直到超时（见 §7）。若将来要求「重启后首查也不全扫」，走方案
   C（索引持久化）。
2. **时间戳查询仍 O(n)**：`-3`/正时间戳保留线性回退，避免为每个租户维护时间索引；
   它不是高频路径，且 K-08 的验收只覆盖 Fetch。
3. **删除稳定性依赖 K-10**：索引已把逻辑 offset 单调分配并支持 `advance_base/2`，但真正
   删除前缀时，K-10 必须在同一原子步骤里持久化 `{BaseLogical, BasePhysical}` 并调用
   `advance_base/2`；否则重启重建会从现存日志重新计数，offset 会前移。K-10 未实现前，
   `truncate_before` 恒为 0。
4. **单节点单进程**：所有 Kafka 连接的索引查询串行；这是正确性优先的取舍。若未来成为
   瓶颈，可按分区哈希拆成多个进程，但不改变本设计的数据结构。
5. **多节点**：索引进程读取经 `broker_queue` 路由（可能跨节点转发），与现有 Fetch 的
   读路径同源；不额外引入一致性模型。

## 9. 测试计划

**单元/集成（`kafka_topic_index_SUITE`）**

- `interleaved_topics_keep_destination_offsets_stable`：两个 topic 交错写入同一分区，
  两者逻辑 offset 各自连续，互不串号。
- `count_before_matches_physical_boundary`：并发/分批写入后，`count_before` 与
  「从头数到该物理 offset」的参考实现一致。
- `fetch_reads_only_new_records_after_warmup`：写入 N 条并查询一次，再写入少量新记录，
  第二次查询后 `stats/(scanned)` 只增加新记录数（用索引自身计数器断言，不靠计时）。
- `anchor_lookup_returns_the_same_entries_as_full_scan`：随机 offset 的 `fetch`
  与全扫结果逐条一致（属性式，固定种子）。
- `tenant_filter_advances_offset_without_delivering`：异租户记录推进逻辑 offset 但不投递，
  偏移编号仍连续（钉住 ADR-036 语义）。
- `advance_base_keeps_offsets_after_a_simulated_truncation`：把 base 前移后，后续 logical
  offset 从新 base 继续，不回退（为 K-10 钉住契约）。
- `cold_drain_reports_warming_then_catches_up`：`drain_chunk` 调小后，首查回
  `{warming, P}`（不阻塞到扫完），反复查询/后台链追上后返回完整有序结果；把预算改回
  无限（旧行为）该例红。对应 1M 冷启动的 30s 超时修正。
- `fetch_reads_only_the_window_not_the_partition`：4000 条共享分区上预热后，从逻辑
  offset 500 取 1 条，断言索引的 `fetched` 计数只增加不到半区（锚点跳转 + 一两页），
  不是重扫全分区。对应基准里「10 万/100 万读同一物理记录数」的结论。

**集成（`kafka_conn_SUITE`）**

- 现有 `produce_then_fetch` / `produce_offsets_are_topic_relative` /
  `list_offsets_earliest_latest` / `fetch_out_of_range_is_reported` 全部保持绿。
- 新增 `fetch_uses_the_topic_index`：预热后 Fetch，断言返回正确且索引统计的
  `lookups` 增加；把 `kafka_conn` 的索引调用临时改回 `topic_entries` 后该例红。

**基准**

- 在 10 万/100 万条日志上，比较「预热后单次 Fetch」与「全扫」的耗时与读取记录数；
  结果写进 `docs/benchmarks/2026-12-12-k08-topic-index.md`（如实给绝对值与机器信息）。
- 冷启动首查单独列，不混入稳态数字。脚本：
  `test/protocol-compatibility/kafka/bench/k08_topic_index_bench.erl`。

## 10. 实施顺序

1. `kafka_topic_index` + 单元套件（先红后绿：先写 `fetch` 的参考实现/全扫对照）。
2. `kafka_conn` 接入：Fetch / `topic_count` / `topic_count_before`；时间戳保留回退。
3. 集成用例 + 基准。
4. 文档：`protocol-compatibility.md` §4.8 / 限制 / 证据计数；`kafka-remediation-plan.md`
   K-08 打勾；`progress.md`（两次提交）。
