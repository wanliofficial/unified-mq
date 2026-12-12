# K-10 设计稿：保留删除与 DeleteRecords（共享物理日志上的 Kafka 保留）

> 状态：设计（2026-12-12）　|　对应任务：`docs/kafka-remediation-plan.md` K-10
> 代码基线：`main`（K-08 `562afb3` 之后）　|　前置：K-08（逻辑 offset 索引，已落地）
> 后续：K-11（Admin API 的 DeleteRecords 写入口）

## 1. 问题

Kafka 侧目前没有任何删除路径：

- `kafka_conn:prepare_records/…` 把 `#broker_message.expires_at` 置为 `undefined`，
  消息永不过期；
- 没有 `DeleteRecords(21)`，客户端无法主动推进 `log_start_offset`；
- 共享分区只增不减，磁盘随写入量线性增长。

根因不是「少一个定时器」，而是**两套水位没有接上**：

1. `wal_writer:truncate/2` 唯一的硬约束是
   `Before >= truncate_before` 且 `Before =< committed + 1`；
2. `wal_gc:plan/3` 只在 `NextSegmentStart =< committed + 1` 时删**整个** segment；
3. `committed` 只由 `broker_subscription_worker` 按「已落盘游标的最小值 - 1」推进，
   而 Kafka Fetch 走的是 `kafka_conn` 的读路径，**不创建也不推进订阅游标**。

因此纯 Kafka 分区上 `committed` 恒为 0，`wal_gc` 永远不满足删除条件，日志无界增长。
在混合分区（MQTT 订阅 + Kafka topic 共享一个物理分区）上，`committed` 会因 MQTT
游标推进，`wal_gc` 又可能在 Kafka 侧毫不知情时删掉前缀，直接破坏 K-08 的逻辑
offset 稳定性。

## 2. 代码事实（设计依据）

| 事实 | 位置 |
|---|---|
| `truncate` 守卫：`Before >= Trunc andalso Before =< Committed + 1` | `apps/broker_storage/src/wal_writer.erl` |
| GC 只删整段，且要求 `Next =< Committed + 1` | `apps/broker_storage/src/wal_gc.erl` `plan/3` |
| `read_from` 把 `From` 夹到 `max(From, truncate_before)`：边界是**逻辑**的，段没删也不可读 | `apps/broker_storage/src/broker_storage_wal.erl` |
| `committed` 单调、全局；只在游标文件落盘后由订阅层推进 | `broker_subscription_worker.erl` `compute_committed/1` |
| K-08 索引已支持 `advance_base(P, Physical)`：先把 `{每个 topic 的逻辑计数, 物理位置}` 钉住，再丢弃边界以下的锚点/检查点 | `kafka_topic_index.erl` |
| 索引目前只在内存，重启从 0 重建；`advance_base/2` 还不能持久化 | 同上 |
| Kafka committed offset 在私有 WAL（`<data_dir>/kafka_offsets`），不压缩、不参与 `wal_gc` | `kafka_offset_store.erl` |
| 物理 offset 从 1 开始；`truncate_before = 1` 表示「没丢任何东西」 | `wal_meta` / `wal_writer` |

**核心矛盾**：物理分区被所有 topic / 协议共享，前缀也是共享的。Kafka 的
「按 topic 保留」不能直接映射成「按 topic 删物理文件」；能删的只有**所有 topic 都
同意可丢**的那一段共享前缀。

## 3. 语义决定

### D1　逻辑 offset 永不重编号

K-08 已把 Kafka offset 定义为「该 destination 在分区内的第 N 条」，由单调计数分配。
K-10 删除前缀时必须先执行、并**持久化**：

```
BasePhysical     = 新日志起点的物理 offset
BaseCount[D]     = 物理 BasePhysical 之前 destination D 的记录数
```

之后 `logical_start(D) = max(BaseCount[D], DeleteFloor[D])`，其中 `DeleteFloor[D]`
是 `DeleteRecords(21)` 推进的逻辑下限。删除边界以上的记录保留原有编号，绝不重算。

### D2　物理删除只删共享安全前缀

对物理分区 `P` 的候选切点 `Cut` 必须同时满足：

1. **保留策略认为可丢**：时间上，所有 topic 在 `Cut` 之前的记录都已过期；或大小
   策略给出整段边界；
2. **没有订阅游标需要它**：`Cut =< min(订阅游标)`。这里用的是**已落盘的**
   `committed + 1`（ADR-014 §14.1/§14.3 的既有不变式），不是内存里领先的游标值，
   否则崩溃回退到上次 flush 的游标后会丢未确认数据；
3. `Cut =< High`（不能越过日志尾）。

Kafka 消费组自己的 committed offset **不**作为物理保留的钉子。这是 Kafka 的原生
语义：`retention.ms/bytes` 与 `DeleteRecords` 都不看消费组进度，落后太多的消费者
收到 `OFFSET_OUT_OF_RANGE(1)` 后按客户端 `auto.offset.reset` 处理。若把组 offset
当钉子，一个长期离线的组会让保留永不生效，`retention.ms` 名存实亡。Kafka 侧的
正确性由「`log_start_offset` 可观测 + Fetch 越界返回错误 1」保证，而不是靠永不删除。

### D3　纯 Kafka 分区允许由 Kafka 推进 `committed`

若 `broker_subscription:min_cursor(P)` 返回 `none`（该分区没有任何订阅游标，
包括离线持久会话的游标），说明没有订阅者需要这段数据，Kafka 保留驱动可以先
`advance_committed(P, Cut - 1)` 再 `truncate(P, Cut)`。这一步是安全的：没有游标
可回退。若有游标，则最多删到 `committed + 1`，绝不越过持久化的订阅安全线。
`min_cursor/1` 返回 `{error, _}`（订阅表不可读）时按「有消费者」处理，跳过本分区。

### D4　`DeleteRecords(21)` 是逻辑删除

请求携带 `(Topic, Partition, Offset)`，语义是「把该 topic 的逻辑起点推进到
`Offset`」，返回新的 low watermark。它**不**直接删物理文件：

- low watermark 被夹在 `[logical_start(D), high_watermark]`；
- `logical_start(D) = max(BaseCount[D], DeleteFloor[D])`；
- 不改变其他 topic 的起点，也不改变物理 `truncate_before`。

物理回收由保留驱动在确认「所有 topic 都可丢」后统一做；`DeleteRecords` 只负责
逻辑可见性。这与 Kafka 的 low watermark 语义一致，也避免一个 topic 的删除请求
误伤同分区的其他 topic。

### D5　`log_start_offset` 与越界错误

- `ListOffsets(-2)`（earliest）返回 `logical_start(D)`，不再恒为 0；
- Kafka Fetch 响应中的 `log_start_offset` 使用同一值；
- Fetch 的 `FetchOffset < logical_start(D)` 返回 `OFFSET_OUT_OF_RANGE(1)`；
- `Offset =:= high_watermark` 仍是空批次、error 0（K-07 的既有语义）。

### D6　时间保留按 topic、物理回收取交集

每个 topic `D` 的时间边界：

```
S_D = 第一条 created_at >= now - retention_ms(D) 的逻辑 offset（全过期则为 Total）
```

物理候选是该边界对应的物理位置 `X_D`。共享前缀可删的前提是**每个 topic** 都认为
它过期，因此：

```
RetentionCut = min(D -> X_D)
```

`retention_ms` 默认取 `broker_proto_kafka.retention_ms`（0 = 关闭）；K-11 的
`AlterConfigs` 再把它做成 per-topic 配置。时间边界用索引的时间戳查询能力：K-08
明确保留 `-3`/正时间戳的线性回退；保留扫描不在轮询热路径上，线性可接受（见 §8）。

### D7　大小保留是分区级策略

字节是共享的，无法按 topic 归属。`retention.bytes` 映射为**整个物理分区**的
整段保留，复用 `broker_storage.retention.max_bytes`（`wal_gc` 已实现整段计算）。
Kafka 保留驱动不为字节另写一套段扫描；它只负责让 `committed` 不再把纯 Kafka
分区钉死（D3），`wal_gc` 随后按既有策略删除整段。文档需明确：这是共享分区带来的
语义收窄，不是 Kafka per-topic `retention.bytes`。

### D8　压缩（compaction）永久不做

按 key compaction 需要改写 segment、删除中间版本并保留 tombstone，而：

1. 物理日志是**多协议共享**的 append-only WAL，改写会改变其他协议的物理 offset
   与 K-08 的锚点；
2. `broker_storage` behavior 已被 ADR-011 §11.1 冻结，没有「重写段」回调；
3. tombstone 需要 per-topic key 命名空间，而当前消息模型没有 Kafka key 概念
   （`#broker_message` 只有 `destination`/`headers`）。

结论：K-10 只做「删除型保留」，compaction 作为共享日志上的永久边界记录在案
（与 K-16 多副本同一处理方式）。文档与能力矩阵如实写「不支持 compaction」，
不宣称部分实现。

## 4. 安全切点与执行顺序

```
Cut = min(RetentionCut, SafetyCeiling, High)
SafetyCeiling =
    none        -> High                 % 无订阅游标
    {ok, _M}    -> Committed + 1        % 已落盘的订阅安全线
    {error, _}  -> 跳过本分区
```

执行顺序（任何一步失败都停在安全状态）：

1. **索引追平**：`kafka_topic_index` drain 到 `Cut`（记录还在，能数准每个 topic 的
   `BaseCount`）；
2. **持久化新基准**：把 `{BasePhysical, BaseCount, DeleteFloor}` 原子写到
   `<broker_storage data_dir>/kafka_index/state`（临时文件 + `fsync` + `rename`），
   成功后才更新 ETS；
3. **推进 committed**（仅 `SafetyCeiling = High` 时）：`advance_committed(P, Cut-1)`；
4. **物理/逻辑截断**：`broker_queue:truncate(P, Cut)`。

崩溃分析：

- 2 之后、4 之前崩溃：索引已认为前缀删除，物理记录还在；重试第 4 步即可，读路径
  从 `BasePhysical` 开始，不会看到本应删除的记录；
- 4 之后崩溃：基准已落盘，重启加载 `BasePhysical/BaseCount`，编号不变；
- 2 失败：不调用 4，磁盘状态完全不变；
- **顺序不能反**：先删文件再持久化基准，`advance_base` 会因记录已不可读而少数，
  逻辑 offset 整体前移（K-08 §8 限制 3 明确要求 K-10 先持久化再删）。

### 4.1 `wal_gc` 的旁路删除必须被拦

即使 Kafka 自己按上面的顺序做，`wal_gc` 仍可能因为订阅游标推进而**独立**删除
整段，而 Kafka 索引没有机会先 `advance_base`。为此在 `wal_gc` 删除前加一个通用
钩子：

```erlang
persistent_term:get({broker_storage, before_truncate}, undefined)
%% Fun(PartitionId, BeforeOffset) -> ok | {error, Reason}
```

- Kafka 适配器启动时安装钩子：先 drain 到 `BeforeOffset`、持久化基准，再返回 `ok`；
- 钩子缺失（未启用 Kafka / 节点没有 Kafka）时行为完全不变；
- 钩子返回错误时 `wal_gc` **跳过该分区**并计入阻塞原因，绝不先删后补；
- 钩子只做只读 drain + 一次小文件原子写，不反向依赖 `wal_gc`，不形成环。

这样「谁先推进 `committed`」都不再重要：任何删除路径都会先经过索引基准持久化。

## 5. 配置

| 键 | 默认 | 说明 |
|---|---|---|
| `broker_proto_kafka.retention_ms` | `0` | 默认关闭；>0 时按 `created_at` 做逻辑过期 |
| `broker_proto_kafka.retention_check_interval_ms` | `60000` | 保留扫描周期；0 关闭周期扫描，只保留 `DeleteRecords` 与手工触发 |
| `broker_proto_kafka.retention_enabled` | `false` | 时间扫描总开关；关闭时不做按 `created_at` 的周期删除，只有 `DeleteRecords` 的逻辑下限生效。`wal_gc` 的前置钩子在索引 worker 运行时**始终**安装——它是任何删除路径（含 `broker_storage.retention`）的安全网，与时间策略无关 |
| `broker_storage.retention.max_bytes` | `0` | 共享分区的整段字节上限（D7） |

默认关闭是刻意的：现有部署的磁盘行为不因升级而改变；开启后才有删除动作。

## 6. 分阶段落地（五阶段已全部落地，2026-12-12/13）

1. **基础原语（已落地）**
   - `broker_subscription:min_cursor/1`：读 `?CURSORS`，返回该分区最小游标；
   - `broker_queue:log_start/1`：`read_from(P, 0, 1)` 的首条 offset，空页取 `Next`；
   - `broker_queue:truncate/2`：委托后端 `truncate/2`，补 `forwarded_op`；
   - 三个模块各自补回归用例；本阶段**不改变任何现有行为**。
2. **索引基准持久化（已落地）**：`kafka_topic_index` 原子状态文件、启动加载
   `BasePhysical/BaseCount/DeleteFloor`、`logical_start/2`、`DeleteRecords` 下限；
   补重启与越界用例。
3. **安全截断驱动（已落地）**：`wal_gc` 的 `before_truncate` 钩子 + Kafka 保留 worker
   （时间边界、`SafetyCeiling`、第 4 节的顺序）；补「先红后绿」用例：
   - 钩子缺失时旧代码会在 Kafka 索引不知情下删段；
   - 钩子返回错误时一行都不删；
   - 纯 Kafka 分区 `committed = 0` 时能回收；
   - 有订阅游标时最多删到 `committed + 1`。
4. **协议面（已落地）**：ListOffsets `-2`、Fetch `log_start_offset`、越界错误 1、
   `DeleteRecords(21)` 编解码与处理。
5. **门禁与文档（已落地）**：全量 CT、dialyzer、xref、prod release；能力矩阵、兼容性表、
   `progress.md`、计划状态同步。

## 7. 测试计划（先红后绿）

- `broker_subscription_SUITE:min_cursor_is_the_lowest_live_cursor_for_a_partition`：
  两个订阅游标分别为 2/5 时返回 2；推进慢者后返回 5；无订阅分区返回 `none`；
  `sys:suspend` worker 后仍可读（与既有「数据面不经过 worker」一致）。
- `broker_queue_SUITE:log_start_follows_the_truncate_boundary`：写入 1..3 →
  `log_start = 1`；`advance_committed(0,1)` + `truncate(0,2)` → `log_start = 2`、
  `read_from(0,1,10)` 只返回 2..3；越过 `committed + 1` 的 truncate 被拒绝
  （`invalid_truncate`）。
- `kafka_topic_index_SUITE`（阶段 2）：`advance_base` 后杀死进程/重启，
  `logical_start` 与计数保持不变；`DeleteRecords` 下限高于基准时 Fetch 越界。
- `wal_gc` / Kafka 保留（阶段 3）：钩子返回错误时零删除；钩子被调用时先于文件
  消失（用索引 `stats` 与目录内容断言）。
- `kafka_conn_SUITE`（阶段 4）：`ListOffsets(-2)` 返回非零起点、Fetch 低于起点
  返回错误 1、`DeleteRecords` 返回新 low watermark。

## 8. 已知限制

1. **时间边界是线性扫描**：K-08 没有时间索引；保留扫描按周期在后台做，不在
   Fetch 热路径。若单分区极大且 topic 很多，一次扫描可能是秒级；用
   `retention_check_interval_ms` 控制频率。
2. **整段回收**：`truncate` 的逻辑边界可以精细到任意 offset，但磁盘文件只在
   segment 轮转后整段释放。小分区长期不轮转时，逻辑删除不等于立即省磁盘。
3. **Kafka 消费组不被钉住**：这是 D2 的刻意选择，落后消费者会收到
   `OFFSET_OUT_OF_RANGE`，需要客户端 reset；与 Kafka 原生行为一致，但与本 broker
   其他协议「慢消费者钉住磁盘」的策略不同，文档必须并列说明。
4. **compaction 不支持**（D8），`__consumer_offsets` 的位移日志同样只追加不压实；
   高频提交会线性增长，属 K-11/后续运维项。
5. **多节点**：保留驱动只在分区 owner 上执行；`truncate` 经 `broker_queue` 的
   router 转发。索引基准文件在 owner 的 `data_dir`，不做跨节点复制。
