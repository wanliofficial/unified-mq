# Kafka 适配器整改任务清单（`broker_proto_kafka`）

> 生成：2026-12-11　|　代码基线：`main`（`5764182` 之后）　|　状态口：`[ ]` 未开始　`[~]` 进行中　`[x]` 已完成
> **收口（2026-12-14）：K-01 – K-17 全部完成**（K-16 多副本/ISR/HW/leader-epoch 为「已确认永久不立项」，理由见该条）。批次 A/B/C/D 的落地证据逐条记在各条目「目标/落地」段，全量读数与门禁见 `progress.md` 条 #35 与「测试基线」行（最近一次为 **2980 passed / 1 failed / 0 skipped**）。
> 依据三份文档：
> 1. `topcss/SQLiteAnything` —— `docs/kafka-plan.md` / `docs/kafka.md`（参考实现：21 API、Kafka 2.3 级、gzip、事务回 48、ListOffsets `-3`/正时间戳）
> 2. `ForceInjection/Big-Data-Theory-and-Practice` —— `courses/chapter10/Kafka 设计与实现.md`（实现级：§2.1 生产者、§2.2 消费者、§2.3 语义、§3.1 网络、§3.2 存储/索引/清理、§3.3 副本）
> 3. `pegasuswang` —— 《深入理解 Kafka》读书笔记（§5 日志、§6 服务端延迟操作、§7 消费组/`__consumer_offsets`/幂等/事务、§8 副本、§10 监控）
>
> 判定口径：**不对**＝语义错误/会产生错误结果；**不全**＝功能降级或缺失；**边界**＝单节点设计取舍、§4.8 已声明。
> 本清单只列「需要改动」的项；已与文档对齐的部分见 §4，避免重复立项。

---

## 0. 总表速览

| 编号 | 任务 | 类型 | 工作量 | 依赖 | 批次 |
|---|---|---|---|---|---|
| K-01 | 支持压缩生产（至少 gzip）+ 正确错误码 | 不对 | M | — | A |
| K-02 | 事务生产者回 `INVALID_TXN_STATE(48)` | 不对 | S | — | A |
| K-03 | Fetch 越界回 `OFFSET_OUT_OF_RANGE(1)` | 不对 | S | — | A |
| K-04 | `ListOffsets` 支持 `-3` 与正时间戳 | 不对 | M | — | A |
| K-05 | 幂等去重（PID + sequence） | 不全 | L | K-01（批头解析） | B |
| K-06 | 消费位移持久化（重启不丢） | 不全 | M | — | B |
| K-07 | Fetch 长轮询 / 延迟操作（`MaxWait`/`MinBytes`） | 不全 | M–L | — | B |
| K-08 | 存储索引：Fetch 由 O(n) 改索引定位 + offset 稳定化 | 不全 | L | — | C |
| K-09 | 分配策略改为「多数成员支持」投票 | 不对/不全 | S–M | — | A |
| K-10 | 日志保留删除 + 压缩（retention / compaction） | 不全 | L | K-08 | D |
| K-11 | Admin API（建/删主题、分区、删记录、配置、组内省） | 不全 | M–L | K-08/K-10 | D |
| K-12 | 静态成员（`group_instance_id` 作身份） | 不全 | M | — | D |
| K-13 | `isolation.level` / `read_committed` | 已落地 | M | K-02/K-05 | D |
| K-14 | 消费 Lag / ISR / under-replicated 指标 | 已落地 | M | — | D |
| K-15 | 增量 Fetch 会话（`session_id`） | 已落地 | M | K-07 | D |
| K-16 | 多副本 / ISR / HW / leader-epoch（超单节点） | 边界 | XL | K-08 | 不立项（已确认） |
| K-17 | `kafka_group` 单进程串行 → 分片/多协调者 | 已落地 | M | — | D |

**建议落地批次**：
- **批次 A（一次迭代即可，均可脱离存储重构）**：K-01、K-02、K-03、K-04、K-09。目标是消除「文档可直接判错」的确定性缺陷。
- **批次 B（需小型设计：持久化 + 延迟操作 + 幂等状态）**：K-05、K-06、K-07。
- **批次 C（存储重构，大工程，K-10 的前置）**：K-08。
- **批次 D（按业务需要排期）**：其余 P2。

**当前状态（2026-12-13）**：**批次 A 已全部落地**（K-01、K-02、K-03、K-04、K-09）；**批次 B 已全部落地**（K-05 幂等去重、K-06 位移持久化、K-07 Fetch 长轮询）；**批次 C 已全部落地**：K-08 已落地（逻辑 offset 索引），K-10 已落地（保留原语 + 索引基准持久化 + `wal_gc` 钩子 + 保留驱动 + 协议面 `DeleteRecords(21)`/`log_start_offset`/ListOffsets `-2`，`b0bba30`）；**K-11 已全部落地**（增量 1 只读 Admin：`ListGroups(16)`/`DescribeGroups(15)`/`DescribeConfigs(32)`；增量 2 写类 Admin：`CreateTopics(19)`/`DeleteTopics(20)`/`CreatePartitions(37)`/`DeleteGroups(42)`/`AlterConfigs(33)`，全部 v0 + `kafka_topics` 持久化注册表 + 每 topic 保留覆盖）；**K-12 已落地**（静态成员 / KIP-394：`group_instance.id` 作稳定身份，短暂断开不触发再平衡、重连沿用原 member + 分配；`kafka_group` 静态重加入快路径 + 实例归属 fencing + 静态成员豁免 session 超时 + 连接关闭不删除静态成员 + 显式 leave 仍删除）。**K-13 已落地**（`isolation.level` 线级支持：Fetch 应答按级别填 LSO 与 `aborted_transactions`——`read_uncommitted(0)` LSO=-1 + 空 aborted 列表、`read_committed(1)` LSO=HW + 空 aborted 列表；无事务故两级别数据一致，见 `docs/design/k13-kafka-isolation-level.md`）。**K-14 已落地**（消费 lag：`kafka_group:lag/3` 按 `{Topic, Partition}` 出明细，`kafka_consumer_lag_max` 标量 gauge 报全节点最坏值；ISR/under-replicated 因单副本永久不适用，见 `docs/design/k14-kafka-consumer-lag.md`）。**K-15 已落地**（增量 Fetch 会话：每连接一会话 + epoch 协商 + 70/71 错误 + 上限降级，与 K-07 parked fetch 通过复用已 resolve plan 交互，见 `docs/design/k15-kafka-fetch-session.md`）。**K-17 已落地**（`kafka_group` 拆成门面 + N 个 `kafka_group_shard`：按 `phash2({Tenant,Group}, N)` 分片，按组操作带调用方 `From` 异步转发、被 park 的 JoinGroup park 在分片上不卡门面；位移日志门面独占打开、只回放一次、切片下发，仅门面 close；分片崩连带门面重启，丢失的只是内存组状态、位移不丢，见 `docs/design/k17-kafka-group-shards.md`）。四份遗留决策均已有结论（§6）。

---

## 1. P0 —— 确定性缺陷（「不对」，文档可直接判错）

> 共同特征：**协议语义错误**，客户端会拿到错误结果、卡死或被拒绝合法请求。均**不需改存储模型**，可独立修。

### `[x]` K-01　压缩生产者被拒 / 压缩错误码不对
- **类型**：不对（拒绝合法请求）。
- **证据**：`kafka_codec.erl:252` 仅接受 `Attributes band 7 =:= 0`；`:262` 对非 0 压缩返回 `{error, unsupported_compression}`；`kafka_conn.erl:524-525` 再把它转成 `CORRUPT_MESSAGE(2)`。
- **文档判据**：`kafka_design.md` §2.1.4 / §2.1.6 明确推荐 `compression.type=snappy/lz4/gzip`；参考 `kafka.md` 支持 gzip。
- **现状**：任何启用压缩的 `kafka-clients` 生产者都会被拒（`CORRUPT_MESSAGE`），即文档推荐的默认实践直接产不出消息。
- **目标**：至少支持 **gzip**（Erlang `zlib` 内置，无新依赖）；snappy/lz4/zstd 视依赖策略决定「支持」或「回 `UNSUPPORTED_COMPRESSION_TYPE(76)`」——**绝不能再回 `CORRUPT_MESSAGE`**（那是格式损坏的码，误导客户端）。
- **修复方向**：`decode_batch_body/5` 按压缩位分派，gzip 用 `zlib:gunzip/1` 解出内层 record 再解析；保持「解压后存明文、Fetch 重新编码为 `attributes=0`」的现有路径。真正不支持的压缩类型回 76。
- **验收**：`kafka_codec_SUITE` 增 gzip 批 round-trip；`kafka_conn_SUITE` / 外部 sarama 套件用 `compression.type=gzip` 生产→消费逐字节一致；不支持类型断言错误码 76。
- **工作量/依赖**：M / 无。参考实现亦仅 gzip，对齐即可。
- **落地（2026-12-11，批次 A）**：`kafka_codec:encode_record_batch/3` 增 `none | gzip`；`decompress_record_bytes/2` 按 attributes 低 3 位分派（0 = none、1 = gzip、其余 `{error, {unsupported_compression, Type}}`）；`kafka_conn:produce_partition` 把该错误映射为 76，其余解码错误仍是 2。写入仍是解压后的明文，Fetch 重新编码为 `attributes=0`。回归用例：`kafka_codec_SUITE:record_batch_gzip_roundtrip`、`record_batch_unsupported_compression_is_tagged`、`kafka_conn_SUITE:gzip_produce_roundtrip`、`unsupported_compression_is_refused_with_76`（旧实现上分别 `undef`/返回 2）。

### `[x]` K-02　事务生产者被静默接受
- **类型**：不对（应拒绝却接受）。
- **证据**：`kafka_conn.erl:1166-1172` `handle_init_producer_id` 读 `_TransactionalId` 后丢弃，无条件成功并递增 `producer_id`；`Produce:471` 同样丢弃 `_TransactionalId`。
- **文档判据**：`kafka_design.md` §2.3.1（Exactly-Once 依赖事务）；`pegasus` §7.4；参考 `kafka-plan.md` 对带 `transactional_id` 的请求回 **48 `INVALID_TXN_STATE`**。
- **现状**：`initTransactions()`/`beginTransaction()` 全部「成功」，但 `AddPartitionsToTxn`、`EndTxn`、控制消息、`read_committed` 都不存在——**事务语义静默落空**，比明确不支持更危险。
- **目标**：`InitProducerId` 收到非空 `transactional_id` → 回 `INVALID_TXN_STATE(48)`；`Produce` 携带非空 `transactional_id` → 同样拒绝。幂等（`transactional_id=null`）仍可发号，但**文档需如实标注无去重**（去重见 K-05）。
- **修复方向**：`handle_init_producer_id` 分支判空；`handle_produce` 读到的 `TransactionalId` 不再 `_` 丢弃。`?SUPPORTED` 保持 `InitProducerId 0`（Kafka 语义允许回错误码）。
- **验收**：新用例——带 `transactional_id` 的 `InitProducerId` 返回 48；不带返回成功；`Produce` 带 `transactional_id` 返回 48。sarama/Java 事务生产者能拿到明确错误而非假成功。
- **工作量/依赖**：S / 无。
- **落地（2026-12-11，批次 A）**：`handle_init_producer_id` 对非空 `transactional_id` 回 48（producer id/epoch 填 -1）且不递增计数器；`handle_produce` 读到非空 transactional id 时对每个分区回 48、整批不写日志。回归用例：`kafka_conn_SUITE:transactional_init_producer_id_is_refused`、`transactional_produce_is_refused`（旧实现分别返回 0 / 写入成功）。

### `[x]` K-03　Fetch 越界不回 `OFFSET_OUT_OF_RANGE`
- **类型**：不对（消费者卡死）。
- **证据**：`kafka_conn.erl:705-739` `fetch_partition/4` 对合法分区**永远回 error 0**；当 `FetchOffset > Total` 时 `Candidates=[]`、`Base=FetchOffset`，返回空批且无错误。
- **文档判据**：`kafka_design.md` §2.2.3（`auto.offset.reset` earliest/latest/none）；`pegasus` §3.1；参考 `kafka.md` 的 ListOffsets/Fetch 越界语义。
- **现状**：消费位移一旦越过日志尾（未来加 retention、或 `seek` 过界），客户端**永远拿到空批原地空转**，既不报错也不按 `auto.offset.reset` 重置。
- **目标**：`FetchOffset < logStart(0)` 或 `FetchOffset > logEnd(Total)` → 回 `OFFSET_OUT_OF_RANGE(1)`；`FetchOffset =:= logEnd` 仍是合法的「暂无新消息」，回空批 + error 0。
- **修复方向**：`fetch_partition` 内加边界判断，先于 `topic_entries` 扇出。注意 `Total` 已是逻辑尾（与 HW/LEO 同值），可直接用。
- **验收**：新用例——`FetchOffset = Total+1` 断言 error 1；`FetchOffset = Total` 断言 error 0 空批；端到端用消费者「提交一个超尾 offset」验证触发 reset。
- **工作量/依赖**：S / 无。
- **落地（2026-12-11，批次 A）**：`fetch_partition/3` 在 `topic_entries` 之后、组装批次之前判 `FetchOffset < 0 orelse FetchOffset > Total` → `fetch_error(Partition, 1)`；`= Total` 仍回 error 0 空批。回归用例：`kafka_conn_SUITE:fetch_out_of_range_is_reported`（旧实现对 +1 回 0 空批、对 -1 回 0 并从 0 开始投递）。

### `[x]` K-04　`ListOffsets` 的 `-3` 与正时间戳全返 latest
- **类型**：不对（按时间定位消费位点会错）。
- **证据**：`kafka_conn.erl:893-895`
  ```erlang
  Offset = case Timestamp of
               -2 -> 0;          % earliest
               _  -> Count        % 其它全部当 latest
           end,
  ```
- **文档判据**：`kafka_design.md` §3.2.2 `.timeindex`、§3.2.4 索引；`pegasus` §5.3 时间戳索引；参考 `kafka.md` 对 `-3`/正时间戳的正确语义。
- **现状**：`-2`（earliest）正确；`-1`（latest）返回 `Count` 恰好也对；**`-3`（max timestamp）与任意正时间戳都错误地返回队尾**，`offsets_for_times()`（按时间 seek）静默错位。
- **目标**：`-1`→`Count`；`-2`→`0`（或未来 logStart）；`-3`→最大时间戳对应 offset（无记录则 `-1`）；**正时间戳 ts → 第一条 `created_at >= ts` 的 offset，无则 `-1`**。
- **修复方向**：消息已带 `created_at`（`kafka_conn.erl:600`，produce 时写入），`topic_entries` 返回的 entries 里可一并取时间戳做线性查找（当前无 `.timeindex`，先用扫描实现，K-08 后再换索引）。注意返回值中的 timestamp 字段按 v5 语义填 `-1` 或实际值。
- **验收**：新用例——三条已知时间戳的消息，`offsets_for_times` 对「中间时刻」返回正确 offset，对「早于全部」返回 `-1`；`-3` 返回最大时间戳 offset；`-2`/`-1` 不变。
- **工作量/依赖**：M / 无（K-08 可后续优化为二分）。
- **落地（2026-12-11，批次 A）**：`offsets_partition` 改走 `offset_for_timestamp/4`：`-2`→0、`-1`→总条数、`-3`→`created_at` 最大的那条的 offset（空则 -1）、`ts >= 0`→offset 顺序上第一条 `created_at >= ts`（无则 -1）。仍是线性扫描（索引属 K-08），响应里的 timestamp 字段按现状填 -1。回归用例：`kafka_conn_SUITE:list_offsets_by_timestamp`（含乱序时间戳：最新 offset 不是最大时间戳，-3 必须回 B=2 而非队尾 4；旧实现回 4）。

### `[x]` K-09　分配策略不是「多数成员支持」投票
- **类型**：不对/不全（可能分到客户端不实现的 assignor）。
- **证据**：`kafka_group.erl:277-284` `choose_protocol/2` 一旦组内已定就**粘死**，否则取「第一个成员的第一个策略」。
- **文档判据**：`pegasus` §7.2.2（JoinGroup 阶段「选多数消费者都支持的候选，否则抛异常」）。
- **现状**：若新成员不支持旧策略，仍会被分到一个它不实现的 assignor → 客户端异常。
- **目标**：每次再平衡统计各候选协议在成员中的支持数，选**支持数最多**的；无任何被全体支持者时按 Kafka 语义回 `INCONSISTENT_GROUP_PROTOCOL(23)`。
- **修复方向**：改 `choose_protocol` 为对 `Members` 的 `protocols` 做计数求众数；结果随 `join_reply` 下发。
- **验收**：新用例——两成员分别只支持 `range`/`roundrobin`、第三成员两者都支持 → 选被更多人支持的；全无交集 → 回 23。
- **工作量/依赖**：S–M / 无。
- **落地（2026-12-11，批次 A）**：`choose_protocol/2` 改为对成员协议列表求交集（等价「全体支持」，Kafka 的真实约束；发空列表的成员视为通配，保持既有套件里 `join_group(..., [])` 的握手路径），交集里优先保留现任协议以免无谓换 assignor；交集为空 → `{error, 23}`。`complete_rebalance/3` 在该情形给**全部** waiter 回 23、清空 `protocol`（下一代替重新投票）；`kafka_conn:handle_join_group` 增 `{error, Code}` 的 JoinGroup 错误编码。回归用例：`kafka_group_SUITE:protocol_is_supported_by_every_member`（gen 1 选 sticky，m2 只支持 range → gen 2 必须降到 range，且 leader 名单带 range 元数据）、`no_common_assignor_is_inconsistent_group_protocol`（旧实现 gen 2 仍回 sticky / 无交集时回 `{ok, range}`）。

---

## 2. P1 —— 核心机制缺失（「不全」，需小型设计/中等工作量）

### `[x]` K-05　幂等去重（PID + sequence）
- **类型**：不全。
- **证据**：`handle_init_producer_id` 只发号；`Produce` 从不校验 `sequence`；编码固定 `producer id/epoch/base sequence = -1`（`kafka_codec.erl:197-199`），解码批头 `_Pid/_Pepoch/_Seq` 被丢弃（`kafka_codec.erl:250`）。
- **文档判据**：`kafka_design.md` §2.3.2 / §3.2.2 `.snapshot`（生产者状态快照「支持幂等/事务」）；`pegasus` §7.4.2（`SN_new = SN_old+1` 才接受、重复丢弃、跳号抛 `OutOfOrderSequence`）。
- **现状**：`enable.idempotence=true` 的客户端重试仍产生重复（静默）。
- **目标**：解析批头真实 `producer_id/epoch/base_sequence`；按 `<producer_id, partition>` 维护 last seq——`SN == last+1` 接受、`SN <= last` 丢弃并返回原 offset、`SN > last+1` 回 `OUT_OF_ORDER_SEQUENCE(45)`。
- **修复方向**：codec 解出批头三字段；`kafka_conn` 增生产者状态表（进程内或 `broker_storage`）；produce 路径接入校验。**依赖 K-01 的批头解析改造**。
- **验收**：新用例——seq 连续接受、重复 seq 幂等（同 offset、库中只一条）、跳号回 45；sarama/Java 幂等生产者可启用。
- **工作量/依赖**：L / K-01。
- **落地（2026-12-11，批次 B）**：`kafka_codec:encode_record_batch/4` 接受 `#{producer_id, producer_epoch, base_sequence}`（缺省 -1，即非幂等客户端），`decode_record_batches/1` 把批头三字段带回批 map（此前丢弃）；`kafka_conn` 增 `#st.producers`，键为 `{ProducerId, Topic, Partition}`——比 Kafka 的 `<PID, 分区>` 多一维 `Topic`，因为本适配器一个 broker 分区承载**所有** topic，只用 PID+分区会让两个 topic 的同号生产者互相污染序列。每个键保留最近 **5** 个批序列区间（`?PRODUCER_HISTORY`），重试只可能问最近的区间，状态因此有界。
- **落地口径**：`seq == last+1` → 追加；`seq =< last` 且整个区间都追加过 → **回原 base offset、不追加**；区间未知（太旧）或 `seq > last+1` → `OUT_OF_ORDER_SEQUENCE_NUMBER(45)`；epoch 低于已见 → `INVALID_PRODUCER_EPOCH(47)`，高于已见 → 序列从 0 重开（新实例复用号不会被误判为重试）；`producer_id` 或 `base_sequence` 为 -1 的批**永不**去重（客户端未开启幂等，两批相同记录就是两条）。**整条请求先全部校验再追加**，被拒请求不会留下半截前缀。
- **状态位置**：生产者表在**连接进程**内（`#st.producers`），不在 `broker_storage`：幂等是「同一 TCP 会话内重试」的协议契约，Kafka 的生产者状态也随 leader 变更失效；重连后客户端重新 `InitProducerId`（epoch 重置），旧表无须跨连接。代价见 §4.8 限制（重连后不再去重旧序列）。
- **回归用例**：`kafka_conn_SUITE:idempotent_produce_deduplicates_a_retry`（重发同批 → 同 offset 且库里仍 2 条；跳号回 45 且不追加；`-1` 批头仍逐条追加）、`producer_epoch_fences_older_batches`（epoch 2 → 1 回 47、epoch 3 从 0 重开）。源码级变异（`idempotent_step` 恒 `append`）让两例分别红在 `{0,0}≠{0,2}` 与 `{47,-1}≠{0,1}`。外部证据：sarama 套件新增 `idempotent_producer`（`Producer.Idempotent=true`，5 条 offset 0..4、无重复），12→13 例全 PASS。

### `[x]` K-06　消费位移持久化
- **类型**：不全（原 §4.8 声明「offset 内存态」）。
- **证据**：原 `kafka_group.erl` 状态只有 `offsets => #{}`，commit 仅改内存 map；重启即丢。
- **文档判据**：`pegasus` §7.3（`__consumer_offsets` 持久化）；`kafka_design.md` §3.1（Coordinator 的持久化职责）。
- **目标**：提交的位移落盘，重启后 `OffsetFetch` 仍可读回。
- **落地（2026-12-11，批次 B）**：新增 `kafka_offset_store`，按 §6 决策复用 `broker_storage`：每次 `OffsetCommit` 的每个 `{Tenant,Group,Topic,Partition,Offset,Meta}` 编码成一条 `#broker_message{}`（`payload = term_to_binary({Key, Offset, Meta})`，其中 `Key = {{Tenant,Group},Topic,Partition}`），追加到保留分区 `-1` 的私有 WAL（负 id 不会与 `broker_queue` 的 `0..N-1` 冲突）。`append(..., fsync)` **先落盘再改内存**；append 失败回 `UNKNOWN_SERVER_ERROR(-1)` 且内存 map 不动，避免 `OffsetFetch` 读到幻影提交。启动时 `replay/1` 分页 `read_from/3` 重建 `#{{Tenant,Group},Topic,Partition} => {Offset,Meta}`，后写覆盖先写。目录用 `{broker_storage data_dir}/kafka_offsets/wal/-1`：`wal_gc` 只扫 `{data_dir}/wal/*`，保留策略不会误删位移日志。开关 `broker_proto_kafka.offset_persistence`（默认 `true`；独立启动协调器的 `kafka_group_SUITE` 置 `false`）；打开失败直接 `{stop, ...}`，不静默降级为内存。
- **回归用例**：`kafka_conn_SUITE:committed_offsets_survive_a_coordinator_restart`——提交 offset `42` / meta `<<"durable">>` 后 `supervisor:terminate_child/restart_child` 只重启 `kafka_group`（存储与 WAL 进程保留），`fetch_offsets` 仍回 `{42, [{Topic, 0, 42, <<"durable">>, 0}]}`。把 `kafka_group` 回退到 `f4fdb40` 后该例红在重启后的 `-1`。
- **边界**：位移日志只追加、不压实（无快照/compaction），长期高频提交会线性增长，属 K-10；后端配成 `broker_storage_memory` 时仍随节点重启丢失（配置问题，非本项遗漏）。
- **工作量/依赖**：M / 无。

### `[x]` K-07　Fetch 长轮询 / 延迟操作
- **类型**：不全。
- **证据**：`kafka_conn.erl:662-672` `handle_fetch` 读 `_MaxWait`/`_MinBytes` 后丢弃，空结果立即返回。
- **文档判据**：`kafka_design.md` §3.1 请求处理 + `pegasus` §6.3 `DelayedFetch`（凑够 `min.bytes` 或到 `max.wait` 才返回）。
- **目标**：`MaxWait > 0` 且当前可读字节 < `MinBytes` 时挂起请求，直到新消息到达或超时；超时回空批。
- **修复方向**：延迟查询需在消息 append 时被唤醒——可挂接 `broker_subscription` 的投递信号或定期 tick；注意**不能**破坏同连接请求的 FIFO（历史教训见 `docs/todo.md` 2026-12-08 十一更新：异步化 JoinGroup 曾触发 `CorrelationIdMismatchException`）。
- **验收**：新用例——空分区上 `MaxWait=500ms` 的 Fetch 在收到 Produce 后 ~立即返回，未收到时约 500ms 返回；`MinBytes`=1 行为正确。
- **工作量/依赖**：M–L / 无。
- **落地（2026-12-11，批次 B）**：`handle_fetch/5` 先按 `max_wait`/`min_bytes` 判 `Ready`（`min_bytes =< 0`、字节数已够、或有分区错误，均立即应答；`max_wait` 上限 `?FETCH_MAX_WAIT_MS = 30000`）。否则 `park_fetch/5` 挂起：① **不 rearm 套接字读取**（`on_data/2` 返回 `{parked, St}` 且不再 `{active, once}`），因此挂起期间不会派发后续请求，**响应顺序仍是请求顺序**——正是 Java `NetworkClient` 的 `inFlightRequests` 所依赖的 FIFO；代价是一条被挂起的连接在 `max_wait` 内被占用（生产者不 Fetch，消费者一次只取一组分区，可接受）。② 唤醒走**连接级一条** `broker_subscription` 客户端（`<<"kafka-fetch-", Unique>>`，`attach(..., Persist=false)`，每个取到的 destination 一个 filter），收到 `{broker_deliver, ClientId, ...}` 即重判；③ 截止用 `{fetch_timeout, ClientId}` 定时器，唤醒后原 `Deadline` 沿用（虚假唤醒不重置计时）；④ 唤醒时重判：仍不满足 `min_bytes` 则保持挂起（沿用同一 deadline），满足/到期则组装应答，并 `resume_input/1` 续解析套接字里已缓冲的尾部请求。批字节口径用 `take_entries/4` 已选记录的 `value` 大小 + 64 估算。回归用例：`kafka_conn_SUITE:fetch_wakes_when_a_record_arrives`（空日志挂起→另一连接 Produce→~0.17s 内返回该记录，远早于 30s）、`fetch_times_out_at_max_wait_when_min_bytes_unmet`（空日志 `min_bytes`=1MiB、`max_wait`=200ms→~200ms 后回空）、`fetch_min_bytes_gate_returns_immediately_when_met`（日志已有记录且满足 `min_bytes`→不挂起，立即返回）。把 `Ready` 临时改成恒真后前两例分别红在 `High`（0≠1）与 `Elapsed >= 150`（立即返回）。**边界**：会话级 K-15 已落地（parked fetch 复用已 resolve 的 plan、不重放增量）；`max_wait` 超过 30s 被钳到 30s。

### `[x]` K-08　存储索引：Fetch 由 O(n) 全扫改索引定位；offset 稳定化
- **类型**：不全（文档核心机制缺失），是 K-10/K-11 的前置。
- **证据**：`kafka_conn.erl:743-798` `topic_entries→collect_entries` **每次从物理 0 翻页全扫**并现场累加逻辑 `K`；`append_batches:572-577` 用扫描重算 base offset。
- **文档判据**：`kafka_design.md` §3.2.4（稀疏索引二分）、§3.2.6（Log-as-data vs WAL）；`pegasus` §5.3。
- **现状**：每次 `poll()` 线性扫整个分区；offset 是派生值而非存储位置，**一旦引入删除就整体错位**。
- **目标**：为分区/目的地建立「逻辑 offset → 物理位置」索引（沿用文档 4KB 一档的稀疏索引思路）；offset 落成稳定字段（或至少对删除不敏感的稳定映射）。
- **修复方向**：在 `broker_queue`/适配器层增索引维护；`collect_entries` 改为「索引定位 + 顺序读」，不再从 0。改动面大，需单独设计稿。
- **验收**：基准对比——大分区（如 100 万条）单次 Fetch 不再随总量线性劣化；offset 在删除/重构后仍指向同一消息。
- **工作量/依赖**：L / 无（K-10 前置）。
- **落地（2026-12-12，批次 C）**：按 [`docs/design/k08-kafka-offset-index.md`](design/k08-kafka-offset-index.md)（方案 A）实现 Kafka 本地的 `kafka_topic_index` gen_server（`broker_proto_kafka_sup` 静态子进程，位于 `kafka_group` 与 listener 之间；**不改** ADR-011 §11.1 冻结的 `broker_storage` behavior）。它按物理顺序经 `broker_queue:read_from/3` 每个分区只扫一次，维护 `{P,D}` 已扫匹配计数（下一个逻辑 offset）与两张稀疏表：锚点（每 256 条匹配记 `Logical→Physical`）与检查点（每 256 条物理记录记 `Physical→Count`）。`kafka_conn` 接入：`fetch_window/5` 用锚点定位、只读「新增 + 本次返回附近固定窗口」；`topic_count/2`（latest）与 `topic_count_before/3`（Produce base offset）查索引；ListOffsets `-1`/`-2` 走索引，`-3`/正时间戳保留 `topic_entries/3` 线性回退（无时间索引、非轮询路径）。`advance_base/2` 把 `{BaseLogical, BasePhysical}` 前移，供 K-10 截断后保持 offset 不回退（K-10 未实现前 base 恒 0）。降级：`broker_proto_kafka.topic_index=false` 或索引进程缺失/重启时空表 → `kafka_conn` 回退旧全扫，答案不变。

  **冷启动有界（1M 基准实测触发的修正）**：单次 `gen_server` 调用最多 drain `?DRAIN_CHUNK = 4096` 条；未追上时回内部 `{warming, P}`，`kafka_conn` 把它当降级处理（本次全扫），后台用自消息按块继续追（每条链上限 `?DRAIN_CHAIN_MAX = 32`）。旧写法把整段 drain 放在一个 `handle_call` 里，100 万条时超过 30s 调用超时并阻塞共享索引上的所有连接。

  **回归与证伪**：`kafka_topic_index_SUITE` 8 例——交错 topic 各自连续、`count_before` 对齐物理边界、预热后只扫新增（用索引 `scanned` 计数器断言）、随机 offset 与全扫逐条一致、异租户推进不投递、`advance_base` 截断后继续、冷启动 `{warming}` 后追赶完成（把预算改回无限时该例红：首查直接返回完整结果）、有界 Fetch 只读窗口（`fetched` 计数断言不重扫全分区）。`kafka_conn_SUITE:fetch_uses_the_topic_index` 断言 Fetch 后 `lookups` 增加而 `scanned` 不变；把 `topic_index_enabled()` 强制 `false` 时该例红。基准见 [`docs/benchmarks/2026-12-12-k08-topic-index.md`](benchmarks/2026-12-12-k08-topic-index.md)：10 万/100 万条上 `count_before`/`count` 从秒级降到微秒级，有界 Fetch 读同一物理记录数（与总量无关）、尾窗从秒级降到几十毫秒；从头读整段仍需 O(n)（必须读出全部记录）。

---

## 3. P2 —— 边界 / 长期项（「不全」或超出单节点范围）

### `[x]` K-10　日志保留删除（retention，物理删除；compaction 永久不做）
- **文档判据**：`kafka_design.md` §3.2.5、`pegasus` §5.4。
- **现状**：`prepare_records:602` `expires_at = undefined`，无 retention/compaction，日志无界增长；`DeleteRecords(21)` 也未实现。
- **目标**：支持按时间/大小删除（按 key compaction 永久不做，见 D8）；`log_start_offset` 相应推进。
- **依赖**：**必须 K-08 先完成**，否则删除会让派生 offset 错位。
- **工作量**：L。
- **落地（2026-12-12/13，批次 C，已完成，五阶段）**：按 [`docs/design/k10-kafka-retention.md`](design/k10-kafka-retention.md)（D1–D8）实现；**增量 1–3 已落地**（见下）。**增量 4（协议面，`b0bba30`）已落地**：
  - **原语**：`broker_subscription:min_cursor/1`（读 `?CURSORS`，返回分区最小游标，`none`/`{error,not_running}` 区分「无人持有」与「表不在」）、`broker_queue:log_start/1`（`read_from(P,0,1)` 的首条 offset，空页取 `Next`）、`broker_queue:truncate/2`（委托后端 `truncate/2`，补齐 `forwarded_op` 路由；writer 守卫「不越过 `committed + 1`、不后退」）。
  - **索引基准持久化**：`kafka_topic_index` 把 `{BasePhysical, BaseCount, DeleteFloor}` 原子写到 `<broker_storage data_dir>/kafka_index/state`（临时文件 + `fsync` + `rename` + 目录 fsync），**先落盘再改 ETS**；启动 `load_state/1` 恢复基准与下限，文件不可读时启动失败而非静默归零。新增 `logical_start/2`（`max(BaseCount, DeleteFloor)`）、`log_base/1`、`set_floor/3`（`DeleteRecords` 下限，clamp 到 `[logical_start, high]`）。
  - **安全截断驱动**：`wal_gc` 增加通用 `before_truncate` 钩子（`persistent_term` `{broker_storage, before_truncate}`，返回错误则跳过该分区并计数）；`kafka_retention` worker（`broker_proto_kafka_sup` 静态子进程，位于索引之后、listener 之前）按 `Cut = min(RetentionCut, SafetyCeiling, High)` 计算安全切点，`SafetyCeiling` 用**已落盘的** `committed + 1`（不是内存游标，防崩溃回退），顺序为「索引追平 → 持久化基准 → 推进 committed → 物理截断」。时间保留按 topic 取交集（全过期则可删到 `High`）；大小保留复用 `broker_storage.retention.max_bytes` 的整段回收。配置：`retention_ms`（0 关闭）、`retention_check_interval_ms`（60000）、`retention_enabled`（false）。
  - **降级**：`retention_enabled=false` 时只保留 `DeleteRecords` 的逻辑下限，不做时间扫描；钩子在索引运行时始终安装（任何删除路径的安全网）。
  - **增量 4（协议面，已落地）**：ListOffsets `-2` 返回 `logical_start`（索引答，禁用/宕机回退到物理起点计数）；Fetch 响应带 `log_start_offset`，`FetchOffset < logical_start` 返回 `OFFSET_OUT_OF_RANGE(1)`（错误应答也带有效起点）；`DeleteRecords(21, v2)` 处理——只推进该 topic 的 `DeleteFloor` 并返回钳制后的 low watermark，不删物理文件（D4）；`-1`=高水位、越界钳制、单调；需 admin 动作、未知分区 3、索引关闭/未追平 2（等待上限为请求 timeout 钳到 30 s）；`?SUPPORTED` 增 `{?DELETE_RECORDS, 2, 2}`。

### `[x]` K-11　Admin API
- **文档判据**：参考 `kafka.md` 的 21 API（`DeleteRecords` 已随 K-10）；`pegasus` §4.1–§4.3（主题/分区/配置管理）。
- **缺失**：`CreateTopics(19)`、`DeleteTopics(20)`、`DeleteGroups(42)`、`CreatePartitions(37)`、`AlterConfigs(33)`（`DescribeConfigs(32)`、`ListGroups(16)`、`DescribeGroups(15)` 已于增量 1 落地）。
- **现状（增量 2 落地后）**：`?SUPPORTED` 增 `{19,0,0}`、`{20,0,0}`、`{33,0,0}`、`{37,0,0}`、`{42,0,0}`（写类全部 v0——本模块整体停在非 flexible 版本）；新增 `kafka_topics` 持久化注册表（`<data_dir>/kafka_topics/state`，先落盘再改 ETS）；`kafka_offset_store`/`kafka_group` 增 `delete_group`（tombstone）；`kafka_retention` 的 sweep 改为逐 destination 判定，读 topic 级 `retention.ms` 覆盖。测试：`kafka_conn_SUITE` +10、`kafka_topics_SUITE`（新，8）、`kafka_retention_SUITE` +1。
- **目标**：增量 1 做只读内省；增量 2 做写类 Admin（受 K-08/K-10 的存储边界约束，逐个如实降级）。
- **工作量**：M–L / 依赖 K-08、K-10。
- **设计（2026-12-13）**：[`docs/design/k11-kafka-admin.md`](design/k11-kafka-admin.md)，两个增量——**增量 1（只读内省，已落地）**：`ListGroups`/`DescribeGroups`/`DescribeConfigs`；**增量 2（写类，已落地）**：`CreateTopics`（目录注册，非存储分配）、`DeleteTopics`（不删物理数据）、`CreatePartitions`（扩 topic 视图）、`DeleteGroups`（含位移 tombstone）、`AlterConfigs`（topic 级 `retention_ms`）。存储层约束（分区集合为 broker 级配置、物理删除不可按 topic）决定了写类 Admin 的诚实降级语义。
- **增量 1 的诚实边界**：ListGroups 广播 v2（最后一个非 flexible 版本），**线上没有组状态字段**（v4 才有且已 flexible），状态须由 DescribeGroups 取；DescribeGroups 只有 `Empty`/`Stable` 两态、`authorized_operations=-1`；DescribeConfigs 全是静态 broker 配置（`config_source=4`），Broker(4)/BrokerLogger(8) 回 42；组类资源用组自己的 destination 命名空间做 ACL（`kafka/#` 主题授权不连带变成组授权），拒绝回 30。
- **增量 2 的诚实边界**：写类全部 v0，线上字段以 Apache Kafka 3.7 message JSON 为准修正（CreateTopics v0 无 `validate_only`/`throttle`/`topic_id`；DeleteTopics v0 无 `throttle`；AlterConfigs v0 无逐配置 `op`、应答无 configs；DeleteGroups v0 有 `throttle`；CreatePartitions v0 应答含 `error_message`）。CreateTopics 是目录注册不是存储分配；DeleteTopics 幂等且不删物理数据；CreatePartitions 只扩视图不增物理分区；每 topic 保留覆盖只在全局 `retention_ms > 0` 时生效。

### `[x]` K-12　静态成员（`group_instance_id` 作身份）
- **文档判据**：KIP-394 静态成员；`pegasus` §7.2 的成员模型。
- **现状（已修复）**：`group_instance.id` 非空时作为成员稳定身份（KIP-394）。`kafka_group` 新增静态重加入快路径：一个实例已被某成员持有时，重加入走快路径刷新该成员、沿用原 generation 与分配，不触发再平衡；**同实例换了新 member.id**（客户端重启、不持久化 coordinator 给的 id）时**就地接管**实例、把分配与 leader 一并迁移到新 id。实例归属冲突时**fencing 旧 id 并回 `FENCED_INSTANCE_ID(73)`**（parked JoinGroup 直接回、parked SyncGroup 经连接异步回）。**静态成员豁免 session 超时扫**（文档化权衡：死静态成员钉住其分配，直到被新 join 或显式 leave 移除）；**连接关闭不删除静态成员**（`close_member` 走 transient 路径跳过静态成员），**显式 LeaveGroup 仍删除**（permanent 路径）。JoinGroup v5 已带 `group.instance.id` 且 `?SUPPORTED` 已广播 JoinGroup 5，故为 wire 兼容、无版本变更。

### `[x]` K-13　`isolation.level` / `read_committed`
- **文档判据**：`kafka_design.md` §2.3.1；`pegasus` §7.4.3。
- **现状（已修复）**：`handle_fetch` 原先丢弃 `_Isolation`、LSO 恒填 `Total`、`aborted_transactions` 恒 `null`。因 K-02 拒绝一切事务、K-05 仅幂等，本适配器从未产生未提交/中止数据，两个级别的数据集本就相同。
- **依赖**：K-02 + K-05（无事务/幂等则 `read_committed` 无意义）。
- **目标/落地（2026-12-13）**：线级 `isolation_level` 解析并按级别填稳定字段（设计 [`docs/design/k13-kafka-isolation-level.md`](design/k13-kafka-isolation-level.md)）。`read_uncommitted(0)`：LSO=`-1`、aborted=`null`（Kafka 对该级不作稳定承诺）；`read_committed(1)`：LSO=high watermark、aborted=`[]`（每笔已收记录即已提交，故可安全声明到水位、无中止事务）；错误应答仍用 `INVALID_LAST_STABLE_OFFSET(-1)`。两级别返回的记录逐条相同——隔离级别只改「承诺」不改「数据」。`ListOffsets v2+` 的 `isolation_level` 因无事务、LATEST=HW=LSO 语义等价，不改。

### `[x]` K-14　消费 Lag / ISR / under-replicated 指标
- **文档判据**：`pegasus` §10（消费滞后、失效分区告警）；`kafka_design.md` §4.3（监控告警）。
- **现状（已修复）**：原适配器只在协调器内存里保存提交位移，从不与日志末端相减，运维看不到组积压；ISR/under-replicated 在单副本下本就不适用（K-16）。
- **目标/落地（2026-12-13）**：拆成两个面（设计 [`docs/design/k14-kafka-consumer-lag.md`](design/k14-kafka-consumer-lag.md)）。
  - **明细查询**：`kafka_group:lag/3`（`all` 或 `[{Topic, [Partition]}]`）返回 `[#{topic, partition, committed, high, lag}]`，`lag = max(0, HW - committed)`；HW 取 `kafka_topic_index:count/2`，索引 warming 有限重试后报 `undefined` 而非假 0。查询在调用方进程跑，不进协调器消息循环（不放大 K-17 的串行）。
  - **标量指标**：`kafka_consumer_lag_max`（gauge）是全节点最坏 lag，由 `kafka_lag` 每 `lag_report_interval_ms`（默认 5000）刷新。单键、无标签，符合 [ADR-016 §16.2](../adr/016-observability-minimal-set.md)——计划原文「每 `{Tenant, Group, Topic, Partition}` 进指标」会制造高基数标签，故维度落在查询 API 而非 label。
  - **ISR / under-replicated 不做**：replication factor 恒为 1（K-16 永久不立项，§4.8 写死），没有副本可落后，恒 0 只会误导告警。
- **工作量**：M。

### `[x]` K-15　增量 Fetch 会话（`session_id`）
- **文档判据**：Fetch v11 的会话语义；参考 `kafka.md` 的 Fetch 11；KIP-227。
- **现状（已修复）**：`handle_fetch` 原先丢弃 `_SessionId/_SessionEpoch/_Forgotten`，`session_id` 恒 0（sessionless，已声明）。
- **目标/落地（2026-12-13）**：按连接协商增量 Fetch 会话（设计 [`docs/design/k15-kafka-fetch-session.md`](design/k15-kafka-fetch-session.md)）。
  - **每连接一会话**：`#st.fetch_session` 记 `#{id, epoch, partitions}`；epoch 规则照 KIP-227——`-1`（FINAL）会话less 应答并清会话，`0`（INITIAL）+ id 0 建会话，正 epoch 增量（`topics` 覆盖/新增、`forgotten` 移除），应答始终是全量会话分区。
  - **会话错误**：`FETCH_SESSION_ID_NOT_FOUND(70)` / `INVALID_FETCH_SESSION_EPOCH(71)`，顶层 error 非 0 时回空 topics、不 park，客户端复位后退回全量请求。
  - **容量降级**：单会话分区数超 `max_fetch_session_partitions`（默认 10000）时会话less 应答并丢弃会话，绝不回错误分区集合。
  - **与 K-07 交互**：parked fetch 复用已 resolve 的 `plan`（不含原始请求体），唤醒直接 `continue_fetch/5`，不会重放增量、不会重复消费 epoch。
  - **验证**：新增 3 例 CT（增量往返 / 70·71·-1 / 上限降级，回滚到 HEAD 全红）；sarama 13 例 + 官方 `kafka-clients` 3.7.1 全套 12 例实跑通过。
- **工作量**：M。

### `[x]` K-16　多副本 / ISR / HW / leader-epoch（超单节点）——**已确认永久不立项**
- **文档判据**：`kafka_design.md` §3.3、`pegasus` §8。
- **现状**：单 broker、HW=LSO=logStart=逻辑尾，无 ISR/leader 选举/`leader-epoch-checkpoint`。
- **判定（2026-12-11 已确认）**：**超出本项目单节点定位，永久不立项**。已在 `docs/protocol-compatibility.md` §4.8 写死「replication factor 恒为 1，不支持多副本」。如未来要支持，工作量 XL。

### `[x]` K-17　`kafka_group` 单进程串行 → 分片
- **证据**：`kafka_group` 是全局唯一 gen_server，所有租户/组的 Join/Sync/Heartbeat/Commit 串行。
- **文档判据**：文档的 GroupCoordinator 为「每组一协调者」。
- **目标/落地（2026-12-13）**：按 `{Tenant, Group}` 分片到多个协调者进程（设计 [`docs/design/k17-kafka-group-shards.md`](design/k17-kafka-group-shards.md)）。
  - **门面 + 路由器**：`kafka_group` 保留全部公开 API，内部拆成门面进程（持有位移日志句柄、N 个分片 pid、分片数）与 N 个 `kafka_group_shard` gen_server。每个分片只负责 `erlang:phash2({Tenant, Group}, N)` 落在它名下的键空间——成员、generation、assignment、join/sync waiter、rebalance/sweep 定时器、**以及自己那片已提交位移**。同组操作永远落同一分片，组内顺序/原子性不变；不同组可并行。
  - **按组操作异步转发**：`gen_server:cast(Shard, {forward, From, Op})` 携带**调用方的 `From`**，门面 `handle_call` 一律 `{noreply, State}` 从不阻塞；分片处理完用 `gen_server:reply(From, Reply)` 直接回原始调用方。被 park 的 JoinGroup 就 park 在分片上，门面照常路由其它组——这是「一个组的再平衡不卡住别的组」的落点。
  - **派发/查询阻塞扇出**：`list_groups`/`describe_groups`/`all_committed` 由门面向每个分片做阻塞 `gen_server:call` 再合并（罕见的管理读）；`describe_groups` 逐名路由到拥有它的分片、保持请求顺序。
  - **位移日志独占打开、只回放一次、切片下发**：门面 `open+replay` 一次，按同一 `phash2` 切成 N 片随 `start_link(Index, N, Store, Slice)` 交给分片；append 由单进程 `wal_writer` 串行化，共享安全；**只有门面** `close/1`（分片关会把共享 writer 对所有分片关掉）。boot 成本整体 O(n)，非 O(n)×N。
  - **崩溃语义**：分片 `start_link` 到门面、门面不 trap exit；分片崩→门面连带退出→supervisor（`permanent`）重启门面→重新回放、重启全部分片。丢的是内存组状态（与 K-17 前单进程崩溃一致），已提交位移不丢。
  - **配置/内省**：`broker_proto_kafka.group_shards` 默认 4（<1 降级为 1）；`kafka_group:shards/0` 返回按索引排的分片 pid，`shard_index/2` 返回组的归属索引。
  - **验证（先红后绿，`kafka_group_SUITE` +3 = 24→27）**：`groups_spread_across_shards`（组覆盖所有分片索引、每分片恰好持有路由到它的组键）、`suspending_one_shard_stalls_only_its_groups`（`sys:suspend` 一个分片后该组 join 停摆、另一分片上的组 join+commit 照常，resume 后恢复）、`list_and_describe_fan_out_across_shards`（跨分片 offset-only 组仍可见且 describe 正确）。`KAFKA_GROUP_SHARDS=1` 复刻单进程串行时前两例红在 `length(Shards) >= 2`，默认 4 时 27 例全绿；`kafka_conn_SUITE` 12 个组相关集成用例全绿。
- **工作量**：M。

---

## 4. 已与文档对齐、无需整改（避免重复立项）

- **RecordBatch v2 + CRC32C**：`kafka_codec.erl:183-205/229-259` 结构逐字节正确（varint、base offset/timestamp 增量、CRC 覆盖 attributes 之后全部字节、headers）。这是最该肯定的部分。
- **分区分配在客户端**：`kafka_group.erl:262-275/332-357` 只转发 leader 方案，与文档「broker 不参与分配细节、只存方案」一致。
- **版本协商诚实**：`kafka_conn.erl:57-63` 只广告真正实现的区间，**优于**参考实现旧版「min 一律 0」。
- **KIP-394 空 member id 握手**：`kafka_group.erl:91-95` 已实现。
- **再平衡屏障 + 代际 + `REBALANCE_IN_PROGRESS` + 1s 会话扫描**：`kafka_group.erl:148-153/415-432`，与文档一致。
- **SASL/PLAIN + TLS**：`broker_security_tls` 路径已支持，**强于**参考实现（其明确不适用 TLS 生产）。

---

## 5. 验收基线与门禁（沿用仓库惯例）

每个任务合入前须满足（与 `progress.md` 既有增量一致）：
- 新增/更新的回归用例**能证伪**：先在坏实现上跑红、再在修复后跑绿（非空验证）。
- `rebar3 ct` 全量绿（`progress.md`「测试基线」行为唯一权威读数；K-17 合入后为 **2980 passed / 1 failed / 0 skipped**，唯一失败是既有的分布式时序 flake `broker_cluster_conn_fsm_takeover_dist_SUITE:live_connection_zero_reconnect_on_owner_crash`；离线 Paho 外部套件 skip 性质不变。此处不再钉具体数字，避免与 `progress.md` 漂移）。
- `rebar3 dialyzer` 仅既有告警（当前为 `pulsar_conn.erl:255`），无新增。
- `rebar3 xref` 无新增 undefined/unreachable；unused-export 维持基线。
- `rebar3 as prod release` 装配成功。
- 文档同步：`docs/protocol-compatibility.md` §4.8 / §5 对应行、`progress.md` 增条目（带日期与 file:line）。

---

## 6. 遗留决策点（需产品确认）

1. **压缩依赖策略**：K-01 是只做 gzip（对齐参考、零依赖），还是引入 snappy/lz4/zstd 依赖（对齐 `kafka_design.md` 的推荐）？建议先 gzip，其余以 76 明确拒绝。
   - **已确认（2026-12-11）**：只做 gzip（`zlib` 内置、零新依赖）；snappy/lz4/zstd 一律回 `UNSUPPORTED_COMPRESSION_TYPE(76)`。
2. **Admin API 范围**：只做只读内省（`ListGroups`/`DescribeGroups`/`DescribeConfigs`），还是连建删主题一起做？
   - **已确认（2026-12-11）**：**连同建删主题/分区一起做**（`CreateTopics`/`DeleteTopics`/`DeleteRecords`/`CreatePartitions`/`DeleteGroups`/`DescribeConfigs`/`AlterConfigs` 等）。该类接口的真实建删依赖存储层的可建/可删分区，故排期上仍受 **K-08/K-10** 约束（见总表 K-11）。
3. **K-16 多副本**：确认是否永久不立项；若确认，在 §4.8 写死「replication factor = 1」。
   - **已确认（2026-12-11）**：**永久不立项**，`docs/protocol-compatibility.md` §4.8 写死「replication factor = 1」。
4. **offset 持久化后端**：K-06 复用 `broker_storage` 还是独立表？（影响 K-08 的索引设计）
   - **已确认（2026-12-11）**：**复用 `broker_storage`**，按 `__consumer_offsets` 式把位移提交写成专用分区里的记录，启动重放重建内存索引；与 K-08 的索引设计对齐（见 K-06「落地口径」）。