# K-17 `kafka_group` 分片化设计（`docs/design/k17-kafka-group-shards.md`）

状态：2026-12-13 起草并落地。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-17**（批次 D），依据 `kafka_design.md` 的 GroupCoordinator「每组一协调者」语义。改动集中在 `apps/broker_proto_kafka/src/kafka_group.erl`（改为门面 + 路由器）、新增 `kafka_group_shard.erl`、`apps/broker_proto_kafka/test/kafka_group_SUITE.erl`。无协议版本变更、无存储格式改动。

## 1. 背景与要解决的问题

Kafka 的 GroupCoordinator 在文档里是「每个消费组一个协调者」：不同组的 JoinGroup/SyncGroup/Heartbeat/LeaveGroup/OffsetCommit 之间没有顺序依赖，broker 可以让不同组并行推进。

原适配器把整个节点收缩成**一个 gen_server**（`kafka_group`）：所有租户、所有组的成员表、generation、assignment、join/sync waiter、rebalance 定时器、已提交位移全在它一个进程里。于是：

- 任意一个组的一次 JoinGroup（在 barrier 上被 park、最长等到 `rebalance_timeout_ms`）会**阻塞所有其它组**的下一次消息处理——一个客户端的再平衡能把另一个毫不相干的组卡住；
- 高频提交的组和低频组共享同一条消息队列，排队延迟互相叠加；
- 单进程的 CPU 只用一个核，横向扩展无从谈起。

K-17 把协调者拆成 N 个**分片**（shard），每个分片只负责一个不相交的 `{Tenant, Group}` 键空间，由 `erlang:phash2({Tenant, Group}, N)` 决定归属。同一个组的所有操作永远落到同一个分片，因此组内的顺序与原子性不变；不同组的操作落到不同分片，可以并行。

## 2. 结构：门面（facade）+ 路由器

`kafka_group` 保留**完全相同的公开 API**（`join/9 sync/5 heartbeat/4 leave/3 close_member/3 commit/5 fetch_offsets/3 lag/3 all_committed/0 list_groups/1 describe_groups/2 delete_group/2`），内部改为：

- **门面/路由器**（`kafka_group` 进程）：持有已打开的位移日志句柄、N 个分片 pid，以及分片数 `N`。它**不持有任何组状态**。
- **分片**（`kafka_group_shard`）：N 个 gen_server，各自持有其键空间内的成员、generation、assignment、waiter、rebalance 定时器、sweep 定时器，以及**自己那一片已提交位移**。

`-record(st, {store, shards, n})`：`shards` 是 `#{Index => Pid}` 的 map，`Index ∈ 0..N-1`。

### 2.1 逐个操作的路由

**按组操作**（join/sync/heartbeat/leave/close_member/commit/fetch_offsets/delete_group）以 `gen_server:cast(Shard, {forward, From, Op})` 转发。关键点是这个 `From` 是**调用方的 `From`**（门面 `handle_call` 收到的那个），不是门面向分片发起的调用：

- 门面的 `handle_call` 对这类操作一律返回 `{noreply, State}`——**从不阻塞**；
- 分片处理完后用 `gen_server:reply(From, Reply)` 把结果**直接回给原始调用方**（`kafka_conn` 或测试进程）；
- 一个被 park 的 JoinGroup 就 park 在分片上：分片把它存进 `join_waiters`，等 barrier 完成时统一 `gen_server:reply`。门面在整段时间里照常路由其它组。

这就是「一个组再平衡不会卡住别的组」的落点：门面只做一次 cast 就返回，等待发生在拥有该组的那个分片里。

**派发/查询**（`list_groups/1`、`describe_groups/2`、`all_committed/0`）由门面向每个分片做**阻塞** `gen_server:call` 再合并：

- `list_groups(Tenant)`：向每个分片要它那份租户组列表，拼接；分片内部同时把「只有位移没有活成员」的 offset-only 组补进来。分片内按组名排序，合并后是分片拼接顺序——Kafka 的 `ListGroups` 不承诺顺序，客户端看到的**集合**与 K-17 前一致。
- `describe_groups(Tenant, Names)`：每个名字按 `phash2({Tenant, Name}, N)` 路由到**拥有它的分片**，逐名取答案，**保持请求顺序**。
- `all_committed/0`：向每个分片要它的位移条目，拼接（供 `kafka_lag` 的节点级 gauge 用）。

这些是罕见的管理读，阻塞门面可以接受——它们不碰任何组的活动状态，也不 park 任何调用方。

### 2.2 与 K-14 / `kafka_lag` 的关系

`lag/3` 仍是**调用方进程**里直接调用 `kafka_lag:lag/3`，完全不进门面（K-14 的既定设计：索引调用不在协调者消息循环里做）。`kafka_lag` 通过 `all_committed/0` 与 `fetch_offsets/3` 取位移，这两个现在走门面的分片扇出。语义不变。

## 3. 位移日志：门面独占打开、只回放一次、切片下发

`kafka_offset_store` 的 `open/0` 打开一个 append-only 日志（底层 `wal_writer` 是**单进程**）。若每个分片各自 `open+replay`，那是 N 次回放；更糟的是 `close/1` 会关掉共享的 `wal_writer`——任何分片调 `close` 都会把日志对**所有**分片关掉。

因此：

- **门面**在 `init/1` 里 `kafka_offset_store:open/0` 并 `replay/1` 一次，得到完整 `#{{Tenant,Group},Topic,Partition} => {Offset,Meta}`；
- 门面按同一个 `phash2(element(1, Key), N)` 把这张表切成 N 片（`slice_offsets/2`），每片随 `start_link(Index, N, Store, Slice)` 交给对应分片；
- 分片的 `offsets` 初值就是这片切片，之后 `commit` 时**先 append 到共享日志、再更新自己这片内存 map**；并发 append 由单进程 `wal_writer` 串行化，安全；
- `delete_group` 也是 append 一个 tombstone 到共享日志，并只在自己这片 map 里删该组键；
- **只有门面**在 `terminate/2` 调 `kafka_offset_store:close/1`。

boot 成本因此是**整体 O(n)**（一次回放 + 一次切分），不是 O(n) × N。

## 4. 崩溃语义

分片在门面的 `init/1` 里用 `gen_server:start_link` 启动，**链接到门面且门面不 trap exit**：

- 任一分片崩溃 → 门面收到 exit 信号一起退出 → `broker_proto_kafka_sup`（`kafka_group` 是 `permanent` 子进程）重启门面 → 门面重新打开日志、回放、重启 N 个分片。
- 丢失的是**内存里的组状态**（成员、generation、assignment、waiter），与 K-17 之前单进程崩溃时丢失的完全一样；**已提交位移在日志里，不丢**。
- 不存在「门面活着但某个分片死了」的中间态：分片死必然带门面一起重启，客户端看到的是一次干净的协调者重启。

## 5. 配置与内省

- `broker_proto_kafka.group_shards`：分片数，默认 **4**；配成 `< 1` 时降级为 1（不拒绝启动）。固定且确定，便于推理与测试。
- `kafka_group:shards/0`：返回按索引 `0..N-1` 排列的分片 pid 列表。
- `kafka_group:shard_index(Tenant, Group)`：返回拥有该组的分片索引，与切片、路由用同一个 `phash2`，测试据此预测组落在哪个分片。

## 6. 验证

新增 3 例 CT（`kafka_group_SUITE`）：

- `groups_spread_across_shards`：断言分片数 ≥ 2；取一组覆盖所有分片索引的组名，逐个 join，再断言每个分片持有的组键**恰好**是路由到它的那些组（无重复、无遗漏），最后 leave 收尾。
- `suspending_one_shard_stalls_only_its_groups`：**并行性证据**。先 `sys:suspend` 拥有组 A 的分片，再发起组 A 的 join（cast 入被暂停分片的邮箱、永不被处理）；此时组 B 在**另一个**分片上 join + commit 都成功；断言 A 的 join 仍未返回；`sys:resume` 后 A 的 join 完成。
- `list_and_describe_fan_out_across_shards`：跨分片 join 若干组、各自提交一条位移、再 leave，使其成为 offset-only 的 Empty 组；`list_groups` 与 `describe_groups` 扇出后仍能看到全部并给出 `{ok, #{state := <<"Empty">>}}`。

**先红后绿**：加 `KAFKA_GROUP_SHARDS=1`（复刻分片化之前的单进程、完全串行行为）时，`groups_spread_across_shards` 与 `suspending_one_shard_stalls_only_its_groups` 都在 `length(Shards) >= 2` 处失败——一个分片没有可并行的第二处；默认 4 分片时 27 例（24 旧 + 3 新）全绿。`list_and_describe_fan_out_across_shards` 是正确性回归，单分片也通过。

其余 24 例旧用例（再平衡 barrier、代际、静态成员、fencing、租户隔离、位移提交/取回、会话超时扫描、assignor 协商……）在门面+分片结构下全部保持绿：它们从公开 API 驱动，内部却已按组分片。

`kafka_conn_SUITE` 里 12 个组相关集成用例（join/sync/heartbeat、并发 sync、提交/取回、fencing、重启后位移存活、leave、静态重加入、ListGroups/DescribeGroups、DeleteGroups 两种、lag）全绿，证明线上协议路径在分片后行为不变。

**套件侧的必要改动（不是产品代码）**：`kafka_conn_SUITE` 有 7 个用例直接在测试里读协调器的内部状态（`sys:get_state(kafka_group)` 的 `groups`），分片后这些状态在**拥有该组的分片**里。新增 `shard_groups/2`（`kafka_group:shards/0` + 同一 `phash2` 选分片）替换这些读取；套件仍是 89 例，首轮全量运行时这 7 例以 `badmap {st, ...}` 红、改后 89/89 全绿。`wait_for_group_join/5`、`wait_for_group_commit/5` 这两处「趁门面被 `sys:suspend` 时断言请求已排入协调器邮箱」的等待不需要改：门面是 `$gen_call` 的落点，挂起门面时请求确实排在它邮箱里，语义与 K-17 前一致。
