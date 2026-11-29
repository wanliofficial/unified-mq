# ADR-036: Kafka / Pulsar 读侧租户隔离与共享逻辑 offset

- 状态：Accepted
- 日期：2026-11-29
- 范围：`kafka_conn`、`kafka_group`、`pulsar_conn`、`pulsar_subscriptions`

## Context

Kafka 与 Pulsar 不经过 `broker_router` 的订阅索引，而是直接扫描分区 WAL。原有读路径只比较
`#broker_message.destination`，没有比较 `tenant_id`；同一 destination 下的两个租户因此可以读到
对方记录。与此同时，Kafka offset、Pulsar entry id 与 Produce receipt 已经按 destination 共享，
并且会暴露给标准客户端，不能只在返回列表里加过滤而悄悄改变编号。

连接租户已经由服务端身份表解析；协议帧中的租户字段不参与判定。读侧还需要 subscribe ACL，
避免「同一租户但无权访问某 topic」的通道继续返回记录、offset 或 topic 元数据。

## Decision

### 1. 保留 destination 级共享逻辑 offset

定义：

- `Abs`：分区 WAL 的物理 offset；
- `B`：destination 级、跨租户共享的逻辑 offset；
- `C`：每个租户重新编号后的逻辑 offset。

本次选择 **B**，不选择 C。扫描时，每条 destination 匹配的记录都递增 `B`；`tenant_id` 只决定
该记录能否返回给当前租户，不决定它是否占用编号。因此不同租户看到同一组带空洞的 `B`，空洞
对应其他租户的记录。

- Kafka 的 Produce base offset、Fetch record offset、high watermark、ListOffsets 和 group
  committed offset 都继续使用 `B`。
- Pulsar 的 Produce receipt、entry id、subscription cursor 和 seek 都继续使用 `B`。
- `#broker_message{}`、WAL 格式、物理 offset 和 destination 命名不变。

### 2. Kafka

- Fetch、ListOffsets、Metadata、OffsetCommit、OffsetFetch 在读取记录、offset 或元数据前执行
  `action => subscribe` ACL；拒绝使用 Kafka 自身的 `TOPIC_AUTHORIZATION_FAILED`（29）。
- `kafka_group` 的内部 group key 改为 `{Tenant, Group}`。member、generation、assignment、
  waiter、rebalance timer 与 committed offset 都随该复合键隔离。
- OffsetFetch 显式 topic 列表逐 topic 授权。全量 OffsetFetch 仍读取**当前租户**该 group 的
  已提交 offset，再按 topic ACL 过滤；不能把全量请求直接返回空列表，否则标准客户端无法恢复
  已提交位置。
- Fetch 只返回 `destination` 与 `tenant_id` 同时匹配的记录，但 high watermark 仍是共享 `B`。
- SASL 成功后冻结连接身份，重复 SASL 或已有 group/pending 状态时的匿名重认证均拒绝。
  SyncGroup waiter 以 `{Tenant, Group, MemberId, Generation}` 为键；同一 member 进入新 generation 时
  清除旧 pending correlation，旧代 coordinator 通知不能消耗新代请求。

### 3. Pulsar

- subscription key 改为 `{Tenant, Topic, Subscription}`；cursor、consumer permits、unacked、
  redelivery 与 seek 状态全部租户内隔离。
- `scan` 跟踪物理 `Abs`，`index` 跟踪共享 `B`。destination 匹配的异租户记录递增 `index` 但不
  投递；没有匹配记录的页面前进 `scan`，避免订阅在异租户空洞上反复扫描。
- `latest` 初始位置使用 destination 级总数；`get_last_message_id` 返回当前租户最后一条记录的
  `B`，没有记录时返回 `-1`，不能返回共享总数减一。
- subscribe、lookup、partitioned metadata、flow、get-last-message-id、seek 和实际消息投递
  都执行 consume ACL。拒绝不创建订阅、不增加 permits、不改变 cursor，也不返回记录。
- 连接内 consumer id 唯一；复用同一 id 订阅另一 topic 返回 `ConsumerBusy`，不能把实际 topic
  的 ACL 判定绑定到另一 topic。delivery ACL 在 registry 内、发送消息与修改 permits/unacked/next
  之前同步复核；运行期撤销后，扫描与投递状态保持不变，权限恢复后可继续消费。
- 每个 consumer incarnation 带 monitor registration reference，投递消息同时携带该 reference；
  连接侧只接受当前注册的投递，复用 consumer id 后的旧投递直接丢弃。registry 的授权与发送决定是同一个
  串行边界：已授权并入队的投递不再在连接侧二次撤销，避免出现 cursor/permits 已提交但正文被静默丢弃。
  ACK 在 registry 内重新校验 consumer 身份与 consume ACL，撤销后不修改 unacked/cursor，并向客户端返回
  协议错误而不是成功 ACK。

## Consequences

### 收益

- 关闭同 destination 的跨租户记录披露，并隔离两协议自有 consumer/group 状态。
- 保持现有标准客户端可见的 offset 形状，不要求改客户端、消息格式或存储布局。
- ACL 覆盖 count、last id、metadata 与 offset，而不只覆盖 payload。

### 明确接受的泄漏

共享 `B` 会暴露 destination 级活动：其他租户发布会推进 Kafka high watermark / ListOffsets，
Consumer 可能观察到空洞、空 Fetch 或 offset 跳跃。这是保留 B 的已知代价，不属于记录内容披露。
Pulsar 的 tenant-filtered last-id 不返回异租户 entry id，但 subscription 扫描仍以共享 WAL 为基线。

### 后续项

- 按租户重编号的 C 未实现；若未来需要隐藏共享水位活动，必须作为独立协议与存储契约变更评估。
- retention / WAL GC 与共享逻辑 offset 的长期单调性仍是后续工作；本次不改变 GC。
- Kafka group offset 与 Pulsar subscription cursor 仍沿用既有内存态、重启重置边界。

## Alternatives Considered

### 每租户重编号 C

能隐藏空洞，但会改变 Produce receipt、Fetch offset、Pulsar entry id 与 seek 的含义，并需要
处理多协议共享 destination 的编号冲突。代价高于本次隔离目标，暂不采用。

### 每个租户独立 WAL / destination 命名空间

可以形成物理隔离，但会改变路由、retention、跨协议互投和现有数据布局，超出读侧修复范围。

### Kafka 全量 OffsetFetch 返回空

实现简单，但会破坏标准消费者的 offset 恢复。改为只读取当前租户 group，再按 ACL 过滤 topic。

## Verification

- Kafka：同 destination 异租户 Fetch 不返回 payload；共享 offset 空洞与水位保持；group 同名
  成员、generation、assignment、offset 互不影响；consume ACL 覆盖 metadata / fetch /
  list-offsets / offset commit / offset fetch。
- Pulsar：同 topic/sub 异租户不互收；permits、ack、redelivery、seek、last-id 均租户内隔离；
  异租户记录占共享 `B` 但不投递；consume ACL 覆盖 lookup / metadata / subscribe / flow /
  delivery / last-id / seek；delivery 撤销不消耗 cursor/permits，恢复后可投递；consumer id
  不能跨 topic 别名。Kafka/Pulsar 的 require_auth 前置接口分别由 SASL/CONNECT 门禁覆盖。
