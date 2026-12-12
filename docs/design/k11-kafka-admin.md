# K-11 Kafka Admin API 设计（`docs/design/k11-kafka-admin.md`）

状态：2026-12-13 起草；**增量 1（ListGroups/DescribeGroups/DescribeConfigs）与增量 2（写类）同日落地**。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-11**（批次 C 后续）。K-10 已落地（五阶段，见 [`docs/design/k10-kafka-retention.md`](k10-kafka-retention.md)），本设计复用其 `DeleteRecords` 的语义模式。

> 落地勘误（增量 1）：起草时按记忆写的错误码与部分线上字段有误。§2.1/§2.2/§2.3/§2.6 与 §4 已按**实测**的协议版本与错误码修正（组类 30/68/69，分区类 37/38/39），正文即实现契约。
>
> 落地勘误（增量 2）：起草时 §2.4/§2.5/§2.7/§2.8/§2.9 按「较新版本」写了线上字段，实现时以 **Apache Kafka 3.7 message JSON 为准**核对为 **v0**（本模块整体停在非 flexible 版本）。关键更正：**CreateTopics v0 无 `validate_only`（v1+）、无 `throttle`、无 `topic_id`（v7+）**；**DeleteTopics v0 无 `throttle`（v1+）**；**AlterConfigs v0 无逐配置 `op`（null 值即删除）、应答无 configs 列表**；**DeleteGroups v0 有 `throttle`**；**CreatePartitions v0 应答含 `error_message`**。以下 §2 正文即实现契约。

## 1. 背景与范围

Kafka 管理面共 9 个 Admin API（K-11 清单）：`CreateTopics(19)`、`DeleteTopics(20)`、`DeleteRecords(21)`（已做，K-10 inc 4）、`CreatePartitions(37)`、`DeleteGroups(42)`、`DescribeConfigs(32)`、`AlterConfigs(33)`、`ListGroups(16)`、`DescribeGroups(15)`。

§6 遗留决策（2026-12-11 用户确认）：**连同建删主题/分区一起做**，即写类 Admin 不永久搁置。约束来自存储层的分区模型（见 §3）。

**分两个增量**：

- **增量 1（只读内省）**：`ListGroups(16)`、`DescribeGroups(15)`、`DescribeConfigs(32)`。内省价值高、不改语义、无存储依赖，K-06 刚落的地位移状态正好可以如实汇报。
- **增量 2（写类管理）**：`CreateTopics(19)`、`DeleteTopics(20)`、`CreatePartitions(37)`、`DeleteGroups(42)`、`AlterConfigs(33)`。全部受 §3 的边界约束，逐个如实降级。

## 2. 逐 API 契约

### 2.1 ListGroups(16) v2（已落地）

请求：**空 body**（v2 没有请求字段；`states_filter` 是 v4、`types_filter` 是 v5 才加的，而两者都已 flexible）。

应答：`{throttle_ms, error_code, groups: [{group_id: string, protocol_type: string}]}`。

**版本姿态**：广播 `{16, 2, 2}` —— v3 起为 flexible（compact 编码 + tagged fields），本实现整体停在非 flexible 版本，所以取 v2。v2 **线上没有 `group_state` 字段**（`group_state` 是 v4 才加的，且 v4 已是 flexible），因此状态只能由客户端再发 `DescribeGroups` 获取——这不是偷懒，是所选版本的协议事实，已写入 `docs/protocol-compatibility.md` 的已知限制。

本节点只有 Kafka 协调器（`kafka_group`），没有「coordinator 过滤」这回事（那是更高版本才有的字段）。组集合 = `kafka_group:list_groups(Tenant)`：

- 内存里有成员的组（`groups` 表）。
- **只有已提交位移、没有活跃成员的组**（`offsets` 表里有 `{Tenant, Group, _, _}`）。这类组从客户端视角仍然存在，正是「消费者停了」的样子；只查内存成员表会漏掉它们。两者都按 `Empty` 汇报（见 §2.6）。
- 租户隔离与其余组面一致（ADR-036），不出现在线格式里。
- 逐组 ACL：无 admin 权限的组直接不列出（Kafka 的 ListGroups 也不报错，静默过滤）。组类判定用**组自己的 destination 命名空间**（`Destination = Group`），不复用 topic 的 `kafka/<name>` 规则，见 `acl_group_admin_allowed/2`。

### 2.2 DescribeGroups(15) v4（已落地）

请求：`{groups: [string], include_authorized_operations: bool}`。

应答：`{throttle, groups: [{error_code, group_id, group_state, protocol_type, protocol, members: [{member_id, group_instance_id, client_id, client_host, member_metadata: bytes, member_assignment: bytes}], authorized_operations: int32}]}`。

**版本姿态**：广播 `{15, 4, 4}`（v5 起 flexible）。

- 未知组：`GROUP_ID_NOT_FOUND(69)`，逐组独立；该组其余字段回空串/空数组，而不是编造状态。
- 成员元数据：`member_metadata` 就是成员 JoinGroup 时带上的协议元数据（`kafka_group` 原样保存），`member_assignment` 是 leader 在 SyncGroup 里登记的分配。两者都是 opaque bytes，原样转发。
- 只有已提交位移、没有活跃成员的组（§2.1）同样可以被 DescribeGroups 查到，状态 `Empty`、`members` 空数组。
- `include_authorized_operations=true` 时回 `authorized_operations = -1`（unknown）。本实现不做 authorized-operations 位图，回 -1 是 Kafka 允许的「不知道」，比编一张假位图诚实。
- 无内部错误路径 → 组存在时 `error_code` 恒 0。
- ACL：拒绝逐组 `GROUP_AUTHORIZATION_FAILED(30)`（见 §4 的命名空间说明）。

### 2.3 DescribeConfigs(32) v1（已落地）

请求：`{resources: [{resource_type: int8, resource_name: string, configuration_keys: [string] | null}]}`。

`resource_type` 取值按 Kafka 协议：**2 = Topic、4 = Broker、8 = BrokerLogger、32 = Group**（起草时误把 Group 写成 4，4 其实是 Broker）。本实现答 2 与 32；4、8、其他类型回 `INVALID_REQUEST(42)` + 空 config 列表，逐资源独立。**32 不做存在性检查**：Kafka 对不存在的组也回默认配置，不报错。

应答：`{throttle, resources: [{error_code, error_message: nullable_string, resource_type, resource_name, configs: [{name, value, read_only, config_source, is_sensitive, synonyms: [{name, value}]}]}]}`（v1 条目形态；v0 的 `is_default` 字段在 v1 里由 `config_source` 取代）。

**版本姿态**：广播 `{32, 1, 1}`（v2 起 flexible）。

配置来源（全部如实）：

1. **Topic**：`retention.ms`（app env `broker_proto_kafka.retention_ms`，默认 0 = 不按时间过期）、`cleanup.policy=delete`（compaction 不做，K-10 D8）、`max.message.bytes`（env `max_message_bytes`，默认 1 MiB）、`min.insync.replicas=1`（单副本）、`num.partitions`（`broker_queue:partition_ids/0` 的长度）。
2. **Group**：`offsets.retention.minutes = -1`（无限期，因为位移只在 `DeleteGroups` 时才丢弃；Kafka 用 -1 表示无限，正好对上 K-06 的只追加限制）。
3. `configuration_keys` 非空时只回列出的键（未知键略过，Kafka 行为）；`null` = 全部。
4. `synonyms` 恒空数组、`is_sensitive=false`、`read_only=false`、`config_source=4`（`STATIC_BROKER_CONFIG`）。本实现没有 dynamic config 子系统，所有值都来自应用 env，source=4 说的**就是**这件事——不是「topic 覆盖」。增量 2 的 `AlterConfigs` 若落地 topic 级覆盖，则被覆盖的键改报 source=1（dynamic topic config）。
5. 逐资源 ACL：topic 资源需 admin 动作（复用 `acl_admin_allowed`），拒绝 `TOPIC_AUTHORIZATION_FAILED(29)`；group 资源用组命名空间的判定，拒绝 `GROUP_AUTHORIZATION_FAILED(30)`。

### 2.4 CreateTopics(19) v0（增量 2，已落地）

请求：`{topics: [{name, num_partitions, replication_factor, assignments: [{partition_index, broker_ids: [int32]}], configs: [{name, value}]}], timeout_ms}`。**v0 没有 `validate_only`**（v1+ 才加，且 v1 起才有逐 topic 错误消息）。

应答：`{topics: [{name, error_code}]}`。**v0 没有 `throttle_ms`**（v2+），**没有 `topic_id`**（v7+），**没有错误消息**（v1+）。

**边界（核心，§3）**：Kafka 分区集合 `0..N-1` 由 `broker_queue` 的应用 env 决定（`partition_ids/0`，`create_partition/1` 明确拒绝 env 之外的 id——"a partition that looks created and serves nothing"）。主题只是**同一份物理日志上的命名视图**（K-08 索引按 `{物理分区, destination}` 计数），没有独立的物理存储。

因此本实现的 `CreateTopics` 语义是 **topic 目录注册**，不是存储分配：

- 逐 topic 校验顺序（Java 客户端期望的顺序）：topic 名非法 → `INVALID_REQUEST(42)`；ACL 拒绝 → `TOPIC_AUTHORIZATION_FAILED(29)`；`num_partitions <= 0` → `INVALID_PARTITIONS(37)`；`replication_factor = 0` → `INVALID_REPLICA_ASSIGNMENT(39)`；`replication_factor != 1` → `INVALID_REPLICATION_FACTOR(38)`；`assignments` 非空 → `INVALID_REPLICA_ASSIGNMENT(39)`（无法把分区手工钉到不存在的节点上）；已存在 → `TOPIC_ALREADY_EXISTS(36)`；否则 `0`。
- 注册：成功时把 topic 名写入 `kafka_topics` 注册表（`<broker_storage data_dir>/kafka_topics/state`，原子 tmp+fsync+rename+目录 fsync，**先落盘再改 ETS**，照 `kafka_topic_index` 的先例）。`configs` 里的 `retention.ms` 作为该 topic 的保留覆盖写入（见 §2.9）。
- 注册后该 topic 立即可用于 Metadata/Produce/消费——因为 destination 本来就允许任意字符串 topic 名，注册表只影响「Admin 视角的完整性与 DeleteTopics 的语义」。
- 本实现无 `validate_only`（v0 协议里没有），故「只校验不写盘」这一分支不存在于线上。

### 2.5 DeleteTopics(20) v0（增量 2，已落地）

请求：`{topics: [name], timeout_ms}`。

应答：`{topics: [{name, error_code}]}`。**v0 没有 `throttle_ms`**（v1+）。

- 未知 topic → 幂等成功（`0`）。DeleteTopics 对「从未注册过」的名字与「注册过」的名字不可区分，删一个不存在的名字不是错误。
- 已注册 topic → 从目录移除。物理数据**不删**：K-10 的设计 D2/D3 决定了物理删除只能按物理分区安全边界进行，而 Kafka 视角的 topic 与物理分区是多对一（同物理分区的其他 topic 还引用着这段日志）。这**就是** Kafka 语义的诚实版本——`DeleteTopics` 在真 Kafka 也只是标记删除、由后台线程回收；这里连「标记」都不需要，因为数据本来就是共享的。目录移除后，Metadata 不再广播该 topic，新 Produce 到该 topic 的行为与未注册时一致（生产/消费路径本来就按 destination 字符串工作）。
- ACL：逐 name 判定（topic 类资源走 `kafka/<name>`），拒绝 `TOPIC_AUTHORIZATION_FAILED(29)`；被拒的名字不删，其余名字仍在同一次请求里处理。

### 2.6 组状态与成员映射

`kafka_group` 的模型（`kafka_group.erl`）：`groups: #{Group => #{members => #{MemberId => Meta}, assignments, generation, protocol, protocol_type}}`，成员 Meta = `{instance_id, client_id, client_host, protocols}`。

- `assignments` 是 leader 在 **SyncGroup** 里登记的那份字节（`assignments => #{MemberId => Bytes}`），原样保存、原样转发；它不在本模块内部被解析，也不参与任何调度决策。
- 因此 DescribeGroups 的 `member_assignment` 在 SyncGroup 完成前是空 bytes——那时确实还没有分配，编一个出来比空更糟（Kafka 也只在 Stable 状态填它）。
- `member_metadata` 是成员加入时带的协议元数据，按选中的协议名从成员记录里取。

状态机（如实、最小）：

| 条件 | group_state |
| --- | --- |
| 无组记录且无已提交位移 | 组不存在，DescribeGroups 回 69 |
| 仅存在已提交位移（无活跃成员，§2.1） | `Empty` |
| 组存在，无成员 | `Empty` |
| 组存在，有成员 | `Stable` |

不做 `PreparingRebalance`/`CompletingRebalance`：本实现的 JoinGroup 是同步的（成员列表在应答里就齐了），没有多步再平衡状态可汇报。`protocol_type` 恒 `consumer`（唯一支持的），`protocol` 为当前选中协议名（无则空串）。

**已知限制**：Kafka 的 group_state 还有 `Dead`/`Offline`（删除中），本实现无此路径；`prepare_rebalance` 的中间态也没有，因为不存在「成员已入组但尚未分配」的持久状态。

### 2.7 DeleteGroups(42) v0（增量 2，已落地）

请求：`{groups: [name]}`。**v0 没有 `timeout`**（该 API 的 v0 请求就只有组名列表）。

应答：`{throttle_ms, groups: [{group_id, error_code}]}`（v0 就有 `throttle_ms`）。

- 未知组 → `GROUP_ID_NOT_FOUND(69)`（Kafka 语义，不是未知 topic 的 3）。
- 有活跃成员 → `NON_EMPTY_GROUP(68)`。
- 否则：删 `kafka_group` 的内存组状态（成员、generation、protocol）**并**截断其位移记录。`kafka_offset_store` 是只追加日志，没有逐组删除原语（K-06 已知限制「位移日志只追加、无快照/compaction」）。实现：新增 `delete_group/2`（`kafka_offset_store`），追加一条 tombstone 记录 `{delete, {Tenant, Group}}`，replay 时对同组旧记录 last-write-wins 丢弃该组全部提交——与现有 replay 的合并语义一致，不改文件格式。
- 删除后该组重新 JoinGroup 是全新组（generation 归零）——这正是 Kafka 的 DeleteGroups 语义。
- ACL：组类资源用**组自己的 destination**（`Destination = Group`），拒绝 `GROUP_AUTHORIZATION_FAILED(30)`。

### 2.8 CreatePartitions(37) v0（增量 2，已落地）

请求：`{topics: [{name, count, assignments: nullable [{broker_ids: [int32]}]}], timeout_ms, validate_only}`（v0 就有 `validate_only`）。

应答：`{throttle_ms, topics: [{name, error_code, error_message: nullable_string}]}`（v0 就有 `error_message`）。

**边界（核心）**：分区集合是 broker 级 env 配置，`CreatePartitions` 增加的是 **topic 的分区视图**，物理存储不变（同 §2.4）。因此：

- topic 未注册 → `UNKNOWN_TOPIC_OR_PARTITION(3)`（Kafka 对未知 topic 也回 3）。
- `count <= 0` → `INVALID_PARTITIONS(37)`。
- `assignments` 非空（`undefined` 与 `[]` 都算「未指定」；非空列表）→ `INVALID_REPLICA_ASSIGNMENT(39)`（同 §2.4）。
- 成功：该 topic 的可用分区视图从 0..count-1（此前只到 broker 级 N-1 或更窄），Metadata 应答按此广播。物理上仍是 broker 级分区数——**如实文档化**：Kafka 客户端看到的新分区在物理上不存在独立日志，它们与旧分区共享 broker_queue 的物理分区，只是 K-08 索引按 destination 计数时给出独立 offset 空间。这是本架构（共享 append-only WAL）的必然形态，与 D1/D2 一致。

### 2.9 AlterConfigs(33) v0（增量 2，已落地）

请求：`{resources: [{resource_type: int8, name, configs: [{name, value}]}], validate_only}`。**v0 没有逐配置 `op`**（那是 v1+ 的 AlterConfigs 才有的 `ConfigEntry`），**`value = null` 表示删除该覆盖**。

应答：`{throttle_ms, resources: [{error_code, error_message: nullable_string, resource_type: int8, resource_name}]}`。**v0 应答不带 configs 列表**（那是 DescribeConfigs 的事）。

- Topic 配置：只支持改 `retention.ms`（覆盖该 topic 的保留策略，供 K-10 的 `kafka_retention` 消费——见下）。`null` 值 = 删除覆盖（回落到全局 `retention_ms`）；非null 正整数 = 设置覆盖；非法值或未知键 → `INVALID_CONFIG(40)`，逐资源独立。
- 消费：`kafka_retention` 的 sweep 现在按 destination 逐条判定——`kafka/<topic>` 的去向取该 topic 的 `retention_ms` 覆盖（`kafka_topics:retention_ms/1`），无覆盖则取全局默认。`Ms =< 0`（含 -1/0）表示「永不过期」。无覆盖时与旧的单窗口 sweep 完全等价；有更长保留的 topic 时，它最旧的记录会把截断点钉住（`time_cut/4`、`scan_destinations/6`、`first_fresh/4` 都带 `Now` 与默认窗口）。全局 `retention_ms =< 0` 时 `do_sweep/0` 直接返回，不扫描。
- Group 配置：本实现没有组配置可写；空配置集是 no-op 成功，任何键 → `INVALID_CONFIG(40)`。
- 未知资源类型 → `INVALID_REQUEST(42)`。
- ACL：topic 走 `kafka/<name>`，拒绝 `TOPIC_AUTHORIZATION_FAILED(29)`；group 走组命名空间，拒绝 `GROUP_AUTHORIZATION_FAILED(30)`。

## 3. 存储层约束（为什么写类 Admin 受限）

- **分区集合是 broker 级配置**：`broker_queue:partition_ids/0` 来自应用 env，是**配置**而非运行时状态（S1 设计：线上重分区是 S4 范围）。`broker_queue:create_partition/1` 明确拒绝 env 之外的分区 id。
- **物理删除不可按 topic 进行**：`truncate/2` 以物理分区为单位，且 writer 守卫不越过 `committed+1`（K-10 增量 1）。Kafka topic 与物理分区多对一，按 topic 删数据会伤及同分区的其他 topic。
- **无 key、无 compaction**（K-10 D8）：日志是共享 append-only WAL，`DeleteGroups` 的 tombstone 是唯一能做的「逻辑删除」。

这些不是遗漏，是架构形态。`docs/protocol-compatibility.md` 的已知限制段必须如实写。

## 4. 错误码（本设计用到的）

| 码 | 名称 | 用于 |
| --- | --- | --- |
| 3 | UNKNOWN_TOPIC_OR_PARTITION | DeleteTopics 未知、CreatePartitions 未知 topic |
| 29 | TOPIC_AUTHORIZATION_FAILED | admin ACL 拒绝（topic 类资源） |
| 30 | GROUP_AUTHORIZATION_FAILED | 组类资源的 admin ACL 拒绝（DescribeGroups/DescribeConfigs(32)/DeleteGroups） |
| 36 | TOPIC_ALREADY_EXISTS | CreateTopics 重复 |
| 37 | INVALID_PARTITIONS | CreatePartitions 的 count <= 当前分区数 |
| 38 | INVALID_REPLICATION_FACTOR | CreateTopics 的 rf != 1 |
| 39 | INVALID_REPLICA_ASSIGNMENT | assignments 非空 / rf = 0 |
| 40 | INVALID_CONFIG | AlterConfigs 未知键 / 组配置只读 |
| 42 | INVALID_REQUEST | DescribeConfigs 不支持的资源类型（4 Broker、8 BrokerLogger 等） |
| 68 | NON_EMPTY_GROUP | DeleteGroups 时组仍有活跃成员 |
| 69 | GROUP_ID_NOT_FOUND | DescribeGroups/DeleteGroups 未知组 |

> 起草时的数字有误（把 68/69 写成 39/25，把 30 写成 43，37/38/39 整体错位）。以上是 Kafka 协议定义值，`kafka_group`/`kafka_conn` 按此实现。

**ACL 命名空间**：组类资源用**组自己的 destination**（`Destination = Group`）判定，不复用 topic 的 `kafka/<name>` 规则——否则一条 `kafka/#` 的主题授权会顺带变成全部组的授权。主题类资源仍走 `kafka/<topic>`。两条规则的拒绝分别记日志（`deny_admin/2` vs `deny_group_admin/2`），便于运维区分是哪类权限没配。

## 5. 测试计划（先红后绿）

每 API 至少一组：`kafka_conn_SUITE` 的协议用例（编解码 + 端到端应答），内部行为用直连 `gen_server:call` 的用例。

**ListGroups/DescribeGroups（已落地，`kafka_conn_SUITE`）**：

- `list_groups_lists_tenant_groups`：空节点先断言 `{0, []}`（空应答不是错误）；建组 + 提交位移后列出；最后成员 Leave 后仍列出（状态 `Empty`，成员空）——这条正是「只查内存成员表会漏掉只有位移的组」的回归。
- `describe_groups_reports_members`：两次 Join（KIP-394）→ 状态 `Stable`、`protocol_type=consumer`、`protocol=range`；成员带 `client_id`（请求头里的 `ct`）、非空 `client_host`、加入时的 `member_metadata` 字节，未 SyncGroup 时 `member_assignment` 为空 bytes。
- `describe_groups_unknown_group_is_group_id_not_found`：一个已知组 + 一个未知组 → 逐组 69，已知组不受影响。
- ApiVersions：断言 15/16/32 的广播区间等于实现版本（`{15,4,4}`、`{16,2,2}`、`{32,1,1}`）。
- 编解码：ListGroups v2（空 body）、DescribeGroups v4（`include_authorized_operations` 两态）、DescribeConfigs v1（`configuration_keys` 为 null 与列表两种）。

**DescribeConfigs（已落地，`kafka_conn_SUITE`）**：

- `describe_configs_reports_the_honoured_config`：topic 资源的 5 个键；每条 `config_source=4`、`is_sensitive=false`、`read_only=false`；keys 过滤只回列出的键、未知键静默缺席；资源类型 4（Broker）→ 42 + 空 configs。
- `describe_configs_group_reports_offsets_retention`：资源类型 32 → `offsets.retention.minutes=-1`，且走组命名空间的 ACL 判定。
- 用例在 `init_per_testcase` 里显式钉住 `retention_ms`（CT 节点被多个 suite 共用，不钉就会读到上一个 suite 留下的 env）——这是实测踩到的顺序依赖，已固化。

**CreateTopics/DeleteTopics/CreatePartitions（增量 2，已落地，`kafka_conn_SUITE`）**：

- `create_topics_registers_a_topic`：注册后 `kafka_topics` 里有该名与 16 字节 topic_id。
- `create_topics_rejects_a_bad_replication_factor`：rf=3 → 38，num_partitions=0 → 37。
- `create_topics_rejects_a_duplicate`：同名二次注册 → 36。
- `delete_topics_is_idempotent`：删已注册名 → 0 且从目录移除；再删同一个名字仍 0。
- `create_partitions_extends_a_registered_topic`：已注册 topic 扩展 → 0。
- `create_partitions_on_unknown_topic_is_an_error`：未注册 → 3。
- 持久化：`kafka_topics_SUITE` 的 `register_survives_a_restart` / `delete_survives_a_restart` 覆盖注册/删除的落盘与重启恢复（**红先**发现 `load_state` 里 `true = lists:foreach(...)` 的 `badmatch` bug——`lists:foreach` 返回 `ok` 不是 `true`）。

**DeleteGroups（增量 2，已落地，`kafka_conn_SUITE`）**：

- `delete_groups_removes_a_group_and_its_offsets`：leave 成 `Empty` 后 DeleteGroups → 0，随后 DescribeGroups 回 69。
- `delete_groups_refuses_a_non_empty_group`：有活跃成员 → 68。
- tombstone 追加后 replay 不复活该组位移（`kafka_offset_store` 的 `delete_group/2`）。

**AlterConfigs（增量 2，已落地，`kafka_conn_SUITE` + `kafka_retention_SUITE`）**：

- `alter_configs_sets_a_per_topic_retention_override`：set `retention.ms=60000` → DescribeConfigs 回该覆盖值。
- `alter_configs_rejects_an_unknown_key`：未知键 → 40。
- `per_topic_retention_override_pins_and_releases_the_cut`（`kafka_retention_SUITE`）：长保留 topic 的旧记录钉住截断点，清掉覆盖后同一记录过期、截断点前移。

**注册表单测（`kafka_topics_SUITE`）**：`register_then_lookup_and_list`、`register_rejects_a_duplicate`、`register_rejects_an_invalid_name`（空/空格/控制字符/249 vs 250 字节）、`delete_is_idempotent`、`set_retention_roundtrips_and_clears`、`set_retention_on_unknown_topic_is_not_found`、`register_survives_a_restart`、`delete_survives_a_restart`。

**ApiVersions**：`api_versions_advertises_implemented_ranges` 断言 15/16/19/20/32/33/37/42 的广播区间等于实现版本（`{15,4,4}`、`{16,2,2}`、`{19,0,0}`、`{20,0,0}`、`{32,1,1}`、`{33,0,0}`、`{37,0,0}`、`{42,0,0}`）。

## 6. 落地顺序

1. **增量 1（只读，已落地）**：`kafka_group` 增加内省（`list_groups/1`、`describe_groups/2`、`join/9` 带 `ClientInfo`）→ ListGroups → DescribeGroups → DescribeConfigs → ApiVersions 广播 → 测试 → 门禁与文档。原计划先建 `kafka_topics` 注册表，实测只读面不需要它（没有写路径要落盘），故推迟到增量 2 与 CreateTopics 一起做，避免先落一个没有写入方的持久化表。
2. **增量 2（写类，已落地）**：`kafka_topics` 注册表（ETS + 持久化）→ CreateTopics → DeleteTopics → CreatePartitions → DeleteGroups（含 `kafka_offset_store` tombstone）→ AlterConfigs（topic 级 `retention_ms`，并接入 `kafka_retention` 的逐 destination sweep）→ 测试 → 门禁与文档。

每个增量按仓库惯例两提交：代码 + 测试一提交，`docs(progress)` + 相关文档一提交。

## 7. 已知限制（写入 `docs/protocol-compatibility.md`）

- **ListGroups v2 线上没有组状态字段**（v4 才有且已 flexible）：状态要靠 DescribeGroups 取；客户端只发 ListGroups 时拿不到 `Stable`/`Empty`。
- DescribeGroups 只有 `Empty`/`Stable` 两态，无再平衡中间态；`authorized_operations` 恒 -1。
- DescribeConfigs 全是**静态 broker 配置**（`config_source=4`），没有 dynamic config 子系统；Broker(4)/BrokerLogger(8) 等资源类型回 42；组配置只读。AlterConfigs 落地 topic 级 `retention.ms` 覆盖后，被覆盖的 topic 的 `retention.ms` 仍报 `config_source=4`（注册表本身就是静态文件，不是 Kafka 的 dynamic config）。
- `CreateTopics` 是**目录注册**，不是存储分配；topic 与物理分区多对一。v0 无 `validate_only`、无 `topic_id`（那是 v7+），注册表内部仍生成 16 字节 id 仅供内省。
- `CreatePartitions` 扩展的是 topic 视图，不增加物理分区。
- `DeleteTopics` 不删物理数据（共享 WAL，物理删除只能按物理分区安全边界）。
- `DeleteGroups` 追加 tombstone 而不回收位移日志空间（与 K-06 的只追加限制同源）。
- **每 topic 保留覆盖**：只有全局 `retention_ms > 0` 时逐 topic 覆盖才生效（`do_sweep/0` 全局 `=< 0` 直接返回）；`Ms =< 0` 视为永不过期。
- 无事务/多副本相关 admin（InitProducerID 已有，事务回 48）。
