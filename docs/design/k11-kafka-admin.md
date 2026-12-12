# K-11 Kafka Admin API 设计（`docs/design/k11-kafka-admin.md`）

状态：2026-12-13 起草，待实现。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-11**（批次 C 后续）。K-10 已落地（五阶段，见 [`docs/design/k10-kafka-retention.md`](k10-kafka-retention.md)），本设计复用其 `DeleteRecords` 的语义模式。

## 1. 背景与范围

Kafka 管理面共 9 个 Admin API（K-11 清单）：`CreateTopics(19)`、`DeleteTopics(20)`、`DeleteRecords(21)`（已做，K-10 inc 4）、`CreatePartitions(37)`、`DeleteGroups(42)`、`DescribeConfigs(32)`、`AlterConfigs(33)`、`ListGroups(16)`、`DescribeGroups(15)`。

§6 遗留决策（2026-12-11 用户确认）：**连同建删主题/分区一起做**，即写类 Admin 不永久搁置。约束来自存储层的分区模型（见 §3）。

**分两个增量**：

- **增量 1（只读内省）**：`ListGroups(16)`、`DescribeGroups(15)`、`DescribeConfigs(32)`。内省价值高、不改语义、无存储依赖，K-06 刚落的地位移状态正好可以如实汇报。
- **增量 2（写类管理）**：`CreateTopics(19)`、`DeleteTopics(20)`、`CreatePartitions(37)`、`DeleteGroups(42)`、`AlterConfigs(33)`。全部受 §3 的边界约束，逐个如实降级。

## 2. 逐 API 契约

### 2.1 ListGroups(16) v2

请求：`{coordinator_types: int32, coordinator_ids: [int64]}`。`-1` = 全部协调器；非 -1 值在本单节点实现里不是协调器 id，回空列表（不报错：Kafka 对无效 coordinator 也是空应答）。

应答：`{throttle_ms, error_code, groups: [{group_id: string, group_state: string, protocol_type: string, protocol: string}]}`。

本节点只有 Kafka 协调器（`kafka_group`），`coordinator_types` 只认 1。组状态映射自 `kafka_group` 的内部状态，见 §2.6。

### 2.2 DescribeGroups(15) v5

请求：`{groups: [string], include_authorized_operations: bool}`。

应答：`{throttle, groups: [{error_code, group_id, group_state, protocol_type, protocol, members: [{member_id, group_instance_id, client_id, client_host, assignment: bytes}] }]}`。

- 未知组：Kafka 回 `GROUP_ID_NOT_FOUND(25)`，逐组独立。
- `members` 的元数据/分配：Kafka 以 `bytes` 原样返回（`member_metadata`/`member_assignment`）。本实现的成员元数据在 `kafka_group` 里只有协议名，分配从未物化（见 §2.6），所以原样回空 bytes（长度 0 的 bytes 字段）。这诚实：客户端拿到空元数据解析为空，不会误判。
- 无内部错误路径 → `error_code` 恒 0（组存在时）。

### 2.3 DescribeConfigs(32) v0

请求：`{resources: [{resource_type: int8, resource_name: string, configuration_keys: [string] | null}]}`。`resource_type`：2=Topic、4=Group（其余类型如 Broker/Cluster 回 `INVALID_REQUEST(42)` + 空 config 列表，逐资源独立）。

应答：`{throttle, resources: [{error_code, resource_type, resource_name, configs: [{name, value, is_default, is_sensitive, read_only, config_source, is_synonyms, synonyms, config_type, documentation}], authorized_operations}]}`。

配置来源（全部如实）：

1. **Topic**：`retention_ms`（`broker_proto_kafka.retention_ms` 的 topic 级覆盖，未配则 broker 级默认 `604800000`）、`cleanup.policy=delete`（compaction 不做，K-10 D8）、`max.message.bytes`（broker 级）、`min.insync.replicas=1`（单副本）、`num.partitions`（broker 级）。
2. **Group**：`offsets.retention.minutes`（broker 级，`kafka_group` 目前无限期保留位移，如实标注 `is_default=true`）。
3. `configuration_keys` 非空时只回列出的键（未知键略过，Kafka 行为）；`null` = 全部。
4. `synonyms` 恒空数组、`documentation` 为 null、`is_sensitive=false`、`config_source=1`（DynamicBrokerConfig 语义不精确但字段必须有效——如实说明：本实现无 dynamic config，`source` 实际是 broker 级静态配置）。
5. 逐资源 ACL：需要 admin 动作（复用 `acl_admin_allowed`），拒绝逐资源 `TOPIC_AUTHORIZATION_FAILED(29)` / group 无对应配置时同样 29。

### 2.4 CreateTopics(19) v0（增量 2）

请求：`{topics: [{name, num_partitions, replication_factor, assignments, configs}], timeout, validate_only}`。

**边界（核心，§3）**：Kafka 分区集合 `0..N-1` 由 `broker_queue` 的应用 env 决定（`partition_ids/0`，`create_partition/1` 明确拒绝 env 之外的 id——"a partition that looks created and serves nothing"）。主题只是**同一份物理日志上的命名视图**（K-08 索引按 `{物理分区, destination}` 计数），没有独立的物理存储。

因此本实现的 `CreateTopics` 语义是 **topic 目录注册**，不是存储分配：

- 应答逐 topic `{error_code, topic_name, topic_id}`。
- `replication_factor != 1` → `INVALID_REPLICATION_FACTOR`（`INVALID_REPLICATION_FACTOR(38)`）；0 → `INVALID_REPLICA_ASSIGNMENT(37)`。
- `assignments` 非空 → 同样拒绝（无法把分区手工钉到不存在的节点上），逐 topic `INVALID_REPLICA_ASSIGNMENT`。
- `validate_only=true` → 只做参数校验（上述），注册目录但不写。
- 注册：把 topic 名写入 `kafka_topics` 注册表（新 ETS，持久化到 `<broker_storage data_dir>/kafka_topics`，原子 tmp+rename+fsync，照 `kafka_topic_index` 的先例）。已存在的 topic → `TOPIC_ALREADY_EXISTS(36)`。topic 名校验（与 `destination/1` 相同字符集）。
- 注册后该 topic 立即可用于 Metadata/Produce/消费——因为 destination 本来就允许任意字符串 topic 名，注册表只影响「Admin 视角的完整性与 DeleteTopics 的语义」。
- topic_id：注册时生成 uuid 风格 16 字节随机（Kafka 返回 topic_id 用于协议版本协商；本实现没有版本协商机制，回随机稳定值即可）。

**待确认点（实现时定）**：`validate_only` 对「未注册但合法」的新 topic 是否也算成功。计划：算（只校验，不写盘）。

### 2.5 DeleteTopics(20) v1（增量 2）

请求：`{topics: [{name}], timeout}`。

应答逐 topic `{error_code, topic_name}`。

- 未知 topic → `UNKNOWN_TOPIC_OR_PARTITION(3)`。
- 已注册 topic → 从目录移除。物理数据**不删**：K-10 的设计 D2/D3 决定了物理删除只能按物理分区安全边界进行，而 Kafka 视角的 topic 与物理分区是多对一（同物理分区的其他 topic 还引用着这段日志）。这**就是** Kafka 语义的诚实版本——`DeleteTopics` 在真 Kafka 也只是标记删除、由后台线程回收；这里连「标记」都不需要，因为数据本来就是共享的。目录移除后，Metadata 不再广播该 topic，新 Produce 到该 topic 返回未知 topic（与未注册时一致，因为消费/生产路径本来就按 destination 字符串工作）。
- 待确认点：若 topic 未注册（从未 CreateTopics 过）但客户端照常 Produce/消费过，DeleteTopics 怎么应答？计划：**也删成功（幂等）——视为已注册**，因为对该客户端来说它与注册过的 topic 没有区别。未知 = 物理不存在该名字。

### 2.6 组状态与成员映射

`kafka_group` 当前模型（`kafka_group.erl`）：`groups: #{Group => #{members => #{MemberId => Meta}, generation, protocol}}`，成员 Meta = `{instance_id, client_id, client_host, protocols}`。**分配（assignment）从未物化**：JoinGroup 应答的 `members` 只有 id/protocol，没有 per-member 分区分配，因为没有分区可分配（§3）。

状态机（如实、最小）：

| 条件 | group_state |
| --- | --- |
| 无组记录 | （组不存在，DescribeGroups 回 25） |
| 组存在，无成员 | `Empty` |
| 组存在，有成员 | `Stable` |

不做 `PreparingRebalance`/`CompletingRebalance`：本实现的 JoinGroup 是同步的（成员列表在应答里就齐了），没有多步再平衡状态可汇报。`protocol_type` 恒 `consumer`（唯一支持的），`protocol` 为当前选中协议名（无则 null）。

**待确认点**：Kafka 协议版本里 group_state 还有 `Dead`/`Offline`（删除中），本实现无此路径。

### 2.7 DeleteGroups(42) v1（增量 2）

请求：`{groups: [string], timeout}`。

应答逐组 `{error_code, group_id}`。

- 未知组 → `GROUP_ID_NOT_FOUND(25)`（Kafka 语义，不是未知 topic 的 3）。
- 有活跃成员 → `GROUP_NOT_EMPTY(39)`。
- 否则：删 `kafka_group` 的内存组状态（成员、generation、protocol）**并**截断其位移记录。`kafka_offset_store` 是只追加日志，没有逐组删除原语（K-06 已知限制「位移日志只追加、无快照/compaction」）。计划：新增 `delete_group/1`（`kafka_offset_store`），追加一条 tombstone 记录 `{delete, Group}`，replay 时对同组旧记录 last-write-wins 丢弃该组全部提交——与现有 replay 的合并语义一致，不改文件格式。
- 删除后该组重新 JoinGroup 是全新组（generation 归零）——这正是 Kafka 的 DeleteGroups 语义。

### 2.8 CreatePartitions(37) v0（增量 2）

请求：`{topics: [{name, count, assignments, timeout}], validate_only, timeout}`。

**边界（核心）**：分区集合是 broker 级 env 配置，`CreatePartitions` 增加的是 **topic 的分区视图**，物理存储不变（同 §2.4）。因此：

- topic 未注册 → `UNKNOWN_TOPIC_OR_PARTITION(3)`（Kafka 对未知 topic 也回 3）。
- `count <= 当前已知分区数`（broker 级 `broker_queue:partition_ids/0` 长度）→ `INVALID_PARTITIONS(37)`。
- `assignments` 非空 → `INVALID_REPLICA_ASSIGNMENT(37)`（同 §2.4）。
- 成功：该 topic 的可用分区视图从 0..count-1（此前只到 broker 级 N-1 或更窄），Metadata 应答按此广播。物理上仍是 broker 级分区数——**如实文档化**：Kafka 客户端看到的新分区在物理上不存在独立日志，它们与旧分区共享 broker_queue 的物理分区，只是 K-08 索引按 destination 计数时给出独立 offset 空间。这是本架构（共享 append-only WAL）的必然形态，与 D1/D2 一致。

### 2.9 AlterConfigs(33) v0（增量 2）

请求：`{validate_only, resources: [{resource_type, name, configs: [{op, name, value}]}]}`，`op ∈ {set, delete, alter}`（Kafka v0 只有 set/delete）。

- Topic 配置：支持改 `retention_ms`（覆盖该 topic 的保留策略，供 K-10 的 `kafka_retention` 消费——需 `kafka_retention` 增加读 topic 级配置）。未知键 → `INVALID_CONFIG(40)`，逐资源独立。
- Group 配置：只读（§2.3），`set` → `INVALID_CONFIG(40)`。
- 应答逐资源 `{error_code, resource_type, resource_name, configs: [{name, value, is_default}]}`。
- 待确认点：`retention_ms` 的 topic 级覆盖是否值得做。计划：**做最小实现**——`kafka_topics` 注册表条目里带可选 `retention_ms`，`kafka_retention` 读取时优先 topic 级。

## 3. 存储层约束（为什么写类 Admin 受限）

- **分区集合是 broker 级配置**：`broker_queue:partition_ids/0` 来自应用 env，是**配置**而非运行时状态（S1 设计：线上重分区是 S4 范围）。`broker_queue:create_partition/1` 明确拒绝 env 之外的分区 id。
- **物理删除不可按 topic 进行**：`truncate/2` 以物理分区为单位，且 writer 守卫不越过 `committed+1`（K-10 增量 1）。Kafka topic 与物理分区多对一，按 topic 删数据会伤及同分区的其他 topic。
- **无 key、无 compaction**（K-10 D8）：日志是共享 append-only WAL，`DeleteGroups` 的 tombstone 是唯一能做的「逻辑删除」。

这些不是遗漏，是架构形态。`docs/protocol-compatibility.md` 的已知限制段必须如实写。

## 4. 错误码（本设计用到的）

| 码 | 名称 | 用于 |
| --- | --- | --- |
| 3 | UNKNOWN_TOPIC_OR_PARTITION | DeleteTopics 未知、CreatePartitions 未知 topic |
| 25 | GROUP_ID_NOT_FOUND | DescribeGroups/DeleteGroups 未知组 |
| 29 | TOPIC_AUTHORIZATION_FAILED | admin ACL 拒绝（逐 topic / 逐资源） |
| 36 | TOPIC_ALREADY_EXISTS | CreateTopics 重复 |
| 37 | INVALID_REPLICA_ASSIGNMENT | assignments 非空 |
| 38 | INVALID_REPLICATION_FACTOR | rf != 1 |
| 39 | GROUP_NOT_EMPTY | DeleteGroups 有活跃成员 |
| 40 | INVALID_CONFIG | AlterConfigs 未知键 / 组配置只读 |
| 42 | INVALID_REQUEST | DescribeConfigs 未知资源类型 |
| 43 | GROUP_AUTHORIZATION_FAILED | DescribeGroups/DeleteGroups 的组 ACL（复用 admin 判定，29 亦可；计划：组类用 43，主题类用 29，各自独立） |

## 5. 测试计划（先红后绿）

每 API 至少一组：`kafka_conn_SUITE` 的协议用例（编解码 + 端到端应答），内部行为用直连 `gen_server:call` 的用例。

**ListGroups/DescribeGroups**：

- `list_groups_returns_registered_groups`：建一个组 → ListGroups 含该组、状态 `Stable`、无成员 → 再 Join 后变 `Empty`→`Stable`。
- `describe_groups_reports_members`：两成员 Join → DescribeGroups 列出成员与 `client_id`/`client_host`，`member_metadata`/`member_assignment` 为空 bytes。
- `describe_groups_unknown_group_error`：未知组逐组 25。
- `describe_groups_group_acl_denied`：admin 被拒 → 43。
- 编解码：ListGroups v2（coordinator_types=-1）、DescribeGroups v5（`include_authorized_operations` 两态）。
- 边界：无组时 ListGroups 回空数组（不报错）。

**DescribeConfigs**：

- `describe_configs_topic_reports_retention`：topic 级 retention_ms 覆盖生效（改配置前后各查一次）。
- `describe_configs_filter_by_keys`：`configuration_keys` 过滤。
- `describe_configs_unknown_resource_type`：resource_type=4（Broker）→ 42 + 空 configs。
- `describe_configs_requires_admin`：拒绝逐资源 29。

**CreateTopics/DeleteTopics/CreatePartitions（增量 2）**：

- `create_topics_registers_topic`：注册后 Metadata 广播、Produce 到该 topic 有独立 offset 空间（与同名 topic 不冲突——同 destination 就是同 topic，断言「注册前后行为一致」）。
- `create_topics_rejects_replication_factor`：rf=0/2 各得 38/37。
- `create_topics_validate_only_does_not_persist`。
- `delete_topics_removes_from_catalog`：删除后 Metadata 不再广播（Produce 仍可用——同 §2.5 边界，如实断言）。
- `delete_topics_unknown_returns_error`。
- `create_partitions_extends_view`：count=5 成功；count<=当前 → `INVALID_PARTITIONS`；未知 topic → 3；assignments → 37。
- 持久化：注册/删除后重启 `kafka_topics` 恢复。

**DeleteGroups**：

- `delete_groups_removes_group_and_offsets`：commit 后 DeleteGroups → 新 JoinGroup 是全新组（generation 归零）、OffsetFetch 回 -1。
- `delete_groups_non_empty_error`：有成员 → 39。
- `delete_groups_unknown_error`：25。
- tombstone 追加后 replay 不复活该组位移。

**AlterConfigs**：

- `alter_configs_sets_topic_retention`：set 后 DescribeConfigs 与 `kafka_retention` 行为一致。
- `alter_configs_rejects_group_writes`：组配置 set → 40。
- `alter_configs_validate_only`。

## 6. 落地顺序

1. **增量 1（只读）**：`kafka_topics` 注册表（ETS + 持久化，供后续增量复用）→ ListGroups → DescribeGroups → DescribeConfigs → 编解码/端到端测试 → 门禁与文档。
2. **增量 2（写类）**：CreateTopics（含 topic_id 生成、validate_only）→ DeleteTopics → DeleteGroups（含 offset_store tombstone）→ AlterConfigs（topic 级 retention_ms）→ CreatePartitions → 测试 → 门禁与文档。

每个增量按仓库惯例两提交：代码 + 测试一提交，`docs(progress)` + 相关文档一提交。

## 7. 已知限制（写入 `docs/protocol-compatibility.md`）

- `CreateTopics` 是**目录注册**，不是存储分配；topic 与物理分区多对一。
- `CreatePartitions` 扩展的是 topic 视图，不增加物理分区。
- `DeleteTopics` 不删物理数据（共享 WAL，物理删除只能按物理分区安全边界）。
- `DeleteGroups` 追加 tombstone 而不回收位移日志空间（与 K-06 的只追加限制同源）。
- 组状态只有 `Empty`/`Stable`，无再平衡中间态。
- 无事务/多副本相关 admin（InitProducerID 已有，事务回 48）。
