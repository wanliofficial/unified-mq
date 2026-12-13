# K-15 增量 Fetch 会话设计（`docs/design/k15-kafka-fetch-session.md`）

状态：2026-12-13 起草并落地。对应 [`docs/kafka-remediation-plan.md`](../kafka-remediation-plan.md) 的 **K-15**（批次 D），依据 `kafka_design.md` §4.6 与 KIP-227（Incremental FetchRequests）。改动集中在 `apps/broker_proto_kafka/src/kafka_conn.erl`（Fetch 应答路径）与 `apps/broker_proto_kafka/test/kafka_conn_SUITE.erl`。无协议版本变更、无存储改动。

## 1. 背景与要解决的问题

原适配器对每个 Fetch 请求都返回请求里列出的全部记录，从不协商 Fetch 会话。真实客户端（Java `kafka-clients` ≥ 2.0、部分 Go 客户端）会默认开启增量 Fetch：首请求用 `session_epoch = 0`、`session_id = 0` 建立会话，之后只发**增量**——变更的分区放 `topics`、移除的放 `forgotten`，未列出的分区沿用会话里记住的 offset 与 `max_bytes`。服务端每轮应答整个会话的全量分区集合，客户端据 `session_id`/`session_epoch` 对账。

不实现会话时，客户端首请求之后仍发全量请求（能用，但每轮都重复列出所有分区、且服务端无法利用会话内稳定 offset 做任何增量处理），并且客户端日志里会有 `Session 0 is invalid` 之类的告警噪声；更重要的是，增量会话是 Fetch v7 起的既定协议行为，v11（本项目只宣告到 11）客户端会期望它。

## 2. 语义契约（KIP-227 的子集实现）

### 2.1 每个连接最多一个会话

Kafka 的 Fetch 会话是**连接级**属性：`#st` 里加 `fetch_session` 字段，`undefined` 表示无会话，否则是 `#{id, epoch, partitions}`，其中 `partitions` 是 `{Topic, Partition} => {FetchOffset, MaxBytes}` 的 map，即客户端最近一次请求对该会话各分区表达的意图。

### 2.2 epoch 规则

`resolve_fetch_session/2` 按请求头里的 `session_epoch` 分派：

| `session_epoch` | `session_id` | 行为 |
| --- | --- | --- |
| `-1`（FINAL） | 任意 | 会话less 应答（`session_id = 0`），用请求自带的分区列表；若该 id 是本连接的活动会话则丢弃它（显式关闭） |
| `0`（INITIAL） | `0` | 建会话：请求列出的分区成为会话内容，生成非零 `session_id`，epoch 记为 0 |
| `0`（INITIAL） | 非零 | 协议错误，回 `INVALID_FETCH_SESSION_EPOCH (71)`，不建会话 |
| 正数 | 本连接活动 id，且恰为上次 epoch + 1 | 增量：`topics` 覆盖/新增分区、`forgotten` 移除分区，应答全量会话分区 |
| 正数 | 本连接活动 id，但 epoch 跳号 | `INVALID_FETCH_SESSION_EPOCH (71)`，会话保留不动 |
| 正数 | 未知/他连接 id | `FETCH_SESSION_ID_NOT_FOUND (70)` |

### 2.3 会话错误应答的形态

`session_error/2` 返回 `#{session_id => 请求的 id, error => Code, topics => []}`——顶层 error 非 0 时 `continue_fetch/5` 直接回一个**空 topics、无分区数据**的应答并立刻返回，不 park、不等待。客户端看到顶层错误后会放弃会话、退回全量请求重连，这正是 Kafka 的复位流程。

### 2.4 分区上限与降级

会话容量是**每连接的内存边界**，不是正确性边界。超过 `max_fetch_session_partitions`（应用 env，默认 10000）时：

- 建会话阶段超限：**不建**，按会话less 应答（`session_id = 0`），客户端后续照常发全量请求；
- 增量阶段超限：**丢弃**当前会话，同样会话less 应答。

两种情况都永远不会应答一个"错的分区集合"——客户端要么拿到完整会话、要么明确知道没有会话，二者都是合法应答。

## 3. 与 K-07 延迟 Fetch（parked fetch）的交互

parked fetch 复用的是**已解析、已 resolve 会话**的 `plan`（`#{req, resolution}`），不是原始请求体。因此唤醒（`wake_fetch/1`）直接 `continue_fetch/5` 重放计划，**不会**重放会话增量——否则 epoch 会被重复消费、下一次请求必然 71。`park_fetch/5` 存的是计划，`pending_fetch.body` 字段已移除。

## 4. 代码路径

- **`kafka_conn.erl`**：
  - `-record(st` 新增 `fetch_session`；宏 `FETCH_INITIAL_EPOCH (0)`、`FETCH_FINAL_EPOCH (-1)`、`FETCH_SESSION_ID_NOT_FOUND (70)`、`INVALID_FETCH_SESSION_EPOCH (71)`、`DEFAULT_MAX_FETCH_SESSION_PARTITIONS (10000)`。
  - `handle_fetch/3,4` 改为「解析一次 + resolve 会话 + `continue_fetch/5`」，parked 唤醒不再回到 `handle_fetch`。
  - `parse_fetch/1` 读出四个会话字段（v7 起就有，v11 恒在），包成 `Req` map 供后续复用。
  - `resolve_fetch_session/2`、`new_fetch_session/2`、`incremental_fetch_session/5`、`session_error/2`、`fetch_session_limit/0`、`new_fetch_session_id/0`、`normalize_topics/1`、`topics_to_map/1`、`map_to_topics/1`。
  - `continue_fetch/5` 按会话解析结果决定应答的分区集合（增量时为整个会话），parked 路径不变。
  - `send_fetch_response/5` 统一写 `session_id` 字段。
- **`kafka_conn_SUITE.erl`**：`fetch_session_incremental_delta_round_trip`（增删改 + 无增量）、`fetch_session_errors_and_sessionless_fallback`（70 / 71 / -1 / 建会话）、`fetch_session_partition_cap_falls_back_to_sessionless`（上限降级）；辅助 `fetch_session/5`、`fetch_session_body/4`、`encode_fetch_topic/1`、`encode_forgotten_topic/1`、`partitions_by_id/1`、`parse_fetch_full/1`。

## 5. 验证

- 新增 3 例 CT：增量往返（含删分区后仅剩一个、无 delta 时全量应答）、70/71 与会话less 降级、分区上限降级。回滚 `kafka_conn.erl` 到 HEAD 时三者全红（`?assertNotEqual(0, ...)` 不成立）。
- sarama 兼容性套件（`test/conformance/kafka/external/kafka_sarama_conformance_SUITE`，13 例）全绿：Go 客户端默认不发会话增量（epoch 0 / id 0），K-15 保持会话less 行为不变。
- 官方 `kafka-clients` 3.7.1 Java 兼容性套件（`test/protocol-compatibility/kafka/kafka_compat.py --all`，12 例）全绿：Java 客户端走 Fetch v11 增量会话（epoch 0 → id，随后 1、2…），本实现全程正确应答。
- 全量 `rebar3 ct`：**2978 passed / 0 failed**（含此前偶发的 Go 双成员用例本轮亦过）；`dialyzer` 仅剩既有 `pulsar_conn.erl:255`；`xref` 仅剩既有 webrtc/ws 未用导出；`rebar3 as prod release` 组装成功（既有 pulsar 缺调用告警不变）。
