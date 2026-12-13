# UnifiedMQ todo —— 剩余功能缺口清单

> 生成：2026-11-24　|　**最近同步：2026-12-11**（代码同步核对见文末「2026-12-08 七更新」至「2026-12-10 十七更新」）　|　状态口径：`[ ]` 未开始　`[~]` 进行中　`[x]` 已完成
> 依据：`docs/compatibility/unifiedmq-mqtt-family-gap.md`、`docs/mqtt-feature-comparison.md`、`docs/roadmap.md`、`docs/security.md`、`progress.md`、各阶段 `docs/superpowers/specs/`
> 前提：**S0–S13 阶段已全部收口**（`docs/roadmap.md` §14/§15、`progress.md`）。S13 十个行业遥测前端（SL651-2014 / HJ 212-2017 / DL/T 376.1 / DL/T 645-2007 / JT/T 808 / JT/T 1078 / JT/T 809 / JT/T 905 / GB/T 32960 / 主动安全附件）全部交付，共 **39 个应用**（`ls apps | wc -l`）。本文件只列阶段之外的剩余项，不重复已交付的阶段能力。
> **Kafka 适配器专项整改清单见 [`docs/kafka-remediation-plan.md`](kafka-remediation-plan.md)**（2026-12-11，依据三份 Kafka 文档整理，含 P0/P1/P2 与验收门禁）。
> 测试数字一律以当次 `rebar3 ct` 为准；最近可查记录为 **2980 passed / 0 skipped / 1 failed（2026-12-13，Kafka 适配器批次 D〔K-17 协调器分片：单进程 `kafka_group` 拆成门面 + N 个 `kafka_group_shard` 分片，按组路由、parked join park 在分片上不阻塞其它组、位移日志门面独占回放与切片〕合入后全量实跑；唯一失败是既有的分布式时序 flake `broker_cluster_conn_fsm_takeover_dist_SUITE:live_connection_zero_reconnect_on_owner_crash`，与本改无关；新增 3 例 = `kafka_group_SUITE` 24→27，另 `kafka_conn_SUITE` 89 例中 7 例改为经新增 `shard_groups/2` 读分片状态，见 `progress.md` 条 #35）**，此前为 **2978 passed / 0 skipped（2026-12-13，Kafka 适配器批次 D〔K-15 增量 Fetch 会话：每连接一会话 + epoch 协商 + `FETCH_SESSION_ID_NOT_FOUND(70)`/`INVALID_FETCH_SESSION_EPOCH(71)` 复位 + 上限降级；应答始终全量会话分区，parked fetch 复用已 resolve 的 plan、不重放增量〕合入后全量实跑；新增 3 例 = `kafka_conn_SUITE` 86→89，此前偶发的 Go `kafka_sarama_conformance_SUITE:consumer_group_two_members` 本轮亦过；sarama 13 例 + 官方 `kafka-clients` 3.7.1 全套 12 例在增量会话下重跑全绿，见 `progress.md` 条 #34）**，此前为 **2974 passed / 1 failed / 0 skipped（2026-12-13，Kafka 适配器批次 D〔K-14 消费 lag：`kafka_group:lag/3` 明细 + `kafka_consumer_lag_max` 标量 gauge；ISR/under-replicated 因单副本不适用〕合入后全量实跑；唯一失败是既有时序型 Go conformance `kafka_sarama_conformance_SUITE:consumer_group_two_members`，单跑通过、与本改无关；新增 3 例 = `kafka_conn_SUITE` 84→86 + `broker_metrics_SUITE` +1，见 `progress.md` 条 #33）**，此前为 **2972 passed / 0 skipped（2026-12-13，Kafka 适配器批次 D〔K-13 `isolation.level` / `read_committed`：Fetch 按级别填 LSO/aborted——read_uncommitted=-1+null、read_committed=HW+空 aborted 列表；无事务故两级别数据一致〕合入后全量实跑，0 failed；新增 2 例 = `kafka_conn_SUITE` 82→84，见 `progress.md` 条 #32）**，此前为 **2970 passed / 0 skipped（2026-12-13，Kafka 适配器批次 D〔K-12 静态成员 / KIP-394：`group_instance_id` 作稳定身份，短暂断开/重启不触发再平衡、同实例换 member.id 就地接管分配与 leader、实例冲突 fencing 回 `FENCED_INSTANCE_ID(73)`、静态成员豁免 session 超时扫、连接关闭不删静态成员、显式 LeaveGroup 仍删〕合入后全量实跑，0 failed；新增 8 例 = `kafka_group_SUITE` +6、`kafka_conn_SUITE` +2，见 `progress.md` 条 #31）**，此前为 **2962 passed / 0 skipped（2026-12-13，Kafka 适配器批次 C〔K-11 Admin API 增量 2：写类 `CreateTopics`/`DeleteTopics`/`CreatePartitions`/`DeleteGroups`/`AlterConfigs` + `kafka_topics` 注册表 + 每 topic 保留覆盖〕合入后全量实跑，0 failed；新增 19 例 = `kafka_conn_SUITE` 70→80 +10、`kafka_topics_SUITE` 新增 8、`kafka_retention_SUITE` +1，见 `progress.md` 条 #30）**，此前为 **2943 passed / 0 skipped（2026-12-13，Kafka 适配器批次 C〔K-11 Admin API 增量 1：只读 `ListGroups`/`DescribeGroups`/`DescribeConfigs`〕合入后全量实跑，0 failed；新增 5 例 = `kafka_conn_SUITE` 65→70，见 `progress.md` 条 #29）**，此前为 **2938 passed / 0 skipped（2026-12-13，Kafka 适配器批次 C〔K-10 日志保留删除，增量 4〕合入后全量实跑，0 failed；新增 3 例 = `kafka_conn_SUITE` 62→65，即 DeleteRecords 推进起点、钳制与单调、ApiVersions 广告 21，见 `progress.md` 条 #28）**，此前为 **2935 passed / 1 skipped（2026-12-12，Kafka 适配器批次 C〔K-10 日志保留删除，增量 1–3〕合入后全量实跑，0 failed；新增用例 12 例 = `kafka_retention_SUITE` 4 + `kafka_topic_index_SUITE` 4 + `broker_queue_SUITE` 2 + `broker_subscription_SUITE` 1 + `wal_gc_SUITE` 1，本环境 `coap_observe_dist_SUITE` 1 例跳过，故 passed 相对上一读数 2924 净 +11，见 `progress.md` 条 #27）**，此前为 **2924 passed（2026-12-12，Kafka 适配器批次 C〔K-08 逻辑 offset 索引〕合入后全量实跑，0 failed；相对上一读数 2915 +9 = `kafka_topic_index_SUITE` 新增 8 例 + `kafka_conn_SUITE` 新增 1 例，见 `progress.md` 条 #26）**，再此前为 **2915 passed（2026-12-11，Kafka 适配器批次 B〔K-06 消费位移持久化〕合入后全量实跑，0 failed / 0 skipped；相对上一读数 2914 +1，见 `progress.md` 条 #25）**，此前为 **2914 passed（2026-12-11，Kafka 批次 B〔K-07 Fetch 长轮询〕合入后实跑，+3，见 `progress.md` 条 #24）**，再此前为 **2911 passed（2026-12-11，Kafka 批次 B〔K-05 幂等去重〕合入后实跑，+3，见 `progress.md` 条 #23）**，再此前为 **2908 passed（2026-12-11，Kafka 适配器批次 A〔K-01/K-02/K-03/K-04/K-09〕合入后全量实跑，0 failed；相对上一读数 2898 +10，见 `progress.md` 条 #22）**，此前为 **2898 passed（2026-12-10，缺口 #5〔审计写失败保持链连续〕合入后实跑，+1）**，再此前为 **2881 passed（2026-12-09，缺口 #1〔OIDC/JWKS〕、#6〔吊销存量会话驱逐扩至非 MQTT〕、#3〔OTLP/HTTP 推送导出〕三次收口实跑；三次运行均因离线 Paho 外部套件 13 例被 skip，累计用例 2796 + 58 + 24 + 16 = 2894 对应 passed = 2881、skip = 13，读数不按用例数线性和，见 `progress.md` 测试基线行与条 #11–#13）**，此前为 **2796/2796 全绿（2026-12-08，190 个 `*_SUITE`，0 failed / 0 skipped；Pulsar SEEK 握手改造合入后实跑，相对上一读数新增 3 例 = `pulsar_conn_SUITE` +2 与外部 `pulsar_go_conformance_SUITE` +1）**，再此前为 2793/2793（190 套件，Kafka 外部 `IBM/sarama` 套件 12 例）、2777/2777（189 套件，Pulsar 外部 Go 套件 11 例）、2765/2765（188 套件，AMQP 外部 Java 套件 10 例）、2755/2755（187 套件）、2742/2742、2738/2738（186 套件）、2734/2734、2599/2599（12-06）、1945/1945（11-25）。

---

## P0 文档一致性（零代码风险，先做）—— ✅ 已完成 2026-11-24

这一组的共同特征：**实现已经完成或语义已经定死，但文档仍在说"没做"**。它们会让后续排期把已完成的工作重新立项，必须先清掉。

> **2026-11-24 全部执行完毕**，改动落在 `README.md`、`progress.md`、`docs/roadmap.md`、`docs/security.md`、`docs/compatibility/unifiedmq-mqtt-family-gap.md`、`docs/mqtt-feature-comparison.md` 共 6 个文件。原则：**历史结论不改写，用带日期的批注标注其已过期**；只对当前生效的结论直接改正文。

- [x] **1. MQ-09 发布侧重试：三处描述过时**
  - 现状：`unifiedmq-mqtt-family-gap.md:60` 与 `:166`、`mqtt-feature-comparison.md:164` 均写「不挂重传定时器 / 重发只在重连」。
  - 事实：连接内 ack 超时重试**已完整实现且默认启用**（`ack_timeout_ms` 默认 30000ms、`pull_round` 每 1000ms 扫描 `sent_at`、cursor `retries` 指数退避、同 packet id + DUP=1、`max_attempts`=10 后进 DLQ）；shared 成员超时走 release 回池重 claim。
  - 依据：`docs/superpowers/specs/2026-11-24-mq09-publish-retry-timer-reconcile-design.md:21-83`（逐环 file:line）与 §3「本稿要做的改动」。
  - 覆盖测试：`mqtt_conn_SUITE:a_timed_out_delivery_is_redelivered_with_dup_and_the_same_packet_id`、`an_unacked_message_is_resent_with_dup_and_the_same_packet_id`。
  - 注意：提交 `11346ac` 只新增了核实稿，**doc 改动本身尚未执行**。
  - **已完成**：代码侧参数已逐项复核（`ack_timeout_ms:41`、`pull_poll_interval_ms:31`、`retry_tick_ms:18`、`max_attempts:21`）；缺口表 MQ-09 行改为「已支持（2026-11-24 核实）」并补完整机制 + 两种重试形态；§8 结论段与 `mqtt-feature-comparison.md` §4.6 同步改写。

- [x] **2. 缺口表 §8 结论段把已交付项写成"还没做"**
  - `unifiedmq-mqtt-family-gap.md:175`：「明确列在范围外、还没做的：MQTT 3.1、SN 的 DTLS…」。
  - 事实：MQTT 3.1 已于 2026-11-22 交付（同表 MQ-16）；SN DTLS 已于 2026-11-17 落地（同文 SN-01）。
  - 处置：本句只保留真正未做的 `Forwarder Encapsulation`、QUIC 0-RTT/多流、WS `permessage-deflate`，另加一句交代两者移出的依据。
  - **已完成**：本句已收敛为三项，并追加 2026-11-24 更正批注说明两项移出的依据。

- [x] **3. `progress.md` 状态行落后于实际**
  - `progress.md:4` 仍为「2026-11-21，1579/1579、95 套件」；11-22 之后的会话复制 Plan 2/3、MQ-09/11/15 设计稿均未反映。
  - 处置：更新状态行（日期 + 套件数），并补一行「11-22~24 收口：会话复制边界债 #1–#5 全关闭」。
  - **已完成**：状态行更新为 2026-11-24，补测试基线说明（1705/1705 全绿 + 1729/1 failed 的 `error_in_suite` 构建缓存陷阱）与 `docs/todo.md` 指针。

- [x] **4. `security.md` 自相矛盾（Block2）**
  - `docs/security.md:371` 写「2026-11-20 已交付服务端 Block2」；`:372` 同章第 4 条仍写「**Block2 仍未实现**，这是真限制」。
  - 处置：`:372` 改为「Block2 已交付，仍不做跨块缓存/重传与 Observe 通知分块」。
  - **已完成**：原句加删除线 + 2026-11-24 更正批注，保留「仍不做」的两项边界。

- [x] **5. `roadmap.md` S2.5 段落的历史陈述易误读**
  - `docs/roadmap.md:195`：「topic alias / request-response / AUTH **仍未实现**（ADR-017 §17.1 冻结子集，S5 未纳入）」。
  - 事实：三项已分别由 MQ-04/MQ-06/MQ-05 于 2026-11-21 落地。
  - 处置：**不改写历史结论**，在句末追加带日期批注指向 MQ-04/05/06 的交付记录。
  - **已完成**：原文保留不动，追加 2026-11-24 批注 + 三份设计稿指针，并注明「MQTT 5 子集已无未交付项」。

- [x] **6. `mqtt-feature-comparison.md` §4 任务表与正文冲突**
  - `:105` 与 `:118` 仍是 2026-11-10 快照（「24 pending」「P0×5 P1×10 P2×9」），而 §4.6 已有 MQ-01~07、09~16 大量 `[x]`。
  - 处置：按 §4.1–§4.6 的勾选状态逐条重算，或明确标注「本表为 11-10 快照，状态以正文为准」。**不要臆造新数字**。
  - **已完成**：选择标注快照的路线（不重算数字，避免臆造）——状态块标题加「2026-11-10 快照」，追加醒目警告指向 §4.1–§4.6 与缺口表为唯一准绳，并点明 `#10` 已于 2026-11-22 结案。

- [x] **7. `README.md` 状态行停在 11-20**
  - `README.md:5` 最后一项进展是 ADR-035（跨节点 dist TLS）。11-21~24 的 MQTT 5 收尾、MQ-16、会话复制 Plan 1–3、吊销踢人均未进状态行。
  - **已完成**：追加 2026-11-21~24 段（MQTT 5 子集无未交付项、MQ-16、MQ-09 核实、会话复制边界债 #1–#5 全关闭、吊销踢人、1705/1705 基线）+ `docs/todo.md` 指针。

---

## P1 活跃功能缺口（已有设计稿，待 review → plan → 实现）

> **2026-11-25 状态：本节已全部收口**——MQ-11（`b95a32a`）、MQ-15（`53946f5`）已实现并合入；MQ-09 为纯文档项，其「两种重试形态」说明已随 P0-1 落笔。本节不再有 `[ ]`。

- [x] **MQ-11 per-subscriber 背压（慢消费者隔离）** ✅ 已实现并合入（2026-11-24，`b95a32a`）
  - 缺口定性：L1 mailbox 断连与 L2 per-conn in-flight 停投**均已存在且不是缺口**；真缺口只在 **L3 shared 窗口**——`shared_state_max=4096` 无 per-consumer 上限，一个慢消费者把 offset 钉在 `assigned` 即可拖停全组（`broker_subscription_worker.erl:552`、`:567`）。
  - 方案：fair-share 动态配额（固定小上限会浪费 97% 窗口，已被设计稿否决）+ retention 钉住可观测；skip 策略明确 out-of-scope。
  - 设计：`docs/superpowers/specs/2026-11-24-mq11-per-subscriber-backpressure-design.md`（§1.3 逐层定性、§2.2 配额算法）。
  - 下一步：review 定稿 → writing-plans → 实现 + `broker_subscription_SUITE` 新例（含「快消费者不被慢的拖住」正控与「无配额时全组 overflow」负控）。
  - **落地记录（2026-11-24）**：`broker_cursor:claim/7`（`PerConsumerMax`）+ `{ok, quota_hit, Row}` 区分「本消费者到配额」vs「组满 overflow」；worker 按 `shared_per_consumer_max>0` 固定上限、否则 `max(1, Limit div N)` 动态均分；`claim/5`、`claim/6` 等价保留。retention 观测：`wal_gc:lag_bytes/2` + `retention_lag/0`，`sweep/1` 写 `retention_lag_bytes` gauge。指标闭集：`shared_consumer_quota_hit`、`retention_lag_bytes`（ADR-016 禁高基数，per-consumer `shared_consumer_assigned` gauge 未做，见设计 §10）。测试 +9；全量 ct 1930/1930，dialyzer 0 warning。

- [x] **MQ-15 共享订阅集群再均衡** ✅ 已实现并合入（2026-11-25，`53946f5`）
  - 缺口定性（已闭合）：`cross_node_subscribe_ok/2` 曾显式拒绝跨节点 shared 组；根因是两节点独立 claim 会把同一 offset 派给两个消费者＝静默重复。消息体跨节点读取路径 S12-D 已存在，缺的只是**分配决策的跨节点串行化**。
  - 方案：分配决策进 ra 串行化 + 混合再均衡（懒式 + 阈值触发）。无 epoch 围栏（单调集合运算，§9 决策 1）；快照不压缩（§9 决策 2）；reclaim 复用 poll tick（§9 决策 3）；worker `handle_call({claim|ack|release,...})` flag 双路径（§9 决策 4）。
  - 设计：`docs/superpowers/specs/2026-11-24-mq15-shared-subscription-cluster-rebalance-design.md`；计划：`docs/superpowers/plans/2026-11-24-mq15-shared-subscription-cluster-rebalance.md`（7 task）。
  - **落地记录（2026-11-25）**：
    - **ra 元数据组**：新增 `shared_assignments` + `shared_consumers` 两表与 7 命令（`shared_claim/7`、`shared_ack/4`、`shared_release/3`、`shared_release_node/1`、`shared_reclaim/5`、`shared_join/3`、`shared_leave/2`），分配互斥由单线程 apply 保证；`snapshot_installed/5` 恢复两表；apply 返回干净 `{ok, Offsets}`（不回传内部表）。
    - **worker 双路径**：`broker_subscription:cluster_shared_rebalance` 默认 `false`＝零回归；开时 claim/ack/release 经 ra 并把 committed row 从 cache mirror 回灌本地 `?CURSORS`。cross_node 放宽：flag 关保持原跨 owner 拒绝；开时放行（ra 串行保证不重复），但 ra 元数据组未运行则拒绝（`shared_rebalance_unavailable`）。
    - **崩溃回池（§4.1(c)）**：`shared_release_node(Node)` 原子回池崩溃节点上全部 shared consumer 的 offset（跨所有 sub/partition）并清其 consumer 条目；`broker_cluster_nodedown:on_nodedown/1` 在分区迁移后追加该调用（仅 flag 开），复用既有去抖；`broker_cluster_nodedown_mon` 在 session_replication 或 cluster_shared_rebalance 任一开时即监视成员。
    - **阈值再均衡（§4.1(b)）**：worker claim 得 `quota_hit` 后 `maybe_rebalance` 读镜像算每 consumer in-flight，当 `max-min > shared_rebalance_hysteresis` 且过 `shared_rebalance_cooldown_ms` 时经 `shared_reclaim` 把过载者超出均值的 offset 改派给最空闲者，inc `shared_reclaim`。复用 poll tick，无新进程。
    - **指标闭集（ADR-016）**：新增 `shared_reclaim`、`shared_rebalance_no_quorum`。
    - **测试**：`broker_cluster_meta_SUITE` +1（`shared_release_node` 跨两组释放 + survivor 保留 + consumer 表清理）；`broker_subscription_shared_dist_SUITE` 新建 3 例（跨节点并发 claim 不重复、崩溃 offset 回池可回收、阈值 reclaim 改派单 offset）；worker_SUITE +3（flag off 拒绝 / on 放宽 / non-shared 恒 ok）；broker_cluster_SUITE +2（经真实 ra claim/ack/release + consumers 表）；metrics_SUITE 同步。**全量 `rebar3 ct` 1945/1945、0 failed / 0 skipped，dialyzer 0 warning，xref 仅既有 unused-export。**
  - 范围限制（与 ADR-034 S12-D 一致）：shared 组跨节点仅交付分配串行化与不重复投递；owner 读热点、shared 的 exactly-once 不追求、默认关闭。

- [x] **MQ-09 语义已闭环后的产品化取舍（非代码）** ✅ 已随 P0-1 一并落笔（2026-11-24）
  - 实现已完整（见 P0-1），剩下的是与 fss/robustmq 对读时说明「exclusive/failover 原地 resend vs shared 重 claim」两种重试形态的差异。属文档，工作量极小，与 P0-1 合并执行即可。
  - **已完成**：`docs/compatibility/unifiedmq-mqtt-family-gap.md:60`（MQ-09 行改为「已支持（2026-11-24 核实）」+ 完整链路与测试指针）、`:166`（重试路径逐环描述），`docs/mqtt-feature-comparison.md:166`（§4.6 改写为「连接内 ack 超时重试已实现且默认启用」，并显式写出**两种重试形态**：exclusive/failover 单读者原地 `resend`；shared 超时 `release` 回池由任意成员**重新 claim**，新 packet id、DUP=0 —— 这正是与 fss/robustmq 对读时需要的取舍说明）。核实稿：`docs/superpowers/specs/2026-11-24-mq09-publish-retry-timer-reconcile-design.md`（§3 第 3 条「可选」即本次落笔内容）。实现侧零改动。

---

## P2 产品化对标缺口（未立项，需产品决策）

来源 `docs/mqtt-feature-comparison.md` §4，任务编号 `#5`–`#28` 与 `#29`–`#43`。**这些不是协议缺陷，是对标生产级 broker 的差距**；是否立项取决于目标定位。

- [x] **P0 级（正确性/合规红线）**（组内 3 项已交付；OIDC/JWKS 已交付，详见「当前真缺口」#1）
  - [x] durable session 复制的 **SIGKILL / 网络分区故障注入证明** —— **✅ 已交付（2026-11-25）**：管线已有（Plan 1，默认关闭），缺「节点丢失后 durable 消息与订阅集合不丢」的 harness。新增 `broker_session_replica_SUITE` 两个硬杀用例——`subscription_set_survives_sigkill`（订阅集 + 游标在 owner 被 OS `kill -9` 后由副本恢复、游标不回退）、`inflight_blob_survives_sigkill`（QoS2 in-flight blob 硬杀后原样恢复、无重复行）；均「先轮询副本表证明复制到达、再硬杀」，并经源码级变异（复制改 no-op → 4 例超时变红）验证非退化。网络分区 / 失多数派 / 无双 owner 分裂脑由 `broker_cluster_dist_SUITE:online_join_is_rejected_without_a_majority` + `broker_rebalance_dist_SUITE`（`no_quorum`）+ 本套件 `stale_owner_fenced` 覆盖。**边界**：模块级会话平面身份证明（非 MQTT 线级零重连——后者由 `broker_cluster_conn_fsm_takeover_dist_SUITE` 覆盖）；真网络分区因 Erlang `global` 自愈无法稳定构造，未引入脆弱用例。
  - [x] **OIDC / JWKS 客户端认证（Broker 作为 JWT 依赖方）** —— **✅ 已交付（2026-12-09，ADR-049；设计见 `docs/superpowers/specs/2026-12-09-oidc-jwks-design.md`）**：在统一 token 入口 `broker_security:authenticate_conn({token, Token})` 增加 JWT 验证，**静态 token 优先**（既有部署逐字不变、零行为变化），静态未命中且形态成立才验签。验签为纯函数 `broker_security_jwt`（RFC 7515 A.2/A.3、RFC 8037 A.4 官方向量钉住），JWKS 拉取/缓存/轮换/单飞在 `broker_security_jwks`（一个 gen_server，`jwt.enabled=false` 时**不启动**、零网络）。严格算法 allowlist（`RS256`/`ES256`/`EdDSA`），忽略 `jku`/`jwk`/`x5u`/`x5c`，拒 `none`/`HS*`/`b64=false`/`crit` 非空；`iss`/`aud` 必填、`exp`/`nbf` 校验（默认 60 s skew）、`sub` 为 principal、**tenant 必须来自可配 claim**（缺失/空/非字符串拒，不回退 `default_tenant`）；JWKS 默认仅 `https`、`httpc` 拉取 + 缓存 + 未知 `kid` 按需刷新（最小间隔）+ 刷新失败 grace 后 fail closed；默认 `enabled=false`。**取代** ADR-026 §D7「不做 JWT 验签」**仅限** `{token,...}` 路径，A2A/MCP/ACP 的 HTTP 入站仍只收不透明 token。证据：`broker_security_jwt_SUITE` 39 + `broker_security_jwks_SUITE` 18 + `broker_security_identity_SUITE` 12 全绿，三处源码级变异验证非退化。**边界照实说**：JWKS 传输面是进程内 HTTP/1.1 stub（非真实 IdP 端到端）；只验签与声明、不做 `scope`→ACL、不做 introspection/客户端注册/托管 JWKS；非 OAuth AS、非官方互通性/合规证明。
  - [x] **防篡改安全事件审计（哈希链 + Ed25519 签名）** —— **✅ 已交付（2026-11-25，S13，`broker_audit`）**：`config-audit.log` 每行 SHA-256 **不与上一行链接**（改/删/重排一行无从发现），`broker_audit` 为安全事件补上哈希链 + 签名（`<data_dir>/audit.log`）。`hash = sha256(规范化(除 hash/sig 外所有字段))` 且含 `prev` → 改/删/重排/插入均可被 `verify` 定位到首个异常 `seq`；`sig = Ed25519(节点私钥, hash)`，无私钥者无法重算合法链。`emit/1` 旁路化：只写有界 ETS 环形缓冲（上限 10000），永不阻塞/永不失败，满则丢弃并计数，审计失败不影响启动与业务。首版 5 类事件（`auth.success`/`auth.failure`、`authz.deny` 只记 deny 不记 allow、`revoke.set`/`revoke.clear`、`admin.action`、`config.boot`）。密钥 32B Ed25519 seed 来自 `broker_audit.private_key`/`private_key_file`，未配置则 boot 生成临时密钥 + warning（不跨重启）。公钥经 `GET /api/v1/audit/pubkey` 暴露，`GET /api/v1/audit/verify` 完好 200/篡改 409，legacy 行计入 `legacy` 不判失败。证据：`broker_audit_SUITE` 11 例（链正确/改一字节/删行/重排/伪造内容/坏签名/legacy 容忍/缓冲满丢弃/emit 全函数含删表后/重启续链/admin 两路由），经源码级四向变异验证非退化。**边界照实说**：私钥托管/轮换/HSM（外部 KMS）仍未实现（`docs/security.md` §12.3、§11.2 末）。
- [~] **P1 级（生产可用性）**（组内 4 项已交付，剩余多存储后端 #2、Grafana dashboard #3〔OTel metrics 推送已于 2026-12-09 交付，仅剩 dashboard〕、官方 conformance 套件 #4、审计私钥托管 #5；详见「当前真缺口」#2–#5）
  - [x] deny-by-default ACL 的默认姿态与推荐配置 —— **✅ 已交付（2026-11-25）**：`broker_security.acl` 新增显式 `deny` 姿态（fail-closed，无 allow 规则时**具名主体与匿名主体一律拒绝**），这是 deny-by-default 对未认证报文的唯一收口开关。`allow`（默认）与规则列表**保持零回归**：未认证报文（无主体，如明文 CoAP）不进入 ACL、默认放行（ADR-031 设计，`coap_dtls_SUITE:plain_udp_unaffected` 钉住）。证据：`broker_security_acl_SUITE` 由 10 例扩到 14 例（`deny_posture_refuses_named_principal_without_a_rule`、`deny_posture_refuses_anonymous_without_a_rule`、`deny_posture_is_explicitly_not_the_permissive_default`、`rule_list_selectively_allows_named_and_denies_unmatched`），经源码级双向变异验证非退化（`acl_decision` 的 `deny` 子句退回 `allow` → 具名拒绝例红；`authorize_principal(undefined,...)` 的 `deny` 分支退回 `allow` → 两匿名拒绝例红）。
  - [x] 客户端 listener 的 TLS 1.3 / mTLS **端到端证据** —— **✅ 已交付（2026-11-25）**：`mqtt_tls_SUITE` 从只跑 `verify_none` 扩到 7 例，新增三条真握手证据——`negotiates_tls1_3_by_default`（客户端 pin `['tlsv1.3']` 握手成功 + `ssl:connection_information/2` 读回 `{protocol,'tlsv1.3'}` 钉死，再跑 CONNACK 证明 1.3 信道承载 MQTT）、`mtls_with_client_cert_completes_the_handshake`（服务端 `verify_peer`+`cacertfile`+`fail_if_no_peer_cert`，客户端出示 CA 链下合法证书握手+CONNACK）、`mtls_rejects_client_without_cert`（同 posture 下无证书客户端无法承载 MQTT：TLS1.2 连接即 `{error,alert}`、TLS1.3 连接报 ok 后被服务端 fatal `certificate_required` 告警拆链，二者皆非 CONNACK 即非绕过）。经**源码级变异**验证非退化：默认 `versions` 砍到 1.2-only → `negotiates_tls1_3` 红；`listener_opts` 强制 `verify_none` → 两 mTLS 例红；`listener_opts` 丢弃 `cacertfile` → 带证书例红。边界：本专项针对**客户端 listener（TCP/TLS）**；**distribution 的 mTLS 已由 ADR-035 交付**，QUIC 强制 TLS1.3（S8-D）、CoAP 仅 DTLS-PSK 无证书（S11-C）各自独立，不混。
  - 多模式存储后端（RocksDB / File / S3 冷分层）：现仅内存 + WAL。
  - ~~Prometheus / Grafana / OTel 导出：`broker_metrics` 有指标，无导出层。~~ **Prometheus 导出已交付（2026-11-24 核实）**：`GET /metrics` 返回 `200 text/plain; version=0.0.4`（`broker_admin_http.erl:68-69` 路由、`:305-325` 渲染，测试 `broker_admin_SUITE:metrics_endpoint_lists_the_closed_key_set`）。**OTel 导出已交付（2026-12-09，ADR-050）**：`broker_metrics_otlp` 提供可选 OTLP/HTTP 推送（默认关闭，JSON 编码、无第三方依赖，`broker_metrics_otlp_SUITE` 16 例）。**仅剩** Grafana dashboard 未做。
  - [x] 畸形包三类断言（静默关闭/拒绝/接受，借鉴 fss `wire.rs`）—— **✅ MQTT 已交付（2026-11-25）**：既有单元/活连接覆盖（`mqtt_conn_SUITE:1844` 非法 filter 断连无 SUBACK、`:1956` reserved QoS 位断连、`:2344` 超限 PUBLISH 断连；`mqtt_frame_SUITE:427` 截断包永不 OK、`:447` 固定头 flag 拒绝）之上，新增 `test/conformance/mqtt/wire/mqtt_wire_conformance_SUITE.erl` 表驱动「三类逐条对账」独立套件（7 行，注入活连接），源码级三向变异验证非退化。其余五协议（NATS/AMQP/Kafka/Pulsar/MQTT-SN）已各自自带 live 畸形包类别断言，无同类缺口。
  - 外部 conformance 接入（L3）：**MQTT、AMQP、Pulsar 与 Kafka 已落地（2026-12-08）**——`test/conformance/mqtt/external/` 用公开 `paho-mqtt` 客户端库驱动真实 listener 跑 13 个契约 case（连接 3.1.1/5.0、QoS0/1/2、retain、持久会话追赶、通配、Will、64 KiB、v5 UserProperty、`$share`）；`test/conformance/amqp/external/` 用 RabbitMQ 官方 Java 客户端 5.38.0 驱动真实 AMQP listener 跑 10 个契约 case（连接/多通道、direct/fanout/topic、queue 生命周期与 404、ack 不重投、`nack(requeue)` 重投、publisher confirm、错误凭据 403、basic properties 全字段）；`test/conformance/pulsar/external/` 用 Apache 官方 `pulsar-client-go` v0.17.0 驱动真实 Pulsar listener 跑 12 个契约 case（produce/consume、properties、key、10 条 batch、单条批封装解包、顺序、ack 不重投、重投计数、双订阅、producer name、seek 回放、压缩被拒）；`test/conformance/kafka/external/` 用 Go `IBM/sarama` v1.50.3 驱动真实 Kafka listener 跑 13 个契约 case（metadata/分区、produce-consume、key、headers、连续 offset、tail 消费、单成员组、提交恢复、两成员各拿一分区、LeaveGroup 后重分配、SASL/PLAIN、gzip 接受/snappy 被拒、幂等生产者无重复〔2026-12-11 新增〕）。四者都随 `rebar3 ct` 自动发现，工具链或离线模块缓存缺失时 `{skip,_}`。**均不是**官方互操作套件（Paho 的 `paho.mqtt.testing` 离线不可达；AMQP/Pulsar 无官方服务端套件），**不替代**仓内 `wire/`、`amqp_conn_SUITE`、`pulsar_conn_SUITE` 与 L2 证据。**仍待做**：官方 Paho 互操作脚本（需网络）、Kafka `kafkatest`（§3 的 P0）——AMQP 客户端交叉（§5）已由 Go + 官方 Java 双客户端收口，Pulsar（§6）已由 Java + Go 双客户端收口。**另记 Kafka 版本协商实测边界**：`segmentio/kafka-go v0.4.45` 固定按 Metadata v6 / Produce v7 / Fetch v10 / FindCoordinator v0–1 协商，而本适配器只实现 v8/v8/v11/v2，且 `ApiVersions` 广告的 min=0（不真实区间）使客户端直接选中它不支持的版本，连接被 `{unsupported_api,10}` 关闭；该客户端因此不可用，未通过「多版本协议支持」强行适配。
- [~] **P2 级（增强）**（吊销准入点已交付，其余 6 项均为产品定位决策；详见「当前真缺口」#8）
  - 规则引擎（filter / reshape / re-route + sinks）、Web 管理控制台、SBOM/SLSA/VEX 可复现构建、K8s operator/Helm、FIPS 变体、Edge-to-cloud 离线缓冲。
- [x] **P0 吊销实时驱逐活动会话** —— 2026-11-22 已完成（`broker_revocation` + admin `/api/v1/revoke`）。**范围**：驱逐只作用在 MQTT 连接路径。**2026-11-26 扩展：吊销在连接准入点强制生效，覆盖全部协议**——`broker_security:authenticate_conn/1`（NATS/AMQP/Kafka/WS/Pulsar/WebRTC 六个协议共用的认证入口）在凭据匹配后查 `broker_revocation:revoked/1`，吊销中返回与错误密码**同一个** `bad_username_or_password`（不向客户端泄露吊销态），审计记为 `auth.failure` + `reason=revoked`；`turn_auth:authorize/2`（TURN）在派生键后、授权前同样拒绝（403）。证据：`broker_security_identity_SUITE:a_revoked_principal_is_refused_with_the_same_error` + `turn_auth_SUITE:a_revoked_principal_is_a_403`，经源码级双向变异验证非退化（去掉两处吊销检查 → 对应例红）。**2026-12-09 扩展：存量会话驱逐覆盖非 MQTT 协议**——`broker_revocation` 的驱逐消息改为协议中立的 `broker_revocation_evict`；NATS/AMQP/Kafka/Pulsar/WS/WebRTC 六个 `authenticate_conn/1` 协议在认证成功后 `register_session/2`、退出时 `unregister_session/2`，收到该消息后按自身正常关连接语义断开（NATS `-ERR`、AMQP `connection.close` 403、WS close 1000、WebRTC 信令 1001、Kafka/Pulsar 直接 `stop`，ranch 关 socket），登记后立即复查 `revoked/1` 闭合竞态。证据：各协议 SUITE 的 `a_revoked_principal_live_*_session_is_evicted` + WS/NATS/AMQP/Pulsar 匿名负对照 + `broker_revocation_SUITE:evict_dispatches_to_registered_sessions`，WS 注册点变异验证非退化。**剩余边界**：MQTT-SN 的 principal 来自 DTLS 握手而非 `authenticate_conn/1`，其活动会话不进驱逐索引（准入仍由 `turn_auth` 拒绝）；A2A/MCP 为无状态请求/响应，无长期会话。状态节点本地、粒度仅 principal。

---

## P3 明确不做（ADR/设计已冻结，不得转成排期）

盘点时容易误判为缺口，实际是显式边界：

- **CloudEvents 官方 Binding 逐字实现** —— S7 裁定**不立项**（MQTT 5 要求去前缀、Kafka 用 `ce_`、NATS 需 percent-encoding、WS 需子协议、AMQP 仅 1.0、Pulsar 无规范），见 `docs/roadmap.md:351-353`。
- **CoAP** —— ~~证书/mTLS~~（**2026-12-01 S11-D 已交付**：`coaps` 复用 `broker_security_tls` 证书、证书 subject CN → `users` 表、`verify`/`fail_if_no_peer_cert` 沿用）、~~OSCORE（下一个独立 spec）~~（**2026-12-02 S11-E 已交付**：RFC 8613 端到端保护，`oscore => disabled|optional|required`，与 DTLS 正交可叠加，证据见 `docs/protocol-compatibility.md` §4.24.11、`docs/security.md` §12.6.1）；**仍不做**：**OSCORE + Observe / Block-wise 叠加**（`required` 部署无通知能力、大于单数据报的表示无法分块读取——这是 S11-E 留下的新显式非目标，不是遗留缺口）、group OSCORE、附录 B.1.2 Echo、OSCORE over TCP、AES-CCM 以外的 COSE 算法、over TCP/WebSocket、~~Observe 跨节点与崩溃恢复~~（**2026-12-02 S11-F 已交付**：durable 观察注册表 + 节点本地 store〔Phase 1 单节点崩溃/重启恢复〕+ ra 复制 + 本地镜像〔Phase 2 跨节点故障转移〕，双栈持久键；诚实合约 at-most-once〔`pending` 不持久〕、principal 键关系不自动重 attach、明文端点键跨节点稳定依赖源保持+重钉 LB——决策见 [ADR-038](adr/038-coap-observe-recovery.md)，证据见 `docs/protocol-compatibility.md` §4.24.12、`docs/security.md` §12.6.2）、Observe 通知分块（服务端 Block2 响应已于 11-20 交付）。
- **WebRTC / ICE** —— 媒体面、TURN over TCP/TLS/DTLS/5349、ICE-lite、Trickle、多人房间、速率限制闸门（`docs/security.md` §12.2/§12.3）。
- **A2A / MCP / ACP** —— 18 条（SSE pending-bytes 闸门、ACP v2、JWT/JWKS/KMS 等，`docs/security.md` §12.1）。
- **传输层** —— MQTT-SN Forwarder Encapsulation / 串口桥；QUIC 0-RTT / 多流 / 连接迁移；WS `permessage-deflate`。
- **S12-D 跨节点投递** —— owner 读热点、默认关闭、不追求 exactly-once。~~shared 组跨节点不交付~~ **（2026-11-25 批注：shared 组跨节点分配串行化已由 MQ-15 交付（`53946f5`），flag `cluster_shared_rebalance` 默认仍关；上列其余边界不变。）**
- **行业遥测十个前端（S13）** —— **串口 / RTU 全部排除**（只做非串口 TCP）；**JT/T 1078 只收流落地**（不转码、不重封装 FLV/HLS/PS、不做 RTP/RTSP/WS 分发、不解析媒体负载语义，控制信令 `0x9101` 归 JT/T 808）；**JT/T 808 不做平台应答**（`0x8001`/`0x8100`/`0x9105` 等留给平台）与**主动安全业务**（区域/苏标/粤标报警判定、驾驶行为分析留在平台侧）；**DL/T 376.1 不做 AFN 业务与协议确认**；**DL/T 645 仅 TCP**、不做任何应答；十个前端均**无协议级认证**——终端标识（BCD 地址/MN/手机号/SIM）是标识不是秘密，`principal` 恒 `undefined`、ACL 无法约束匿名连接，`require_auth` 点名任一协议即该 app 拒绝启动，边界见 `docs/security.md` §12.8。**2026-12-07 追加的四族同样有明确边界**：JT/T 809 只收上行、不回任何字节（平台登录/应答等业务留给平台侧，2019 版靠配置 `version2019` 选择）、JT/T 905 只收上行、不回任何字节（平台应答/下发未做，仅 6 字节 BCD ISU）、GB/T 32960 只落明文（RSA/AES 加密体拒绝落地，数据单元业务明细不解析）、主动安全附件只收块、不重组文件（上传/查询应答未做，按 `offset` 拼接归消费侧）。以上均由 ADR-039~044 与 ADR-045~048 冻结，**不是半成品**。
- **MQTT 语义取舍项** —— MQ-08（QoS2 跨崩溃至少一次）、MQ-10（100ms 刷盘窗口）、MQ-12（超大出站丢弃）、MQ-13（Will 不落盘）、MQ-14（离线追赶无优先级）：已选语义 + 测试覆盖，**不是半成品**。

---

## P4 Gate 项（2026-11-25 已全部勾选）

- [x] **`docs/roadmap.md:537`（Gate S12 最后一项，已于 2026-11-25 勾选）**：有状态服务的
  状态持久化与崩溃恢复**绑定 ADR-007 三档的专项压测**已补齐。
  - 已具备：崩溃节点重入并追平 epoch 由 `broker_cluster_dist_SUITE:a_crashed_node_rejoins_and_catches_up` 证明。
  - 已具备（2026-11-24 核实）：三档**丢失边界**已实测并落盘——`docs/benchmarks/reliability/s2-b-osbuffer-loss.md` 逐档给出 `fsync` 前缀完整可读、`os_buffer` 尾部可丢且 `high` 回真实末尾、`replicated_commit` 分配 offset 前显式拒绝，含替身档与 dm-flakey 实机档。
  - **已补齐（2026-11-25）：三档容量专项 + 绑定 S12 有状态服务（ra 元数据层）**——`tools/bench/s12_adr007_capacity.erl`（真实 3 peer + 真实 ra + 真实 WAL）实测并落盘 `docs/benchmarks/reliability/s12-adr007-tier-capacity.md`：串行 ACK 延迟 L1≈0 < L2≈3 ms < L3≈7–8 ms；饱和吞吐天花板 ≈ 14.7k : 1.9k : 0.85k msg/s（L1:L2:L3）；ra 元数据层控制面 ~450 提交/s（单次 ~2 ms）；失多数派时 L3 逐条拒绝（ok=0/failed=2000）而 L1/L2 照常成功（各 ok=2000）——证明 ra 组的可用性只门控 `replicated_commit`。Gate S12 全部勾选项证据齐备。

---

## 当前真缺口（2026-12-08 同步后收敛）

> **P0（文档一致性）、P1（活跃功能缺口）、P4（Gate S12 压测）已全部完成，本节不再有排期项。** 以下为同步最新代码后仍成立的全部待办；除标注「纯证据」者外，均为**产品定位决策**，不是「忘了实现」。

| # | 缺口 | 级别 | 状态 / 边界 |
|---|---|---|---|
| 1 | ~~**OIDC / JWKS 客户端认证**~~ | P0 | **✅ 已交付（2026-12-09，ADR-049）**。Broker 作为 JWT 依赖方，在统一 token 入口 `authenticate_conn({token,...})` 增加 JWT 验证（静态 token 优先）；`broker_security_jwt`（纯函数，RFC 7515/8037 向量）+ `broker_security_jwks`（拉取/缓存/轮换/单飞，默认 `enabled=false` 不启动）；取代 ADR-026 §D7「不做 JWT 验签」仅限该路径，A2A/MCP/ACP HTTP 面不变。边界：JWKS 传输面为进程内 HTTP stub、只验签与声明、非官方互通性/合规证明（详见 P0 清单与 `docs/adr/049`） |
| 2 | **多模式存储后端**（RocksDB / File / S3 冷分层） | P1 | 真缺口。现仅内存 + WAL |
| 3 | ~~**OTel 导出**~~ / ~~**Grafana dashboard**~~ | P1 | **OTel 导出 ✅ 已交付（2026-12-09，ADR-050）**：`broker_metrics` 之上的可选 OTLP/HTTP **推送**（`broker_metrics_otlp`），补齐既有 `GET /metrics` 拉取；JSON 编码（OTP stdlib `json` + OTP `inets`/`ssl`，无第三方依赖），默认关闭；`broker_metrics_otlp_SUITE` 16 例。**Grafana dashboard ✅ 已交付（2026-12-10）**：`priv/grafana/unified-mq.json`（CycloneDX-free 的 Grafana JSON，18 个面板）+ `GET /api/v1/grafana-dashboard`（`broker_grafana` 原样下发文件）。可视化**全部 72 个**闭合指标（52 counter / 13 gauge / 7 histogram），按主题分组；`${datasource}` 模板变量便于移植。`broker_grafana_SUITE` 4 例为漂移守卫：断言每个 PromQL `expr` 只引用真实导出的指标，且**每个导出键至少被可视化一次**（加/改指标须同步 dashboard）。**边界照实**：只覆盖 broker **自有的 Prometheus 指标面**；不采集 OTP/VM 级指标、不做跨集群联邦、告警规则/Provisioning 未交付 |
| 4 | **官方 Paho 互操作脚本 + Kafka `kafkatest`** | P1 | 纯证据、受离线环境阻塞。MQTT（Paho 客户端库 13 例）、AMQP（RabbitMQ 官方 Java 客户端 10 例）、Pulsar（`pulsar-client-go` 12 例，含 seek 回放）、Kafka（`IBM/sarama` v1.50.3 13 例，2026-12-08 建、2026-12-11 加幂等生产者）外部 conformance 已落地；**官方 `paho.mqtt.testing` 仓库离线不可达**、`kafkatest` 未建。另记：`segmentio/kafka-go v0.4.45` 只按 Metadata v6 / Produce v7 / Fetch v10 / FindCoordinator v0–1 协商，本增量虽已让 `ApiVersions` 广告真实区间并支持 Metadata 7–8 / Produce 7–8 / LeaveGroup 2–3，但该客户端要的 Metadata v6 / Fetch v10 / FindCoordinator v0–1 仍未实现，故未以它做外部套件（未再实测）；Kafka 的第二个客户端家族改用 `IBM/sarama` |
| 5 | **审计私钥托管 / 轮换 / HSM（外部 KMS）** | P1 | **部分交付（2026-12-10）：默认密钥持久化 + 密钥轮换**——未配置私钥时首次 boot 生成 32B seed 并写入 `<data_dir>/audit.key`（`broker_audit.key_file`，权限 0600，重启复用同一把、链跨重启可验；写失败降级为临时密钥 + warning，不阻启动；`persist_key=false` 退回旧的每-boot-一把）；**密钥轮换**已交付（`POST /api/v1/audit/rotate`：新 seed 追加进键库末行、切换签名键，历史链在旧钥下仍可验；`verify` 对全部保留公钥尝试验签；on-disk 记录格式不变、一行仍单 `sig`；托管键库才可轮换，配置固定键/临时键返回 `{error,{not_rotatable,_}}`；`GET /api/v1/audit/pubkeys` 暴露全集）。证据：`broker_audit_SUITE` 13→16 例（新增 `rotation_keeps_old_entries_verifiable` / `rotation_is_refused_for_a_configured_key` / `rotation_is_refused_when_not_persisted`）。**仍属真缺口**：**HSM/外部 KMS** 托管（进程内键库 + 轮换不替代外部托管） |
| 6 | ~~**吊销对存量会话的驱逐覆盖非 MQTT 协议**~~ | P2 | **✅ 已交付（2026-12-09）**。`broker_revocation` 的驱逐消息改为协议中立的 `broker_revocation_evict`；NATS/AMQP/Kafka/Pulsar/WS/WebRTC 六个 `authenticate_conn/1` 协议在认证成功后 `register_session/2`、退出时 `unregister_session/2`，并在 `handle_info(broker_revocation_evict, …)` 按自身正常关连接语义断开（NATS `-ERR`、AMQP `connection.close` 403、WS close 1000、WebRTC 信令 1001、Kafka/Pulsar 直接 `stop`），登记后立即复查 `revoked/1` 闭合竞态。证据：各协议 SUITE 的 `a_revoked_principal_live_*_session_is_evicted`（+ WS/NATS/AMQP/Pulsar 匿名负对照）+ `broker_revocation_SUITE:evict_dispatches_to_registered_sessions`，源码级变异验证非退化。边界：MQTT-SN 的 principal 来自 DTLS 而非 `authenticate_conn/1`，活动会话不进驱逐索引（准入仍由 `turn_auth` 拒绝）；状态节点本地、粒度仅 principal |
| 7 | **S13 真正外部终端 / 平台 SDK 完整会话** | P2 | 纯证据。十族 codec 有第三方实现逐字节交叉核对，但 P6–P9 四族的 C# 库正是 codec 建模参考（强度低于独立实现）；尚无完整终端 SDK 会话证据 |
| 8 | **规则引擎 / Web 控制台 / SBOM·SLSA·VEX / K8s operator·Helm / FIPS / Edge-to-cloud** | P2 | **部分交付（2026-12-10）：SBOM（CycloneDX 1.5）**——`GET /api/v1/sbom`（`broker_sbom`，`broker_admin`）返回本节点**实际加载**的组件（`broker_*` 应用 + 现存的第三方运行时库 `ranch`/`ra`/`quicer` + OTP 运行时为单个 `framework` 组件），各自带真实 `vsn` 与 `pkg:generic` purl；`bom/1` 是纯函数、注入时间戳可逐字节复现。**边界照实**：只做**枚举**，**不**生成 hashes / 许可证 / 传递性 C·NIF 依赖（`.app` 无许可证元数据、逐 beam 哈希属构建步骤），SLSA provenance、VEX、K8s operator/Helm、FIPS、Edge-to-cloud 均未交付 |
| 9 | 负载下的既有 dist / 时序敏感用例抖动 | 观察 | **非产品缺陷**。`progress.md` #5/#6 记录：宿主 load 峰值 78（16 核）、`/home` 98% 时，4 例（`conn_fsm_takeover`、`session_bootstrap`、`coap observe_max_age`、`pulsar stale_seek`）出现间歇失败；隔离复跑全通过、`git stash` 归因实验排除增量引入，load 回落后全量一次全绿（2755/2755）。暂不立项，若 CI 常态复现再查 |
| 10 | ~~SEEK 后原地重投与 `pulsar-client-go` 派发器的握手差异~~ | P2 | **✅ 已结案（2026-12-08）**。SEEK 改为 Pulsar 真实握手：成功后重置 cursor、摘除发起 consumer（订阅与 cursor 保留，孤儿 monitor 兜底非 durable 清理），先回 SUCCESS 再发 `CommandCloseConsumer`，客户端重连并以同一 consumer id 重订阅后从 seeked 位置恢复。`pulsar-client-go` 的 `seek_replays_from_latest_acked` 由红转绿（外部套件 12/12），Java `pulsar-seek` 仍绿（8/8）；见 `docs/protocol-compatibility.md` §4.9 与 `test/conformance/pulsar/external/README.md` |

**已交付、不要再当缺口**（同步核对确认）：MQ-09/11/15、MQTT 5 子集与 3.1、会话复制 Plan 1–3 边界债、吊销准入点全覆盖、SIGKILL harness、防篡改审计、deny-by-default ACL、TLS 1.3/mTLS 端到端证据、畸形包三类对账、Prometheus 导出、P4 三档容量专项、S11-D/E/F（证书 mTLS / OSCORE / Observe 跨节点恢复）、S13 十前端及其 conformance 扩面与 C# 交叉核对。

## 建议执行顺序（历史，均已结案）

1. ~~**P0-1 ~ P0-7**（纯文档，消除"已实现却记为缺口"的误报）~~ —— 已完成 2026-11-24
2. ~~**MQ-11 → MQ-15**~~ —— 均已交付：MQ-11 `b95a32a`（11-24）、MQ-15 `53946f5`（11-25）。P1 活跃功能缺口清空
3. ~~**P2 的 P0 三项**~~ —— SIGKILL harness（11-25）、防篡改审计（11-25）、OIDC/JWKS（12-09）已交付；P0 级无剩余产品定位决策（见上表 #1）
4. ~~**P4** 三档容量专项~~ —— 已交付 2026-11-25，Gate S12 全部勾选项证据齐备
5. ~~**MQ-09 产品化取舍**（纯文档）~~ —— 已落笔 2026-11-24

> **当前状态（2026-12-09）**：阶段 S0–S13 全部收口；P0/P1/P4 清单清空。2026-12-09 三个缺口收口：P0 级 #1（OIDC/JWKS）、P2 级 #6（吊销存量会话驱逐扩至非 MQTT）、P1 级 #3（OTLP/HTTP 推送导出），增量共 **98 例**（`broker_security_jwt_SUITE` 39 + `broker_security_jwks_SUITE` 18 + JWT 形静态 token 优先顺序 1 例 = 58；各协议存量会话驱逐 + `broker_revocation_SUITE` = 24；`broker_metrics_otlp_SUITE` = 16），详见 `progress.md` 条 #11–#13。全量 `rebar3 ct` **All 2881 tests passed（2026-12-09，累计用例 2894 = 2796 + 98；离线 Paho 外部套件 13 例 skip，故 passed = 2881）**。**剩余待办 = 上表 7 项**，其中 4 项为产品定位决策（#2 多存储后端 / #3 仅剩 Grafana dashboard / #5 审计私钥托管·HSM / #8 规则引擎·Web·SBOM·K8s·FIPS·Edge）、2 项为离线环境阻塞的纯证据（#4 官方 Paho 脚本·kafkatest / #7 S13 终端 SDK）、1 项为观察项（#9 负载抖动）；已记录的客户端语义差异 #10 已于 2026-12-08 结案。

---

## 核实记录（2026-11-24）

> 对上方每一条 `[ ]` 做了一次「代码/产物 vs 文档口径」核对，判定分四类。**结论（2026-11-25 快照）：P1 全部为真缺口；P2 中 Prometheus 导出为误报（已就地改），TLS1.3/mTLS、畸形包三类 conformance、ADR-007 三档为「部分误报 → ✅ 已交付」（已就地改并标注「能力已在、缺专项证据」，三者均含源码级变异验证）；其余 P0/P1/P2/P4 为真缺口。**
>
> **2026-11-25 更新**：上句的「P1 全部为真缺口」已过期——**MQ-11（`b95a32a`）与 MQ-15（`53946f5`）均已交付**，MQ-09 的文档取舍也已随 P0-1 落笔，**P1 已无 `[ ]` 项**。表中 P1 三行已就地更新判定，其余行仍为 2026-11-24 判定。
>
> **2026-11-25 再更新**：上句「其余……P4 为真缺口」也已过期——**P4（ADR-007 三档容量专项 + 绑定 S12 有状态服务）已交付**，`docs/roadmap.md` Gate S12 最后一项勾选，表中 P4 行已改为「✅ 已交付」。至此 `[ ]` 仅剩 P2（真产品定位决策项）。
>
> **2026-11-25 五更新**：**deny-by-default ACL 已交付**——`broker_security.acl` 新增显式 `deny` 姿态（fail-closed：具名与匿名主体一律拒绝，是 deny-by-default 对未认证报文的收口开关）；`allow`（默认）与规则列表零回归，未认证报文（无主体，如明文 CoAP）不进入 ACL、默认放行（ADR-031，由 `coap_dtls_SUITE:plain_udp_unaffected` 钉住）；`broker_security_acl_SUITE` 10→14 例、源码级双向变异验证非退化。**P2 真产品定位决策项剩 4 项**（OIDC/JWKS、多存储后端、外部 conformance、规则引擎/Web/SBOM/K8s/FIPS/Edge）。
>
> **2026-11-25 六更新**：**防篡改安全事件审计已交付（S13，`broker_audit`）**——安全事件走哈希链 + Ed25519 签名（`emit/1` 旁路化只写有界 ETS 环形缓冲、永不阻塞/失败、满则丢弃计数），首版 5 类事件，公钥经 `/api/v1/audit/pubkey` 暴露、`/api/v1/audit/verify` 完好 200/篡改 409，`broker_audit_SUITE` 11 例 + 源码级四向变异验证非退化（详见 P0 级清单）。**P2 真产品定位决策项剩 3 项**（OIDC/JWKS、多存储后端、外部 conformance）。

> **2026-11-25 四更新**：P2 的三个**纯证据缺口**（能力已在、只缺专项证明，不需产品定位）已全部交付——P2-P0 SIGKILL harness（表中行）、**P2-P1 TLS1.3/mTLS 专项**（`mqtt_tls_SUITE` 新增三条真握手证据）、**P2-P1 畸形包三类 conformance 对账**（`test/conformance/mqtt/wire/mqtt_wire_conformance_SUITE.erl` 表驱动 7 行，源码级三向变异验证）；三者均经源码级变异验证非退化。

> **2026-12-08 七更新**：**MQTT 外部 conformance 已部分落地**——`test/conformance/mqtt/external/`（`mqtt_paho_conformance_SUITE.erl` + `paho_conformance.py`）用公开 `paho-mqtt` 客户端库驱动真实 ranch listener，13 个 case 覆盖 3.1.1/5.0 连接、QoS0/1/2、retain、持久会话追赶、通配、Will、64 KiB、v5 UserProperty 与 `$share`；随 `rebar3 ct` 自动发现，`python3`/`paho-mqtt` 缺失时 `{skip,_}`。**边界**：这不是 Eclipse 官方 `paho.mqtt.testing` 脚本（离线不可达），不是标准认证，也不替代仓内 `wire/` 套件与 L2 证据。**因此「外部 conformance」从「完全未建」收窄为「MQTT 客户端驱动已建，Kafka/AMQP 官方套件仍未建」**——下表对应行写于 2026-11-25，保留其当时判定。

> **2026-12-08 八更新**：**AMQP 外部 conformance 已落地（第二个独立客户端）**——`test/conformance/amqp/external/`（`amqp_java_conformance_SUITE.erl` + `AmqpJavaConformance.java`）用 **RabbitMQ 官方 Java 客户端 5.38.0**（`slf4j-api` 2.0.17，JDK 单文件源码模式）驱动真实 ranch AMQP listener，10 个 case 覆盖连接/多通道、direct/fanout/topic、queue 生命周期与 404、ack 不重投、`nack(requeue)` 重投、publisher confirm、错误凭据 403、basic properties 全字段往返；随 `rebar3 ct` 自动发现，`java` 或 jar 缺失时 `{skip,_}`。**该套件发现并已修复一个真实缺陷**：服务端生成队列名（空名 `queue.declare`）旧实现用 `base64:encode/1`，标准 Base64 的 `+`/`/` 被 router filter 语法拒绝，broker 以 `406 {router_register,{invalid_filter,...}}` 拒绝自己生成的队列名（约 31% 概率）；现改用共享 `broker_core_encoding:base64url/1`，并由 `amqp_topo_SUITE:declare_queue_auto_generates_name` 的字符集断言钉住。**边界**：这不是 OASIS 官方 AMQP 套件、不是认证，也不替代 Go `amqp091-go` 23 例与仓内 CT。**因此「外部 conformance」从 七更新 的「MQTT 已建、Kafka/AMQP 未建」收窄为「MQTT + AMQP 已建，Kafka `kafkatest` 未建（离线不可达）」**。

| 项 | 判定 | 证据（file:line / 产物） |
|---|---|---|
| P1 MQ-11 per-consumer 配额 | 真缺口 → ✅ 已交付（`b95a32a`） | `broker_cursor:claim/7`（`PerConsumerMax`）+ worker `shared_per_consumer_quota/2`；retention `wal_gc:lag_bytes/2` + `retention_lag_bytes` gauge |
| P1 MQ-15 跨节点 shared | 真缺口 → ✅ 已交付（`53946f5`） | 跨节点 shared 分配已进 ra 串行化（`broker_cluster_meta_machine` 的 `shared_assignments`/`shared_consumers` 两表 + 7 命令）；`cross_node_subscribe_ok/2` 在 `broker_subscription:cluster_shared_rebalance=true` 时放行，ra 组未运行则拒绝 `{shared_rebalance_unavailable, no_meta}`。默认关闭、零回归。 |
| P1 MQ-09 产品化取舍 | 真缺口（纯文档）→ ✅ 已落笔（2026-11-24，随 P0-1） | `unifiedmq-mqtt-family-gap.md:60,166` + `mqtt-feature-comparison.md:166`（含 exclusive/failover 原地 resend vs shared 重 claim 两种形态对比）；核实稿 `2026-11-24-mq09-publish-retry-timer-reconcile-design.md` |
| P2-P0 SIGKILL/网络分区 harness | ✅ 已交付（2026-11-25） | `broker_session_replica_SUITE` 新增 `subscription_set_survives_sigkill` + `inflight_blob_survives_sigkill`（OS `kill -9` 后 durable 订阅集/游标/in-flight blob 由副本恢复），源码级变异验证非退化；网络分区/`no_quorum` 由既有 dist 套件覆盖 |
| P2-P0 OIDC/JWKS | ✅ 已交付（2026-12-09，ADR-049） | 统一 token 入口 `authenticate_conn({token,...})` 静态优先 + JWT 验签；`broker_security_jwt`（纯函数）+ `broker_security_jwks`（缓存/轮换/单飞，默认 `enabled=false` 不启动）；`security.md §12.1`、`architecture.md §9`、`mqtt-feature-comparison.md §4.2` 同步。**边界**：JWKS 传输面为进程内 HTTP stub、只验签与声明、非官方互通性/合规证明 |
| P2-P0 防篡改审计 | ✅ 已交付（2026-11-25，S13） | 新模块 `broker_audit`：安全事件哈希链 + Ed25519 签名（`emit/1` 旁路化写有界 ETS 环形缓冲，永不阻塞/失败，满则丢弃计数），首版 5 类事件，公钥经 `/api/v1/audit/pubkey` 暴露、`/api/v1/audit/verify` 完好 200/篡改 409；`broker_audit_SUITE` 11 例 + 源码级四向变异验证非退化；`security.md §11.2/§12.3`、`architecture.md §9` 同步。**边界**：私钥托管/轮换/HSM（外部 KMS）仍未实现 |
| P2-P1 deny-by-default ACL | ✅ 已交付（2026-11-25） | `broker_security.acl` 新增 `deny` 姿态（fail-closed，对具名与匿名主体一律拒绝，含未认证报文）；`allow`/规则列表零回归，未认证通道默认放行（ADR-031）。`broker_security_acl_SUITE` 10→14 例（`deny_posture_*`），源码级双向变异验证非退化；`security.md §4` 同步 |
| P2-P1 TLS1.3/mTLS 专项 | **部分误报** → ✅ 已交付（2026-11-25） | 能力已在 `broker_security_tls.erl:43` + `broker_security_tls_SUITE:88`；`mqtt_tls_SUITE` 新增 `negotiates_tls1_3_by_default` + `mtls_with_client_cert_completes_the_handshake` + `mtls_rejects_client_without_cert` 三条真握手断言，源码级变异验证非退化 |
| P2-P1 多模式存储后端 | 真缺口 | 仅 memory + WAL，无 rocksdb/s3/file |
| P2-P1 Prometheus 导出 | **误报（已交付）** | `broker_admin_http.erl:68-69,305-325` + `broker_admin_SUITE:152`（已就地改） |
| P2-P1 畸形包三类断言 | **部分误报 → ✅ 已交付（2026-11-25）** | MQTT 已覆盖 `mqtt_conn_SUITE:1844/1956/2344`、`mqtt_frame_SUITE:427/447`；新落地 `test/conformance/mqtt/wire/mqtt_wire_conformance_SUITE.erl` 表驱动 conformance 对账套件（设计稿 `docs/protocol-conformance-validation.md §4.3.2` 落点），把 codec 会拒绝的畸形包**注入活连接**，逐条对账「静默关闭 / 带原因码拒绝 / 接受」三类 → MQTT 条款 → `docs/protocol-compatibility.md §4` 限制（7 行：错误 protocol NAME→refuse、overlong varint/截断/保留帧型/QoS3/NUL filter→close、非最小 varint→accept）；源码级三向变异验证非退化（`refuse(1)`→静默关令 refuse 行红、post-CONNECT 关连接→`keep_state` 令 close 行红、codec 过度严格→accept 行红） |
| P2-P1 外部 conformance | **部分交付（2026-12-08）** | `test/conformance/mqtt/external/`（Paho 13 例）、`test/conformance/amqp/external/`（RabbitMQ 官方 Java 客户端 10 例）、`test/conformance/pulsar/external/`（官方 `pulsar-client-go` 12 例，含 seek 回放）、`test/conformance/kafka/external/`（Go `IBM/sarama` v1.50.3 13 例）已驱动真实 listener；四者都不是官方套件/认证，也不替代仓内 `wire/`、`amqp_conn_SUITE`、`pulsar_conn_SUITE`、`kafka_conn_SUITE` 与 L2 证据。**仍缺** Kafka `kafkatest` 与官方 `paho.mqtt.testing`（均离线不可达） |
| P2-P2 规则引擎/Web/SBOM/SLSA/VEX/K8s/FIPS/Edge | 真缺口 | 全仓均无（CI 无 sbom/slsa/vex/fips，无 Chart.yaml/k8s，无 offline buffer） |
| P4 ADR-007 三档压测 | ✅ 已交付（2026-11-25） | 丢失边界 `docs/benchmarks/reliability/s2-b-osbuffer-loss.md` + 容量专项 `docs/benchmarks/reliability/s12-adr007-tier-capacity.md`（`tools/bench/s12_adr007_capacity.erl`，真实 3 peer：三档容量天花板 + ra 元数据层绑定 + 失多数派拒绝） |

> **2026-12-08 九更新（代码同步核对）**：本次以工作树与提交历史逐项对账，`main` 与 `origin/main` 同步（AMQP 外部 conformance 提交已推送）。
> - **12-07~12-08 提交序列**（18 个提交，均为 S13 / conformance / 文档）：S13 追加四前端（`f8ce986`）→ conformance 扩面到十前端 / golden 18→26 条（`7059c35`）→ P6–P9 四族第三方 C# 逐字节交叉核对（`d2a6729`）→ codec 成本横评六族扩十族（`a2109cf`）→ 文档一致性「六前端」改「十前端」（`8b00204`）、应用清单 35→39 与端口表补四行（`d2b5585`）→ **MQTT 真实 Eclipse Paho 客户端驱动 13 例外部 conformance**（`d23cd61`）→ **AMQP 官方 RabbitMQ Java 客户端驱动 10 例外部 conformance + `amq.gen` 生成名 406 缺陷修复**（提交说明见 `progress.md` #7）。
> - **本次 AMQP 提交的 11 个文件**：新增 `test/conformance/amqp/external/`（`AmqpJavaConformance.java` / `amqp_java_conformance_SUITE.erl` / `README.md` / `run.sh`）；改 `amqp_topo.erl`（`generated_name/0` 由 `base64:encode/1` 改 `broker_core_encoding:base64url/1`）、`amqp_topo_SUITE.erl`（空名声明字符集断言）、`protocol-conformance-validation.md` §5.3.1、`protocol-compatibility.md`、`test/protocol-compatibility/amqp/README.md`、`progress.md`、`docs/todo.md`。这是**第二个独立客户端家族**（RabbitMQ 官方 Java 客户端 5.38.0，10 例）的交叉证据，并**发现并修复一个真实缺陷**：标准 Base64 的 `+`/`/` 被 router filter 拒绝，约 31% 的服务端生成队列名导致 broker 以 `406` 拒绝自己生成的名字。详见「八更新」。
> - **状态收敛**：`apps/` 实数 **39 个应用**；测试基线由 1945/1945（11-25）经 2599 → 2734 → 2738 → 2742 → 2755 → 2765 → 2777 → **2793/2793（12-08，190 套件）**。P0/P1/P4 全清，P2 的三项纯证据、deny-by-default ACL、防篡改审计、Prometheus 导出均已结案；**真缺口收敛为上文「当前真缺口」10 项**，其中 5 项为产品定位决策、2 项为离线环境阻塞的纯证据、1 项为范围边界、1 项为观察项、1 项为客户端语义差异。
> - **本次已重新实跑全量 CT**（AMQP 增量门禁）：`All 2765 tests passed`（188 个 `*_SUITE`，0 failed / 0 skipped，新套件 10/10）；dialyzer 仅既有 `pulsar_conn.erl:238`；xref 504 条全 unused-export（0 undefined / 0 unreachable）；`rebar3 release` 装配成功。文件头部的「生成 2026-11-24」保留为建档日期，最新状态以本条与「当前真缺口」表为准。

> **2026-12-08 十更新（Pulsar 第二个客户端家族）**：`test/conformance/pulsar/external/` 用 **Apache 官方 `pulsar-client-go` v0.17.0**（依赖图钉死于 `go.mod`/`go.sum`，`GOPROXY=off` 离线可构建）驱动真实 Pulsar listener，**11/11 case PASS**，随 `rebar3 ct` 自动发现（`pulsar_go_conformance_SUITE`：每 case 独立内核 + 独立数据目录，工具链/离线模块缓存缺失时整包 skip）。
> - **发现并修复一个真实缺陷**：Go 客户端默认对单条消息也做批封装（`num_messages_in_batch=1` + `[metadata_size][SingleMessageMetadata][payload]`），旧 `pulsar_conn:split_records/3` 对 `NumMessages=1` 原样存储，封装字节变成消息值。修复为「仅在整段严格解析成功且完整消费时拆包」，裸 payload 分支保持不变；守卫在 `pulsar_conn_SUITE:single_message_batch_payload_is_unwrapped` 与外部套件 `single_message_batch_framing`。
> - **真实差异留痕（当时）**：`pulsar-client-go` 的 seek 要求 broker「关闭 consumer → 客户端重连重订阅」，本适配器原地重投，故 seek 不入外部套件，记入「当前真缺口」#10（同日已在下一更新结案）。
> - **Kafka 客户端边界**：`segmentio/kafka-go v0.4.45` 只按 Metadata v6 / Produce v7 / Fetch v10 / FindCoordinator v0–1 协商，适配器只实现精确 v8/v8/v11/v2，`ApiVersions` 广告 min=0（不真实区间）导致连接被 `{unsupported_api,10}` 关闭，故未采用。
> - **本次门禁**：`rebar3 ct` `All 2777 tests passed`（189 个 `*_SUITE`，0 failed / 0 skipped）；dialyzer 仅既有 `pulsar_conn.erl:238`；xref 504 条全 unused-export；`rebar3 release` 装配成功。
> **2026-12-08 十一更新（Kafka 第二个客户端家族）**：`test/conformance/kafka/external/` 用 **Go `github.com/IBM/sarama` v1.50.3**（依赖图钉死于 `go.mod`/`go.sum`，`GOPROXY=off` 离线可构建）驱动真实 ranch Kafka listener，**13/13 case PASS**（2026-12-11 增 `idempotent_producer`，`Producer.Idempotent=true`），随 `rebar3 ct` 自动发现（`kafka_sarama_conformance_SUITE`：每 case 独立内核 + 真实 listener〔`port => 0`，2 分区〕+ 一个 Go 驱动进程，180 s 预算；`go` 缺失或离线模块缓存满足不了钉死依赖图时整包 `{skip, _}`，`run.sh` 以退出码 2 表示 skip）。
> - **发现并修复一个真实缺陷**：`ApiVersions` 把每个 API 的 `min` 一律广告成 0（等于承诺 0..max 全部支持），而 dispatch 只认最高版本；sarama 在 `config.Version = V2_3_0_0` 下按区间选出 Metadata **v7** / Produce **v7** / LeaveGroup **v2**，第一条请求即被 `{unsupported_api, _}` 关连接。修复为 `?SUPPORTED` 广告 `{Key, Min, Max}` 三元组（Metadata 7–8、Produce 7–8、LeaveGroup 2–3，其余精确单版本），并为两代版本分别编码（差异都在尾部字段：Metadata v8 多 `*_authorized_operations`、Produce v8 多 `record_errors`/`error_message`、LeaveGroup v3 多 per-member 结果）。
> - **仓内守卫**：`kafka_conn_SUITE` 新增 4 例——`api_versions_advertises_implemented_ranges`、`metadata_v7_stops_before_authorized_operations`（v7 解析后剩余 8 字节 = v8 的两段授权操作尾）、`produce_v7_stops_before_record_errors`（剩余 6 字节 = 空 record_errors + null message）、`leave_group_v2_reply_is_throttle_and_error`；套件 45 → **49 例**。
> - **响应顺序不改成异步**：本增量曾试「挂起 JoinGroup 先返回、结果后送」，实测同连接上随后的 `LeaveGroup` 会抢在挂起 join 前面发出，Java `kafka-clients` 的 `NetworkClient` 因 `inFlightRequests` 先进先出直接抛 `CorrelationIdMismatchException`（`kafka-consumer-group` 的 `close()` 失败），已**回滚**为同步等待——与真实 Kafka 的可观察行为一致。`consumer_group_two_members` 因此按正常部署形态**每个成员一个 client**（两条连接）：sarama 的 `Broker.sendAndReceive` 在整条请求/响应期间持有连接锁，同一 client 内两个成员无法并发加入组，属客户端库的连接级串行化。
> - **边界如实**：这**不是** `kafkatest`、**不是**标准符合性认证，也**不替代** Java `kafka-clients 3.7.1` 的 12 例与 `apps/broker_proto_kafka/test/` 的帧级/负向语义；`kafkatest` 仍离线不可达（缺口 #4 的真实剩余部分）。
> - **本次门禁**：`rebar3 ct` `All 2793 tests passed`（190 个 `*_SUITE`，0 failed / 0 skipped；相对 2777 新增 16 例 = `kafka_conn_SUITE` +4 与外部套件 +12）；dialyzer 仅既有 `pulsar_conn.erl:238`；xref 504 条全 unused-export；`rebar3 release` 装配成功。
> **2026-12-08 十二更新（Pulsar SEEK 握手，缺口 #10 结案）**：`apps/broker_proto_pulsar/` 的 SEEK 由「同一 consumer 原地重投」改为 Pulsar 真实语义——成功后重置 cursor/scan/index/unacked/redeliver/deadlines，只轮换**其它** consumer 的 delivery registration 并等各自连接应用完再回 SUCCESS；发起 SEEK 的 consumer 从订阅上摘除（订阅与 cursor 保留），适配器回 SUCCESS 后发 `CommandCloseConsumer`（BaseCommand type 16），客户端重连并以同一 consumer id 重订阅，从 seeked 位置恢复派发。非 durable 订阅在摘除期间用 `orphans` 孤儿 monitor 兜底，重订阅按 (连接 pid, consumer id) 精确摘除自己那条 monitor。
> - **外部证据**：`pulsar-client-go` 套件新增 `seek_replays_from_latest_acked`，11 → **12/12 PASS**；Java `pulsar_compat.py --all` 8/8 复跑仍绿（含 `pulsar-seek`）。
> - **仓内守卫**：`pulsar_conn_SUITE` 的 `seek/4` 改为消费 SUCCESS + close 帧、新增 `resubscribe/5,6`，12 个 seek 用例按握手改写，并新增 `seek_orphan_monitors_are_pruned_per_consumer`（按 consumer 分账）与 `seek_detach_monitors_are_released_with_the_subscription`（订阅删除时释放孤儿 monitor）；套件 121 → **123 例**。
> - **本次门禁**：`rebar3 ct` `All 2796 tests passed`（190 个 `*_SUITE`，0 failed / 0 skipped；相对 2793 新增 3 例）；dialyzer 仅既有 `pulsar_conn.erl:248`（同一处 `more` 不可达子句，行号随 SEEK 改动下移）；xref 504 条全 unused-export；`rebar3 release` 装配成功。
> - **边界如实**：仍是客户端库驱动，**不是** Pulsar 官方 conformance 工具/认证，也不替代仓内帧级/负向用例；seek case 只覆盖 exclusive consumer + durable 订阅的「ack 后回放」。
> 注：本报告只核对「是否已在代码/产物里实现」，不改变每条的立项必要性；多数 P2 项仍是「要不要做」的产品决策，而非「做没做」的遗漏。

> **2026-12-09 十三更新（OTel 导出层，缺口 #3 的导出半边结案）**：`docs/todo.md` #3 记为「Grafana dashboard / OTel 导出」；本次交付 **OTel 导出**，Grafana dashboard 仍属呈现层未做。新增 `apps/broker_metrics/src/broker_metrics_otlp.erl`——在 `broker_metrics` 冻结快照之上提供一个**可选、默认关闭**的 **OTLP/HTTP 推送**出口，补齐既有 `GET /metrics`（Prometheus 拉取）之外的 **push** 半边。
> - **无外部依赖**：走 OTLP/HTTP 的 **JSON** 编码（proto3 `http/json`，采集器与 protobuf 等价接受），`json` 是 OTP stdlib、`inets`（`httpc`）/`ssl` 是 OTP 应用；`broker_metrics.app.src` 仅新增这两个 OTP app，兑现 ADR-016「无外部依赖」。
> - **不改计数点、不新增键**：导出器只读 `snapshot/0`，`broker_metrics` 键集保持冻结；唯一触碰是新增只读访问器 `start_time_unix_nano/0`（`init/0` 记一次指标纪元），用作每个数据点的 `startTimeUnixNano`——因此导出器重启不会被采集器读成「计数器归零 → 速率尖峰」。
> - **wire 形状**：`resourceMetrics → scopeMetrics → metrics`；counter → `sum`（`aggregationTemporality=2` CUMULATIVE、`isMonotonic=true`）、gauge → `gauge`、histogram → `histogram`（`explicitBounds` + `bucketCounts`，本仓桶是**按槽非累积**，正好等于 OTLP 的 `n+1` 桶计数，无需像 Prometheus 渲染那样累加）；proto3 JSON 的 64 位整数用十进制字符串。
> - **安全边界**：端点 `https://` 恒允许；明文 `http://` 仅**环回**（`127.0.0.1`/`localhost`/`::1`）或显式 `allow_http=true`，远程明文在 `validate_config` 直接拒（启动即失败，不静默 no-op）；`https` 默认 `tls_verify=true`（`verify_peer` + 主机名 + 系统 CA/`cacerts`）。传输复用 `broker_security_jwks` 的 `httpc`/TLS 约定。
> - **永不失败节点**：`export/1` 全程 `try`，采集器宕机/证书错误/编码异常收敛为 `{error,_}` + warning，绝不拖崩导出进程或 `broker_metrics`；`enabled=false` 时导出器子进程**根本不存在**（supervisor 动态决定），其它写路径与它无调用关系。
> - **证据**：`broker_metrics_otlp_SUITE` **16 例**（纯 payload：资源/作用域/指标形状、CUMULATIVE+monotonic、gauge 无 sum、直方图桶对齐、`encode`↔`json:decode` 往返、`startTimeUnixNano` 取指标纪元；真 socket：进程内采集器 stub 断言 `POST /v1/metrics` + `application/json` + OTLP body、额外头透传、非 2xx→`{error,{http_status,_,_}}`、down 不崩、周期 push；配置闸门：`disabled`→`{error,disabled}`、非法 interval、远程明文拒、环回明文允许+远程 opt-in、https 恒允许、默认关闭）。**变异验证**：去掉 `init/1` 定时器 → `started_exporter_pushes_on_its_interval` 红（收到 0 请求）后恢复。
> - **边界如实**：节点本地、进程内、in-memory、CUMULATIVE；**不做** trace/log 导出（`broker_event_trace` 仍是 W3C 上下文传播，不是 span 发射器）、不做 delta、不做本地缓冲/重试队列（采集器不可达即丢该帧）。决策见 [ADR-050](adr/050-otlp-metrics-export.md)。
> - **本次门禁**：`broker_metrics_SUITE` + `broker_metrics_otlp_SUITE` 合计 **32 例全绿**；全量 `rebar3 ct` / `dialyzer` / `xref` / `release` 见提交说明。
>
> **2026-12-10 十四更新（审计私钥持久化，缺口 #5 的进程内半边）**：`docs/todo.md` #5 记为「审计私钥托管 / 轮换 / HSM（外部 KMS）」；本次交付**进程内默认密钥持久化**，堵上旧缺陷「未配私钥时每 boot 一把临时密钥、链不跨重启」；**轮换与外部 KMS/HSM 仍属未实现**。
> - **默认持久化**：未配置 `broker_audit.private_key`/`private_key_file` 时，首次 boot 生成 32B Ed25519 seed 写入 `broker_audit.key_file`（默认 `<data_dir>/audit.key`，`file:change_mode` 0600），此后重启从该文件读回同一把；`load_key/0` 的 `source` 由 `ephemeral` 变为 `persisted`。
> - **失败降级不阻启动**：key 文件写失败（磁盘满/只读）或 `persist_key=false` 时退回临时密钥并 `warning`，与「审计永不拖垮 Broker」一致；每次持久化也 `notice` 提示显式 pin `private_key`（生产）。
> - **证据**：`broker_audit_SUITE` **11 → 13 例**——`persisted_key_survives_restart`（首次生成并落盘 0600、base64 解码为 32B、重启后 `pubkey/0` 不变、跨界 2 行仍 `verify` 通过）与 `persist_key_disabled_stays_ephemeral`（`persist_key=false` 不写文件、两次 boot 公钥不同、旧行在新钥下 `bad_signature`，如实钉住被默认移除的旧边界）。
> - **边界如实**：只做**进程内持久化**，不做**密钥轮换**（新钥签新条目、旧钥窗口内仍验历史）、不做 **HSM/外部 KMS**；持久化文件与 `audit.log` 同处 `<data_dir>` 信任域，0600 但不防 root/同机越权读。见 `docs/security.md` §11.2、§12 第 3 条。
>
> **2026-12-10 十五更新（审计密钥轮换，缺口 #5 的进程内半边续）**：`docs/todo.md` #5 的进程内半边分两步——本次续接交付**密钥轮换**，#5 仅剩 **HSM/外部 KMS** 未实现。
> - **轮换语义**：`POST /api/v1/audit/rotate` 生成新 seed 并**追加**进托管键库 `key_file` 末行（每行一把，旧→新，末行为当前签名键），切换内存 active key；新条目即用新钥签，历史链在旧钥下仍可验。
> - **on-disk 记录格式不变**：一行仍只有一枚 `sig`，无需逐行记 key id；`verify` 逐行对**所有保留公钥**尝试验签（`verify/2` 现接受单钥或钥列表）。保留的全集经 `GET /api/v1/audit/pubkeys` 暴露。
> - **仅在托管键库可轮换**：`private_key`/`private_key_file` 固定键（配置拥有）或 `persist_key=false` 临时键返回 `{error,{not_rotatable, Source}}`（409）；写失败则保留旧键、返回 500，绝不切到存不下的新钥。
> - **证据**：`broker_audit_SUITE` **13 → 16 例**——`rotation_keeps_old_entries_verifiable`（轮换后 4 行全 `verify`、只用新钥验旧行 `bad_signature`、重启后两钥仍在且 active 为新钥）、`rotation_is_refused_for_a_configured_key`、`rotation_is_refused_when_not_persisted`。
> - **边界如实**：仍**不替代外部托管**——保留的旧钥与私钥都留在 `<data_dir>` 信任域（0600 不防 root/同机越权读），丢弃旧钥才会使历史无法再验，故永不自动清理。见 `docs/security.md` §11.2「密钥轮换」、§12 第 3 条。
>
> **2026-12-10 十六更新（CycloneDX SBOM，缺口 #8 的一个有界面）**：`docs/todo.md` #8 是多方向缺口（规则引擎 / Web 控制台 / SBOM·SLSA·VEX / K8s / FIPS / Edge）；本次只交付**可离线、进程内、可测**的 **SBOM**，其余方向保持未实现。
> - **端点**：`GET /api/v1/sbom`（`broker_admin` 内新增 `broker_sbom`）返回 CycloneDX **1.5** JSON：`metadata.component` 为本产品 `unified_mq`，`components` 为**实际加载**的 `broker_*` 应用 + 现存的第三方运行时（`ranch`/`ra`/`quicer`，以 `loaded_applications/0` 为准，`proper` 测试专用不列）+ OTP 运行时（单个 `framework` 组件）；每个组件带真实 `vsn`、唯一 `bom-ref`（`name@vsn`）与 `pkg:generic` purl。
> - **可复现**：`broker_sbom:bom/1` 为纯函数，注入 `apps`/`otp`/`root`/`timestamp` 即得逐字节相同的文档，供构建比对；`bom/0` 从活节点取数、时间戳取系统时钟。
> - **证据**：`broker_sbom_SUITE` **4 例**——`bom_shape_is_stable`（1.5 结构、按名排序、唯一 `bom-ref`、purl 对齐、可复现）、`live_components_include_the_product_and_otp`、`sbom_route_serves_cyclonedx`（`application/json` + 字段齐全）、`sbom_route_rejects_wrong_method`（405）。
> - **边界如实**：**不**生成 hashes / 许可证 / 传递性 C·NIF 依赖（`.app` 无许可证元数据、逐 beam 哈希属构建产物步骤）；purl 用 `pkg:generic` 而非 `pkg:hex`，因为这些组件是 vendored/in-tree、并未发布到 Hex 注册表；SLSA provenance、VEX、K8s operator/Helm、FIPS、Edge-to-cloud 仍未交付。见 `docs/operations.md` 端点表、`docs/architecture.md` §9。
>
> **2026-12-10 十七更新（Grafana dashboard，缺口 #3 仅剩的呈现层）**：`docs/todo.md` #3 的 **OTel 导出**已于 2026-12-09 交付（ADR-050），本次交付最后一块——**Grafana dashboard**，#3 至此收口。
> - **交付**：`apps/broker_admin/priv/grafana/unified-mq.json`（18 个 `timeseries` 面板，按连接/吞吐/延迟/队列/背压/WAL/保留/鉴权/CloudEvents/集群/会话/共享订阅/retain/死信/路由/MQTT-SN 分组）+ `broker_grafana` 模块 + `GET /api/v1/grafana-dashboard`（原样下发文件 bytes，`application/json`，可 `curl > dashboard.json` 导入）。
> - **可视化全部 72 个闭合指标**：52 counter 走 `rate(metric[$__rate_interval])`、13 gauge 直接、7 histogram 走 `histogram_quantile(0.99, rate(metric_bucket[...]))`；`${datasource}` 模板变量使面板可移植。
> - **证据 = 漂移守卫**：`broker_grafana_SUITE` **4 例**——`dashboard_is_well_formed`（标题/面板/唯一 id/target/`${datasource}` 模板）、`every_query_references_an_exported_metric`（每个 PromQL 标识符都映射到 `broker_metrics:key_types/0` 真实导出的键，含直方图 `_bucket`→base 归一）、`every_exported_metric_is_visualized`（**每个**导出键至少出现一次）、`route_serves_the_dashboard`（200 + 非 GET 405）。因此加/改指标若不同步 dashboard 会红。
> - **边界如实**：只覆盖 broker **自有 Prometheus 指标面**；不采集 OTP/VM 级指标、不跨集群联邦、告警规则/Provisioning/插件化布局未交付。见 `docs/operations.md` 端点表与 SBOM/Grafana 用法。
