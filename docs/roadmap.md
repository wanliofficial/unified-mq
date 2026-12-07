# UnifiedMQ 开发路线图

- **文档版本**：v1.0
- **对应架构文档**：[README.md](../README.md) v1.2
- **状态**：已评审（S1 首个垂直切片协议确定为 MQTT）
- **路径**：技术验证 → 垂直切片原型 → 单机内核 → 集群一致性 → 协议扩展 → 生产化

---

## 0. 规划原则

1. **Gate 驱动**：每个阶段有明确的进入条件，未达标不进入下一阶段。Gate 清单即验收测试清单。
2. **不确定性前置**：README 中标记"待验证"的假设全部在 S0 收敛，选型结论以 ADR 形式落盘。
3. **协议层横向解耦**：每种协议可独立交付、独立测试，不依赖其他协议的内部实现。
4. **性能数字不预先承诺**：所有吞吐/延迟数据必须来自 S2 起的实测基准（README 11.4）。
5. **可靠性显式化**：不使用含糊的"可靠投递"表述，ACK 返回时机与可靠性等级严格绑定（ADR-007）。
6. **领域模型先于框架**：统一消息模型与行为接口在 S1 定死，后续所有协议/存储实现都挂在这些抽象上。

### 阶段依赖关系

```mermaid
flowchart LR
    S0[S0 技术验证] --> S1[S1 垂直切片原型]
    S1 --> S2[S2 单机生产内核]
    S1 --> S3[S3 CloudEvents 层]
    S2 --> S4[S4 集群与一致性]
    S3 --> S4
    S2 --> S5[S5 协议扩展]
    S4 --> S5
    S5 --> S6[S6 生产化]
    S4 --> S6
    S6 --> S7[S7 身份统一与事件绑定]
    S7 --> S8[S8 MQTT 传输扩展]
    S8 --> S9[S9 Agent 互操作协议接入层]
    S9 --> S10[S10 WebRTC 信令与 ICE 接入]
    S10 --> S11[S11 协议候选池]
    S11 --> S12[S12 基础设施 HA / TCP 集群 / 负载均衡]
```

S2 与 S3 可并行：CloudEvents 是纯逻辑层，与内核开发的冲突面很小。S3 必须早于 S4，因为跨协议转换报告与属性映射规则需要在分布式语义稳定前定型。S7 承接 S6 之后遗留的两件事：六协议的身份表统一（2026-11-09 已完成，见 §9），以及各协议标准 CloudEvents Binding 的逐字结论（2026-11-10 已结案，见 §9.1）。S8 在 MQTT 引擎之上补三种 MQTT 系传输（MQTT-SN / QUIC / WebSocket），2026-11-11 全部结案，见 §10。S9 承接 S8 之后新增 A2A / MCP / ACP 三个协议接入前端，把 Broker 扩展为 agent 间任务、事件与流式消息的承载与网关；**S9-0 已结项、S9-A（协议底座 + A2A JSON-RPC echo 前端）已交付（2026-11-11）、S9-B（A2A Task 状态机 + 事件溯源 + Agent Card）已交付（2026-11-12）、S9-C（SSE 流式 + 出站 Push webhook）已交付（2026-11-12）、S9-D（MCP 承载前端）已交付（2026-11-12）、S9-E（ACP 前端）已交付（2026-11-12）、S9-F（一致性收口：三协议官方 SDK 真实客户端证据 + 能力矩阵/限制清单 + 安全审计 + 容量报告 + 文档同步）已交付（2026-11-12）——S9 全部子阶段收口**，需求与计划见 §11 与 [`docs/design/s9-agent-protocols.md`](design/s9-agent-protocols.md)。S10 是更后一阶段的立项建议：调研 [`lambdaclass/webrtc-server`](https://github.com/lambdaclass/webrtc-server) 后，把 WebRTC 的**信令面（WSS 房间中继）与 ICE 面（STUN/TURN）**作为新的接入前端纳入规划，媒体面明确不做；**S10-0 与 S10-A/B/C/D 已全部交付（2026-11-13 / 2026-11-14），S10 已收口**，需求与计划见 §12 与 [`docs/design/s10-webrtc-signaling.md`](design/s10-webrtc-signaling.md)。S10 排在 S9 之后但不阻塞 S9，两者都复用 S6/S7 的身份表与前端经验。S11 是**协议候选池 / 筛选阶段**而非「14 个协议一起实现」：调研 14 个 Erlang 网络协议仓库（CoAP / LoRaWAN / STUN / DNS / mDNS / DNS-SD / DHT / beacon / SIP ×3 / MTProto Proxy / APNs），9 个 IoT/UDP 类深挖、5 个索引级，各写一份三段式立项稿；**同为立项规划、未开工**，总览与筛选结论见 §13 与 [`docs/design/s11-protocol-candidates.md`](design/s11-protocol-candidates.md)。S11 排在 S10 之后但不阻塞 S10；当前建议仅 CoAP 进入实现评审，其余按「归并 S9/S10 / 参考 / 明确不做」收口。S12 是**基础设施层**需求而非新协议：底层调研 4 个 Erlang 仓库（`tcp_gen_server_cluster` / `tcpbalance` / `gen_lb` / `nkdist`）后，收敛为「增强基础设施的高可用性、支持 TCP 集群以及负载均衡特性」三项统一目标，4 仓各一份源码级三段式立项稿 + 一份总览需求文档；**同为立项规划、未开工**，需求与计划见 §14 与 [`docs/design/s12-infrastructure-ha-and-lb.md`](design/s12-infrastructure-ha-and-lb.md)。S12 承接 S11 但不阻塞 S11，核心是补齐 ADR-021 明确留下的「S4 不做自动再平衡」缺口，并把 `docs/operations.md` 已隐含的外部负载均衡器假设落成节点视图 / 健康 / 权重契约；**不引入第二套共识、不把 Broker 改成四层 TCP 代理**。

---

## 1. 阶段总览与 Gate

| 阶段 | 名称 | 核心产出 | Gate（进入下一阶段的条件） |
|---|---|---|---|
| **S0** | 技术验证 | 5 份 spike 报告 + ADR-001~007 定稿 | 关键不确定性有明确结论；WAL + Raft 写入路径 PoC 跑通 |
| **S1** | 垂直切片原型 | MQTT 端到端闭环（单节点、无复制） | 真实 MQTT 客户端完成 pub/sub + 崩溃恢复 |
| **S2** | 单机生产内核 | 分区/订阅/ACK/DLQ/TTL/流控 + 可插拔存储 | 可靠性等级与 ACK 契约被测试逐档证明 |
| **S3** | CloudEvents 标准化层 | Codec + Binding Mapper + 策略开关 | 往返测试 + 转换报告测试通过 |
| **S4** | 集群与一致性 | Metadata Raft + 分区归属 + 消息复制 | 故障注入全套（崩溃/分区/失去多数派）达标 |
| **S5** | 协议扩展 | AMQP / NATS / Kafka / WebSocket / Pulsar | 每个协议通过真实客户端兼容矩阵 |
| **S6** | 生产化 | 安全 / 可观测 / 运维 / 容量 | 压测报告 + 故障演练 + 运维手册 |
| **S7** | 身份统一与事件绑定 | 六协议共用身份表（已完成）+ 标准 CloudEvents Binding 逐字结论（已完成） | 租户来自用户记录 + 每个协议的 Binding 有明确结论 |
| **S8** | MQTT 传输扩展 | MQTT-SN 1.2 / MQTT over QUIC / MQTT over WebSocket（三条复用同一 MQTT 引擎的传输） | 三种传输各有一份真实第三方客户端证据 + 能力矩阵与限制清单 |
| **S9** | Agent 互操作协议接入层 | A2A 1.0.0 / MCP 2026-07-28 / ACP v1 三个 `broker_proto_*` adapter，以 A2A 为主线；复用统一消息内核、CloudEvents `ce-*` 通道、`broker_security` 身份表与 ACL | 三协议各一份真实第三方客户端证据 + 能力矩阵与限制清单；Task 状态机与终态不可变、认证与 SSRF 防护专项用例；既有 1062/1062 零回归（**S9-A~S9-F 全部已交付（2026-11-11~12），S9 收口，见 §11**） |
| **S10** | WebRTC 信令与 ICE 接入 | `broker_proto_webrtc` 信令前端 + STUN/TURN ICE 组件；调研 [`lambdaclass/webrtc-server`](https://github.com/lambdaclass/webrtc-server)，复用 `broker_ws` / `broker_security` / 统一消息内核；**媒体面（SFU/MCU/转码）不做** | 浏览器 `RTCPeerConnection` + STUN/TURN 真实客户端证据 + 能力矩阵与限制清单；信令「瞬时转发、不落盘」由 ADR 冻结并有测试证明；跨房间/未知 peer 拒绝不崩溃、认证接身份表专项用例；既有 1063/1063 零回归（**S10-0 与 S10-A/B/C/D 已全部交付（2026-11-13 / 2026-11-14），S10 已收口，全量 CT 1251/1251，见 §12**） |
| **S11** | 协议候选池（14 个 Erlang 协议仓库） | 9 深挖 + 5 索引级三段式立项稿 + 总览；筛选结论「立项 / 归并 / 参考 / 不做」由 ADR 冻结；**不写第二套消息内核、不替代 S4 Membership** | 14 个候选各有一份立项稿与明确结论；发现面 / DHT / SIP 三组完成统一裁决；经 Gate 通过的候选有真实第三方客户端证据 + 能力矩阵与限制清单；既有 823/823 零回归（**立项规划，未开工，见 §13**） |
| **S12** | 基础设施高可用 / TCP 集群 / 负载均衡 | 底层调研 4 仓（`tcp_gen_server_cluster` / `tcpbalance` / `gen_lb` / `nkdist`）各一份源码级三段式立项稿 + 总览需求文档；收敛 G1 高可用 / G2 TCP 集群 / G3 负载均衡；**不引入第二套共识、不做四层 TCP 代理、4 仓代码与依赖一律不引入** | 节点视图唯一真相与 LB 形态由 ADR 冻结；自动再平衡触发者 + 两阶段迁移 + 旧 owner Fencing 的故障注入全套；会话粘性 / drain / `/readyz` 一致性 / 主动健康上报 / 连接容量与排队上限专项用例；外部 LB 或等价模拟器分发证据 + 能力矩阵；既有零回归（**S12 已收口：S12-0/A/B/C/D 全部交付，2026-11-19；见 §14**） |

---

## 2. S0 — 技术验证

**目标**：把 README 中的"待验证"假设变成结论。**此阶段只做实验，禁止设计内核 API。**

每个 spike 位于独立可丢弃的目录 `spikes/<id>/`，不得被 `apps/` 引用。

| Spike | 验证内容 | 方法 | 结论产出 |
|---|---|---|---|
| **S0.1** Raft 库评估 | `rabbitmq/ra` 的 API、快照、成员变更、快照后日志截断、慢节点与网络分区行为 | 3 节点 docker-compose（基于 `ra` 自带示例集群），注入 kill -9 / 网络分区 / 磁盘满 | ADR-003 定稿：采用 / 自研 / 换库 |
| **S0.2** Raft 分组模型 | 每分区一个 Raft Group 的资源开销 vs 批量分组 | 1/8/32/128 分组 × 1KB/100KB 消息压测，观测 CPU/内存/尾延迟 | 分组策略与故障域定义（回应 README 5.3 警告） |
| **S0.3** WAL + Group Commit | 自研分段日志的 fsync 吞吐、组提交收益、段文件恢复耗时 | 追加写 + 周期快照，crash-loop 注入，测恢复时间与重复/丢失窗口 | 方案 A（自研 WAL）可行性结论；可承诺的 `fsync` 等级 |
| **S0.4** 协议客户端基线 | 各协议真实客户端的最小可交互面（不实现协议） | 跑通官方 sample：Eclipse Paho、pulsar-client(java)、kafka-clients、nats.go、qpid proton | **客户端与版本矩阵表**（README 11.1 的前置输入） |
| **S0.5** CloudEvents 校验开销 | JSON Structured/Binary 编解码 + 核心属性校验的 CPU/内存成本 | 基准对比策略开关前后的吞吐与延迟分布 | 是否需限制 extensions 数量 / 嵌套深度（README 10.1） |

### 必须在本阶段回答的额外问题

- **ACK 契约等级表**：README 6.3 仅给出三档方向，S0.3 需给出每档实测的数据丢失边界。
- **快照与 Segment 清理的关系**：不得因使用 Raft 而省略日志段管理、保留策略与游标保留（README 5.3 明确警告）。
- **失去多数派时的行为**：明确停止写入还是限制为非持久写入，以及对存量连接的处置。

### Gate S0

- [x] S0.1 与 S0.3 产出明确结论（采用 / 拒绝均有依据）—— ADR-003（采用 `rabbitmq/ra` 3.2.0）、ADR-008（自研 WAL + 分组模型）
- [x] S0.4 的客户端与版本矩阵被采纳为 S5 全部协议测试的基线 —— `docs/protocol-compatibility.md` §0
- [x] ADR-001 ~ ADR-007 从 README 摘要升级为 `docs/adr/00N-*.md` 正式文件 —— 7 份文件均存在
- [x] S0.2 产出分区分组决策，记录故障域定义 —— ADR-008 §8.1（G=16 折中，故障域 = 组大小）

---

## 3. S1 — 垂直切片原型（MQTT）

**目标**：以 MQTT 为首个协议，完成 README 附录 A 的 7 步端到端闭环。

**范围限定**：单节点、无复制、无控制面（Mnesia 只放最小配置）、内存 + 本地 WAL 双存储实现。

### 3.1 骨架搭建

按 README 第 8 节目录结构创建，S1 阶段只建会实际用到的 app：

```text
unified-mq/
├── rebar.config
├── apps/
│   ├── broker_core/          # 统一消息模型 + 行为接口
│   ├── broker_router/        # destination → partition 解析
│   ├── broker_queue/         # 分区与队列
│   ├── broker_subscription/  # 订阅与游标
│   ├── broker_storage/       # WAL + 内存实现
│   ├── broker_event/         # S1 恒等桩（pass_through）；CloudEvents codec（S3 填充）
│   └── broker_proto_mqtt/    # 首个协议适配器
├── config/
├── docs/
│   ├── adr/
│   └── roadmap.md
├── spikes/                   # S0 实验，仅 S0 使用
└── test/
    ├── integration/
    └── protocol-compatibility/
```

### 3.2 三个必须先定死的抽象

后续所有协议与存储实现都挂在这三个抽象上，S1 评审时需单独确认：

1. **`broker_message` / `cloud_event` 记录**（README 3.1 已给草案，定稿后不改）
2. **`broker_router` behavior**：destination → `{partition, subscription}` 列表
3. **`broker_storage` behavior**：`append / read_from / ack / truncate / recover`，本阶段交付内存与 WAL 两份实现

> **S1 T0.5 冻结状态（2026-10-21）**：三项已定稿为 [ADR-009](adr/009-broker-message-record.md)（消息记录）、[ADR-010](adr/010-broker-router-behavior.md)（Router behavior）、[ADR-011](adr/011-broker-storage-behavior.md)（Storage behavior），状态**已采纳**。本 roadmap 条目是评审前的动词基线，保留原文不改；与冻结 API 的对应关系为：
> - 抽象 2 的 `destination → {partition, subscription}` 列表 → 冻结为 `route/3` 返回 `{ok, [{partition_id(), [sub_ref()]}]}`，其中 SubRef 由 `broker_subscription` 铸造、Router 仅作索引 key（ADR-010 §10.1/§10.2）。
> - 抽象 3 的 `ack` → 冻结为 `advance_committed/2`（storage 只持有全局连续前缀水位，per-sub cursor 归 `broker_subscription`）；`recover` → 冻结为与 `create/2` **分离**的 `recover/2`，额外返回 `HighOffset`（ADR-011 §11.2/§11.3）。
>
> 后续若需修改这三份 ADR 的 API，须走 ADR 修订流程并在 Gate 显式处置，不得在实现中静默偏离。

### 3.3 MQTT 首批范围

| 能力 | 范围 | 说明 |
|---|---|---|
| 连接 | MQTT 3.1.1 CONNECT/CONNACK、Keepalive、PINGREQ/PINGRESP | 5.0 在 S5 补齐 |
| 认证 | Username/Password，委托给 `broker_security` 桩接口 | S6 实现 TLS 与密钥轮换 |
| 发布订阅 | SUBSCRIBE/SUBACK/PUBLISH QoS 0 + QoS 1 | QoS 2 在 S2 补齐 |
| 持久化 | QoS 1 与 `clean_session=false` 的会话状态 | 验证协议会话与 Broker 游标的映射 |

### 3.4 崩溃恢复验证

使用 docker compose 编排单节点 + 外部客户端，脚本化注入：

1. publish → WAL 落盘 → 收到 PUBACK → `docker compose kill -9`
2. 重启后验证：已 ACK 消息不丢、订阅位置不丢、未 ACK 消息重投
3. 对每条断言编写测试，明确可容忍的重复窗口

### Gate S1

- [x] 真实 MQTT 客户端（Eclipse Paho / mosquitto_pub）完成 publish → subscribe → ack 全链路 —— **T15（2026-11-06）：8/8 用例、46/46 帧字节一致**
- [x] `kill -9` 后重启，消息丢失/重复行为有测试断言且符合契约 —— **T14：R1a~R7 × 默认/零回退双档 16/16 PASS**
- [x] 三个核心抽象完成评审并冻结 —— **T0.5 冻结；T17 复核无偏离**
- [x] `apps/broker_storage` 的 WAL 与内存实现可互换（同一 behaviour 两种后端） —— **T4/T5 契约 13 例 × 2；T13 端到端双组 12/12**
- [x] **在此 Gate 之前不允许实现第二个协议** —— 通过时 `apps/` 仍只有 `broker_proto_mqtt`

> **Gate S1 于 2026-11-06 通过。** 签认记录：ADR-011 §11.7（E1 措辞）、`docs/protocol-compatibility.md` §5（冻结契约一致性）、`progress.md`「Gate S1 验收结论」。

---

## 4. S2 — 单机生产内核

**目标**：把原型变成能承载真实流量的单机系统，仍无分布式。

**详细规划**：[`docs/design/s2-single-node-kernel.md`](design/s2-single-node-kernel.md)（v0.3：O1~O4 已拍板、D1~D9 已结案、ADR-012~017 已签认，S2-A~S2-I 子项目与 Gate 映射）。**S2-A 可观测性最小集（2026-11-07）、S2-B 替身档（2026-11-07）、S2-C QoS2/Retain/Will（2026-11-07）、S2-D 订阅语义与 cursor 重构（2026-11-08）、S2-E 重投递 / DLQ / TTL（2026-11-08）、S2-F retention / 段 GC / 慢消费者守卫（2026-11-08）、S2-G 背压 / 限流（2026-11-08）、S2-I 基准与 Gate 报告（2026-11-08）已完成**；执行计划见 [`s2-a-metrics-execution-plan.md`](design/s2-a-metrics-execution-plan.md)、[`s2-b-reliability-execution-plan.md`](design/s2-b-reliability-execution-plan.md)、[`s2-c-protocol-completion-execution-plan.md`](design/s2-c-protocol-completion-execution-plan.md)、[`s2-d-subscription-kinds-execution-plan.md`](design/s2-d-subscription-kinds-execution-plan.md)（决策 [ADR-019](adr/019-shared-assignment-ack-ownership-and-session-layout.md) 修订 ADR-013 的 §13.2/§13.3/§13.5，含实现期 §19.5）、[`s2-e-redelivery-dlq-ttl-execution-plan.md`](design/s2-e-redelivery-dlq-ttl-execution-plan.md)（ADR-015 §15.6 实现注记）、[`s2-f-retention-execution-plan.md`](design/s2-f-retention-execution-plan.md)（ADR-014 §14.7 实现注记）、[`s2-g-backpressure-execution-plan.md`](design/s2-g-backpressure-execution-plan.md)（ADR-016 §16.2 实施注记）；其余子项目逐项开执行计划。

### 4.1 功能范围

- **分区与顺序**：partition 归属、消息有序性边界
- **订阅抽象**：Exclusive / Shared / Failover 统一到 `broker_subscription` + `broker_cursor`（README 5.2）
- **消息生命周期**：ACK / 重投递（指数退避）/ 重试上限 / DLQ / TTL / retention
- **MQTT 补齐**：QoS 2、Retain、Will ✅（S2-C）；MQTT 5.0 Session 与 User Properties ✅（S2.5，2026-11-08，ADR-017）
- **可靠性等级**：`os_buffer` → `fsync` → `replicated_commit` 三档，Producer ACK 返回时机与等级严格对应（README 6.3）
- **背压**：bounded batch、mailbox 水位观测、生产者限速、consumer flow permit ✅（S2-G，`0` = 关闭阈值）
- **可观测性最小集**：连接数、认证失败、吞吐、端到端延迟、ACK 延迟、队列深度、订阅积压、cursor lag、DLQ 规模、WAL 写/刷盘延迟

### 4.2 监督树

落地 README 7.3 结构。**重启策略按进程性质区分，不统一处理**：

| 进程类型 | 重启策略 | 原因 |
|---|---|---|
| Listener / Connection | transient | 持连接，重启会破坏客户端会话 |
| 分区 Worker / Storage Worker | permanent + fencing 检查 | 持有分区所有权，需 Raft epoch 校验 |
| Config / Observability | permanent | 状态可重建但重启应可观测 |

### 4.2.1 S2.5（MQTT 5 子集，Gate 外）

**状态：✅ 完成（2026-11-08）**。CONNECT/PUBLISH/SUBSCRIBE properties、v5 reason codes（含 `0x84`）、session expiry 落盘与 boot 清理、`$share` 建组、`receive_maximum` 出站窗口、`maximum_packet_size` 入站/出站边界。执行计划与交付记录见 [`design/s2.5-mqtt5-execution-plan.md`](design/s2.5-mqtt5-execution-plan.md)；兼容性口径见 [`protocol-compatibility.md`](protocol-compatibility.md) §4.2。全量 `rebar3 ct` **397/397**、`dialyzer` 干净。topic alias / request-response / AUTH **仍未实现**（ADR-017 §17.1 冻结子集，S5 未纳入）。
> **（2026-11-24 批注，不改上文历史结论）** 上句描述的 S2.5 时点状态已不再成立：**Topic Alias（MQ-04）、Request Response Information（MQ-06）、AUTH 增强认证（MQ-05）三项已于 2026-11-21 落地**，交付记录见 [`compatibility/unifiedmq-mqtt-family-gap.md`](compatibility/unifiedmq-mqtt-family-gap.md) 的 MQ-04/05/06 行与 `docs/superpowers/specs/2026-11-21-mqtt-auth-connack-design.md`、`2026-11-21-mqtt-request-response-design.md`、`2026-11-20-mqtt5-topic-alias-design.md`。当前 MQTT 5 子集已无未交付项。

### 4.3 Gate S2

- [x] 三档可靠性等级逐档有自动化测试证明（尤其 `os_buffer` 档的丢失边界）——**两档证据齐备**：`os_buffer` 替身三场景 CI 常驻（`docs/benchmarks/reliability/s2-b-osbuffer-loss.md` §3）+ `replicated_commit` 显式拒绝 + `fsync` 对照，**外加 dm-flakey 实机掉电报告**（2026-11-09，§5.1：64 条未 fsync 尾部全丢、`high` 回到 K+1、`committed == K`、真 broker 在恢复后的 fs 上启动成功）
- [x] 慢消费者 / 热点分区场景不导致 OOM——**S2-G 结构 + S2-I 数字**：慢消费者 20 000 条 RSS +37.1 MiB、热点分区冷路径 14 ms / RSS +41.3 MiB、300 连接 +0.4 MiB，均通过且 broker 存活（`docs/benchmarks/2026-11-08-s2-baseline.md` §4）
- [x] 基准报告已出：单机吞吐、消息大小 / 批量大小 / 分区数 / 订阅数的影响、延迟分位——[`docs/benchmarks/2026-11-08-s2-baseline.md`](benchmarks/2026-11-08-s2-baseline.md)（1 KiB / 8 连接 935 msg/s；`kill -9` 恢复 4.14 s；复跑命令在文首）
- [x] 无单一 GenServer 成为全局瓶颈（依据 README 7.2 的四项约束逐条检查）——报告 §5 逐条给代码事实与数字：1 → 8 连接 4.4x、1 → 16 分区 875 → 1056 msg/s、100 订阅 25 740 投递/s、热点积压时冷分区 14 ms

> **Gate S2 状态（2026-11-09）**：**四项全部通过，Gate S2 通过。** 第 1 项的 dm-flakey 实机掉电报告已产出（`docs/benchmarks/reliability/s2-powerloss-20261109-215930.json`，口径与复跑见 `s2-b-osbuffer-loss.md` §5）；无 sudo 密码但有 Docker 的机器可用 `sh tools/docker/s2_powerloss_priv.sh --scenario powerloss` 复跑。证据与口径另见 [`docs/benchmarks/2026-11-08-s2-baseline.md`](benchmarks/2026-11-08-s2-baseline.md) 与 `progress.md`「Gate S2 验收结论」。

---

## 5. S3 — CloudEvents 标准化层

**目标**：实现 README 3 ~ 4 定义的标准化能力，可与 S2 并行。

### 5.1 功能范围

- **Codec**：JSON 编解码、核心属性类型校验、`data` / `data_base64` 互斥规则、扩展属性命名与类型校验
- **编码模式**：Structured 与 Binary Mode 双向实现；Structured 输出 `application/cloudevents+json`
- **策略开关**：`disabled` / `pass_through` / `validate_if_present` / `required` / `normalize`（README 3.4），按租户 + 目的地生效
- **Binding Mapper**：先做 MQTT binding（MQTT 3.1.1 元数据能力受限，需明确兼容策略），其余随 S5 协议补齐
- **转换报告**：目标协议无法表达的元数据必须显式标记损失，不得静默丢弃（README 4.1）
- **跨协议规则**：保留 `specversion / id / source / type` 与全部合法扩展；payload 字节不被无意的 JSON 反序列化改变；协议侧标识（offset / Pulsar Message ID / MQTT Packet Identifier）不得覆盖 CloudEvents `id`（ADR-005）
- **去重窗口**：按租户/目的地配置，键为 `source + id`，不默认永久去重
- **拒绝策略**：转换失败时提供明确拒绝 / 隔离 / 死信路径

### 5.2 Gate S3

- [x] README 11.2 全部测试项通过：缺失必需属性、错误类型、无效格式、扩展属性保留、未知扩展、时间格式、`data` 与 `data_base64` 互斥（`broker_event_SUITE` 31 例，2026-11-08；S5/S6 追加头通道往返后共 35 例）
- [x] Structured / Binary 正反向映射测试通过，跨协议往返测试通过并明确列出允许的非无损字段（`docs/protocol-compatibility.md` §4.3 损失清单；`cross_protocol_roundtrip_keeps_identity`）
- [x] 重复事件与重投递行为有测试覆盖（`duplicate_window_deduplicates` / `duplicate_is_off_by_default` / `duplicate_window_expires`；默认关闭时行为不变）
- [x] ACL 决策仅使用认证主体，未信任的事件属性无法影响授权（README 10.1）（`acl_does_not_trust_event_attributes`）
- [x] 转换失败路径不丢数据（有 DLQ 或隔离证据）（拒绝不 ACK + v5 `0x83` / 3.1.1 关闭；`quarantine_writes_a_durable_copy`；`mqtt_conn_SUITE` 2 例）

**结论：Gate S3 五项于 2026-11-08 全部通过**（全量 `rebar3 ct` 422/422、`dialyzer` 0 warnings、`xref` 76 条均为预期 unused-export）。

---

## 6. S4 — 集群与一致性

**目标**：实现分布式能力，本项目成本最高的阶段。

### 6.1 控制面

- **Mnesia 表**：`tenant` / `broker_user` / `acl_rule` / `topic_meta` / `queue_meta` / `binding_meta` / `subscription_meta` / `cluster_node` / `partition_meta` / `config_version` / `config_outbox`
- **配置更新**：版本号 + 事件通知 + 周期性对账
- **Outbox 模式**：配置提交后需向外部发布变更事件时使用，避免双写不一致（README 6.1）
- **Mnesia 边界**：不承担消息正文、每次 ACK、高频 Cursor 更新（ADR-002）

### 6.2 共识层

- **Metadata Raft Group**：分区 Owner、Epoch、复制成员、分区迁移状态
- **消息复制层**：按 S0.2 结论决定分组模型；本地数据面走批量追加，不将每个业务操作变为全局共识命令
- **失去多数派**：按配置停止或限制可靠写入
- **Fencing**：Epoch 变化后旧 Owner 必须被拒绝写入

### 6.3 Gate S4（README 11.3 全项作为验收清单）

- [x] 节点崩溃、网络分区、失去多数派、Leader 切换、分区迁移 —— `broker_cluster_dist_SUITE`（3 节点 `peer`）4/4：组形成/复制、Leader 故障切换、失去多数派、迁移后 Fencing；节点崩溃与 WAL/段清理由 S1 T14 与 S2-F 证据覆盖
- [x] 旧 Owner 的 Fencing 验证 —— `broker_cluster:authorize_append/2` 返回 `{error, {fenced, #{partition, expected_epoch, actual_epoch}}}`；`old_owner_is_fenced_after_migration` 用例
- [x] WAL 部分写入、刷盘失败、磁盘满、恢复中断、日志段清理 —— 沿用 S1 T14 崩溃矩阵（默认/零回退各 8/8）与 S2-F `wal_gc` 证据
- [x] **Producer ACK 与实际持久化/复制等级一致性**由测试证明 —— `replicated_commit` 仅在 `quorum = (N div 2) + 1` 个副本 fsync 后返回 `{ok, Offset}`；`broker_cluster_SUITE` 覆盖副本不足不 ACK
- [x] 慢消费者、热点分区、积压暴涨、背压恢复 —— 沿用 S2-G 背压/限流证据（整轮 permit、生产者过载断开、有界 batch）

**Gate S4 结论：✅ 通过（2026-11-08）。** 实现与证据见 [ADR-021](adr/021-cluster-control-plane-raft-and-fencing.md) 与 [`docs/design/s4-cluster-execution-plan.md`](design/s4-cluster-execution-plan.md) §5。

> **口径说明（Router 分区归属）**：ADR-010 §10.5 与验证段原本设想 S4 通过 `on_partition_change/2` 通知 Router，并在启动时拒绝未实现该 callback 的旧后端。S4 实际以 `broker_cluster`（ra 元数据 + `broker_cluster_cache`）承担归属，以 `broker_queue` 的 `append_guard` / `replicator` 钩子接入数据面与 fencing；`Destination → Partition` 是迁移前后不变的纯函数，Router 不需要感知归属变化。ADR-010 以「冻结后补充 S4」记录该取代关系，冻结文本未改；Gate S4 的各项验收不受影响。

---

## 7. S5 — 协议扩展

每个协议交付物 = **一份独立测试套件 + 能力矩阵的一行**（README 11.1）。顺序按"验证成本 / 客户端易得性"排列：

| 顺序 | 协议 | 首批范围 | 真实客户端（来自 S0.4 矩阵） |
|---|---|---|---|
| 1 | MQTT（已由 S1 建立） | S2 已补齐 QoS 0/1/2、Retain、Will、5.0 | Eclipse Paho、mosquitto |
| 2 | WebSocket | Broker 自有 JSON/二进制帧 API | 浏览器 + 自定义客户端 |
| 3 | NATS | Publish、Subscribe、Queue Group、Request/Reply | nats.go、nats.js |
| 4 | AMQP | Exchange/Queue/Binding、Publish/Consume/ACK | qpid proton、amqp091 |
| 5 | Kafka | Produce、Fetch、Metadata、Consumer Group | kafka-clients、librdkafka |
| 6 | Pulsar | P1 基础连通 → P2 消费语义 → P3 可靠性 → P4 扩展 | **官方 Pulsar Java Client（硬性要求，README 5.1）** |

每个协议同时交付：

- CloudEvents Binding Mapper 与正反向映射测试
- 协议级流控与异常帧处理
- 认证失败、断连恢复、连接中多命令交错测试
- 能力矩阵标记（已支持 / 部分支持 / 计划支持）

### Gate S5

- [x] 每个协议通过真实第三方客户端集成测试，无自编客户端互测 —— mqtt 10/10（paho+mosquitto）、ws 10/10（websocket-client）、nats 11/11（nats.go）、amqp 13/13（amqp091-go）、kafka 12/12（kafka-clients）、pulsar 8/8（官方 Java Client）；见 `docs/protocol-compatibility.md` §0 与 §4.5~§4.9
- [x] 各协议 Binding 的往返测试通过，转换损失项有明确清单 —— **MQTT**：ADR-020 冻结的正反向映射 + 显式损失报告（`broker_event_SUITE`，含 `cross_protocol_roundtrip_keeps_identity`）；**WS/NATS/AMQP/Kafka/Pulsar**：S6 补齐的协议中立 Binary Mode（`ce-*` 头 + `content-type` → `#broker_message.headers`），`to_headers/3` / `from_headers/3` 对五个目标各做正反向往返（`header_binding_roundtrip_for_all_targets`），损失清单见 `docs/protocol-compatibility.md` §4.10
- [x] 能力矩阵文档更新，覆盖 README 11.1 全部验证维度 —— `docs/protocol-compatibility.md` §2 能力矩阵 + §4.5~§4.9 每协议限制清单

> **口径说明**：第 2 项覆盖六个协议的 Binding 往返。MQTT 走 ADR-020 的 `mqtt_user_properties` 通道；其余五个协议走统一 `ce-*` 头通道（不是各协议标准 CloudEvents Binding 的逐字实现，非无损点已在 §4.10 列明）。

---

## 8. S6 — 生产化

### 8.1 安全

- 租户隔离、认证、ACL、TLS 与密钥轮换
- 限制消息体大小、事件属性数量、扩展属性长度、嵌套 JSON 深度（README 10.1）
- 指标防高基数：**不得**将任意 `source` / `subject` / `id` 作为 Prometheus 标签
- 定义非法事件、未知扩展属性、Schema 不匹配、编码失败的错误策略

### 8.2 运维

- 管理 API、配置审计
- 监控告警、备份恢复
- 滚动升级（协议与配置版本兼容窗口）、数据迁移
- 容量规划、完整压测报告、故障演练（GameDay）、运维手册

### 8.3 Gate S6

- [x] 安全审计通过（租户越权、ACL 绕过、事件属性越权三项专项检查）——`broker_security_audit_SUITE` 9 例；见 `docs/security.md`
- [x] 压测报告覆盖 README 11.4 全部维度——`docs/benchmarks/2026-11-09-s6-capacity.md`（含连接数、内存 vs 持久化、CloudEvents 开销、3 节点复制与恢复）
- [x] 故障演练记录：崩溃、分区、磁盘故障、慢消费者场景的实测恢复时间——`docs/benchmarks/2026-11-09-s6-gameday.md`（crash 3.956 s / disk 3.559 s / slow_consumer +42.8 MiB / partition 4/4）
- [x] 运维手册与告警规则交付——`docs/operations.md` + `config/alerts.yml`
- [x] CI 分层流水线：common test → 协议兼容 → chaos → performance——`.github/workflows/ci.yml`

---

## 9. S7 — 身份统一与事件绑定

**目标**：把 S6 之后遗留的两件事从「散落在文档角落的待办」变成有验收清单的正式阶段。两项交付均已于 2026-11-09 / 2026-11-10 落地。

S7 有两项交付：

1. **六个协议共用一张身份表**（2026-11-09 已完成，见 `docs/security.md` §2.1）。修复前只有 MQTT 走 `broker_security`，其余五种协议的租户来自协议字段或硬编码的 `t0`，客户端可以自称任何租户；现在六种协议都经 `broker_security` 的用户表解析凭据，租户一律来自匹配到的用户记录。
2. **各协议标准 CloudEvents Binding 的逐字结论**（2026-11-10 结案，见 §9.1）。结论不是「六个协议都已逐字实现」——**没有任何一个协议是本仓库按官方条文逐字实现的**；结论是逐协议说清「官方规范要求什么、本仓库做了什么、差在哪里」，避免文档继续暗示「还没做」或反过来暗示「已经一致」。

### 9.1 标准 CloudEvents Binding：逐协议结论（2026-11-10 结案）

判定依据是 CloudEvents 官方仓库的 binding 原文（`github.com/cloudevents/spec/tree/main/cloudevents/bindings`，逐份 grep 条文），**不以本表此前的旧表述为准**。官方目录只有六份文件——`amqp-protocol-binding.md`、`http-protocol-binding.md`、`kafka-protocol-binding.md`、`mqtt-protocol-binding.md`、`nats-protocol-binding.md`、`websockets-protocol-binding.md`（版本标记为 1.0.3-wip），**没有 Pulsar**，也没有除这六份之外的协议约定。下文引用均为该目录下的文件与节号，可逐条复核。

| 协议 | 官方条文要求 | 本仓库实现 | 结论 |
|---|---|---|---|
| **MQTT 5.0** | `mqtt-protocol-binding.md` §3.1：`Content Type` ← `datacontenttype`；其余属性逐个进 User Property，且 §3.1.3.1「CloudEvents attribute names **MUST be used unchanged**」——即 `specversion`/`id`/`source`/`type`，**不加任何前缀**；值取属性类型的规范字符串形式（§3.1.3.2） | User Property 用 `ce-specversion`/`ce-id`/…（`broker_event_codec:encode_binary/1` 生成 `<<"ce-", Name>>`），入站按 `ce-specversion` 判二进制模式（`broker_event_binding` 的私有函数 `has_ce_props/1`） | **非逐字**：键名多了 `ce-` 前缀，与规范的 MUST 相反；模式判定也不按 `Content Type` 前缀 |
| **MQTT 3.1.1** | 同一文件 §1.3：「With MQTT 3.1.1, the content mode is **always structured**」且 payload **MUST** 用 JSON 事件格式；3.1.1 无元数据通道，因此**不存在** binary mode | Structured Mode 逐字节支持（`to_mqtt/3` 的 structured 分支对 3.1.1 不写 `Content Type`，与规范一致）；另额外提供 Binary Mode，把无法承载的属性全列进 `report/5` 的 `losses` | **结构化方向合规**；Binary Mode 是规范之外的扩展（有显式损失报告，非静默丢弃） |
| **WebSocket** | `websockets-protocol-binding.md` §1.3「content mode is always structured」；§1.4/§1.5 用 `Sec-WebSocket-Protocol` 协商事件格式子协议，JSON 必须支持 `cloudevents.json`，消息用 Text 帧 | WS 端点与该子协议无关：是与 `cloudevents.json` 并列的 **Broker 自有应用层协议**（JSON/二进制帧，见 §4.5），上下文走 Binary Mode 的 `ce-*` 顶层键 | **未实现官方 Binding**，显式声明「自有协议」；官方只定义 structured + 子协议协商 |
| **NATS** | `nats-protocol-binding.md` §3.1.3.1：属性进 NATS header，名字加 **`ce-`（连字符）**前缀（`ce-specversion`、`ce-datacontenttype`…）；§3.1.3.2：值 **MUST** 按 RFC3986 percent-encode | 键名与规范**完全一致**（同一 `ce-` 前缀，含 `ce-datacontenttype`）；未做 percent-encoding | **键名一致、编码不合规**：header 值未按 §3.1.3.2 编码，含 `,`/`"`/空格的属性值在严格对端会失真 |
| **Kafka** | `kafka-protocol-binding.md` §3.2.3.1：属性逐个进 Record Header，前缀是 **`ce_`（下划线）**（`ce_specversion`、`ce_id`…），键与值均为字符串 | 前缀用 `ce-`（连字符） | **非逐字**：分隔符不同（`ce-` vs `ce_`） |
| **AMQP** | `amqp-protocol-binding.md` 只定义 **AMQP 1.0**（§1.2）：binary mode 把属性放进 **application-properties**，前缀 `cloudEvents_` 或 `cloudEvents:`（§3.1.3.1） | 实现的是 **AMQP 0-9-1**：属性在 basic properties 的 `headers` table，前缀 `ce-` | **规范不覆盖本实现**：0-9-1 没有官方 Binding，需先引入 AMQP 1.0 才有逐字实现对象 |
| **Pulsar** | 官方 bindings 目录**无此文件** | `ce-*` 进 Message properties | **无官方 Binding**：统一 `ce-*` 通道是本 Broker 的定义 |

**结论落地方式**（不是「都已逐字实现」）：

1. 六个协议共用的 `ce-*` 头通道是**本 Broker 的项目方言**，继续作为默认行为，`docs/protocol-compatibility.md` §4.10 如实标注每处与官方的差异，不再出现「与官方 Binding 一致」的表述。
2. 需要与官方互操作时，只能在对应协议上做逐字映射，且必须先解决上表的硬冲突：MQTT 5 的**去前缀**（与现有 `ce-` 通道互斥，需要按协议分流）、Kafka 的 `ce_` 分隔符、NATS 的 percent-encoding、WebSocket 的子协议协商、AMQP 的 1.0 迁移。
3. 这些逐字实现在本阶段**不立项**（会破坏六协议统一头通道与既有真实客户端套件），因此记为「已给出结论、不改实现」，而不是留成隐性待办。清单同步在 `docs/security.md` §12 与 `docs/architecture.md` §9。

### 9.2 Gate S7

- [x] 六个协议共用一张身份表，租户来自用户记录而非客户端——`broker_security_identity_SUITE` 10 例 + 五个协议套件的认证用例（WS 4、NATS 3、AMQP 3、Kafka 3、Pulsar 3）；见 `docs/security.md` §2.1
- [x] 匿名连接是部署决策（`require_auth`），且「握手里带不了凭据的协议」永不被要求
- [x] 每个协议的标准 CloudEvents Binding 有明确结论：逐字实现，或显式声明「无官方 Binding」——2026-11-10 逐份核对官方 binding 原文后结案，见 §9.1：**没有一个协议是逐字实现**；MQTT 5 前缀相反（规范 MUST 不加前缀）、Kafka 分隔符不同（`ce_` vs `ce-`）、NATS 键名一致但缺 percent-encoding、WebSocket 未实现子协议化 structured 绑定、AMQP 仅有 1.0 规范（本仓库是 0-9-1）、Pulsar 无官方 Binding。结论为「统一 `ce-*` 是本 Broker 定义，逐字实现不立项」
- [x] `docs/security.md` §12 与 `docs/architecture.md` §9 的遗留清单与实际一致（2026-11-09 核对：认证统一已从清单移除，标准 Binding 归入 S7 Gate）

---

## 10. S8 — MQTT 传输扩展（MQTT-SN / MQTT over QUIC / MQTT over WebSocket）

**目标**：在既有 MQTT 引擎之上补齐三种 MQTT 系传输，同时**不写第二个 MQTT 实现**。设计见 [`docs/design/s8-mqtt-sn-mqtt-over-quic-and-mqtt-over-ws.md`](design/s8-mqtt-sn-mqtt-over-quic-and-mqtt-over-ws.md)。

**做法**：S8-A 先把「传输」抽成 `mqtt_transport` 行为（`send`/`arm_once`/`close`/`decode_msg`）并抽 `broker_ws` 纯 RFC 6455 库；S8-B/C/D 各自实现一种前端。三种传输对 `mqtt_conn_fsm` 的关系不同，这正是设计要回答的部分：

- **S8-B MQTT over WebSocket**：同一 `mqtt_conn_fsm`（handle = WS 进程 pid），每连接两进程；
- **S8-C MQTT-SN**：**不复用** `mqtt_conn_fsm`（UDP 没有「一条会丢的连接」这个前提），单 socket 服务全部会话，只复用下层路由/队列/订阅；
- **S8-D MQTT over QUIC**：同一 `mqtt_conn_fsm`（handle = QUIC stream），比 TCP 多一层「连接在流之间存活」。

### 10.1 阶段表

| 子阶段 | 状态 | 产出 | 证据 |
|---|---|---|---|
| S8-A 传输底座 | ✅ 完成（2026-11-10，HEAD `28aa4c4`） | `mqtt_transport` 行为 + `mqtt_transport_tcp`；`broker_ws` 纯 RFC 6455 库；**顺带修好 MQTT over TLS**（此前从未真正工作） | `ws_frame_SUITE` 9、`ws_handshake_SUITE` 15、`ws_conn_SUITE` 22、`mqtt_conn_SUITE` 70、`mqtt_transport_tcp_SUITE` 10、`mqtt_tls_SUITE` 4；全量 702/702（46 套件） |
| S8-B MQTT over WebSocket | ✅ 完成（2026-11-10） | `broker_proto_mqtt_ws`，TCP 8083；两进程分层；子协议必须命中 `mqtt`/`mqttv3.1`/`mqttv3.1.1` 否则 400；仅 binary 帧（text → close 1003） | `mqtt_ws_conn_SUITE` 19；paho-mqtt 2.1.0 websocket **8/8**；顺带修好既有 `broker_proto_ws` 的 wss 握手（`ws_conn_SUITE` 23）；全量 722/722（47 套件） |
| S8-C MQTT-SN 1.2 | ✅ 完成（2026-11-10） | `broker_proto_mqtt_sn`，UDP 1884；单 socket 单 reader、会话按 `{IP,Port}` + `client_id` 双索引；27 种报文 / QoS −1~2 / Will / Retain / 三种 topic id / 休眠唤醒 / SEARCHGW+ADVERTISE；**不复用 `mqtt_conn_fsm`** | `mqtt_sn_codec_SUITE` 40 + `mqtt_sn_topics_SUITE` 21 + `mqtt_sn_conn_SUITE` 23 = 84；`mqtt-sn-tools` 0.0.7 **10/10**；抓到 codec 把 CONNECT 的 Will/CleanSession 读错位（bit 7/6 应为 3/2）的真实缺陷；全量 806/806（50 套件） |
| S8-D MQTT over QUIC | ✅ 完成（2026-11-11，HEAD `0fc9049`） | `broker_proto_mqtt_quic`，UDP 14567（默认关闭）；CN Draft 3 单流模式；ALPN 固定 `mqtt`；强制 TLS 1.3；流关闭 ≠ 连接关闭；quicer 走 `quic` profile 门控 | `mqtt_quic_transport_SUITE` 13 + `mqtt_quic_listener_SUITE` 4（默认）/ 10（`quic`）；EMQX `emqtt` 1.16.1 **8/8**；修 `active, 1` → `once` 与 cluster dist 的 `_build/test` 硬编码；全量 823/823（52 套件），`as quic ct` 827 passed + 2 skipped |

### 10.2 Gate S8

- [x] MQTT-SN：`mqtt-sn-tools` 真实客户端用例全绿，日志与 `report.json` 落盘——`test/protocol-compatibility/mqtt_sn/`，**10/10**
- [x] MQTT-SN：QoS2 与休眠/唤醒由仓内套件覆盖并有明确说明——`mqtt_sn_conn_SUITE`（QoS −1/0/1/2、休眠 + 新端点唤醒 + 积压、keepalive 判死）；第三方工具无 QoS2/无 Will/`PINGREQ` 不带 client id，能力边界已在 `docs/protocol-compatibility.md` §4.11 单列
- [x] MQTT over QUIC：`emqtt` 单流客户端用例全绿，ALPN `mqtt` 有握手证据——`test/protocol-compatibility/mqtt_quic/`，**8/8**；ALPN 由 `mqtt_quic_listener_SUITE:a_client_with_alpn_mqtt_can_handshake` 与非 `mqtt` 被拒两例钉死
- [x] MQTT over WebSocket：`paho-mqtt` websocket 传输用例全绿，子协议与 binary 帧有证据——`test/protocol-compatibility/mqtt_ws/`，**8/8**（另 1 例 raw framing 探针单列）
- [x] 三协议各一行能力矩阵 + 逐协议限制清单——`docs/protocol-compatibility.md` §2 与 §4.11（SN）/ §4.12（QUIC）/ §4.13（WS）
- [x] `rebar3 ct` 既有 673 例零回归；`as quic ct` 全绿；dialyzer/xref 干净——当前 **823/823（52 套件，零 FAILED / 零 Skipped）**；`rebar3 as quic ct` **827 passed + 2 skipped**（`mqtt_quic_transport_SUITE` 的两个「quicer 缺失」用例按设计 skip），零 FAILED
- [x] `rebar3 release` 与 `as quic release` 均装配成功
- [x] 文档同步：roadmap、architecture、operations、security、README、progress

**明确的非目标**：MQTT-SN over DTLS、QUIC 0-RTT、QUIC 多流（EMQX 私有扩展）、`permessage-deflate`。四项都写进 `docs/security.md` §12 与各自的 §4.x 限制表。

---

## 11. S9 — Agent 互操作协议接入层（A2A / MCP / ACP）

**目标**：在既有统一消息内核之上新增三个协议接入前端，把 Broker 扩展为 agent 间任务、事件与流式消息的可靠承载与网关；**首期以 A2A 为主线**（唯一真正的 agent↔agent 协议），MCP / ACP 作为配套承载面。协议整理、需求提炼与完整开发计划见 [`docs/design/s9-agent-protocols.md`](design/s9-agent-protocols.md)（§2 / §3 / §4）。

**定位**：与 S5 / S8 同构，按 ADR-001「协议适配与消息内核解耦」——各协议一个 `broker_proto_*` adapter，只依赖内核门面、彼此不引用，**不写第二套消息内核**；复用 S3 的 CloudEvents `ce-*` 通道、S6/S7 的 `broker_security` 身份表与 ACL、可观测最小集与 W3C Trace Context 门控，以及 ADR-007/013/014/015 的可靠性 / 游标 / retention / 重投递-DLQ-TTL。

**来源与边界**：A2A `1.0.0`、MCP `2026-07-28`、ACP v1 stable（v2 为草案）。严格说三者不都是「agent 之间」——A2A 是 agent↔agent，MCP 是 agent↔工具/数据，ACP 是编辑器↔编码 agent；共同底座是 JSON-RPC 2.0、版本/能力协商、传输层认证（payload 不带身份）、流式与异步长任务。agent 推理 / 工具执行、A2A gRPC/REST 绑定、ACP 远程传输（未定稿）、MCP `sampling`（已弃用）、各协议官方 CloudEvents Binding 逐字实现（S7 已结案「不立项」）均为非目标。

### 11.1 阶段表

| 子阶段 | 状态 | 产出 | 证据 |
|---|---|---|---|
| S9-0 不确定性收敛 | ✅ 已收敛（2026-11-11，文档结项，无代码） | 《S9-0 收敛报告》+ [ADR-025](adr/025-a2a-task-log-mapping.md)（Task → 内核映射）+ [ADR-026](adr/026-agent-adapter-front-end.md)（前端/控制面/边界）；OQ-1~OQ-10 全部收敛 | 收敛报告 §0 结论速览、§2 协议事实、§14 S9-A 入口条件 |
| S9-A 协议底座 | ✅ 已交付（2026-11-11） | 新建 `broker_proto_agent_rpc`（纯库：JSON-RPC 2.0 信封 / 错误码表 / `A2A-Version` 协商 / HTTP/1.1 帧 / SSE 帧 / 凭据 helper）与 `broker_proto_a2a`（app + 监督树，**默认 `listeners => []` 零端口**）；`SendMessage` echo、认证/ACL/版本/限额/错误模型全跑通；`require_auth` 默认 `true`、`false` 只允许回环绑定 | **CT 85 例 / 7 套件**（`agent_rpc_*` 6 套件 + `a2a_listener_SUITE` 16，全部 `port => 0`）；全量 **908/908、59 套件**（基线 823/52 零回归）；`dialyzer` 0 warning、`xref` 仅既有 unused-export；两种 release 均含新 app；`curl` **11 条**真实请求/响应见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.14 |
| S9-B A2A 核心 | ✅ 已交付（2026-11-12） | Agent Card（`broker_meta` 第 12 表 `agent_card`）+ 发现（`/.well-known/agent-card.json` ETag/304 / catalog `/agents`）+ `a2a_task` 状态机 + 事件溯源（`$a2a/task/<id>` 普通 `#broker_message{}`）+ `a2a_task_projection`/`a2a_task_shard`/`a2a_task_registry`/`a2a_task_recovery` + `SendMessage`/`GetTask`/`ListTasks`/`CancelTask`/`GetExtendedAgentCard` + boot 全量重放恢复 | **CT 952/952、62 套件**（基线 908/59 零回归；`a2a_task_SUITE` 11 / `a2a_event_SUITE` 6 / `a2a_task_projection_SUITE` 8，`a2a_listener_SUITE` 16→33、`broker_meta_SUITE` 10→12）；`dialyzer` 0 warning；`curl` **25 条**真实请求/响应（含重启后 boot replay 恢复同一 Task、异步模式 `SUBMITTED→CANCELED`）见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.15；官方 A2A SDK 客户端证据已在 S9-F 交付（`a2a-sdk 1.3.0`，见 §4.19） |
| S9-C 流式与异步 | ✅ 已交付（2026-11-12） | SSE 流（`a2a_stream`：`SendStreamingMessage`/`SubscribeToTask`，帧是完整 JSON-RPC Response，终态/中断态关流，`: ping` 心跳，`sse_max_duration_ms` 上限，不建 SubRef 不 pin retention）+ Push Notification Config 四方法（`broker_meta` 第 13 表 `push_config`，服务端生成 config id，行内不存密钥）+ 出站 webhook（`a2a_push`/`a2a_push_auth`/`a2a_push_worker`：两层 allowlist ∩ + pin IP + 禁 3xx + 只读状态行 + 64 KiB 上限；`X-A2A-Timestamp`/`Nonce`/`Task-Id`/`Config-Id` + 可选 HMAC `X-A2A-Signature`；`push_max_attempts` 次指数退避 + TTL；耗尽写 `$a2a/push/dlq/<tenant>`；cast 不阻塞终态） | **CT 973/973、63 套件**（基线 952/62 零回归；新套件 `a2a_stream_push_SUITE` 20 例 = stream 7 + push 5 + guard 8，`broker_meta_SUITE` 12→13）；`dialyzer` 0 warning；两种 release 均含新代码；`curl` **15 条** + 本地 webhook receiver 实收 POST（签名头齐全、失败重试 2 次后 DLQ 可读）见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.16 |
| S9-D MCP 承载 | ✅ 已交付（2026-11-12） | 新建 `broker_proto_mcp`（app + 监督树，`mcp_listener`（ranch）/ `mcp_conn`（HTTP per-conn loop）/ `mcp_route`（method → capability 门控）/ `mcp_discover`（能力发现）/ `mcp_dispatch`（传输无关协议层）/ `mcp_rpc`（HTTP 门禁 + 分派）/ `mcp_stream`（SSE/stdio 双 sink）/ `mcp_stdio`（newline 成帧 + 订阅子进程））；MCP 作为网关：原语透传到 `$mcp/<method>`，`server/discover`/`subscriptions/listen` 本地实现，不解释工具语义；SSE 流 + stdio 前端（日志强制 `standard_error`） | **CT 1015/1015、65 套件**（基线 973/63 零回归；新套件 `mcp_listener_SUITE` 32 + `mcp_stdio_SUITE` 10 = 42 例）；`dialyzer` 0 warning、`xref` 仅既有 unused-export；两种 release 均含新 app；`curl` **24 条** + stdio 6 帧驱动真实证据（HTTP 门禁矩阵、SSE progress/result、listen 通知、stdio stdout-only）见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.17；官方 MCP SDK 客户端证据已在 S9-F 交付（`mcp 2.3.0`，见 §4.17.9） |
| S9-E ACP 前端 | ✅ 已交付（2026-11-12） | 新建 `broker_proto_acp`（app + 监督树，`acp_transport` 行为 + `acp_port` 生产子进程传输 + `acp_fake_transport` 测试态 + `acp_frame` 分帧/信封 + `acp_policy` 权限裁决 + `acp_turn` turn 折叠 + `acp_session` 纯状态机 + `acp_event` 三目的地 + `acp_agent` 每连接主循环）；**Broker 作 ACP Client、agent 是本地子进程**：主动发 `initialize`/`session/new`/`session/prompt`，实装 `session/request_permission`（默认拒绝 + allowlist + 超时 + 每次审计）、`session/cancel` 转发、`session/update` 折叠为 turn 投影（含 `stopReason`）；`fs/*`/`terminal/*`/`elicitation/*` 回 `-32601` 但保持会话；prompt 经 `$acp/in/<agent>` 异步回读、读者按 destination 过滤；仅 stdio、无 listener | **CT 1062/1062、68 套件**（基线 1015/65 零回归；新套件 `acp_frame_SUITE` 14 + `acp_policy_SUITE` 16 + `acp_agent_SUITE` 17 = 47 例）；`dialyzer` 0 warning、`xref` 仅既有 unused-export；两种 release 均含新 app；假 agent 走**生产 `acp_port` 传输**六场景（handshake/plain/permission-allow/fs-reject/cancel/permission-deny）+ **11 帧** client→agent 原文见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.18.5；官方 ACP SDK Agent 侧证据已在 S9-F 交付（`agent-client-protocol 1.0.0` + wire 修复，见 §4.18.8） |
| S9-F 一致性收口 | ✅ 已交付（2026-11-12） | 能力矩阵与限制清单收口（§2 补 A2A 行、S9-F 官方 SDK 证据分节 §4.17.9 / §4.18.8 / §4.19）；安全审计（`docs/security.md` §12.1 三协议 18 条明确未实现项）；压测与容量报告（`docs/benchmarks/2026-11-12-s9f-capacity.md` + 三份 JSON）；运维（`test/protocol-compatibility/s9f/` harness + README）；文档同步（protocol-compatibility / security / roadmap / README / progress）；ADR-025/026 定稿说明；**修复官方 SDK 暴露的 ACP wire 缺陷**（`acp_policy:wire/1` 嵌套 `outcome`） | **CT 1063/1063、68 套件**（基线 1062 零回归 + `acp_policy_SUITE` 新增 `wire_result_is_nested` 1 例）；`dialyzer` 0 warning；**三协议官方 SDK 真实客户端证据**落盘（MCP `mcp 2.3.0` 三阶段 / ACP `agent-client-protocol 1.0.0` 五场景 + 7 帧 / A2A `a2a-sdk 1.3.0` 六步）见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.17.9/§4.18.8/§4.19 与 [`test/protocol-compatibility/s9f/`](../test/protocol-compatibility/s9f/)；容量见 [`docs/benchmarks/2026-11-12-s9f-capacity.md`](benchmarks/2026-11-12-s9f-capacity.md) |

### 11.2 Gate S9（与设计文档 §4.3 同一份清单；逐项验收细节随 S9-A 落地补齐，S9-0 已冻结 Entry 条件见[收敛报告](design/s9-0-convergence-report.md) §14）

- [x] 三协议各一份真实第三方客户端证据落盘 `test/protocol-compatibility/s9f/`（MCP `mcp 2.3.0` 三阶段、ACP `agent-client-protocol 1.0.0` 五场景、A2A `a2a-sdk 1.3.0` 六步），并各有一行能力矩阵 + 逐协议限制清单（§2 三行 + §4.17.9/§4.18.8/§4.19 + `docs/security.md` §12.1）
- [x] Task 状态机与终态不可变有自动化测试，含崩溃恢复与可靠性等级逐档证明（**S9-B/S9-E，2026-11-12**：`a2a_task_SUITE` 11 例 + `a2a_task_projection_SUITE` 8 例 + `a2a_event_SUITE` 6 例；`a2a_task_recovery` 走 boot 全量重放恢复同一 Task（§4.15.6 `curl` 重启后取回）；ACP 侧 `acp_session` 纯状态机 17 例 + `acp_agent` 17 例，终态 `gone`/`refusal` 由拒绝路径置位（§4.18.1）
- [x] 认证接六协议统一身份表；`401`/`403` 与 ACL 越权专项用例通过（**S9-A/S9-C/S9-D，2026-11-11~12**：`require_auth` 默认 `true`，`false` 只允许回环绑定；MCP 门禁矩阵含 `401`/`403` 与 ACL 越权（§4.17.2 第 8 步 + §4.17.6 #12/#18）；A2A push 的 SSRF/签名/防重放专项见 §4.16.6 #11/#12）
- [x] Push Notification 的 SSRF 防护、签名验真、防重放专项用例通过（**S9-C，2026-11-12**：`a2a_stream_push_SUITE` 的 `guard` 组 8 例覆盖私网/空白名单/越权 host/非 https/重定向拒绝、`allow_private` 放行、HMAC 头校验、未配置 scheme 拒绝；`curl` §4.16.6 #11/#12 实测投递期 `guard_refused`，真实 webhook receiver 验得 `X-A2A-Signature`）
- [x] 既有 `rebar3 ct` 零回归（**S9-F 后基线 1063/1063、68 套件** = S9-E 后 1062/1062 零回归 + `acp_policy_SUITE` 新增 1 例 `wire_result_is_nested`；中间档：S9-D 后 1015/1015、65，S9-C 后 973/973、63，S9-A 后 908/908、59，S9-B 后 952/952）；dialyzer / xref 干净；`rebar3 release` 装配成功
- [x] 压测 / 容量报告落盘，数字全部来自实测（**S9-F，2026-11-12**：[`docs/benchmarks/2026-11-12-s9f-capacity.md`](benchmarks/2026-11-12-s9f-capacity.md) + 三份 JSON；MCP `mcp 2.3.0` 顺序 30.1 ops/s·p50 30.7ms / 并发 16 79.8 ops/s·p50 183.6ms；A2A `a2a-sdk 1.3.0` 顺序 62.3 / 并发 16 150.3 ops/s；ACP 官方 SDK agent 顺序 113.2 / 并发 4 105.9 ops/s；**tmpfs + `require_durable_fs => false` 的证据节点前提已如实标注，不声称 ext4 持久化性能**）
- [x] S9 ADR 定稿；roadmap / architecture / operations / security / README / progress / protocol-compatibility 同步（**S9-F，2026-11-12**：ADR-025/026 定稿说明见 [`docs/design/s9-f-execution-plan.md`](design/s9-f-execution-plan.md) §落地偏差；roadmap §11 状态口径 + Gate S9 全勾；`docs/protocol-compatibility.md` §2 补 A2A 行 + §4.17.9/§4.18.8/§4.19；`docs/security.md` §12.1；README 状态行；`progress.md`；architecture/operations 引用 S9-F harness）
- [x] 非目标与裁剪项在能力矩阵中逐行留痕（**S9-F，2026-11-12**：§2 三协议行的「已知限制 / 转换损失」列 + `docs/security.md` §12.1 三协议 18 条明确未实现项 + §4.17.9 B 段「`does-not-exist` 透传成功是 R-B1 的设计而非缺陷」）

**状态口径**：**S9-0 已以文档形式结项（2026-11-11），S9-A 已交付（2026-11-11），S9-B 已交付（2026-11-12），S9-C 已交付（2026-11-12），S9-D 已交付（2026-11-12），S9-E 已交付（2026-11-12），S9-F 已交付（2026-11-12）**——`docs/design/s9-agent-protocols.md` §4.4 的 OQ-1~OQ-10 已收敛，结论落在[《S9-0 收敛报告》](design/s9-0-convergence-report.md) 与 ADR-025/026；S9-A 的代码与证据记录在 [`docs/design/s9-a-execution-plan.md`](design/s9-a-execution-plan.md)（DoD 全勾选 + 5 条落地偏差 + 证据快照），S9-B 的在 [`docs/design/s9-b-execution-plan.md`](design/s9-b-execution-plan.md)（DoD 全勾选 + 7 条落地偏差 + 证据快照），S9-C 的在 [`docs/design/s9-c-execution-plan.md`](design/s9-c-execution-plan.md)（DoD 全勾选 + 5 条落地偏差 + 门禁实测表），S9-D 的在 [`docs/design/s9-d-execution-plan.md`](design/s9-d-execution-plan.md)（DoD 全勾选 + 13 条落地偏差 + 门禁实测表），S9-E 的在 [`docs/design/s9-e-execution-plan.md`](design/s9-e-execution-plan.md)（DoD 全勾选 + 8 条落地偏差 + 真实端口证据 + 门禁实测表），**S9-F 的在 [`docs/design/s9-f-execution-plan.md`](design/s9-f-execution-plan.md)**（DoD 全勾选 + 落地偏差记录 + 证据快照）；S9-F 交付时点的全量 `rebar3 ct` 为 **1063/1063、68 套件**（S10-A 交付后当前为 **1108/1108、71 套件**，见 §12.1）。**S9 全部子阶段已收口**：Gate S9 的「三协议真实第三方客户端证据」由 S9-F 用官方 SDK 补齐（§4.17.9/§4.18.8/§4.19），「压测/容量报告」落 `docs/benchmarks/2026-11-12-s9f-capacity.md`，「非目标逐行留痕」在 `docs/security.md` §12.1 与能力矩阵；`docs/security.md` §12.1、`docs/protocol-compatibility.md` §2 与 README 状态行已由 S9-F 统一更新。

---

## 12. S10 — WebRTC 信令与 ICE 接入（已收口：S10-D 于 2026-11-14 全部交付）

**目标**：在既有统一消息内核之上，新增 WebRTC **信令接入前端**与 **STUN/TURN ICE 辅助服务**，把 Broker 扩展为实时媒体会话的可信信令中继与 NAT 穿越辅助；**媒体面不做**。协议整理（调研事实）、需求提炼与完整开发计划见 [`docs/design/s10-webrtc-signaling.md`](design/s10-webrtc-signaling.md)（§2 / §3 / §4）。

**S10-0 文档**：[`docs/design/s10-0-convergence-report.md`](design/s10-0-convergence-report.md)（OQ-1~OQ-10 收敛结论 + 反证点）与 [`docs/design/s10-execution-plan.md`](design/s10-execution-plan.md)（任务拆分 / 测试矩阵 / 证据计划 / 端口·配置·依赖表 / DoD / 门禁实测表 / 落地偏差记录）。**ADR-028/029 已于 2026-11-13 签认落盘**（[`docs/adr/028-...`](adr/028-webrtc-signaling-kernel-boundary.md) / [`029-...`](adr/029-ice-component-and-port-matrix.md)）；**S10-A 与 S10-B 同一天交付**，**S10-C 于 2026-11-14 交付**，执行计划已回填实测数字与偏差记录（S10-A 13 条、S10-B 12 条、S10-C 13 条）。

**调研来源**：[`lambdaclass/webrtc-server`](https://github.com/lambdaclass/webrtc-server)（`master`，Erlang/OTP；Cowboy WSS 信令 + `processone/stun` STUN/TURN）。该仓库只覆盖**信令面**（房间 + JSON 事件转发）与 **ICE 面**（UDP 3478 / TURN），媒体（RTP/RTCP/DataChannel）为浏览器 P2P，不经服务端。设计文档 §2 逐字整理了其报文、配置、源码缺陷（README 与源码不一致、跨房间 `to` 会令 handler 崩溃等 14 条），§3 把它们映射为候选需求。

**定位**：与 S5 / S8 / S9 同构，按 ADR-001「协议适配与消息内核解耦」——一个 `broker_proto_*` adapter + 一个与内核解耦的 ICE 组件，只依赖内核门面与既有门面能力，**不写第二套消息内核**；复用 S8-B 的 `broker_ws`（RFC 6455）/ ranch 装配、S6/S7 的 `broker_security` 身份表与 ACL、S3 的 CloudEvents `ce-*` 通道、ADR-016 可观测最小集与 W3C Trace Context 门控。

**来源与边界**：首期对齐仓库的 **1:1 房间**假设；信令为**瞬时转发、默认不落盘**（持久化边界由 S10-0 以 ADR 冻结），不建 SubRef cursor。非目标：SFU/MCU/转码/录制、DataChannel Broker 内终结、TURN over TLS 5349 全套 / TURN over TCP / ICE-lite / Trickle ICE 全套优化、多人房间规模化选路、引入 Cowboy 替换 ranch、各协议官方 CloudEvents Binding 逐字实现（S7 已结案「不立项」）。

### 12.1 阶段表

| 子阶段 | 状态 | 产出 | 证据 |
|---|---|---|---|
| S10-0 不确定性收敛 | ✅ **已交付（2026-11-13）** | [`s10-0-convergence-report.md`](design/s10-0-convergence-report.md)（OQ-1~OQ-10 全收敛 + 风险反证点 + S10-A 入口条件）、[`s10-execution-plan.md`](design/s10-execution-plan.md)（S10-0~D 任务拆分 / 测试矩阵 / 证据计划 / 端口·配置·依赖表 / 风险回退；S10-A 交付后已回填实测门禁表与偏差记录）与 **ADR-028/029 签认落盘**（[`adr/028`](adr/028-webrtc-signaling-kernel-boundary.md) 信令面边界：进程直投、无 `#broker_message{}`、无 cursor/retention、ACL 的 destination 仅模式主体；[`adr/029`](adr/029-ice-component-and-port-matrix.md) ICE 组件：独立 app、3478/UDP + relay 段、5349/TCP/TLS 不做） | 文档 + ADR + **[`spikes/s10_0_ws_signal/`](../spikes/s10_0_ws_signal/REPORT.md) spike** 交付（10 条 eunit 全绿）。**spike 结论**：`ranch_tcp` 与 `ranch_ssl` 共用一份连接模块（101 响应都 164 字节、wss 走到 TLSv1.3）；子协议缺失 → 400；文本 `ping` 与 opcode 9/10 并存；binary → close 1003；`to` 进程直投且 SDP 字节不变；`peer_id` 服务端铸造。**入口条件已齐，S10-A 已在同一天交付** |
| S10-A 信令前端底座 | ✅ **已交付（2026-11-13）** | 新 app `apps/broker_proto_webrtc/`（5 个 src）：`broker_proto_webrtc.app.src`（依赖账本，**不含 `broker_core`**）、`_app`（`validate/0` 六类启动门控）、`_sup`（仅 listener）、`webrtc_listener`（`ranch_protocol`，直接返回连接 gen_server pid）、`webrtc_conn`（每连接一 gen_server：握手 → 认证窗口 → 帧循环）。复用 `ws_handshake`/`ws_frame`，**不写第二份 RFC 6455**；净新增运行时依赖 0；`listeners => []` 出厂零端口 | CT **45 例 / 3 套件全绿**（`webrtc_conn_SUITE` 27：握手 4 / 认证 8 / 帧 10 / 超时 4 / TLS 1，全部真实 socket；`webrtc_boundary_SUITE` 6：ADR-028 §D7 源码级守卫 + 依赖账本；`webrtc_validate_SUITE` 12：启动门控）；全量 **1108/1108、71 套件**（基线 1063/68 零回归）；`dialyzer` 0 warning；`xref` 新 app 只剩 1 条预期告警（`validate/0` 仅供测试调用，同 `broker_proto_acp_app:validate_agents/1`）；`rebar3 release` 与 `rebar3 as quic release` 均装配成功且 `lib/` 含 `broker_proto_webrtc-0.1.0`；出厂 `sys.config` 下 `validate: ok`、`listeners: []`。落地偏差 13 条（含**修掉一个出厂启动缺陷**：`require_auth` 误读 `broker_security` 的协议名列表）见 [`s10-execution-plan.md`](design/s10-execution-plan.md) §8；未实现项见 [`security.md`](security.md) §12.2 |
| S10-B 房间与信令内核 | ✅ **已交付（2026-11-13）** | 新增 5 个 src：`webrtc_room_registry`（`phash2(Room,N)+1` 分片 supervisor + 每分片 protected ETS）、`webrtc_room_shard`（join/leave/sweep/monitor，广播在持锁期内扇出）、`webrtc_signal`（五类事件构造）、`webrtc_dispatch`（`deliver/3` + `relay/3`，`to` 进程直投）、`webrtc_server`（`peers/1`/`publish/2,3`/`send/3,4`）；改造 `webrtc_conn` 加入房间、`to` 转发、分片重组、close 回显 | CT **54 例 / 4 套件**（`webrtc_signal_SUITE` 13 / `webrtc_room_SUITE` 14 / `webrtc_route_SUITE` 14 / `webrtc_acl_SUITE` 13）+ `webrtc_conn_SUITE` 扩 4 + `webrtc_boundary_SUITE` 6→9；全量 **1169/1169、75 套件**；`dialyzer` 0 warning；`xref` 265 条全部 unused-export；两份 release 装配成功。ACL join 拒 → `unauthorized`+1008、relay 拒 → `invalid_message`；未知/跨房间 `to` 同形为 `invalid_message`（避免存在性预言机） |
| S10-C ICE / STUN / TURN | ✅ **已交付（2026-11-14）** | 新 app `apps/broker_ice/`（7 个 src）：`broker_ice.app.src`（依赖账本，**不含 `ranch` / `broker_queue` / `broker_proto_webrtc`**）、`broker_ice_app`（`config/0` 单点解析 + 四类启动拒绝）、`broker_ice_sup`（`one_for_all`；`enabled => false` 时零子进程）、`turn_allocation_sup`（`one_for_one` + 每 allocation 一条 `temporary` child spec，不用已废弃的 `simple_one_for_one`）、`broker_ice_udp`（唯一 socket owner + 5-tuple 索引 + relay 端口环绕分配）、`stun_codec`（**手写** STUN 编解码：20 字节头 / `XOR-MAPPED-ADDRESS` / `MESSAGE-INTEGRITY` SHA-1 长期凭据 / `ERROR-CODE` / `FINGERPRINT` / `UNKNOWN-ATTRIBUTES`）、`turn_auth`（无状态 nonce + `broker_security:long_term_key/2`）、`turn_allocation`（每 allocation 一进程：`Allocate`/`Refresh`/`CreatePermission`/`ChannelBind`/`ChannelData`/`Send`/`Data`，仅 UDP）。**不引入 `stun` hex 包**（避免 `fast_tls` + `p1_utils`），净新增运行时依赖 0 | CT **72 例 / 4 套件全绿**（`stun_codec_SUITE` 21 / `turn_auth_SUITE` 16 / `stun_server_SUITE` 13 / `turn_allocation_SUITE` 22，全部真实 UDP socket 且 `port => 0`）；全量 **1241/1241、79 套件**（S10-B 基线 1169/75 零回归）；`dialyzer` 0 warning；`xref` 只剩 unused-export（本 app 20 条，均为测试/运维入口）；`rebar3 release` 装配成功且 `lib/` 含 `broker_ice-0.1.0`；出厂姿态实测 `validate/0 → ok`、`config/0 → {ok, #{enabled => false}}`、监督树空、3478/UDP 仍可被 `gen_udp:open/2` 拿到（零 socket）。落地偏差 13 条（含**修掉三个实现期缺陷**：无 `MESSAGE-INTEGRITY` 的包被判 400 导致所有 TURN 首包失败、错误响应恒用 `binding` method 且带无法验证的 integrity 导致 allocation 崩溃、`Refresh(0)` 的 `{stop,...}` 被当状态存下留下僵尸 allocation 占端口）见 [`s10-execution-plan.md`](design/s10-execution-plan.md) §8 |
| S10-D 安全与一致性收口 | ✅ **已全部交付（D.1–D.8，2026-11-14）** | D.1 真实第三方客户端证据：`test/protocol-compatibility/s10/`（aiortc 1.13.0 三段全 PASS——裸 UDP STUN Binding 手工解码、两 peer `connected` + DataChannel 往返 + 18 个 srflx、TURN Allocate 落在 relay 段且错凭据 0 候选）。D.2 不落盘运行时证明：`run_no_persist.sh` 完整 1:1 通话后 `offsets`/`wal_bytes`/`.cursors` 三不变（117→117、`moved: []`），带两条负控。D.3 安全专项：8 个 CT 冻结用例钉住行为探测结论（信令 +6、ICE +2），含一处如实留痕的握手前无读超时缺口与三处不可达边界。D.4 可观测：`webrtc_conn`/`turn_allocation` 结构化脱敏日志（`room`/`peer_id`/`bytes`，永不记 `data`/口令/SDP），`broker_metrics` 冻结键集不扩容，日志脱敏有 CT 断言。D.5 更新 §2 能力矩阵两行口径 + 追加 §4.23 S10 能力/限制清单与 ADR-028/029 一致性；`docs/security.md` §12.2/§12.3；`docs/operations.md` 端口/防火墙表 + 日志说明；D.8 在 §4.23.5 把 §1.3 全部 9 项非目标 + R-I6 点名 5 项逐行留痕（13 行）。D.6 压测/容量：[`docs/benchmarks/2026-11-14-s10-capacity.md`](benchmarks/2026-11-14-s10-capacity.md) + 15 个原始 JSON〔14 信令 + 1 ICE〕（`bench/results/`）。信令 32 连接并发 1498.7/s（p50 1.6 ms）、顺序 46/s（p50 1.4 ms）、速率扫描 10–500/s + 不限速；ICE allocation 顺序 50/50（p50 893 µs）+ 并发 12/12（p50 3.2 ms，max_allocations=16 内）；relay ChannelData 突发 5000 帧 0.77 送达（~5.2k datagrams/s、1.28 MB/s，如实标出无流控的丢包）。**过程中发现并修复真实缺陷**：`turn_allocation:forward_to_peer/4` 返回 `ok` 污染 gen_server state，relay 每次分配只中继一帧就 `badrecord` 崩溃（CT 只发一帧未暴露），已修 + 回归用例 `consecutive_channel_data_frames_all_relay`（`turn_allocation_SUITE` 25/25）。D.7 文档定稿 + ADR-028/029「S10-D 定稿说明」（冻结文本不改）+ 零回归全量复跑：`rebar3 ct` **1251/1251、79 套件、零 FAILED、零 Skipped**；`dialyzer` 0 warning；`xref` 285 条全 unused-export；`rebar3 release` 装配成功 | 见 [`s10-execution-plan.md`](design/s10-execution-plan.md) §1、§2.4、§7、§8；原始 JSONL（`stun_evidence` / `webrtc_signaling` / `turn_evidence` / `no_persistence`）在 `test/protocol-compatibility/s10/`，容量 JSON 在 `test/protocol-compatibility/s10/bench/results/` |

### 12.2 Gate S10（与设计文档 §4.3 同一份清单）

- [x] 一份**真实第三方客户端**证据落盘 `test/protocol-compatibility/`：浏览器 `RTCPeerConnection` 完成 offer/answer/candidate 全时序 + STUN/TURN 连通性；一行能力矩阵 + 逐项限制清单 — **客户端证据已由 D.1 落盘**（`test/protocol-compatibility/s10/`：裸 UDP STUN + aiortc 信令/DataChannel/srflx + aiortc TURN Allocate，三段全 PASS）。**诚实口径**：第三方实现是 aiortc **不是浏览器**（环境无 headless Chromium，已如实标注）；**能力矩阵 + 逐项限制清单已由 D.5 收敛**（`docs/protocol-compatibility.md` §2 两行 + §4.23 能力/限制清单 + ADR-028/029 一致性），**§1.3 非目标 + R-I6 裁剪项逐行留痕已由 D.8 补齐**（§4.23.5，13 行），本项勾选
- [x] 信令「瞬时转发、不落盘」口径由 ADR 冻结并有测试证明（无 SubRef cursor、不写 `.cursors`）— 冻结（ADR-028 §D1/D2）+ **源码级守卫**（`webrtc_boundary_SUITE` 断言无 `broker_queue:`/`broker_router:`/`#broker_message{}`/`.cursors`）+ **运行时实测（D.2，2026-11-14）**：一个 VM 里起 WAL 与活的 `broker_subscription`，seed 一条 → 完整 1:1 aiortc 通话 → `offsets`/`wal_bytes`/`.cursors` 三不变，两条负控证明检测器可证伪，本项勾选
- [x] 五类服务器事件的广播集合与线格式有自动化测试钉死 — **已由 S10-B 完成**：`webrtc_signal_SUITE`（constructors 6 + broadcast 7）+ `webrtc_room_SUITE` 的 lifecycle 组钉死 `joined`/`left` 的广播集合与 `unauthorized`/`invalid_message` 无 `data`，本项勾选
- [x] 认证接六协议统一身份表；`unauthorized` / ACL 越权 / 跨房间 `to` / 未知 `peer_id` 专项用例通过且 handler 不崩溃 — **认证已接**（`webrtc_conn` → `broker_security:authenticate_conn/1`）；**ACL / 跨房间 / 未知 `peer_id` 已由 S10-B 补齐**（`webrtc_acl_SUITE` 13 + `webrtc_route_SUITE` 14，拒绝一律 `invalid_message`、连接不崩溃；未知与跨房间响应逐字节相同），本项勾选
- [x] STUN/TURN 认证接身份表、凭据轮换、日志脱敏专项用例通过；端口矩阵与防火墙要求写入运维文档 — **认证已接**（`turn_auth` → `broker_security:long_term_key/2` + `authorize/2`，同一张 `users` 表；`turn_auth_SUITE` 16 例含「口令与派生 key 不进日志」带 probe 的断言）；**凭据轮换 = 改用户记录 + 客户端 `Refresh` 重认证**（无凭据缓存层，`a_refresh_keeps_the_allocation_alive` 覆盖）；**端口矩阵与防火墙已写入 [`docs/operations.md`](operations.md)**（3478/UDP + relay 段 + 窄区间 + 显式「只开 UDP」）。**aiortc 侧的真实客户端证据已由 D.1 交付**（非浏览器）；**D.4 追加 ICE/信令侧结构化脱敏日志**（`docs/security.md` §12.3 第 7 条 / §12.2 第 5 条，`turn_auth_SUITE:no_password_or_key_reaches_the_log` 覆盖），本项勾选
- [x] 既有 `rebar3 ct` 零回归（**1251/1251、79 套件**，2026-11-14 S10-D 收尾复跑；S10-C 基线 1241/79、S10-B 交付后 1169/75、S10-A 交付后 1108/71、开工基线 1063/68，2026-11-12 S9-F 收尾；设计稿 §4.3 冻结原文写的 823/823、52 套件是 2026-11-11 写稿时的快照）；dialyzer / xref 干净；`rebar3 release` 装配成功 — **S10-A / S10-B / S10-C / S10-D 均已实测通过（见 §12.1）**，本条已勾选
- [x] 压测 / 容量报告落盘，数字全部来自实测 — **已由 S10-D D.6 完成**（2026-11-14）：[`docs/benchmarks/2026-11-14-s10-capacity.md`](benchmarks/2026-11-14-s10-capacity.md) + 15 个原始 JSON（14 信令 + 1 ICE）；信令 32 连接并发 1498.7/s（p50 1.6 ms）、速率扫描 10–500/s；ICE allocation 顺序 p50 893 µs / 并发 12 路 p50 3.2 ms；relay ~5.2k datagrams/s（0.77 送达如实标出）；含修复 `turn_allocation` relay 单帧崩溃缺陷
- [x] S10 ADR 定稿；roadmap / architecture / operations / security / README / progress / protocol-compatibility 同步 — **已由 S10-D D.7 交付（2026-11-14）**：[`ADR-028`](adr/028-webrtc-signaling-kernel-boundary.md) 与 [`ADR-029`](adr/029-ice-component-and-port-matrix.md) 各加「S10-D 定稿说明」批注（**冻结文本 D1~D8 / D1~D6 一字未改**）；`docs/architecture.md` 升 v1.4（§1 目录树、§3.1 app 表、§5 env 表、§9 延期表、§10 证据口径）；`docs/operations.md` §9 追加 WebRTC/ICE 容量基准段；`README.md` 状态行、`progress.md`、本文件 §12、`docs/protocol-compatibility.md` 同步
- [x] 非目标与裁剪项在能力矩阵中逐行留痕 — **已由 D.8 交付**：`docs/protocol-compatibility.md` §4.23.5「非目标与裁剪项逐行留痕」表 13 行，覆盖 §1.3 全部 9 项非目标（媒体面 / SCTP 终结 / 持久化进队 / W3C 全兼容承诺 / TURN over TCP·DTLS / 5349·TLS / ICE-lite / Trickle ICE / IPv6 / 多路房间 / 官方 CloudEvents / Cowboy·ranch / OTel·审计·KMS）与 R-I6 点名 5 项，每行标「首期不做」口径与落点，与 §2 两行限制列交叉引用

**状态口径**：**S10-0、S10-A、S10-B 已交付（2026-11-13），S10-C 已交付（2026-11-14），S10-D 已全部收口（2026-11-14，D.1–D.8 全部交付）**；五类事件广播集合、ACL/跨房间/未知 `peer_id`、STUN/TURN 认证与脱敏、能力矩阵、非目标留痕、不落盘、压测/容量、ADR 定稿、零回归全量复跑**九项全部实测并勾选**，Gate S10 无剩余项。S10 排在 S9 之后（S9 已于 2026-11-12 收口）。S10-A/B 落地后，`README`/`progress.md`/`architecture.md` 的状态行与 `docs/operations.md` 端口表写入 `broker_proto_webrtc`（app 随 release 装配、**出厂 `listeners => []` 零端口**、示例配置 8084）；**S10-C 落地后同一批文档写入 `broker_ice`（app 随 release 装配、出厂 `enabled => false` 零 socket、3478/UDP + relay 49152-65535 均为「开了才占」的端口）**。**S10-D D.4 落地后 `docs/operations.md` §1.6/§1.7 追加脱敏日志排查说明；D.5 落地后 `docs/protocol-compatibility.md` §2 两行与 §4.23 收敛 S10 能力/限制清单；D.6 落地容量报告与 15 个原始 JSON（14 信令 + 1 ICE）；D.7 落地 ADR 定稿说明与全量文档同步（全量 CT 1251/1251、79 套件）**。8084 仍是「未开的示例端口」。

---

## 13. S11 — 协议候选池（下一阶段，立项规划）

**目标**：对 14 个 Erlang/OTP 网络协议仓库做筛选，**不是把 14 个协议一起实现**。按「协议整理（调研事实）→ 需求提炼（推导）→ 开发计划（建议）」三段式，每个仓库一份立项稿（9 份深挖 + 5 份索引级），加一份总览；S11-0 收敛出「立项 / 归并 / 参考 / 不做」四类结论并以 ADR 冻结。总览与全表见 [`docs/design/s11-protocol-candidates.md`](design/s11-protocol-candidates.md)（§1 候选池全表、§3 优先级结论、§4.4 OQ-1~OQ-9）。

**调研范围**：CoAP、LoRaWAN、STUN/TURN、DNS 权威、mDNS、DNS-SD/Bonjour、DHT ×2、LAN beacon、SIP ×3、MTProto Proxy、APNs。**深挖 9 个 IoT/UDP 类**（源码级：依赖版本、behaviour、配置、线格式、缺陷清单）；**索引级 5 个**（SIP 三仓与代理 / 出站类，§2 明确标「仅索引级、待深挖」）。

**定位**：与 S5 / S8 / S9 / S10 同构，按 ADR-001「协议适配与消息内核解耦」——**14 个候选没有一个需要新的消息内核抽象**。统一复用 S3（`ce-*` 通道）、S4（Metadata Raft / Membership / Fencing，**不得被 DHT / mDNS / DNS 发现替代**）、S6/S7（`broker_security` 身份表 / ACL / TLS）、S8（UDP 前端与 `broker_ws` 装配）、ADR-007/013/014/015（可靠性 / 游标 / retention / 重投递）。

**边界与非目标**：不写第二套消息内核；不替代 S4 成员管理；不把完整服务器（`lorawan-server` / `nksip` / `yxa` / `erldns` / `dhtcrawler`）照搬成 `broker_proto_*`；不把 CoAP CON/ACK、LoRaWAN FCnt、MQTT-SN QoS 混为同一可靠性等级；不引入 `avahi-daemon` 等外部守护进程（ADR-016 取舍）；不引入 `gproc` 作 Broker pub/sub；不开 `MDNS_CAN_MESH` 自动组网；不把 beacon 载荷当业务消息；各协议官方 CloudEvents Binding 逐字实现（S7 已结案「不立项」）；不预先承诺任何性能 / 容量数字。

### 13.1 阶段表

| 子阶段 | 状态 | 产出 | 证据 |
|---|---|---|---|
| S11-0 候选池筛选 | ✅ **已交付（2026-11-15，ADR-030）** | 14 仓「立项 / 归并 / 参考 / 不做」结论 + ADR-030；发现面 / DHT / SIP 三组统一裁决；5 份索引级稿的深挖去向 | **ADR-030 + 14 份立项稿 + 评审签认**（S11-0 纯文档，无代码）；**仅 CoAP 进入实现评审**，SIP 并入 ADR-028，发现面保留为延迟候选 |
| S11-A CoAP 前端与编解码 | 🟡 **首个代码交付（2026-11-15）**：新 app `broker_proto_coap`（编解码 / 资源映射 / UDP listener）已落地，DTLS 与真实第三方客户端证据未做 | 仅当 S11-0 通过：UDP/DTLS 前端 + 报文编解码 + 资源路由 + `.well-known/core` | **CT 73 例**（`coap_codec_SUITE` 48 / `coap_resource_SUITE` 13 / `coap_listener_SUITE` 7，真实 UDP 且 `port => 0`）；全量 `rebar3 ct` **1324/1324、83 套件**（基线 1251/1251、79 套件 → 零回归）；dialyzer 0 warning；xref 302 条全为 unused-export；`broker_proto_coap` 已进 release 列表，出厂 `enabled => false` 零 socket。**ADR-031 D1~D7 逐条对照见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.24**；OQ-3 spike 见 [`docs/benchmarks/2026-11-15-s11a-gen-coap-spike.md`](benchmarks/2026-11-15-s11a-gen-coap-spike.md)。**未做**：DTLS（D5，S11-C）、Observe 通知（S11-B 交付，见下一行）、libcoap 真实客户端证据（**S11-C 收口后已补齐，见下行 S11-C**） |
| S11-B CoAP Observe 与内核映射 | 🟡 **已交付（2026-11-15）**：Observe（RFC 7641）注册 / 通知 / 取消落地，映射到 `broker_subscription` + ADR-013 cursor（listener 兼 notify pid、无第二套消息内核、无 `pg2` 扇出） | Observe 订阅 / 通知 / 取消 + `broker_message` 映射 + 可靠性分档 | **CT 96 例**（`coap_codec_SUITE` 48 / `coap_resource_SUITE` 14 / `coap_observe_SUITE` 10 新增 / `coap_listener_SUITE` 19 / `coap_app_SUITE` 5）；全量 `rebar3 ct` **1347/1347、84 套件**（S11-A 基线 1324/1324、83 套件 → 零回归；`broker_subscription_SUITE` 53/53）；dialyzer 0 warning；xref **302** 条全为 unused-export（本阶段零新增）；`rebar3 release` 装配成功。CON 通知 = datagram 级重传（`ACK_TIMEOUT`×`MAX_RETX`，**非 QoS 1、不落盘**），NON = 至多一次；空 ACK/RST 按 **Message ID** 关联、RST 端点作用域、NSTART=1、`Max-Age` 兜底、`max_observes` 有界。**ADR-031 落地偏差 + 能力矩阵见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.24.6/§4.24.7**。**未做**：跨节点 / 崩溃恢复（关系表在进程内存，重启即空）、Block2、OSCORE、libcoap 真实客户端证据（**S11-C 收口后已补齐，见下行 S11-C**）；基于 ACL 的 4.03 待 S11-C DTLS |
| S11-C CoAP 安全与一致性收口 | ✅ **已交付（2026-11-16）**：CoAP over **DTLS 1.2（PSK-only、cert-free）** 落地，身份 → `principal`/`tenant`、ACL 真正生效、串行握手 + 会话/每主体双上限、六表关闭清理、诱饵密钥挡用户名枚举 | PSK 前端（`transport => dtls`，默认 `coaps` 5684）+ 身份/ACL + 限流 + 能力矩阵 + 压测 + 文档同步 + ADR 定稿 | **CT 113 例（CoAP 六套）** = `coap_codec_SUITE` 48 + `coap_resource_SUITE` 14 + `coap_observe_SUITE` 10 + `coap_listener_SUITE` 20（+1 `block1_keyed_by_request_tag_across_changing_tokens`）+ `coap_app_SUITE` 7（+2 DTLS 门控）+ `coap_dtls_SUITE` 14（**新套件**，真实 PSK 客户端）；`broker_security_SUITE` +9（`psk_for_identity/1`）。全量 `rebar3 ct` **1373/1373、84 套件**（S11-B 基线 1347/1347 + 本阶段 26 例，**零回归**）；dialyzer 0 warning；xref **302** 条全为 unused-export（本阶段**零新增**）；`rebar3 release` 装配成功。**容量实测落盘**：[`docs/benchmarks/2026-11-16-s11c-dtls-capacity.md`](benchmarks/2026-11-16-s11c-dtls-capacity.md)（握手 41/s、RTT p50 347 µs / p95 447 µs、稳态约 4.4k req/s 零错误、DTLS ≈ 明文 1.8×、冷启动风暴单列）。**ADR-031 落地偏差记录已追加 S11-C 段**；能力矩阵与限制清单见 [`docs/protocol-compatibility.md`](protocol-compatibility.md) §4.24.8/§4.24.9，安全面见 [`docs/security.md`](security.md) §12.6。**真实第三方客户端证据已补齐**：`test/protocol-compatibility/s11c/libcoap/` 用 libcoap v4.3.5 驱动真实 DTLS-PSK 监听器 8/8 PASS，并据其修复两条 Block1 缺陷（§4.24.9.1）。**未做（如实声明）**：证书/mTLS（**已由 S11-D 补齐，见下行**）、OSCORE、CoAP over TCP/WebSocket、**服务端 Block2（故单个响应实际上限约 1 KB）** |
| S11-D CoAP 证书 / mTLS | ✅ **已交付（2026-12-01）**：`coaps` 复用 `broker_security_tls` 的同一份证书与 CA，`init_dtls/1` 自动分叉 cert/mTLS vs PSK（`broker_security.coaps.credential_mode` 可显式覆盖）；客户端证书 subject CN → `users` 表 → `principal`/`tenant`；`verify_none` 为加密-only | 证书数据集 + 自动分叉 + CN 身份 + verify 三态 + 真实 mTLS 证据 | **CT**：`coap_dtls_cert_SUITE` **8 例**（真实 DTLS 1.2 双向证书：接受/无证书拒/未知 CN 拒/ACL allow-deny/租户隔离/verify_none 加密-only/PSK 回退）+ `broker_security_tls_SUITE` 新增 `common_name` 与 `dtls_listener_opts`；两条源码级变异分别只打红 CN 映射 4 例与 verify_none 1 例；现有 `coap_dtls_SUITE` **17/17 零回归**；dialyzer 0 新增、xref 不变；`rebar3 release` 装配成功。**默认 `tls` 未启用时行为不变（仍 PSK）**。**真实第三方客户端证据已补齐**：`test/protocol-compatibility/s11d/libcoap/` 用同一个 libcoap v4.3.5 `coap-client` 打 cert/mTLS **7/7 PASS**（mTLS 握手 + GET、PUT/GET 往返、3000 B Block2 读回、未知 CN / 无证书 / 异 CA 三个负例均断言服务端 `unknown_principal` 日志、明文打 DTLS 端口被丢弃），两条变验证实非空转（`verify_none` → 无证书例红；`nobody` 入 `users` → 未知 CN 例红）。**未做**：OSCORE（下一个独立 spec，**已由 S11-E 交付，见下行**）、CoAP over TCP/WebSocket、会话恢复 |
| S11-E CoAP OSCORE（RFC 8613） | ✅ **已交付（2026-12-02）**：应用层端到端保护（AES-CCM-16-64-128 + HKDF-SHA-256），逐 listener `oscore => disabled|optional|required`（默认 `disabled`、零 store 进程），与 DTLS 正交可叠加；单进程 `coap_oscore_store` 持有接收重放窗口并持久化；先认证再前进窗口、先认证再去重 | OSCORE 上下文（`users[].oscore`）+ 重放窗口/持久化 + 管线接入 + 姿态门控 + RFC 向量 + 真实客户端证据 + 容量报告 | **CT**：`coap_oscore_SUITE` **19 例**（逐字节比对 RFC 8613 附录 C.1–C.7）、`coap_oscore_replay_SUITE` **21 例**（窗口/持久化/分期刷盘）、`coap_oscore_listener_SUITE` **14 例**（管线/身份/ACL/门控/非目标）、`coap_app_SUITE` **9 例**（`require_auth` 把全 `required` 的 UDP listener 视为可满足）；CoAP 合计 **200 例**；四条源码级变异各自只打红对应用例。**真实第三方客户端证据**：`test/protocol-compatibility/s11e/libcoap/` 用 `-DENABLE_OSCORE=ON` 的 libcoap v4.3.5 `coap-client` 打 OSCORE **8/8 PASS**（含重放拒绝、明文被拒），`report.json` 落盘、harness 变异验证。**容量报告**：[`docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`](benchmarks/2026-12-02-s11e-oscore-capacity.md)（RTT ≈ 明文 2.3×、单 listener ~1.9k req/s 见顶、`flush_advances=1` ≈ 390 req/s；测量本身修复 `advances` 累计不归零缺陷）。**未做**：OSCORE+Observe/Block-wise 叠加（`required` 无通知、>单数据报表示不可分块读）、group OSCORE、附录 B.1.2 Echo、OSCORE over TCP、AES-CCM 以外算法 |

| S11-F CoAP Observe 跨节点与崩溃恢复（RFC 7641） | ✅ **已交付（2026-12-02）**：观察关系 survive 崩溃/重启并跨节点故障转移。Phase 1 = 节点本地 durable store（整表 temp/fsync/rename）+ listener 启动重 attach（`persist=true` 订阅 + 从 `checkpointed_seq` 续号）+ seq 摊销检查点；Phase 2 = `coap_observe_registry` 纯核心 + `coap_observe_ra` facade + `coap_observe_ra_machine`（ra 组 `coap_observe` + 本地 ETS 镜像，读走镜像/写走 `ra:process_command`），listener `store_put/store_delete` 同时镜像、`reload_observes` 并集本地 store 与 ra 镜像（本地胜）。双栈持久键（principal / endpoint）。**诚实合约：跨故障间隙 at-most-once（可能丢一条，绝不损坏/乱序/回退）**，`pending` 不持久、不是 QoS 1 | durable 观察注册表 + 节点本地 store + ra 复制/本地镜像 + 双栈键 + 启动重 attach + 跨节点故障转移证据 + 文档 | **CT**：CoAP **九套 111 例全绿**（`coap_listener` 25 / `coap_observe` 10 / `coap_observe_store` **6** / `coap_observe_registry` **7** / `coap_observe_dist` **4** / `coap_dtls` 17 / `coap_oscore` 19 / `coap_oscore_listener` 14 / `coap_app` 9）；`cross_node_failover_continues_observe` 在**两个真实 peer 节点**上：A 的真实 listener 观察并通知→停 A→B 起全新 listener（本地 store 空，唯一来源是复制镜像）→publish 重钉到 B 后继续向**同一客户端 socket** 发通知、`Seq2 > Seq1`、同 token。变异：facade 退化为本地 stub → `cross_node_mirror_converges` 红；单节点重载禁用 → `observe_survives_listener_restart` 红。**出厂零回归**：`observe_store_mode => memory` 默认、单节点不起 facade，单节点子进程列表不变。**未做（如实声明）**：principal 键关系不自动重 attach（transport 无法确定性重建，客户端重连重新 `Observe=0`）、`pending` 不持久（at-most-once）、明文端点键跨节点稳定依赖源保持+重钉 LB、Observe 通知分块、Observe+OSCORE 叠加。决策见 [ADR-038](adr/038-coap-observe-recovery.md)；协议面 §4.24.12、安全面 §12.6.2 |

> 子阶段命名与粒度是**建议**；实际以 S11-0 评审后冻结的 ADR 为准。归并到 S9 / S10 的候选不产生 S11 子阶段：`processone/stun` 归并 S10 ICE 组件，`apns4erl` 出站推送归并 S9 webhook，`lorawan-server` 收窄为桥接。

### 13.2 Gate S11（与总览文档 §4.3 同一份清单）

- [x] 14 个候选全部有「立项 / 归并 / 参考 / 不做」四选一的明确结论，并由 ADR 冻结（**S11-0 已交付 ADR-030；S11-C 收口复核通过**）
- [x] 「发现面一组」「DHT 一组」「SIP 一组」完成统一裁决；总览 §3.2「明确不做清单」逐行留痕（**ADR-030 裁决；S11-C 收口复核通过**）
- [x] 5 份索引级稿的「待深挖」项有明确去向（升级 / 移除 / 保留）（**ADR-030；S11-C 收口复核通过**）
- [x] 经 Gate 通过的候选有真实第三方客户端证据落盘 `test/protocol-compatibility/` + 能力矩阵与限制清单（**能力矩阵 + 限制清单已随 S11-A/B/C 交付〔§4.24.4/§4.24.6/§4.24.8/§4.24.9〕；容量 harness 在 `test/protocol-compatibility/s11c/bench/`；**libcoap 真实客户端证据已补齐（2026-11-16）**：`test/protocol-compatibility/s11c/libcoap/` 用 **libcoap v4.3.5 `coap-client`** 驱动真实 DTLS-PSK 监听器，8 个用例全 PASS〔握手 + GET/PUT/DELETE + CON/NON + Block1 分块上传 + 错 PSK + 未知身份 + 明文被拒〕，`run/report.json` 机器可读；**据其抓到并修复两条 Block1 互操作缺陷**，见 §4.24.9.1。~~Block2 未实现，已作为限制在 §4.24.4 如实标注~~ → **后续（2026-11-20）：服务端 Block2 已交付**，§4.24.4 已更新。**S11-D（2026-12-01）**：`test/protocol-compatibility/s11d/libcoap/` 同一 `coap-client` 打 cert/mTLS **7/7 PASS**。**S11-E（2026-12-02）**：`test/protocol-compatibility/s11e/libcoap/` 用 `-DENABLE_OSCORE=ON` 的 libcoap v4.3.5 打 OSCORE **8/8 PASS**〔含重放拒绝、明文被拒〕，`report.json` 落盘、harness 变异验证；能力/限制见 §4.24.11）
- [x] 无第二套消息内核、无替代 S4 Membership、无外部守护进程依赖（除非 ADR 显式推翻）（**S11-B 已钉住**：Observe 归 `broker_subscription` + cursor，adapter 只持关系↔SubRef 映射，无 `pg2` 扇出；**S11-C 复复核**：DTLS 只换 socket 来源，`on_packet/4` 之后与明文同一路径，未引入第二套内核）
- [x] 既有 `rebar3 ct` 零回归（基线 823/823、52 套件）；dialyzer / xref 干净；`rebar3 release` 装配成功（**S11-C 复跑**：1373/1373、84 套件零 FAILED；dialyzer 0 warning；xref 302 条全为 unused-export（本阶段零新增）；release 装配成功。CoAP 六套 113 例、S11-B 基线 1347/1347 无回归。**S11-E 全量门禁见 §13.2 末「S11-E 交付签认」**）
- [x] 压测 / 容量报告落盘，数字全部来自实测（**S11-C 已交付**：[`docs/benchmarks/2026-11-16-s11c-dtls-capacity.md`](benchmarks/2026-11-16-s11c-dtls-capacity.md)，harness + 原始 JSON 在 `test/protocol-compatibility/s11c/bench/`；三个口径错误已如实记录。**S11-E 已交付**：[`docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`](benchmarks/2026-12-02-s11e-oscore-capacity.md)，harness + 原始 JSON 在 `test/protocol-compatibility/s11e/bench/`，3 次中位数 + min–max，全点 0 错误）
- [x] S11 ADR 定稿；roadmap / architecture / operations / security / README / progress / protocol-compatibility 同步（**S11-C 收口**：ADR-031 冻结文本未改、追加「落地偏差记录」S11-C 段；§12.6 安全面新增；§4.24.8/§4.24.9 协议面新增；本 §13 同步；**operations 的 CoAP 章节是收口后才补齐的**——`docs/operations.md` 自 S11-A 起就没有 CoAP 条目，S11-C 收口时误记为已同步，现补 §1.8 + 端口表两行 + §9 容量指针 + §10 四条症状）
- [x] 非目标与裁剪项在能力矩阵中逐行留痕（**§4.24.4 逐条列 CoAP 非目标与裁剪项；S11-C 追加 §4.24.8 的 DTLS 边界与 `docs/security.md` §12.6 的九条未实现项；**S11-D 追加 §4.24.10；S11-E 追加 §4.24.11 与 `docs/security.md` §12.6.1**，OSCORE 非目标〔Observe/Block-wise 叠加、group OSCORE、Echo、OSCORE over TCP、AES-CCM 外算法〕逐条给出**行为**并用 `coap_oscore_listener_SUITE` 钉住）

**状态口径**：**S11-0 已交付（2026-11-15，ADR-030 冻结候选池筛选结论，纯文档无代码）；S11-A 已落地（2026-11-15，新 app `broker_proto_coap`：编解码 + 资源映射 + UDP listener）；S11-B 已交付（2026-11-15，Observe/RFC 7641）；S11-C 已交付（2026-11-16，DTLS-PSK、身份/ACL、容量报告、ADR-031 定稿）；S11-D 已交付（2026-12-01，`coaps` 证书/mTLS）；S11-E 已交付（2026-12-02，OSCORE/RFC 8613、ADR-037）；S11-F 已交付（2026-12-02，Observe 跨节点/崩溃恢复、ADR-038）**——**S11 六个代码子阶段全部交付，S11 整体收口**（**libcoap 真实客户端证据已补齐**：`test/protocol-compatibility/s11c/libcoap/` 用 libcoap v4.3.5 驱动真实 DTLS-PSK 监听器，8/8 PASS，并据其修复两条 Block1 互操作缺陷；~~**Block2 仍未实现**，故单个响应实际上限约 1 KB~~（**2026-11-20 已交付服务端 Block2 分块响应**；此句保留为 S11-C 收口时的记录））。ADR-030 裁决：**仅 CoAP 进入实现评审**，SIP 一组并入 ADR-028，发现面保留为延迟候选，其余归并/不做。README / `progress.md` / `architecture.md` 的状态行与 `docs/security.md` §12 清单**已随各阶段同步**：S11-C 时点 29 个应用、1373/1373、84 套件（CoAP 六套 113 例）；S11-E 时点全量 2370/2370；容量报告 `docs/benchmarks/2026-11-16-s11c-dtls-capacity.md` 落盘；ADR-031 冻结文本未改、只追加「落地偏差记录」各阶段段。**S11 之后仍未做**（如实声明，不是本期遗留）：~~Block2 服务端分块响应~~（**2026-11-20 已交付**）、~~跨节点观察恢复~~（**2026-12-02 S11-F 已交付**；余 at-most-once/principal 重 attach/LB 假设等边界见 §4.24.12）、CoAP over TCP/WebSocket、~~OSCORE~~（**2026-12-02 S11-E 已交付**）。

### 13.3 S11-E 交付签认（2026-12-02）

S11-E（OSCORE，RFC 8613）按「spec → 8 个实现 Task → 文档同步 + 全量门禁」推进，Task 1–9 已逐个提交、Task 10 收口。逐项签认：

- **RFC 向量全绿**：`coap_oscore_SUITE` 19 例逐字节比对 RFC 8613 附录 C.1–C.7；C.8（多上下文组合）按 spec §9.1-5 说明处理（不做，属非目标）。
- **窗口/持久化/管线/身份/门控**：`coap_oscore_replay_SUITE` 21 + `coap_oscore_listener_SUITE` 14 + `coap_app_SUITE` 9 例全绿；CoAP 全套 **200 例**。
- **真实第三方客户端**：`test/protocol-compatibility/s11e/libcoap/` 用 `-DENABLE_OSCORE=ON` 的 libcoap v4.3.5 `coap-client` 打 OSCORE **8/8 PASS**（含重放拒绝、明文被拒），`report.json` 落盘，harness 变异验证。
- **四条源码级变异各自只打红对应用例**（Task 10 Step 3 记录，均已还原）：nonce 少 S 字节 → 全部依赖 nonce 的 RFC 向量（C.1–C.7 + tampered-tag + C.8-shape，CBOR/HKDF/配置仍绿）；重放判定先于去重 → `duplicate_con_gets_identical_protected_reply`（唯一红）；principal 退回 `endpoint_identity/2` → `identity_and_acl_apply`（唯一红，`revoked` 仍绿）；重启装载忽略已落盘窗口 → `a_flushed_piv_is_not_accepted_again_after_restart`（§9.2-10 目标）+ `contexts_are_isolated_by_kid`（同依赖重启装载）。变异 4 的 spec 简写「刷盘阈值改成永不刷」实测打红的是 §9.2-9（`a_flush_resets_the_amortisation_counter`），故改用重启装载变异直接打红 §9.2-10，如实记录。
- **全量门禁（Task 10 Step 2 实跑）**：`rebar3 ct` **2370/2370** 全绿（已知 flake `broker_cluster_conn_fsm_takeover_dist_SUITE:live_connection_zero_reconnect_on_owner_crash` 单独复跑未失败）、`rebar3 dialyzer` **0 新增**（仅 `pulsar_conn.erl:238:9` 既有项；S11-E 引入的 8 处新告警已清，commit `07f17e1`）、`rebar3 xref` **413** 条全为 unused-export、与 clean HEAD 完全不变（无新增类别）、`rebar3 release` 装配成功（`unified_mq-0.1.0`）。
- **容量**：[`docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`](benchmarks/2026-12-02-s11e-oscore-capacity.md)（实测；并据此修复 `advances` 累计不归零的真实缺陷，带回归用例）。
- **文档与 ADR**：ADR-037 定稿并填「落地证据」；ADR-031「落地记录：S11-E」已追加；`docs/security.md` §12.6.1、`docs/operations.md` §1.8、`docs/protocol-compatibility.md` §4.24.11 + 矩阵行 + `此前：`、`docs/todo.md` P3、`README.md`、`docs/progress.md` 同步；`docs/security.md` 的三句风险**逐字可查**。

### 13.4 S11-F 交付签认（2026-12-02）

S11-F（Observe 跨节点与崩溃恢复）按「spec → 11 个 Task → 文档同步 + 全量门禁」推进，**分两阶段**：Phase 1（Task 1–7，单节点崩溃/重启恢复）先独立交付并推送，Phase 2（Task 8–10，跨节点故障转移）随后。逐项签认：

- **Phase 1（单节点）**：`coap_observe_registry` 纯核心（record / `register/4` / `checkpoint/4` / `apply/2`）+ `coap_observe_store`（整表 temp/fsync/rename，每次 `put/3` 落盘）+ supervision/env + listener 启动 `reload_observes/1` 重 attach（`persist=true` 订阅 + 从 `checkpointed_seq` 续号）+ seq 摊销检查点（`observe_seq_checkpoint_advances`/`_ms`）。`observe_survives_listener_restart` 钉住真实 listener 重启后继续通知。
- **Phase 2（跨节点）**：`coap_observe_ra` + `coap_observe_ra_machine`（ra 组 `coap_observe` + 本地 ETS 镜像；读走镜像、写走 `ra:process_command({?SERVER, node()}, ...)`）+ 2 节点 `coap_observe_dist_SUITE`；集成 `9e74de2` 把 listener seam 与 supervisor 门控接上；`cross_node_failover_continues_observe`（`a96f9ba`）在**两个真实 peer 节点**上验证 A 停、B 从复制镜像重 attach、继续以 `Seq2 > Seq1` 通知同一客户端 socket。
- **诚实合约**：跨故障间隙 at-most-once（`pending` 不持久，D5）；principal 键关系 Phase 1 只持久化不自动重 attach；明文端点键跨节点稳定依赖源保持+重钉 LB（D7）。全部逐条写进 ADR-038 与 §4.24.12 / §12.6.2。
- **踩到并修掉的真 bug**：`case Merged of #{} -> St` 中空 map 模式匹配任意 map，静默禁用重载恢复（`observe_survives_listener_restart` 红）；改直接 `lists:foldl`。教训写入 ADR-038 与计划 Task 8 as-built。
- **全量门禁（Task 10 实跑）**：`rebar3 ct` **2389/2389 全绿**（S11-E 基线 2370 + Phase 1/2 新增；含 CoAP 九套 **111 例**）、`rebar3 dialyzer` **1 条 pre-existing**（仅 `pulsar_conn.erl:238`，S11-F 引入的 `coap_listener:observe_ra_all/0` 不可达子句已清）、`rebar3 xref` **431** 条全为 unused-export（S11-E 413 + 新模块 18，无 undefined/unreachable）、`rebar3 release` 装配成功（`unified_mq-0.1.0`）。
- **文档与 ADR**：ADR-038 定稿并填「落地证据」；ADR-031「落地记录：S11-F」已追加；`docs/protocol-compatibility.md` §4.24.12 + 限制条目更新、`docs/security.md` §12.6.2、`docs/todo.md` P3、`README.md`、`docs/progress.md` 同步。

---

## 14. S12 — 基础设施高可用 / TCP 集群 / 负载均衡（已收口：S12-D 于 2026-11-19 交付）

**目标**：增强基础设施的**高可用性（G1）**、支持 **TCP 集群（G2）**、具备**负载均衡（G3）**特性。三者共享同一套集群真相，不得各自建设。完整需求文档见 [`docs/design/s12-infrastructure-ha-and-lb.md`](design/s12-infrastructure-ha-and-lb.md)（§1 需求陈述、§2 现状与缺口、§4 需求提炼、§5 计划与 Gate）。

**调研范围**：4 个 Erlang/OTP 基础设施仓库，按「底层调研」口径**全部深挖到源码级**（README + 全部核心源码逐行核对，无索引级稿）：`developerworks/tcp_gen_server_cluster`（有状态 `gen_server` 主备框架）、`mdaguete/tcpbalance`（TCP 四层负载均衡代理）、`boundary/gen_lb`（Erlang 节点间消息分发 + 可插拔策略）、`erlnets/nkdist`（riak_core 一致性哈希进程分布 + handoff 自动再平衡）。

**定位与边界**：与 S5 / S8 / S9 / S10 / S11 不同，S12 是**基础设施层增强**，不新增消息协议、不新增 `broker_proto_*` adapter、不改协议语义。复用 S4（`broker_cluster` / `ra 3.2.0` / epoch Fencing / 两阶段 migrate，ADR-021）、S6（`broker_admin` 8090 / `/healthz` / `/readyz` / `broker_metrics`，ADR-016）、S7（`broker_security` 统一身份表）、ADR-001/002/007/008/010/011/013。

**三条硬边界**：① **不引入第二套共识 / 成员真相**——4 仓的 `global` 注册主备、`net_kernel` 成员视图、riak_core ring / 最终一致全部排除，归属唯一真相仍是 ra 提交的 `owner/epoch`；② **不把 Broker 做成四层 TCP 代理**——连接是有状态的（MQTT session / 游标 / `proto_meta.cluster_epoch`），S12 做「外部 LB + Broker 供给节点视图 / 健康 / 权重」契约；③ **不把最终一致 / 无共识主备当强一致 HA**——可用性承诺必须绑定 ADR-007 三档并落在 WAL / `broker_storage`（ADR-011），禁止「零停机 / 自动故障转移」含糊表述。

**核心缺口**：ADR-021「后果」逐字写着「**S4 只实现组内归属，不做自动再平衡**」；`docs/operations.md` 已写「指标/管理面故障不应把 broker 摘出负载均衡」，即**项目已隐含外部 LB 假设**但 Broker 没有节点视图 / 健康 / 权重供给能力。

### 14.1 子阶段表

| 子阶段 | 状态 | 产出 | 证据 |
|---|---|---|---|
| S12-0 不确定性收敛 | ✅ **已交付（2026-11-17）** | 收敛报告 [`design/s12-0-convergence-report.md`](design/s12-0-convergence-report.md) + **ADR-032**（LB 形态、节点视图唯一真相、再平衡触发者与稳定条件、迁移契约、依赖边界）；OQ-1~OQ-10 全部收敛 | 纯文档：**未新增 app / 端口 / 代码路径 / 依赖**；`rebar3 ct` 基线不变（1373/1373、84 套件） |
| S12-A 节点视图与健康契约 | ✅ **已交付（2026-11-17）** | 统一节点视图（`GET /api/v1/node`）+ 主动健康上报（`up/draining/down`，`broker_drain`）+ drain 优雅摘流（挂起全部 ranch listener，**不断开在用连接**）+ `/readyz` 对齐 + 管理 API 严格校验（R-LB8）+ 非回环 bind 配空 token 拒启 | `broker_admin_dist_SUITE`（3 peer 多节点视图一致性：各节点只报自己拥有的分区、并集完整、无重复归属、`/status` 与 `/node` 一致、drain 不泄漏到其它节点）；drain 期间在用连接不中断（真实 ranch listener + 真实 MQTT listener 双证据）；既有零回归 |
| S12-B 连接容量与选择策略 | ✅ **已交付（2026-11-18 完成，2026-11-19 收口复核）**：连接计数记账已修 + 准入闸门已实现并接入全部 12 个前端 | 已完成：① `connections_current` / `connections_peak` 记账修复（9 个前端接入共享辅助 `connection_opened/0` + `connection_closed/1`，**键集不变**）；② 节点级准入闸门的 **spike 结论**（`docs/design/s12b-admission-gate-spike.md`：落点 conn/FSM 层而非 listener 层、独立原子计数不复用 gauge、承载于 `broker_security` 纯函数模块、顺带发现 drain 对 QUIC/CoAP 是空操作这处既有缺口）；③ 闸门的**实现与接入**（`broker_admission`：`persistent_term` + `atomics` + ETS 台账，无进程、无 supervisor 子项；预算读 `broker_security.limits.max_connections`，默认 `infinity`；**12 个前端全部接上**，QUIC 经 `adopt/1` 换主）；④ 逐协议的**能力矩阵**（§9：拒绝帧与对端可观测性等级）；⑤ **连接分发证据**（`broker_lb_dispatch_dist_SUITE` 4 例：2 peer 真实 MQTT、等价分发器只按真实 `/api/v1/node` 的 `ready` 轮转，drain 后不再分到该节点但已建连接继续服务，undrain 复位，无 `ready` 节点时同步拒绝而非排队即 R-LB6；两条反证精确命中）；S12-B 至此收口（R-LB2 的「策略」与 R-LB6 的「行为」按 D3/D7 落在外部 LB，ADR 偏差节已写明） | 已完成的证据：`broker_admission_SUITE` 14 例（并发不超发 / 死持有者名额回收 / 活持有者不被回收 / lease 换主 / drain 优先 / `infinity` 不计）+ 9 个前端各一条负控用例（第二条连接必须拿到**可观测的拒绝帧**）与一条正控（释放后可再进），**全量 1436/1436、89 套件**（含新的 LB 分发证据 4 例），dialyzer 0 warning；三条反证均精确命中（`reserve/2` 换成读-判-sleep-写 → 仅并发不超发挂；清扫恒返回 0 → 仅两条清扫用例挂） |

| S12-C 自动再平衡与迁移 | ✅ **已交付（2026-11-19）** | 再平衡触发者 `broker_rebalance`（无进程、默认关闭、按 owner 计数、hysteresis + cooldown 双门限、一轮一移、孤儿回收）+ ADR-021 两阶段迁移 + 只读视图 `partition_view/0`；**R-RB5 / R-RB6 按 ADR-032 D5 标「S12 不交付」**（不迁移活进程，故无三态契约与 handoff 版本号） | `broker_rebalance_SUITE`（单节点 10 例：默认关闭、双门限、一轮一移、孤儿回收、两阶段收尾）+ `broker_rebalance_dist_SUITE`（真实 3 peer 5 例：跨节点一致提交、`migrating` 期间源仍可读后被 fence、孤儿回收、失多数派 `{error, no_quorum}`、反复 step 收敛）；四条反证精确命中；既有零回归 |
| S12-D 跨节点消息投递（一个逻辑 Broker） | ✅ **已交付（2026-11-19：ADR-033 前置 + ADR-034 本体）** | **前置·成员在线变更**：ADR-033 接线既有 `ra:add_member`/`remove_member`，admin 驱动显式 `join`/`leave`、成员取值点改实时 ra 视图（落实 ADR-032 那条 TODO）、可用性绑定 ADR-007 三档、数据面两步（元数据变更 → 建分区 → `/readyz` 如实 not-ready）；**本体·跨节点投递**：收敛调查 [`design/s12d-cross-node-delivery-convergence.md`](design/s12d-cross-node-delivery-convergence.md) 已交付，本体 **[ADR-034 已接受](adr/034-s12d-cross-node-delivery.md)**：owner 权威日志 + 跨节点读写路由（publish 写到 owner、订阅者从 owner pull），不做全量复制 / owner 侧代理 / 订阅者节点索引，故**不改 ADR-010/019 冻结正文**；默认关闭、不新增 app/端口/依赖/指标键；shared 组跨节点不交付；**D2/D3/D4/D5/D6/D8 代码已落地**（默认关闭，`broker_queue` 路由钩子 + `broker_subscription` owner/qos0_fanout 钩子，dist CT 10 例含 2 例负载 + 1 例容量），全量 `rebar3 ct` 1472/1472 | 纯文档（ADR-033 + 收敛调查）+ ADR-034 签认与实现代码；四个待签认问题已于 2026-11-19 全部签认 |

> 子阶段命名与粒度是**建议**；实际以 S12-0 评审后冻结的 ADR 为准（同 S8 / S9 / S10 / S11 设计稿的落地偏差处理方式）。S12-D 拆为「前置·成员在线变更（ADR-033）」与「本体·跨节点投递」两步，因前者是后者的必要前提且复杂度量级不同。

### 14.2 Gate S12（与需求文档 §5.3 同一份清单）

- [x] G1/G2/G3 三项需求各有可验收的自动化用例，且共享同一套集群真相（无第二套成员 / 共识） —— **G1（高可用）**：`broker_cluster_dist_SUITE` **10 例**（组形成/复制、Leader 故障切换、失去多数派、迁移后 fencing、崩溃节点带原成员表重入并追平 epoch、会话粘性 `guard_append/3`、ADR-033 的在线加入 3 例〔新节点成为 voter / 视图可见 / 无多数派时拒绝〕与干净离开 1 例）+ `broker_admin_dist_SUITE`（3 peer 节点视图一致性，各节点只报自己拥有的分区、并集完整、无重复归属）；**G2（TCP 集群 / 一个逻辑 Broker）**：`broker_cluster_cross_node_dist_SUITE` **10 例**（跨节点写只落 owner、stale owner fence、跨节点 wake + 死亡清理、shared 拒绝/exclusive 放行、`committed` 取 min + `leave` 释放、QoS0 单条与 300 条突发、跨节点 append 300 条零泄漏、关闭时 guard 拒绝、热路径延迟）；**G3（负载均衡）**：`broker_lb_dispatch_dist_SUITE` **4 例**（等价分发器只按真实 `/api/v1/node` 的 `ready` 轮转、drain 后不再分到该节点但已建连接继续服务、undrain 复位、无 `ready` 节点时同步拒绝而非排队）+ `broker_rebalance_SUITE` 10 例 + `broker_rebalance_dist_SUITE` 5 例（再平衡决策与迁移）。**单一真相**：成员读取只有 `broker_cluster_meta:members()`（ra）一条路（`broker_cluster` 的 QoS0 成员集与 `broker_rebalance` 都走它），全仓无 `global`/`pg`/`net_kernel:monitor_nodes` 注册，`broker_meta:cluster_node` 仅有定义、**无生产写入者**（grep 验证），租户/分区归属唯一真相仍是 ra 提交的 `owner/epoch`
- [x] LB 形态、节点视图唯一真相、再平衡触发者与稳定条件、迁移契约由 ADR 冻结（**ADR-032，2026-11-17**）
- [x] 节点加入 / 退出 / 故障的故障注入全套通过；迁移期间旧 owner 被 `{fenced, _}` 拒绝；无双写 —— **加入 / 退出 / 故障 / 崩溃重入 / fence / 无双写已全部覆盖**（`broker_cluster_dist_SUITE`：`online_join_makes_the_new_node_a_voter` + `online_join_is_visible_to_the_rebalance_view`〔运行中的组在线加入新节点、存活节点不被重启〕、`clean_leave_removes_the_node_from_the_group`〔`leave` 后从已提交成员与各存活节点实时视图消失、组仍可提交〕、`online_join_is_rejected_without_a_majority`〔失多数派时已提交成员不变、后续写仍 `{error, no_quorum}`〕、`a_departed_nodes_partitions_are_recovered`〔退出后孤儿回收〕、`a_crashed_node_rejoins_and_catches_up`〔崩溃重入追平 epoch〕、`old_owner_is_fenced_after_migration`〔旧 owner `{fenced,_}`〕、`a_stale_session_writer_is_fenced_by_the_guard_hook`〔`guard_append/3` 在消费 offset 前拒绝＝无双写〕；ADR-033 补上「新节点加入运行中的组」这条）
- [x] 会话粘性、drain、`/readyz` 一致性、主动健康上报专项用例通过 —— 会话粘性 = `broker_cluster_dist_SUITE:a_stale_session_writer_is_fenced_by_the_guard_hook`（真实 ra 视图；`guard_append/3` 读 `proto_meta.cluster_epoch`，含无 epoch 的 `owner_check` 分支；旧 epoch／非 owner／当前 epoch 非 owner 全部 `{fenced,_}`，新 owner 接受）；drain 期间在用连接不断、`/readyz` 在 drain 时 503、`up/draining/down` 三态由 `broker_admin_dist_SUITE` + `broker_admin_SUITE` 覆盖（S12-A）
- [x] 连接上限 / 排队上限 / 超时拒绝 / 全不可用与恢复竞态专项用例通过 —— 连接上限 = `broker_admission` 节点级闸门 + 12 前端负控；排队上限 = 0（ADR-032 D7 不做内部排队，超限一律「显式拒绝」而非等待）；超时拒绝见各前端拒绝帧；全不可用 / 恢复竞态 = 分发器侧 `no_ready_node_is_refused_not_queued`
- [x] 有状态服务的状态持久化与崩溃恢复有测试证明，并绑定 ADR-007 显式可靠性等级 —— 崩溃恢复由 `a_crashed_node_rejoins_and_catches_up` 证明；三档丢失边界 [`s2-b-osbuffer-loss.md`](benchmarks/reliability/s2-b-osbuffer-loss.md)（2026-11-24 核实）；**三档容量专项 + 绑定 S12 有状态服务（ra 元数据层）已落盘** [`s12-adr007-tier-capacity.md`](benchmarks/reliability/s12-adr007-tier-capacity.md)（2026-11-25，`tools/bench/s12_adr007_capacity.erl` 真实 3 peer：串行 ACK 延迟 L1≈0<L2≈3ms<L3≈7–8ms、饱和吞吐天花板 ≈14.7k:1.9k:0.85k msg/s、ra 控制面 ~450 提交/s、失多数派时 L3 逐条拒绝而 L1/L2 照常成功），证据齐备，勾选
- [x] 外部 LB 或等价模拟器的真实分发证据落盘 —— 落点 `apps/broker_admin/test/broker_lb_dispatch_dist_SUITE`（2 peer + 真实 MQTT + 真实 `/api/v1/node`）。**位置偏离**原清单的 `test/protocol-compatibility/`：该目录放单协议真实客户端套件，而分发证据需要 ra 多节点 peer 与跨 app 装配，与 dist 套件同层更合适；能力矩阵与限制清单齐全（spike §9 / §9.2）
- [x] 4 仓全部裁剪项（各单仓稿 §2.5 的 F- 条目）在能力矩阵中逐行留痕 —— `docs/protocol-compatibility.md` §4.25 表 42 行（`gen_server_cluster` 10 + `tcpbalance` 12 + `gen_lb` 10 + `nkdist` 10），每条给出事实 + S12 处置
- [x] 既有 `rebar3 ct` 零回归（基线以当次 `rebar3 ct` 为准）；dialyzer / xref 干净；`rebar3 release` 装配成功 —— 全量 `rebar3 ct` **1472/1472**（ADR-034 跨节点投递实现后：单节点转发/无本地写 2 例 + 跨节点 dist 套件 6 例 + QoS0 跨节点广播 1 例 + 压测 2 例 + 容量 1 例；S12-D 前置 ADR-033 时为 1460、S12-C 收口时为 1453）；dialyzer 0 warning；xref 仅既有 unused-export 告警；`rebar3 release` 装配成功（`_build/default/rel/unified_mq`，含 `broker_rebalance.beam`）；S12-D 跨节点投递容量报告见 [`docs/benchmarks/2026-11-19-s12d-cross-node-delivery.md`](docs/benchmarks/2026-11-19-s12d-cross-node-delivery.md)
- [x] 压测 / 容量 / 迁移耗时报告落盘，数字全部来自实测 —— [`docs/benchmarks/2026-11-19-s12c-rebalance.md`](benchmarks/2026-11-19-s12c-rebalance.md)：同主机 3 peer、n=200，一次完整搬迁 p50 ≈ 2.0 ms / p99 4.2 ms、决策 0.23 ms；口径限制（同主机下界、未测跨机/并发/追平）已在报告写明
- [x] S12 ADR 定稿；roadmap / architecture / operations / security / README / progress / protocol-compatibility 同步 —— **ADR-032/033/034 均已定稿**：ADR-034 于 2026-11-19 评审签认（四项待签认问题全部签认）、正文冻结，并追加「S12-D 定稿说明」（冻结正文 D1~D9 未改）；同步落点：`docs/adr/README.md`（S12-D 升「已接受」）、`docs/operations.md` §5.4（跨节点投递运维：默认关闭/开关/前提/报错速查/边界）、`docs/architecture.md`（`broker_cluster` 行 + 配置面 `cross_node_delivery`/`cross_node_timeout_ms` + §9 三条 S12-D 边界行 + §8 口径说明）、`docs/security.md` §12.7（节点间 RPC 的信任边界）、`docs/protocol-compatibility.md` §4.26（跨节点 shared 拒绝的逐协议失败码）、`README.md` 与 `progress.md` 状态行

**状态口径**：S12-0 已交付（2026-11-17，ADR-032 冻结十项裁决，纯文档无代码）；S12-A 已交付（2026-11-17，三项代码提交：`/readyz` loaded→started 修复、`broker_drain` 三态状态机 + `/api/v1/node`/`drain`/`undrain` + `/readyz` 对齐、非回环 bind 配空 token 拒启），**S12-B 已部分交付（2026-11-18）**：连接计数记账修复 + 节点级准入闸门（`broker_admission`，12 前端接入、默认关闭）+ 连接分发证据（等价分发器按真实节点视图轮转，drain 后不接新连接但在用连接不断）；**S12-C 已交付（2026-11-19）**：`broker_rebalance`（无进程、默认关闭、按 owner 计数含 `migrating`、hysteresis + cooldown 双门限、一轮一移、孤儿回收走 `assign` 且不受冷却约束）+ 只读视图 `broker_cluster:partition_view/0`，迁移仍走 ADR-021 两阶段；R-RB5 / R-RB6 按 ADR-032 D5 标「S12 不交付」；S12-C 顺带修复了一个既有缺陷（`broker_cluster_meta` 崩溃恢复曾被 ra 的 `{error,{already_started,_}}` badmatch 破坏，单节点崩溃后必须重启整组才能恢复），`broker_cluster_dist_SUITE` 由 4 例增至 5 例（崩溃节点重入并追平 epoch、存活对端未被触碰）；实测确认本仓成员变更是**重启级别**动作（单节点无法加入运行中的组；全组重启可行但有启动顺序竞态）；Gate S12 中 drain / `/readyz` 一致性 / 主动健康上报的专项用例已由 S12-A 覆盖，连接与排队上限、全不可用与恢复竞态、外部 LB 分发证据已由 S12-B 覆盖；**2026-11-19 收尾补充**：会话粘性已由 `broker_cluster_dist_SUITE:a_stale_session_writer_is_fenced_by_the_guard_hook` 覆盖（走 `guard_append/3` 真实钩子、含无 epoch 的 `owner_check` 分支）；4 仓 42 条 `F-` 裁剪项已逐行留痕（`docs/protocol-compatibility.md` §4.25）；容量与迁移报告已落盘（同主机 3 peer 一次完整搬迁 p50 ≈ 2 ms，见 `docs/benchmarks/2026-11-19-s12c-rebalance.md`）；`rebar3 release` 装配成功（含 `broker_rebalance.beam`）。全量 `rebar3 ct` **1472/1472**、dialyzer 0 warning、xref 仅既有 unused-export 告警、`rebar3 release` 装配成功。dist 套件 `broker_cluster_cross_node_dist_SUITE` 共 10 例（含 2 例负载：QoS0 突发跨成员无丢失/无重复、跨节点 append 突发只落 owner 零泄漏；1 例容量：D0/D2/D3/D4 热路径延迟），详见 [ADR-034 落地验证记录](adr/034-s12d-cross-node-delivery.md) 与 [`docs/benchmarks/2026-11-19-s12d-cross-node-delivery.md`](docs/benchmarks/2026-11-19-s12d-cross-node-delivery.md)。ADR-034 D2/D3/D5/D6/D8/D4 代码均已落地（默认关闭），且已于 2026-11-19 评审签认、正文冻结；**S12-D（跨节点消息投递）本体 ADR-034 已签认**——[`docs/design/s12d-cross-node-delivery-convergence.md`](docs/design/s12d-cross-node-delivery-convergence.md) 代码级钉死缺口、列 A~E 五条互斥路子与各撞上的冻结契约（ADR-010/019/021）；产品侧已确认 G2 终态是「一个逻辑 Broker」（ADR-033 立项记录），故 [ADR-034 已接受](adr/034-s12d-cross-node-delivery.md) 裁决 **D′：owner 权威日志 + 跨节点读写路由**（publish 写到 owner、订阅者从 owner pull；不做全量复制 / owner 侧代理 / 订阅者节点索引 ⇒ 不改 ADR-010/019 冻结正文；shared 组跨节点不交付；默认关闭；不新增 app/端口/依赖/指标键），**四个待签认问题已于 2026-11-19 全部签认**（见其文末「已签认的四个问题」）。S12 排在 S11 之后，S11 已收口故依赖已满足。S12-0 的收敛结论中有五条改变了需求稿的原始假设，**以 ADR-032 为准**：① `broker_meta:reconcile/0` 不存在（真实的是 `broker_meta_config` 的 `config_version` 5 s 轮询，只对账配置版本）——R-CL3 的「复用 `reconcile/0`」改为「ra 状态机 + 本地缓存镜像，镜像对账已由 `snapshot_installed/5` 与每次 apply 写缓存覆盖」；② 节点视图唯一真相是 ra（Mnesia `cluster_node`/`partition_meta` 退役为遗留视图，生产无写入者），R-CL1 的「`cluster_node` 表」不再是真相来源，节点自身 `up|draining|down` 存**本地**、不进 ra（失去多数派仍可 drain）；③ `broker_meta` 实际 **13 张表**（S9 追加 `agent_card`/`push_config`），文档旧写 11/12；④ `/readyz` 查的是「app 已 loaded」而非「已 started」（`application:get_application/1` 传原子命中 `{loaded, App}`，已实测），S12-A **必须先修**（ADR-032 D2），修好前 R-HA2 的一致性承诺不成立；⑤ **跨节点投递不存在**（A 节点订阅者收不到 B 节点 publish）⇒ **G2 的达成口径收窄为「多节点接入 + 分区归属可迁移 + 外部 LB 分发 + 会话粘性」，不含「跨节点消息路由」**，后者单列 S12-D 且需新增 ADR。README / `progress.md` / `architecture.md` 的状态行与 `docs/security.md` §10 已随 **S12-A 的首个代码交付**统一同步（S12-0 阶段确实未改动，当时没有新增 app / 端口 / 代码路径）。**4 个仓库全部只作设计参考，不引入任何一仓的代码或依赖。****S12 收口（2026-11-19）**：上面 ⑤ 的缺口（「跨节点投递不存在」）已由 **ADR-034 关闭**——D′ 裁决落地后，非 owner 上的 publish/read 路由到 owner，QoS0 跨节点广播走 L1 尽力而为；四个待签认问题全部签认，ADR 正文冻结。**文档同步已完成**：`docs/adr/README.md`、`docs/operations.md` §5.4、`docs/architecture.md`（应用表/配置面/§9 边界行/§8 口径）、`docs/security.md` §12.7、`docs/protocol-compatibility.md` §4.26、`README.md`、`progress.md`。**Gate S12 现仅剩 1 项未勾选**：「有状态服务的状态持久化与崩溃恢复 …… 绑定 ADR-007 三档」的专项压测——按 ADR-032 D5，S12 不迁移活进程，该项明确排除在 S12 范围外（崩溃恢复本身已由 `a_crashed_node_rejoins_and_catches_up` 证明）。

### 14.3 收口项：跨节点 / 复制通道 TLS（2026-11-20 交付）

`docs/security.md` §12 第 1 条的未实现项已关闭（ADR-035）：`broker_cluster.dist_tls` + OTP `-proto_dist inet_tls` + mTLS，默认关闭、boot 期双向漂移校验、optfile 由模块渲染。验收：全量 `rebar3 ct` 零回归（既有 1472 全绿；本次全量实测 1501 通过，唯一失败是主仓库既有的 `turn_allocation_SUITE:a_full_relay_pool_is_a_508`，与本次改动无关）+ 新套件 `broker_cluster_dist_tls_SUITE` 29 例全绿 + `broker_admin_SUITE` 新例全绿；负向用例证明跨 CA 节点被拒、无证书的 TLS 节点 fail-closed。运维面见 `docs/operations.md` §5.5，边界见 ADR-035 §D2/§后果。

**OTP 29.1.2 复验（2026-11-20 追加）**：`main` 在本项落地后随即升到 OTP 29.1.2（`ca04f24`/`d26bb00`），故在新版本上重跑 `broker_cluster_dist_tls_SUITE`：**29/29 全绿**（0 failed / 0 skipped），CT `suite.log` 头部为 `=otp_release 29`、`=emulator_vsn 17.1.1`。真实分布式与两个负向用例均实跑（0.200 s / 0.232 s / 1.825 s / 1.412 s），D2 的「拨出按 SAN 绑定、拨入不校验」不对称在 29 上原样成立。详见 ADR-035「落地验证记录」的定稿说明。

### 14.4 S12-D 边界的后续放开：MQ-15 共享订阅集群再均衡（2026-11-25 交付）

上面 §14.2 的 S12-D 收口记录（`roadmap.md:527`、`:545`）与 ADR-034 D5 都把「**shared 组跨节点不交付**」记为 v1 边界，并写明*「放开它需要分布式 claim（新 ADR），本期不做」*。**2026-11-25 的 MQ-15 就是这里预留的那件事**——它没有改写 D5 的裁决正文，而是以独立设计稿 + 默认关闭的 feature flag 增量放开：

- **交付**：`broker_subscription:claim/ack/release` 的分配决策搬进 ra 元数据组（`shared_assignments` + `shared_consumers` 两表、7 条命令：`shared_claim/7`、`shared_ack/4`、`shared_release/3`、`shared_release_node/1`、`shared_reclaim/5`、`shared_join/3`、`shared_leave/2`），跨节点互斥由 ra 单线程 apply 保证；worker 的本地 ETS 行降级为只读镜像。附崩溃回池（`broker_cluster_nodedown` 调 `shared_release_node/1`）与阈值再均衡（`quota_hit` 后按 `max-min > hysteresis` + cooldown 触发 `shared_reclaim`，复用 poll tick，无新进程）。
- **开关**：`broker_subscription.cluster_shared_rebalance`，默认 `false`。**关时 `cross_node_subscribe_ok/2` 与 D5 逐字相同**（拒绝 `{cross_node_shared_unsupported, P}`，零回归）；开时才放行跨 owner 分区的 shared join。完整跨节点 body 投递还需 `broker_cluster.cross_node_delivery` 同开。
- **仍是 D5 的边界**：不追求跨节点 exactly-once、owner 仍是读热点、默认关闭。放开的是「分配决策的跨节点串行化」，不是第二套消息内核。
- **证据**：`broker_cluster_meta_SUITE`（两表 + 7 命令 + `shared_release_node`）、`broker_cluster_SUITE`（经真实 ra 的 claim/ack/release）、`broker_subscription_shared_dist_SUITE`（3 peer：跨节点并发 claim 不重复、崩溃 offset 回池可回收、阈值 reclaim 改派）、worker_SUITE 的 flag off/on 双路径。全量 `rebar3 ct` **1945/1945**（0 failed / 0 skipped）、dialyzer 0 warning、xref 仅既有 unused-export。
- **同步落点**：`docs/operations.md` §5.4 + §5.4.1、`docs/architecture.md`（app 表 / §6 配置面 / §9 边界行）、`docs/security.md` §12.7 第 3 条、`docs/protocol-compatibility.md` §4.26.1、`docs/compatibility/unifiedmq-mqtt-family-gap.md` MQ-15 行、`docs/mqtt-feature-comparison.md` §4.1/§4.6、`docs/todo.md`。设计稿 `docs/superpowers/specs/2026-11-24-mq15-shared-subscription-cluster-rebalance-design.md`，计划 `docs/superpowers/plans/2026-11-24-mq15-shared-subscription-cluster-rebalance.md`（7 task）。

---

## 15. S13 — 行业遥测协议前端（**全部交付**：SL651-2014 + HJ 212-2017 + DL/T 376.1 + DL/T 645-2007 + JT/T 808 + JT/T 1078 + JT/T 809 + JT/T 905 + GB/T 32960 + JT/T 主动安全附件 已交付）

> 目标：为 UnifiedMQ 增加行业遥测协议族的**非串口**前端，复用既有 `broker_router` destination + `broker_queue` WAL + `broker_subscription` 投递语义。总控计划与各子计划在 `docs/superpowers/plans/2026-12-05-*`。首批 6 个协议交付后，2026-12-07 追加 JT/T 809、JT/T 905、GB/T 32960、主动安全附件 4 个前端。

### 15.1 范围裁决

| 协议族 | 纳入 | 传输 | 明确排除 |
|---|---|---|---|
| SL651-2014 水文遥测 | ✅ **已交付（S13-A 模板）** | TCP（HEX + ASCII 两种编码） | — |
| HJ 212-2017 污染源 | ✅ **已交付（S13-B P1）** | TCP | — |
| DL/T 376.1 用电采集 | ✅ **已交付（S13 P2）** | TCP | — |
| DL/T 645-2007 电能表 | ✅ **已交付（S13 P3，仅 TCP）** | TCP | 串口 RTU 主/从 |
| JT/T 808 车联网 | ✅ **已交付（S13 P4）** | TCP（服务端） | 区域/苏标/粤标主动安全业务逻辑 |
| JT/T 1078 音视频 | ✅ **已交付（S13 P5，只收流落地）** | TCP | 转码 / RTP / FLV / HLS / WS 分发 |
| JT/T 809 平台间数据交换 | ✅ **已交付（S13 追加，只收上行）** | TCP（服务端） | 平台登录/应答等平台业务 |
| JT/T 905 出租汽车 | ✅ **已交付（S13 追加，只收上行）** | TCP（服务端） | 平台应答/下发 |
| GB/T 32960 新能源汽车 | ✅ **已交付（S13 追加，只收明文上行）** | TCP（服务端） | RSA/AES 加密体解密 |
| JT/T 主动安全附件 | ✅ **已交付（S13 追加，只收块）** | TCP（服务端） | 文件重组/上传应答 |

### 15.2 分期

| 期 | 协议族 | 前置 |
|---|---|---|
| **P0** | SL651-2014（**模板，已交付**） | — |
| P1 | HJ 212-2017（文本键值段 + ASCII 帧，**已交付**） | P0 验收通过 |
| P2 | DL/T 376.1（二进制帧 + 控制域，**已交付**） | P0 验收通过 |
| P3 | DL/T 645-2007 TCP（`+0x33` 数据域、前导 FE，**已交付**） | P0 验收通过 |
| P4 | JT/T 808（0x7E 转义 + XOR + BCD 手机号 + 分包，**已交付**） | P0 验收通过 |
| P5 | JT/T 1078（复用 JT808 信令 + 媒体连接聚合落地，**已交付**） | P4 验收通过 |
| P6 | JT/T 809 平台间数据交换（`5B`/`5D` 转义 + CRC16，**已交付**） | 模板稳定 |
| P7 | JT/T 905 出租汽车（`7E` + 6 字节 BCD ISU，**已交付**） | 模板稳定 |
| P8 | GB/T 32960 新能源汽车（`##` + 长度 + BCC，**已交付**） | 模板稳定 |
| P9 | JT/T 主动安全附件（`30 31 63 64` + 文件名/偏移/长度，**已交付**） | 模板稳定 |

### 15.3 已交付：SL651-2014（S13-A，2026-12-05）

- **app**：`apps/broker_proto_sl651/`（app/sup/listener/conn + `sl651_codec`/`sl651_frame`/`sl651_reassembly`/`sl651_publish`），出厂 `enabled => false` 零 socket。
- **ADR**：`docs/adr/039-sl651-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.27。
- **测试**：6 套件（app 4 / codec 11 / frame 5 / reassembly 6 / publish 3 / listener 5 = 34 例），覆盖出厂零 socket、逐字节线格式与 CRC、粘包拆包噪声、M3 重组、真实 WAL 发布与真实 TCP 确认。变异自检：CRC 初值、CRC 多项式、`frame_size` 的 STX 长度常量三处均使 codec 套件变红（7 / 7 / 4 例）。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例。

### 15.4 已交付：HJ 212-2017（S13-B P1，2026-12-06）

- **app**：`apps/broker_proto_hj212/`（app/sup/listener/conn + `hj212_codec`/`hj212_frame`/`hj212_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`##` + 4 位十进制数据段长度 + 数据段 + 4 位大写十六进制 CRC16/IBM（init `0xFFFF` poly `0xA001`，**字节异或进高字节** `crc_reg = (crc_reg>>8)^byte`，非标准 Modbus）+ `\r\n`；数据段 `QN/ST/CN/PW/MN/Flag/[PNUM;PNO;]CP=&&..&&`，`Flag` 位 `A/D/V0`；**逐帧独立发布**，不做字节级重组（`D` 位只标记记录分组）。**勘误（2026-12-07）**：早期 CRC 误用标准 Modbus 且误判标准示例为「勘误」，真实第三方实现暴露后已修正（`hj212_codec:crc16/1` 改为 `(crc>>8)^byte`，全部样例 CRC 重算；标准示例 `1C80` 现被正确复现）。
- **destination**：`hj212/<MN>/<CN>`；`A` 位置位且非应答命令时连接内回 `CN=9014;Flag=4;CP=&&&&`。
- **ADR**：`docs/adr/040-hj212-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.28。
- **测试**：5 套件（app 4 / codec 16 / frame 7 / publish 3 / listener 6 = 36 例），覆盖出厂零 socket、逐字节线格式与 CRC、粘包拆包噪声、真实 WAL 发布与真实 TCP `9014` 应答、坏帧后连接存活、空闲超时。变异自检：CRC 初值、`A` 位判定、`CP=&&` 段内逗号展开三处均使 codec 套件变红（9 / 2 / 1 例）。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例。

### 15.5 已交付：DL/T 376.1（S13 P2，2026-12-06）

- **app**：`apps/broker_proto_dlt376/`（app/sup/listener/conn + `dlt376_codec`/`dlt376_frame`/`dlt376_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`68` + 长度域 4 字节（两组相同 2 字节小端 `L16`，`FLen = L16 bsr 2`，低 2 位 `length_flags`）+ `68` + 控制域 1 + 地址域 `A1`(2 BE)+`A2`(2 BE)+`A3`(1) + 用户数据 `FLen-6` + 算术校验和 1 + `16`；`UserData` 首两字节按结构位置读作 `afn`/`seq`。
- **destination**：`dlt376/<addr-hex>`（5 字节地址大写十六进制）。
- **边界**：**只收上行**，不做 AFN 业务解析，**不做协议确认**（终端若要求应用层确认需平台侧另实现）。
- **ADR**：`docs/adr/041-dlt376-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.29。
- **测试**：5 套件（app 4 / codec 12 / frame 7 / publish 3 / listener 4 = 30 例），覆盖出厂零 socket、逐字节线格式与算术校验（含真实 `datagramFromBaidu` 样例）、粘包拆包噪声、真实 WAL 发布、真实 TCP 落地与空闲超时。变异自检：校验和算法、`FLen-6`、长度 `bsr 2` 三处均使测试变红。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例。

### 15.6 已交付：DL/T 645-2007（S13 P3，仅 TCP，2026-12-06）

- **app**：`apps/broker_proto_dlt645/`（app/sup/listener/conn + `dlt645_codec`/`dlt645_frame`/`dlt645_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`[前导 FE*]` + `68` + 地址 6（BCD，低字节先发）+ `68` + 控制码 1 + 数据长度 1 + 数据域（线上每字节 `+0x33`，解码 `-0x33`）+ 算术校验和 1 + `16`；校验和覆盖第一个 `68` 到数据域末，**不含前导**。
- **destination**：`dlt645/<addr-bcd-hex>`（显示序 6 字节地址大写十六进制）。
- **边界**：**仅 TCP**（串口 RTU 主/从排除）；**只收上行**，不充当主站发请求，也不回响应。
- **ADR**：`docs/adr/042-dlt645-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.30。
- **测试**：5 套件（app 4 / codec 13 / frame 8 / publish 3 / listener 4 = 32 例），覆盖出厂零 socket、逐字节线格式与算术校验（READ_DATA/READ_ADDR/RESPONSE/前导四组向量）、`+0x33` 往返、粘包拆包噪声与前导、真实 WAL 发布、真实 TCP 落地与空闲超时。变异自检：校验和算法、`-0x33` 解码、校验覆盖地址三处均使测试变红。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例。

### 15.7 已交付：JT/T 808（S13 P4，车联网，2026-12-06）

- **app**：`apps/broker_proto_jt808/`（app/sup/listener/conn + `jt808_codec`/`jt808_frame`/`jt808_reassembly`/`jt808_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`7E` + MsgID 2（BE）+ 消息体属性 2（BE）+ `[版本 1 = 0x01 + 手机号 10（BCD）]` 或 `手机号 6（BCD）` + 流水号 2（BE）+ `[总包数 2 | 包序号 2]` + 消息体 + XOR 校验 1 + `7E`；正文 `7D 01`→`7D`、`7D 02`→`7E` 转义还原；消息体属性低 10 位（`0x03FF`）= BodyLen、`0x2000` = 分包、`0x4000` = 2019 版、`0x0400` = RSA；头长 2013 不分包 12 / 2013 分包 16 / 2019 不分包 17 / 2019 分包 21，分包项 4 字节（无 pkg id）。
- **destination**：`jt808/<phone-hex>/<msg-id-hex>`（手机号原始字节大写十六进制 + 4 位消息 ID 十六进制）。
- **分包重组**：`jt808_reassembly` 按 `{手机号,消息ID,流水号}` 有界重组，集齐后清分包位并拼接消息体。
- **边界**：**仅上行落地**；**不回任何字节**（平台侧应答如 `0x8001`/`0x8100`/`0x9105` 留给平台）；**不做主动安全（区域/苏标/粤标）业务**；**不做消息体业务解析**。
- **ADR**：`docs/adr/043-jt808-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.31。
- **测试**：6 套件（app 4 / codec 12 / frame 7 / reassembly 7 / publish 4 / listener 5 = 39 例），覆盖出厂零 socket、逐字节线格式与 XOR（2013/2019/分包五组向量）、`0x7E` 转义往返、粘包拆包噪声、分包按序/乱序/独立键重组与上限、真实 WAL 发布、真实 TCP 落地（含分包重组）与空闲超时。变异自检：XOR 算法、长度掩码、转义表、2019 手机号长度四处均使测试变红。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例（示例端口 5004）。

### 15.8 已交付：JT/T 1078（S13 P5，音视频流，只收流落地，2026-12-06）

- **app**：`apps/broker_proto_jt1078/`（app/sup/listener/conn + `jt1078_codec`/`jt1078_frame`/`jt1078_aggregate`/`jt1078_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`30 31 63 64` + V/P/X/CC（`0x81`）+ M/PT + 包序号 2（BE）+ SIM（BCD[`sim_bytes`]）+ 逻辑通道 1 + 数据类型/分包标记 1 + `[时间戳 8]`（透传无）+ `[LastI 2 + LastF 2]`（仅视频）+ 数据体长度 2（BE）+ 数据体；头长（`sim_bytes=6`）视频 30 / 音频 26 / 透传 18，长度字偏移 28/24/16；无转义、无校验、无填充，靠魔法字与长度字分帧；`sim_bytes` 支持 6（2016）与 10（粤标）。
- **聚合**：`jt1078_aggregate` 按 `{sim,channel,pt}` 把媒体体按到达顺序聚合，在帧边界（`M=1` 或原子/末包）emit 一个 blob，超 `max_stream_bytes` 截断并标 `truncated`，关闭/空闲 flush 半帧，`max_streams` 限并发累加器。
- **destination**：`jt1078/<sim-hex>/<channel-hex>`（SIM 原始字节大写十六进制 + 2 位通道十六进制）。
- **边界**：**只收流落地**——不转码、不重封装（FLV/HLS/PS）、不做 RTP/RTSP/WS 分发、不解析媒体负载语义；**不回任何字节**（媒体连接无应答，控制信令 `0x9101`/`0x9102`/`0x9105` 由 P4 的 JT/T 808 通道负责）。
- **ADR**：`docs/adr/044-jt1078-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.32。
- **测试**：6 套件（app 4 / codec 11 / frame 8 / aggregate 7 / publish 4 / listener 5 = 39 例），覆盖出厂零 socket、逐字节媒体头（视频/音频/透传/SIM=10）、`30 31 63 64` 重同步/粘包/拆包/坏头、按 `{sim,channel,pt}` 帧聚合与上限截断、真实 WAL 发布、真实 TCP 收流落地与半帧关闭 flush。变异自检：视频长度偏移、魔法字校验、帧边界谓词、上限截断阈值、sim-hex 大小写五处均使测试变红（sim-hex 为补齐大小写覆盖新增向量后变红）。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例（示例媒体端口 1078）。

### 15.9 每期验收门禁

- [x] 六个前端各自的 app 套件全部通过（**P0** SL651 34 / **P1** HJ 212 36 / **P2** DL/T 376.1 30 / **P3** DL/T 645-2007 32 / **P4** JT/T 808 39 / **P5** JT/T 1078 39；P5 时点全量 `rebar3 ct` **2599/2599 全绿**）
- [x] `rebar3 dialyzer` 无新增告警（**仅既有 `pulsar_conn.erl:238:9`**，六个前端零新增）
- [x] `rebar3 xref` 无新增 unused export 类别（**六前端合计 8 条 test-only export**〔codec/frame/publish 的纯函数与 `is_magic`/命名函数，仅被各自 CT 引用〕，与 P3/P4 同一已接受策略，无 undefined/unreachable）
- [x] `rebar3 release` 成功且默认 release 启动时六个前端零 socket（`rebar3 as prod release` 装配 `unified_mq-0.1.0`；release 内六个 app 均 `{enabled,false}` / `{listeners,[]}`，逐一验证）
- [x] 新 app 的 `enabled=false` 零子进程用例、`enabled=true` 真实 socket 用例均通过（**每 app `app_SUITE` 的 `disabled_starts_with_no_children` + `enabled` 起真实 ranch listener**；六 app 全覆盖）
- [x] `docs/protocol-compatibility.md`（§2 矩阵六行 + §4.27–§4.32）与 `docs/roadmap.md`（§15.1–§15.9、ADR-039~044 索引）已更新
- [x] 容量测量（HJ 212）：`docs/benchmarks/2026-12-07-s13-hj212-capacity.md`（驱动真实 `hj212_listener` + 真实 TCP 客户端；前端+内核 RAM 上限与真实 ext4/NVMe durable 口径分开列；单核 codec ~150 µs/帧、`W=32` 前端上限 ~5.5k 帧/s）
- [x] 容量测量（SL651，第二应答族）：`docs/benchmarks/2026-12-07-s13-sl651-capacity.md` + `test/protocol-compatibility/s13/bench/{sl651_bench.erl,run_sl651_bench.sh}`（真实 `sl651_listener` + 真实 TCP 客户端，ETX 上行发布后回 EOT 确认；RAM 口径 `W=32` ~6.2k 帧/s、publish ~2.8k/s，生产口径 `W=8` ~2.0k、`W=32` ~4.9k——与 HJ 212 同构，差异方向正好是 codec 便宜约 40 倍）
- [x] codec 成本横评：`docs/benchmarks/2026-12-07-s13-codec-cost.md` + `test/protocol-compatibility/s13/bench/{codec_bench.erl,run_codec_bench.sh}`（同一 harness 量六族 decode/encode µs/帧；五个二进制族个位数 µs〔JT/T 808 ~4–6 µs 最贵，DLT 376/1078 ~0.5–1 µs〕，HJ 212 因 ASCII 键值报文贵一个数量级 ~131 µs 解码 / ~18 µs 编码——补齐「同构前端、只在 codec 上分叉」的容量差异证据）。**2026-12-08 追加**：`sample_frames/0` 由六族扩到**十族**，P6–P9 四族（JT/T 809 / JT/T 905 / GB/T 32960 / 主动安全附件）用 `conformance_golden` 钉住且已证逐字节 round-trip 的 golden 字面量并入同一 harness；新读数落报告 **§8**（产物 `results/2026-12-08-ten/`），§1–§7 的六族读数保留不改。三次中位：JT/T 809 **11.36 / 10.84 µs**（十族最贵的二进制族，全帧反转义 + CRC-16/CCITT-FALSE + 22 字节定长头）、JT/T 905 4.46 / 3.90、GB/T 32960 0.78 / 0.98（与 JT/T 1078 同量级）、主动安全附件 4.22 / 0.68（解码/编码 6:1 不对称），HJ 212 仍 105.72 / 14.76（比 809 再贵约一个数量级）。原六族同日重测低 5–20% 属运行噪声，量级与排序不变；`run_codec_bench.sh` 新增 `BENCH_RESULTS` 覆盖输出目录，不覆盖历史产物
- [x] **第三方互操作证据脚手架**（**方法备好 + JT/T 808 / HJ 212 / JT/T 1078 / DL/T 645 / SL651 / DL/T 376.1 六族已有真实第三方实现参与**）：`test/protocol-compatibility/s13/conformance/{conformance_golden.erl,run_conformance.sh,README.md}` + `results/golden_vectors.json`——用出厂 codec 对六族各钉一条 golden vector（inbound 字节 → parse map、round-trip、两族应答回包字节、publish destination），并附真实客户端到位后逐条填的证据清单。**这是「如何取证」而非「已有完整客户端证据」**：本脚手架本身不跑外部客户端。**更新（2026-12-07）**：`test/protocol-compatibility/s13/thirdparty/jt808-go/` 现有一份真实公开第三方 Go 库 `github.com/flash520/jtt808` v0.0.1——用它终端侧编码器产出真实 `0x0200` 位置汇报帧（43 字节线上 / 28 字节体），我们的 `jt808_codec` 与**真实监听器**逐字节接受（`s13_e2e_conformance_SUITE:jt808_thirdparty_go` 进回归门禁，`run.sh` 可重生成并 diff `frame.json`）。这把「**没有任何**第三方实现参与」收窄成「**JT/T 808 上行已有第三方编码器产出被逐字节接受**」；但它是**编码器**而非完整终端 SDK 会话。**更新（2026-12-07）**：`test/protocol-compatibility/s13/thirdparty/hj212-go/` 又有第二份真实公开第三方 Go 库 `github.com/flash520/hj212` v0.0.6，且是**双向**——它编码真实 HJ 212 `CN=2011/ST=32/Flag=5` 上行帧被我们 codec+监听器逐字节接受（`s13_e2e_conformance_SUITE:hj212_thirdparty_go` 进回归门禁，断言发布 body + `CN=9014` 回包字节），又用**它自己的解码器 + `CRCCheckout`** 校验我们回的 `CN=9014` 应答（`crc_ok=true`，其 CRC 实现独立于我们）。**这条证据还抓到一个真实、会阻断互操作的 bug**：`hj212_codec:crc16/1` 原用标准 Modbus（`crc ^= byte`），而标准附录 A 是 `crc_reg = (crc_reg>>8) ^ byte`（异或进**高**字节），导致真实的第三方帧、乃至**标准自带的示例帧**都被拒（`bad_crc`）——已修正并重算全部样例 CRC（标准示例 `1C80` 现被正确复现）。**更新（2026-12-07 #3）**：`test/protocol-compatibility/s13/thirdparty/jt1078-go/` 再添一份真实公开第三方 Go 库 `github.com/cuteLittleDevil/go-jt808/protocol/jt1078` v1.18.2（**作者独立于上面 808 那份**）——编码真实 JT/T 1078-2016 G.711A 音频帧（34 字节线上 / 8 字节媒体体），被我们 `jt1078_codec`+真实监听器逐字节接受、发布媒体体到 `jt1078/013912345678/01`（`s13_e2e_conformance_SUITE:jt1078_thirdparty_go` 进回归门禁，非空证明：期望体改 `<<1>>` 即红）。**更新（2026-12-07 #4）**：`test/protocol-compatibility/s13/thirdparty/dlt645-py/` 再添一份真实公开 Python 库 `dlt645` v3.2.0（Apache-2.0，PyPI+gitee）——这是**主从问答式族里方向正确**的一例：库站在**电表（从站）侧**编码真实 `0x91`「读数据」响应帧（正是我们收数侧前端收到的方向），(a) 逐字节复现我们已提交的 golden `read_response`、(b) 产出的真实表响应 `68060504030201689104674533338c16`（表 `010203040506` → 数据 `34120000`）被 `dlt645_codec`+真实监听器逐字节接受、发布到 `dlt645/010203040506`（`s13_e2e_conformance_SUITE:dlt645_thirdparty_py` 进回归门禁，非空证明：期望体改 `<<1>>` 即红），且 (c) 用它自己的 `DLT645Protocol.deserialize` 独立解我们的 golden 帧。**更新（2026-12-07 #5）**：`test/protocol-compatibility/s13/thirdparty/sl651-go/` 再添一份真实公开 Go 库 `github.com/comger/sl651`（钉死提交 `a20a6ae8`，编解码在其 `internal/sl651` 包，README 声明 MIT 但无 LICENSE 文件，故按提交号 clone 注入 driver 驱动、不 vendor/不重分发）——是**双向互认**：库用自己的 `Parse` 解我们已提交的 golden `timing_etx` 上行帧（station/function/body 与我们 codec 一致），又用自己的 `BuildMessage` 造一条真实终端→中心 `0x31` 定时报帧，被 `sl651_codec`+真实监听器逐字节接受、发布到 `sl651/3031323334/31`（`s13_e2e_conformance_SUITE:sl651_thirdparty_go` 进回归门禁，非空证明：期望体改等长全零即红）。因库把真实时刻+随机流水号写进不透明 body，`run.sh` 只 diff 确定性字段+固定 golden 解码、CT 钉一份抓取样本。**更新（2026-12-07 #6）**：`test/protocol-compatibility/s13/thirdparty/dlt376-java/` 补齐最后一族 DL/T 376.1——真实公开 Java 库 `github.com/turtlerrrrr/protocol376.1`（钉死提交 `fab6207f`，Maven 工程、无 LICENSE 文件，故按提交号 clone 编译驱动、不 vendor/不重分发；父 POM 未发布、用 `javac`+Maven Central 依赖编译未改源码）——是**独立、双向**：库用自己的 `encode` 造出真实终端→主站多 AFN 帧（Confirm/Deny/login/logout/terminalTime），五帧全部被我们 codec+真实监听器逐字节接受、`encode/1` 逐字节回环、发布到 `dlt376/341278562C`（`s13_e2e_conformance_SUITE:dlt376_thirdparty_java` 回放 Confirm 帧进回归门禁，非空证明：期望体改等长全零即红）；又用自己的 `decode` 把简单帧解回来，command/地址与我们一致；且它是**独立于 `go3761`**（我们 codec 的建模参考）的另一实现。六处第三方实现（JT/T 808 上行编码器 + HJ 212 双向编解码器 + JT/T 1078 上行编码器 + DL/T 645 电表响应编码器 + SL651 双向编解码器 + DL/T 376.1 双向编解码器）都仍是**编解码器/编码器**而非完整终端 SDK 会话，故**不关闭**「需要一台真正外部终端 SDK 做完整会话」这一项——但六个非串口族**已全部**有真实第三方实现参与。**更新（2026-12-07 #7）**：`test/protocol-compatibility/s13/thirdparty/jt808-cld/` 为最弱的 JT/T 808 族再补一份**独立作者**的公开实现 `github.com/cuteLittleDevil/go-jt808/protocol` v1.18.2（与 flash520 编码器不同作者），对**我们 server 已接受的同一 28 字节 `0x0200` 帧**做**逐字段解码**（lat/lon/alt/speed/dir/time 与编码值一致）并解两条 golden 帧的头（JT2013/JT2019），`run.sh` 复现 `decoded.json`。这是**解码侧、第三方 ↔ 第三方**交叉校验，证明线格式非某一家库私有约定；**不新增 server 级 CT case**（服务端证据仍是 `jt808_thirdparty_go`），也不关闭上述「完整终端 SDK 会话」项。**更新（2026-12-07 #8）**：`test/protocol-compatibility/s13/thirdparty/jt1078-assettrack/` 补齐 JT/T 1078 这一「单库 + 单方向」族——用**另一作者**的公开实现 `github.com/assettrackhq/jt808`（`stream` 子包 v0.3.0，Apache-2.0、**零依赖**；其自带 `conformance/` 正与 cuteLittleDevil 互相编解码比对）对**我们 server 已接受的同一 34 字节帧**及三帧 golden（`audio`/`video_p`/`transparent`，覆盖音频/视频/透传三种头型）做**解码**，SIM/信道/PT/marker/SN/类型/分包/时间戳/载荷与 `jt1078_codec` 逐字段一致，`run.sh` 复现 `decoded.json`。这是解码侧第三方 ↔ 第三方交叉校验，**不新增 server 级 case**（服务端证据仍是 `jt1078_thirdparty_go`），也不关闭「完整终端 SDK 会话」项；至此六族里**每一个**都既有编码侧、又有（至少一族他作者/他方向的）独立解码侧参与。**更新（2026-12-07 #9）**：把「可复现」做成一条命令——`test/protocol-compatibility/s13/thirdparty/run_all.sh` 逐个跑完全部八个 harness（六族主证据 + 两个解码侧交叉校验），各自重生成/解码并与已提交产物逐字节 diff，最后打印 `PASS/FAIL/SKIP`、任一 FAIL 非零退出；本机实测 **PASS=8 FAIL=0 SKIP=0**（`jt1078-assettrack` 需 Go≥1.27，脚本自动发现缓存工具链并清 `GOROOT`；前置缺失记 SKIP 非 PASS，`run.sh` 首跑需网络或已填充模块缓存）。这收窄了「可复现」这一要求的口径（从「我手跑过」到「任何人一条命令可复跑」），仍**不关闭**「完整终端 SDK 会话」项。**更新（2026-12-07 #10）**：`test/protocol-compatibility/s13/thirdparty/hj212-go/run_session.sh` 补上**持久连接多帧会话**这一新轴向——起一个只开 HJ212 前端的临时真实节点（启动配方同 `s13_e2e_conformance_SUITE`），让 `flash520/hj212` 在**同一条** TCP 连接上连发 3 条 QN 递增的 `CN=2011/Flag=5` 上行，逐条用它**自己的** `Header.Decode` + `CRCCheckout` 解我方 `CN=9014` 应答，断言 `cn=9014`、`qn/st/mn` 回显该请求、`crc_ok=true`，转录逐字节 diff 已提交的 `session.json`（本机 PASS）。这补的是单帧测不到的**连接复用 + 逐帧应答关联**（3 条 QN 不同，若应答串位/取旧包即 QN 不符）；**边界**：socket 循环是薄驱动、协议编解码归第三方库，**无断线重连/登录状态机**，**不是**打包终端 SDK，故该未关闭项依旧未关闭。运行中另发现该库 `CRCCheckout` 的 `[]byte` 分支写成 `for bb := range msg.([]byte)`（range 得到下标而非字节值）导致该分支算错 CRC、传 `string` 才对，已如实记录并统一传 `string`（不改第三方代码）——再次说明**第三方库也要交叉验证**。**更新（2026-12-08 #11）**：P6–P9 四族同步补上第三方实现交叉核对——`test/protocol-compatibility/s13/thirdparty/{jt809-csharp,jt905-csharp,jt32960-csharp,jtactive-csharp}/`，四份 harness 同一模板（钉死提交的 C# 库 clone 到仓树之外、`ProjectReference` 编译仓内驱动、不 vendor；库**编码**一条真实终端帧 + 库**解码**我们的 golden 帧，`run.sh` 逐字节 diff `frame.json`）。库与提交：`SmallChi/JT809` `4e3d2ce`（编码 `0x1200` + 子业务 `0x1201`，`EncryptKey=0x5B5A5D5E` 让库自己写出全部四种转义对）、`SmallChi/JT905` `8fe20a5`（编码 `0x0200`，流水号 126 触发 `7D/7E` 转义）、`SmallChi/JTNewEnergy` `16c058c`（编码 GB/T 32960 `0x04` 登出，golden 未覆盖）、`SmallChi/JTActiveSafety` `c75e065`（编码 `alarm.xlsx` 第二块 `offset=5`，golden 只覆盖 `offset=0`）。四帧全部进 `s13_e2e_conformance_SUITE`（16 → **20** 例）被真实监听器逐字节接受、发布 body 命中、前端不回包；四份实测 **PASS=4 FAIL=0 SKIP=0**，`run_all.sh` 因此扩到 **12 个 harness**（`PASS=12`）。**边界如实**：这四个 C# 库正是我们四个 codec 的建模参考，属「对参考实现的交叉核对」而非独立实现，证据强度低于原六族，仍**不关闭**「完整外部终端/平台 SDK 会话」项；四族上游多面向 `net10.0`，`run.sh` 只在私有副本里改配构建为 `net8.0`（不改源码），离线用 `JT809_UPSTREAM`/`JT905_UPSTREAM`/`JT32960_UPSTREAM`/`JTACTIVE_UPSTREAM` 指向钉死提交的 clone。
 - [x] **互操作契约自我守**（收口后续，四 CT 套件，仍在无第三方客户端这一边界内）：`s13_conformance_golden_SUITE`（codec 级漂移护栏——重算向量逐字节 diff 已提交的 `golden_vectors.json`，任一 codec 行为变化即 CI 红）+ `s13_e2e_conformance_SUITE`（把契约字节在**真实监听器**上回放：起真实内核+前端临时端口、订阅 `destination`、原样 `send` 各向量 `inbound_hex`，断言发布落地该 topic **且订阅端 body 逐字节 == `expected_payload_hex`**（此前只断言「是任意二进制」，发空/错 body 也能过）+ 两应答族回包字节 == `outbound_reply_hex` / 只入族无回包；M3 单分片不发布、JT/T 808 分包到齐合成一帧、JT/T 1078 媒体帧关连接冲刷）+ `s13_multi_front_end_SUITE`（**六前端同框一个内核**——此前每监听器套件只起一个——断言六族各落互不相同的 `destination` 不串扰 + 两应答族各开三并发客户端带不同标识，断言每个客户端收到的回包都回显**自己的**标识，护栏「回复串到别的 socket」）+ `s13_reference_client_SUITE`（**换运行时验**——拉起一个**第一方**跨语言参考客户端 `client/s13_reference_client.py`（纯 Python 3 标准库，无 pip 依赖）连真实监听器，断言两应答族收到的回包逐字节 == `outbound_reply_hex`、只入族在该 socket 上不回任何包；客户端**故意不解码**协议，只当薄见证者。CT 套件驱动**十四个场景覆盖全部六族**：HJ 212 `upload` 回包逐字节命中 + HJ 212 `noack`（应答族但此帧不回包，须观测静默）+ SL651 `timing_etx`/`ascii_etx` 两帧回包命中 + 每族一条只入向量验静默 + **并发回复隔离**（SL651 三并发客户端各带不同站号、HJ 212 三并发客户端发同帧，断言每个连接收到回自己的回包——把 `s13_multi_front_end_SUITE` 的并发隔离结论换成非 Erlang 进程再验一遍）+ **持久连接多帧**（一条连接连续上送、每帧各得回包）+ **坏校验帧**（发翻坏校验字节的帧，断言服务器不回任何字节、连接存活、随后合法帧仍回包——真实终端最可能的互操作失败，各 app listener 套件只证了「坏帧后好帧仍通」的存活半边、没证「坏帧本身不回字节」这半边）。回包读取**分片安全**（`recv_exact`/`recv_until_quiet` 累积，替代单次 `recv` 只读前缀的旧缺陷，另有强制分片自测 + 负向对照）。解码仍由 codec 侧守）。契约从「codec 能复现」收紧到「服务器真按它收发、且并发下回复隔离、且**跨运行时**从非 Erlang 进程验应答路径、且**连接复用与坏帧错误路径**都验」。**边界如实**：这仍是**第一方**证据（我们的 Python、我们的契约），把「无客户端证据」从「完全缺」收窄到「缺真正的外部 Java/Go 客户端」，但**不关闭**下方第三方客户端清单。**更新（2026-12-07）**：`s13_e2e_conformance_SUITE` 另加一条 `jt808_thirdparty_go` case——真实公开 Go 库 `flash520/jtt808` 编码的真实 `0x0200` 帧原样回放进真实监听器、断言发布 body 逐字节命中（非空证明：期望体改 `<<0>>` 即红）。**更新（2026-12-07 #2）**：再添 `hj212_thirdparty_go`——真实公开 Go 库 `flash520/hj212` 编码的真实 `CN=2011` 上行帧原样回放进真实监听器、断言发布 body 逐字节命中且 `CN=9014` 回包逐字节命中（非空证明：期望体改 `<<1>>` 即红），**并借此抓到并修复 `hj212_codec:crc16/1` 的真实 CRC bug**（标准 Modbus → 附录 A 的 `(crc>>8)^byte`，标准示例 `1C80` 现被正确复现；全部样例 CRC 重算）。现共**六处**真实第三方实现参与（JT/T 808 上行编码器 + HJ 212 双向编解码器 + JT/T 1078 上行编码器 + DL/T 645 电表响应编码器 + SL651 双向编解码器 + DL/T 376.1 双向编解码器），六个非串口族已全部有真实第三方实现参与，第三方清单已收窄至只剩「真正外部终端 SDK 做完整会话」这一项。

**状态口径**：**S13 六个代码期全部交付、S13 整体收口**（**P0** SL651-2014 → **P1** HJ 212-2017 → **P2** DL/T 376.1 → **P3** DL/T 645-2007〔仅 TCP〕→ **P4** JT/T 808 → **P5** JT/T 1078〔只收流落地〕）。六个非串口行业遥测前端 app（ADR-039~044），出厂默认 `enabled => false` 零 socket、复用 `coap_resource` 同一 publish 缝隙（`broker_event:apply_policy/2` → `broker_router_hash:route/3` → `broker_queue:append/3` → `broker_subscription:dispatch/2`）。每期均按本门禁逐条实跑签认；P5 收口时全量 `rebar3 ct` **2599/2599 全绿**（0 failed / 0 skipped）、`dialyzer` 仅 1 条既有告警、`xref` 8 条 test-only unused export、`rebar3 as prod release` 装配成功、六 app 出厂零 socket 全部实测通过。分支 `feature/industry-protocol-frontends` 已快进合并入 `main`（`526d2ee..c473d57`）并推送 `origin/main`，`progress.md` 头部状态与基线（**2599/2599**）已同步。

**2026-12-07 追加**：`SmallChi` 系列 C# 仓库再落四个前端——**JT/T 809**（平台间数据交换，`5B`/`5D` + CRC-16/CCITT-FALSE，ADR-045）、**JT/T 905**（出租汽车，`7E` + 6 字节 BCD ISU，ADR-046）、**GB/T 32960**（新能源汽车，`##` + 长度 + BCC，只落明文，ADR-047）、**JT/T 主动安全附件**（`30 31 63 64` + 文件名/偏移/长度，ADR-048）。四个 app（`broker_proto_jt809` / `jt905` / `jt32960` / `jtactive`）同为出厂 `enabled => false` 零 socket、只收上行不回任何字节、复用同一 publish 缝隙；验收为 16 个套件 **104/104**（各 app 4 例 app 姿态 + codec/frame/listener），全量 `rebar3 ct` **2734/2734 全绿（185 套件）**、`dialyzer` 仅 1 条既有告警（`pulsar_conn.erl:238`，四个新 app 零新增；过程中据 dialyzer 修掉 `jt809_codec` 的 `packet()` 类型缺 `wire_length` 键这一真实缺陷）、`xref` 504 条全为 unused export（其中四个新 app 32 条 test-only，无 undefined/unreachable）、`rebar3 release` 装配 `unified_mq-0.1.0` 成功且四个新 app 在 release 内出厂 `enabled => false` / `listeners => []` 逐一核对通过。

**2026-12-08 追加（互操作契约扩面）**：`test/protocol-compatibility/s13/conformance/` 的 golden vectors 由 **18 → 26** 条，新增 JT/T 809 `login_2011`（C# 参考 0x1001，72 字节）/ `time_header_2019`（2019 头 8 字节时间，`version2019` 配置显式）、JT/T 905 `location_0200`（C# 参考 0x0200，43 字节）/ `escaping_0700`（含 `7E`/`7D` 转义）、GB/T 32960 `heartbeat_07`（25 字节）/ `login_01`（67 字节）、主动安全附件 `attachment_alarm_xlsx`（C# 参考 67 字节）/ `attachment_empty_bin`（零长度块 62 字节）；`results/golden_vectors.json` 已重新生成，八条全部 `decode_ok=true` + 逐字节 round-trip，四族只入不回故 `outbound_reply_hex` 全 `null`。`s13_conformance_golden_SUITE:reply_rule` 增加四族恒不应答断言；`s13_e2e_conformance_SUITE` 增加 4 个 case（12 → **16** 例，`jt809` / `jt905` / `jt32960` / `jtactive`）把新向量原样回放进真实监听器（2019 头 case 在 boot 时显式 `version2019 => true`），断言精确 `destination` + 订阅端 body 逐字节命中；`s13_multi_front_end_SUITE` 由六前端扩到**十前端**（case 更名 `all_front_ends_coexist_on_one_kernel`），十族同框各自落到互不相交的 `destination`、并发回复隔离两例不变。全量 `rebar3 ct` **2738/2738 全绿（186 套件）**。**边界如实**：四族仍无第三方客户端/第三方实现证据，e2e 只证明「服务器照契约收、发、落」，不关闭「真正外部终端 SDK 做完整会话」这一项。
**2026-12-08 追加 #2（P6–P9 四族第三方 C# 交叉核对）**：`test/protocol-compatibility/s13/thirdparty/` 新增 `jt809-csharp/`、`jt905-csharp/`、`jt32960-csharp/`、`jtactive-csharp/` 四份 harness（`SmallChi` 的 MIT 库，钉死提交 `4e3d2ce` / `8fe20a5` / `16c058c` / `c75e065`）。同一模板：库 clone 到仓树之外、`ProjectReference` 编译仓内驱动、不 vendor；库**编码**一条真实终端帧（809 的 `0x1200/0x1201` 且 `EncryptKey=0x5B5A5D5E` 迫使 `5A01/5A02/5E01/5E02` 四种转义全出现、905 的 `0x0200` 流水号 126 触发 `7D/7E`、32960 的 `0x04` 登出 golden 未覆盖、jtactive 的第二块 `offset=5` golden 只覆盖 `offset=0`），库又**解码**我们的 golden 帧；`run.sh` 逐字节 diff `frame.json`。四帧全部进 `s13_e2e_conformance_SUITE`（**16 → 20** 例）被真实监听器逐字节接受并落库、前端不回包；四份实测 **PASS=4 FAIL=0 SKIP=0**，`run_all.sh` 扩到 **12 个 harness**。**过程中修掉一条真实测试缺陷**：`broker_proto_jt809, version2019` 的应用环境从 `time_header_2019` case 泄漏到后续 case，导致 2011 帧体被误当 2019 头吃掉前 8 字节——`apply_extra_env/2` 现显式复位。**边界如实（不要误读）**：这四个 C# 库**正是我们四个 codec 的建模参考**，所以是「对参考实现的逐字节交叉核对」，**不是独立实现的互认**，证据强度低于原六族；仍**不关闭**「需要真正外部终端/平台 SDK 做完整会话」这一项。全量 `rebar3 ct` **2742/2742 全绿（186 套件）**。

### 15.10 已交付：JT/T 809 平台间数据交换（S13 追加，2026-12-07）

- **app**：`apps/broker_proto_jt809/`（app/sup/listener/conn + `jt809_codec`/`jt809_frame`/`jt809_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`5B` + MsgLength 4（BE）+ MsgSN 4（BE）+ BusinessType 2（BE）+ MsgGNSSCENTERID 4（BE）+ Version 3 + EncryptFlag 1 + EncryptKey 4（BE）+ `[Time 8 仅 2019]` + Body + CRC16 2（BE）+ `5D`；`5B→5A01`/`5A→5A02`/`5D→5E01`/`5E→5E02` 转义；MsgLength 为未转义整帧长（含定界符与 CRC），固定长 2011 26 / 2019 34；CRC-16/CCITT-FALSE 覆盖 header+body；2019 版靠配置 `version2019` 选择。
- **destination**：`jt809/<gnss-center-id-hex>/<business-type-hex>`；交换类业务另带 `vehicle_no/vehicle_color/sub_business_type` 元数据。
- **边界**：**只收上行**、**不回任何字节**（登录/注销/链路检测应答等平台业务未做）；加密体只透传不解密。
- **ADR**：`docs/adr/045-jt809-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.33。
- **测试**：4 套件（app 4 / codec 9 / frame 6 / listener 6 = 25 例），出厂零 socket 与凭据门控、C# 登录向量逐字节、转义往返、2019 时间头、坏 CRC/坏头、粘包拆包噪声、真实 WAL 发布、真实 TCP 落地与空闲超时。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例（示例端口 8509）。

### 15.11 已交付：JT/T 905 出租汽车（S13 追加，2026-12-07）

- **app**：`apps/broker_proto_jt905/`（app/sup/listener/conn + `jt905_codec`/`jt905_frame`/`jt905_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`7E` + MsgID 2（BE）+ DataLength 2（BE）+ ISU 6（BCD）+ MsgNum 2（BE）+ Body + XOR 1 + `7E`；`7D 01→7D`/`7D 02→7E` 转义；无 2019 头、无分包项。
- **destination**：`jt905/<isu-hex>/<msg-id-hex>`。
- **边界**：**只收上行**、**不回任何字节**；仅 6 字节 BCD ISU；不做消息体业务解析。
- **ADR**：`docs/adr/046-jt905-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.34。
- **测试**：4 套件（app 4 / codec 9 / frame 6 / listener 5 = 24 例），出厂零 socket 与凭据门控、C# `0x0200` 向量逐字节、转义往返、坏校验/坏头、粘包拆包噪声、真实 WAL 发布、真实 TCP 落地与空闲超时。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例（示例端口 8905）。

### 15.12 已交付：GB/T 32960 新能源汽车（S13 追加，2026-12-07）

- **app**：`apps/broker_proto_jt32960/`（app/sup/listener/conn + `jt32960_codec`/`jt32960_frame`/`jt32960_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`23 23` + MsgID 1 + AskID 1 + VIN 17（ASCII，NUL 填充）+ EncryptMethod 1 + DataUnitLength 2（BE）+ DataUnit + BCC 1；BCC = `[2..len-2]` 逐字节异或；无转义，靠长度自定界。
- **destination**：`jt32960/<vin>/<msg-id-hex>`。
- **边界**：**只收上行**、**不回任何字节**；**仅 `EncryptMethod=0x01` 明文**，RSA/AES 体拒绝落地；数据单元业务明细不解析。
- **ADR**：`docs/adr/047-jt32960-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.35。
- **测试**：4 套件（app 4 / codec 12 / frame 8 / listener 6 = 30 例），出厂零 socket 与凭据门控、C# 心跳/登入向量逐字节、BCC、VIN 去填充、短头/短体、坏 BCC/坏头、加密体拒绝、体含 `##`、伪魔法字重同步、真实 WAL 发布、真实 TCP 落地与空闲超时。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例（示例端口 32960）。

### 15.13 已交付：JT/T 主动安全附件（S13 追加，2026-12-07）

- **app**：`apps/broker_proto_jtactive/`（app/sup/listener/conn + `jtactive_codec`/`jtactive_frame`/`jtactive_publish`），出厂 `enabled => false` 零 socket。
- **线格式**：`30 31 63 64` + FileName 50（UTF-8，NUL 填充）+ Offset 4（BE）+ Length 4（BE）+ Body；头长 62，整帧 = 62+Length；无转义/无校验，靠长度自定界。
- **destination**：`jtactive/<file-name>`（同文件不同块落同一 destination，消费侧按 `offset` 拼接）。
- **边界**：**只收块**、**不回任何字节**；**不重组文件**；魔法字与 JT/T 1078 相同，必须分端口。
- **ADR**：`docs/adr/048-jtactive-frontend-boundary.md`；兼容性：`docs/protocol-compatibility.md` §2 矩阵行 + §4.36。
- **测试**：4 套件（app 4 / codec 8 / frame 7 / listener 6 = 25 例），出厂零 socket 与凭据门控、C# 附件向量逐字节、文件名去填充、零长体、同文件多偏移、短头/短体、坏头、体含魔法字、伪魔法字重同步、真实 WAL 发布、真实 TCP 落地、offset/length 元数据与空闲超时。
- **发布**：`rebar.config` 的 `relx` 与 `quic` profile app 列表均已注册；`config/sys.config.src` 已加默认关闭示例（示例端口 8618）。

---

## 16. 附录

### 15.1 关键 ADR 索引

| ADR | 主题 | 定稿阶段 |
|---|---|---|
| ADR-001 | 协议 Adapter 与消息内核分离 | S0 |
| ADR-002 | Mnesia 只承担控制面元数据 | S0 |
| ADR-003 | Raft 实现选型（`rabbitmq/ra` 评估结论） | S0 |
| ADR-004 | CloudEvents 是可选事件标准化层 | S0 |
| ADR-005 | 事件 ID 与 Broker Message ID 分离 | S0 |
| ADR-006 | Pulsar 协议兼容与原生存储解耦 | S0 |
| ADR-007 | 可靠性承诺必须显式化 | S0 |
| ADR-008+ | 分区 Raft 分组模型、ACK 等级表、存储方案 A/B 取舍 | S0 |
| ADR-009 | 统一消息模型 `broker_message` 记录定稿 | S1 |
| ADR-010 | `broker_router` behavior 与路由/订阅索引边界 | S1 |
| ADR-011 | `broker_storage` behavior、能力模型与磁盘协议 | S1 |
| ADR-012 | QoS 2 承诺边界与 release 状态持久化 | S2（已采纳） |
| ADR-013 | 订阅类型、cursor 归属与会话文件 v2 迁移 | S2（已采纳） |
| ADR-014 | retention、物理段删除与慢消费者守卫 | S2（已采纳） |
| ADR-015 | 重投递、DLQ 与消息 TTL 的归属与形状 | S2（已采纳） |
| ADR-016 | 可观测性最小集与「无外部依赖」取舍 | S2（已采纳） |
| ADR-017 | MQTT 5 properties 落位与 3.1.1 兼容边界 | S2.5（已采纳） |
| ADR-018 | Retain/Will 语义与持久化边界；QoS 2 握手幂等 | S2（已采纳） |
| ADR-019 | Shared 分配、`ack/4` 归属与会话文件按 SubRef 布局 | S2（已采纳） |
| ADR-020 | CloudEvents codec 策略与 Binding 边界 | S3（已采纳） |
| ADR-021 | 集群控制面、Metadata Raft 与 Fencing | S4（已采纳） |
| ADR-022 | MQTT-SN 网关：单 socket / 多会话、topic id 三表与休眠语义 | S8-C（已采纳） |
| ADR-023 | MQTT over WebSocket 的两进程分层 | S8-B（已采纳） |
| ADR-024 | MQTT over QUIC：连接/流两层、profile 门控依赖与流信用 | S8-D（已采纳） |
| ADR-025 | A2A Task 状态机到统一消息内核的映射（事件溯源、可靠性档、retention 契约） | S9-0（已采纳） |
| ADR-026 | Agent 接入前端：应用拆分、HTTP/SSE 选型、Agent Card 落点与边界 | S9-0（已采纳） |
| ADR-039 | SL651-2014 水文遥测前端边界：自写编解码、只发布上行、确认帧在连接内 | S13-A（已采纳） |
| ADR-040 | HJ 212-2017 污染源前端边界：自写文本帧编解码、只发布上行、CN=9014 应答在连接内 | S13-B（已采纳） |
| ADR-041 | DL/T 376.1 用电信息采集前端边界：自写二进制帧编解码、只发布上行、不做 AFN 业务与协议确认 | S13 P2（已采纳） |
| ADR-042 | DL/T 645-2007 电能表前端边界：仅 TCP、自写二进制帧编解码、只发布上行、不做任何应答 | S13 P3（已采纳） |
| ADR-043 | JT/T 808 车联网前端边界：自写 0x7E 转义帧编解码、分包重组、只发布上行、不做平台应答与主动安全业务 | S13 P4（已采纳） |
| ADR-044 | JT/T 1078 音视频流前端边界：自写媒体包头编解码、按 {sim,channel,pt} 帧聚合、只收流落地、不转码不分发 | S13 P5（已采纳） |
| ADR-045 | JT/T 809 平台间数据交换前端边界：自写 5B/5D 转义帧 + CRC16 编解码、只收上行、不回任何字节 | S13 追加（已采纳） |
| ADR-046 | JT/T 905 出租汽车前端边界：自写 7E 转义帧编解码、6 字节 BCD ISU、只收上行、不回任何字节 | S13 追加（已采纳） |
| ADR-047 | GB/T 32960 新能源汽车前端边界：自写 `##` + BCC 帧编解码、只收明文上行、加密体拒绝落地 | S13 追加（已采纳） |
| ADR-048 | JT/T 主动安全附件前端边界：自写 `30 31 63 64` 附件帧编解码、按块落地、不重组文件 | S13 追加（已采纳） |

### 15.2 文档产出物

| 文档 | 阶段 | 对应 README 章节 |
|---|---|---|
| `docs/adr/00N-*.md` | S0 | 13 |
| `docs/architecture.md` | S1 | 2 |
| `docs/storage-and-recovery.md` | S1（v0.1，T16）；S2-C 扩至 v0.2（`retain.v1` + `.inflight` v2）；S2-D 扩至 v0.3（会话文件按 SubRef + v1→v2 迁移 + R9）；S4 继续扩写 | 5.3、6 |
| `docs/design/s2-single-node-kernel.md` | S2（v0.3 决策冻结） | 4、5.2、6.3、7.2、10 |
| `docs/design/s2-a-metrics-execution-plan.md` | S2-A（已完成 2026-11-07） | 10.2 |
| `docs/design/s2-b-reliability-execution-plan.md` | S2-B（替身档已完成 2026-11-07） | 6.3、10 |
| `docs/design/s2-c-protocol-completion-execution-plan.md` | S2-C（已完成 2026-11-07） | 4.1、11.1 |
| `docs/design/s2-d-subscription-kinds-execution-plan.md` | S2-D（已完成 2026-11-08） | 5.2 |
| `docs/design/s2-e-redelivery-dlq-ttl-execution-plan.md` | S2-E（已完成 2026-11-08） | 4.1、5.2 |
| `docs/design/s2.5-mqtt5-execution-plan.md` | S2.5（已完成 2026-11-08） | 4.1、11.1 |
| `docs/design/s3-cloudevents-execution-plan.md` | S3（已完成 2026-11-08） | 3、4 |
| `docs/design/s4-cluster-execution-plan.md` | S4（已完成 2026-11-08） | 6、11.3 |
| `docs/design/s8-mqtt-sn-mqtt-over-quic-and-mqtt-over-ws.md` | S8（设计，2026-11-10） | 4.1、11.1 |
| `docs/design/s8-a-foundation-execution-plan.md` | S8-A（已完成 2026-11-10） | 4.1、11.1 |
| `docs/design/s8-b-mqtt-over-ws-execution-plan.md` | S8-B（已完成 2026-11-10） | 4.1、11.1 |
| `docs/design/s8-c-mqtt-sn-execution-plan.md` | S8-C（已完成 2026-11-10） | 4.1、11.1 |
| `docs/design/s8-d-mqtt-over-quic-execution-plan.md` | S8-D（已完成 2026-11-11） | 4.1、11.1 |
| `docs/design/s9-agent-protocols.md` | S9（立项规划稿，2026-11-11；协议整理 + 需求 + 计划） | 4.1、11.1 |
| `docs/design/s9-0-convergence-report.md` | S9-0（已完成 2026-11-11，文档；OQ-1~OQ-10 收敛） | 11.1 |
| `docs/design/s9-a-execution-plan.md` | S9-A（已完成 2026-11-11；代码 + 证据 + 落地偏差） | 11.1 |
| `docs/design/s9-d-execution-plan.md` | S9-D（已完成 2026-11-12；Task + DoD + 门禁实测 + 落地偏差） | 11.1 |
| `docs/design/s9-e-execution-plan.md` | S9-E（已完成 2026-11-12；Task + DoD + 真实端口证据 + 门禁实测 + 落地偏差） | 11.1 |
| `docs/design/s10-webrtc-signaling.md` | S10（下一阶段需求 / 立项规划稿，2026-11-11；调研 `lambdaclass/webrtc-server` + 协议整理 + 需求 + 计划） | 4.1、11.1、12.1 |
| `docs/design/s10-0-convergence-report.md` | S10-0（已完成 2026-11-13；OQ-1~OQ-10 收敛 + ADR-028/029 底稿 + 反证点） | 4.1、12.1 |
| `docs/design/s10-execution-plan.md` | S10-A / S10-B / S10-C（已完成 2026-11-13 / 2026-11-14；任务拆分 / 实测测试矩阵 / 证据计划 / 端口·配置·依赖表 / 门禁实测表 / 落地偏差记录：S10-A 13 条 + S10-B 12 条 + S10-C 13 条） | 4.1、12.1 |
| `docs/design/s11-protocol-candidates.md` | S11（总览 / 立项规划稿，2026-11-11；14 仓候选池全表 + 优先级结论 + Gate + OQ-1~OQ-9） | 4.1、11.1 |
| `docs/design/s11-coap.md` | S11（深挖立项稿，2026-11-11；CoAP / `gen_coap`；**A 档建议立项**；OQ-1~OQ-6 已由 ADR-031 冻结） | 4.1、11.1 |
| `docs/adr/030-s11-protocol-pool-screening.md` | S11-0（已完成 2026-11-15，文档；14 仓四档结论 + OQ-1~OQ-9 收敛；仅 CoAP 进入实现评审） | 4.1、11.1 |
| `docs/adr/031-coap-frontend-boundary.md` | S11-A 前置（已完成 2026-11-15，文档；CoAP 前端边界 + OQ-1~OQ-6 冻结：自写编解码 / Observe 归订阅层 / CON 为 datagram 级确认） | 4.1、11.1 |
| `docs/benchmarks/2026-11-15-s11a-gen-coap-spike.md` | S11-A（构建 spike，2026-11-15；`gen_coap` × OTP 28.3.1 实测：编译通过但 `http_uri`/`pg2` 运行时移除 → 不 vendor） | 4.1、11.1 |
| `docs/design/s11-lorawan.md` | S11（深挖立项稿；LoRaWAN / `lorawan-server`，收窄为桥接） | 4.1、11.1 |
| `docs/design/s11-stun.md` | S11（深挖 / 依赖级复核；`processone/stun` 归并 S10 ICE 组件，不重复立项） | 4.1、11.1 |
| `docs/design/s11-erldns.md` | S11（深挖立项稿；DNS 权威 / `erldns`，P2 参考） | 4.1、11.1 |
| `docs/design/s11-dht.md` | S11（深挖立项稿；Kademlia DHT / `jlouis/dht`，P2 参考、明确不做为接入协议） | 4.1、11.1 |
| `docs/design/s11-dhtcrawler.md` | S11（深挖 / 裁剪结论；`dhtcrawler` 应用非协议栈，明确不做） | 4.1、11.1 |
| `docs/design/s11-mdns.md` | S11（深挖立项稿；mDNS / `shortishly/mdns`，发现面一组） | 4.1、11.1 |
| `docs/design/s11-dnssd.md` | S11（深挖立项稿；DNS-SD / `dnssd_erlang`，发现面一组） | 4.1、11.1 |
| `docs/design/s11-rbeacon.md` | S11（深挖立项稿；LAN beacon / `rbeacon`，发现面一组） | 4.1、11.1 |
| `docs/design/s11-ersip.md` | S11（索引级立项稿；SIP/SDP 纯函数库 / `ersip`，若做 SIP 选它） | 4.1、11.1 |
| `docs/design/s11-nksip.md` | S11（索引级立项稿；SIP 应用服务器 / `nksip`） | 4.1、11.1 |
| `docs/design/s11-yxa.md` | S11（索引级立项稿；历史 SIP 套件 / `yxa`） | 4.1、11.1 |
| `docs/design/s11-mtproto-proxy.md` | S11（索引级立项稿；MTProto Proxy，明确不做） | 4.1、11.1 |
| `docs/design/s11-apns4erl.md` | S11（索引级立项稿；APNs 出站客户端 / `apns4erl`，归并 S9 webhook） | 4.1、11.1 |
| `docs/design/s12-infrastructure-ha-and-lb.md` | S12（**统一需求文档**，2026-11-11；G1 高可用 / G2 TCP 集群 / G3 负载均衡，4 仓调研汇总 + 需求 + Gate + OQ-1~OQ-10） | 2、5.3、6、11.3 |
| `docs/design/s12-infra-gen-server-cluster.md` | S12（源码级立项稿；`tcp_gen_server_cluster` 主备框架，P2 设计参考） | 5.3、6 |
| `docs/design/s12-infra-tcpbalance.md` | S12（源码级立项稿；`tcpbalance` TCP 四层代理调度状态机，P1 借鉴） | 5.3、6 |
| `docs/design/s12-infra-gen-lb.md` | S12（源码级立项稿；`gen_lb` 可插拔策略接口，P1 借鉴） | 5.3、6 |
| `docs/design/s12-infra-nkdist.md` | S12（源码级立项稿；`nkdist` handoff 自动再平衡，**P0 重点架构参考**，命中 ADR-021 缺口） | 5.3、6、11.3 |
| `docs/design/s12-0-convergence-report.md` | S12-0（收敛报告，2026-11-17；OQ-1~OQ-10 收敛 → ADR-032，D9 裁决 S12 不含跨节点投递、单列 S12-D） | 11.3 |
| `docs/design/s12d-cross-node-delivery-convergence.md` | S12-D（立项 / 收敛调查，2026-11-19；跨节点投递缺四件 + A~E 路子 + ADR-010/019 冻结冲突；裁决已由 [ADR-034](adr/034-s12d-cross-node-delivery.md) 作出并落地） | 11.3 |
| `docs/adr/033-online-cluster-membership-change.md` | S12-D 前置·成员在线变更（2026-11-19，已采纳；接线 `ra:add_member`/`remove_member`、admin 驱动 `join`/`leave`、成员取值改实时 ra 视图、可用性绑 ADR-007、数据面两步） | 11.3、14.1 |
| `docs/cloudevents-mapping.md` | S3 | 3、4 |
| `docs/protocol-compatibility.md` | S1 起持续更新 | 11.1 |
| `docs/protocol-conformance-validation.md` | S6 之后（2026-11-10 起草；外部 conformance 资源接入规划，S8 三协议不在范围） | 11.1、11.2 |
| `docs/benchmarks/` | S2 起 | 11.4 |