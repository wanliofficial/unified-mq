# 架构决策记录（ADR）索引

本目录收录 UnifiedMQ 的关键架构决策（ADR）。ADR-001~008 由 S0 技术验证阶段定稿（roadmap §9.1）；ADR-009~011 为 S1 三个核心抽象的决策，当前状态**已采纳**（T0.5 起草，2026-10-21 经 F1~F6/G1 评审整改后冻结）。

| ADR | 主题 | 关键依据 |
|---|---|---|
| [001](001-protocol-adapter-separation.md) | 协议 Adapter 与消息内核分离 | README §8；S1 三抽象 |
| [002](002-mnesia-control-plane-only.md) | Mnesia 只承担控制面元数据 | README §6.1；S4 控制面 |
| [003](003-use-rabbitmq-ra.md) | 采用 rabbitmq/ra 作为 Raft 实现 | S0.1 spike（OTP 28.3.1 验证） |
| [004](004-cloudevents-optional.md) | CloudEvents 是可选事件标准化层 | S0.5 spike |
| [005](005-event-id-vs-broker-id.md) | 事件 ID 与 Broker Message ID 分离 | S3 Binding Mapper |
| [006](006-pulsar-decoupled-from-storage.md) | Pulsar 协议兼容与原生存储解耦 | S0.4 客户端矩阵；README 5.1 |
| [007](007-explicit-reliability.md) | 可靠性承诺必须显式化（三档等级） | S0.1 / S0.3 spike；README 6.3 |
| [008](008-raft-grouping-and-storage.md) | 分区 Raft 分组模型、故障域与存储方案 A | S0.2 / S0.3 spike |
| [009](009-broker-message-record.md) | 统一消息模型 `broker_message` 记录定稿 | S1 T0.5；ADR-005/007 |
| [010](010-broker-router-behavior.md) | `broker_router` behavior 与路由/订阅索引边界 | S1 T0.5；ADR-001 |
| [011](011-broker-storage-behavior.md) | `broker_storage` behavior、能力模型与磁盘协议 | S1 T0.5；S0.3 spike；ADR-007/008 |

### S2 决策（已采纳，2026-11-07 冻结）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [012](012-qos2-semantics-and-release-state.md) | QoS 2 承诺边界与 release 状态持久化 | MQTT 3.1.1 §4.3.3；ADR-007/009 |
| [013](013-subscription-kinds-and-cursor-ownership.md) | 订阅类型、cursor 归属与会话文件 v2 迁移 | README §5.2；ADR-010；S2 设计 D2/D9 |
| [014](014-retention-and-segment-gc.md) | retention、物理段删除与慢消费者守卫 | ADR-011；README §5.3/§7.2 |
| [015](015-redelivery-dlq-and-ttl.md) | 重投递、DLQ 与消息 TTL 的归属与形状 | ADR-009/013；README §5.2/§10.1 |
| [016](016-observability-minimal-set.md) | 可观测性最小集与「无外部依赖」取舍 | README §10.2/§7.2 |
| [017](017-mqtt5-properties-and-compat.md) | MQTT 5 properties 落位与 3.1.1 兼容边界 | ADR-009 §9.2；README §3.4 |
| [018](018-retain-will-and-qos2-amendments.md) | Retain/Will 语义与持久化边界；QoS 2 握手幂等与 `.inflight` v2 形状修订 | MQTT 3.1.1 §3.1.2.5/§3.3.1.3/§3.6.1；ADR-007/012；S2 设计 §4.3 |
| [019](019-shared-assignment-ack-ownership-and-session-layout.md) | Shared 的 worker 原子 claim、`ack/4` 归属校验与会话文件按 SubRef 布局 | README §5.2；ADR-010/**013（修订 §13.2/§13.3/§13.5）**/015；S2 设计 §4.4 |

### S3 / S4 决策（已采纳，2026-11-08 冻结）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [020](020-cloudevents-codec-policy-binding.md) | CloudEvents 1.0 Codec、五档策略与 MQTT Binding 边界 | README §3/§4/§10.1/§11.2；ADR-004/005/009/015；替代 ADR-004 的 pass_through-only 过渡口径 |
| [021](021-cluster-control-plane-raft-and-fencing.md) | 集群控制面、Metadata Raft 与 Epoch/Fencing | README §6/§11.3；ADR-002/003/007/008/010 |

### S8 决策（已采纳，2026-11-10 / 2026-11-11）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [022](022-mqtt-sn-gateway.md) | MQTT-SN 网关：单 socket / 多会话、topic id 三表与休眠语义；**不复用 `mqtt_conn_fsm`** | MQTT-SN 1.2 §5.4/§6.2/§6.13；ADR-001/010/013/018 |
| [023](023-mqtt-over-websocket-two-processes.md) | MQTT over WebSocket 的两进程分层；帧解码不进 `decode_msg/2` | MQTT 3.1.1 §6 / 5.0 §6；RFC 6455；ADR-001 |
| [024](024-mqtt-over-quic.md) | MQTT over QUIC：连接/流两层、profile 门控依赖、流信用与 `active, once` | OASIS MQTT TC《Single Stream Mode》CN Draft 3 §2.1；ADR-001/022/023 |

### S9 决策（已采纳，2026-11-11 冻结）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [025](025-a2a-task-log-mapping.md) | A2A Task 状态机到统一消息内核的映射：Task 事件 = 普通 `broker_message`（事件溯源），Task = adapter 投影，不用订阅游标；可靠性档绑定 ADR-007；retention 为运维契约 | A2A 1.0.0 `specification/a2a.proto`（`Task`/`TaskState`/`StreamResponse`）、`docs/specification.md` §5.4/§9；ADR-001/002/007/009/013/014/015/026 |
| [026](026-agent-adapter-front-end.md) | Agent 接入前端：四 app 拆分（纯库底座 + 三 adapter）、ranch + `{packet, http_bin}` + OTP 28 `json` 自建 HTTP/1.1/SSE、Agent Card 落 `broker_meta.agent_card`（amends ADR-002）、端口/boot/relx 双清单、ACP 只做 stdio 且 Broker 扮 Client、egress pin IP 与 OAuth 不纳入 | A2A 1.0.0 §5.3/§5.5/§9、MCP 2026-07-28 architecture、ACP v1 overview；ADR-001/002/015/016/021/023/024/025 |
| [027](027-mcp-front-end-kernel-mapping.md) | MCP 前端：Broker 作网关（原语透传到 `$mcp/<method>`、`server/discover`/`subscriptions/listen` 本地实现）、无状态无会话（2026-07-28）、单端点 Streamable HTTP 请求头门禁、stdio 前端、能力 env 驱动、瞬态读者取回；**不 amends ADR-002**（MCP 不落 Mnesia） | MCP 2026-07-28 `basic/*` + `server/discover` + schema；ADR-001/002/007/009/010/013/015/025/026 |
| [028](028-webrtc-signaling-kernel-boundary.md) | WebRTC 信令面边界：进程直投、不产生 `#broker_message{}`、无 cursor/retention/SubRef；「不落盘」是契约且 ACP 式 transient 不落盘前提不成立；`room` 不是 destination；注册表单节点无 Mnesia；ACL 的 `destination` 仅模式主体；守护 = 源码级守卫测试 + 评审 + 不落盘实测（xref 证明不了调用边） | webrtc-server §2.3/§2.4；`broker_queue:append/3` 无 transient 旁路；`broker_security:authorize/2` 键集合；ADR-001/002/007/009/010/013/015/016/021/025 |
| [029](029-ice-component-and-port-matrix.md) | ICE 组件：`broker_ice` 独立 app（不依赖 ranch/kernel 之外的任何新包，手写 STUN/TURN 编解码）；端口矩阵 3478/UDP + relay 49152-65535/UDP，5349/TCP-TLS/DTLS 首期不做；TURN 长期凭据接身份表、口令不进日志；单节点，集群另立 ADR | IANA 3478/49152-65535；RFC 8489/5766；webrtc-server README 与 `add_listener(3478, udp, ...)`；hex 元数据 cowboy `ranch ~> 1.4.0` / `stun` 拖 `fast_tls`；ADR-007/016/021/027/028 |

### S10 / S11 决策（已采纳，2026-11-13 ~ 2026-11-15 冻结）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [028](028-webrtc-signaling-kernel-boundary.md) | WebRTC 信令面边界：进程直投、不产生 `#broker_message{}`、无 cursor/retention/SubRef；「不落盘」是契约且 ACP 式 transient 不落盘前提不成立；`room` 不是 destination；注册表单节点无 Mnesia；ACL 的 `destination` 仅模式主体；守护 = 源码级守卫 + 评审 + 不落盘实测 | webrtc-server §2.3/§2.4；`broker_queue:append/3` 无 transient 旁路；`broker_security:authorize/2`；ADR-001/002/007/009/010/013/015/016/021/025 |
| [029](029-ice-component-and-port-matrix.md) | ICE 组件：`broker_ice` 独立 app（手写 STUN/TURN 编解码、零新依赖）；端口 3478/UDP + relay 49152-65535/UDP，5349/TCP-TLS/DTLS 首期不做；TURN 长期凭据接身份表、口令不进日志；单节点，集群另立 ADR | IANA 3478/49152-65535；RFC 8489/5766；webrtc-server README 与 `add_listener(3478, udp, ...)`；hex cowboy `ranch ~> 1.4.0`；ADR-007/016/021/027/028 |
| [030](030-s11-protocol-pool-screening.md) | S11 候选池筛选：**仅 CoAP 进入实现评审**（S11-A/B/C），不写第二套内核；归并 lorawan-server（桥接后端 Connector）/ processone/stun（复用 S10 ICE）/ apns4erl（归并 S9 出站）；SIP 一组**并入 ADR-028 信令面**评估、不单独立项；发现面（mdns/dnssd/rbeacon/erldns + DHT 两仓）**保留为延迟候选**（不关闭不实现）；mtproto_proxy / dhtcrawler / yxa 明确不做；可靠性显式分档、不替代 S4 Membership、无外部守护进程、无 CloudEvents 逐字 Binding、不预承诺数字 | 14 仓三段式立项稿（9 深挖 + 5 索引级）；[`s11-protocol-candidates.md`](../design/s11-protocol-candidates.md) §1/§3/§4.4；RFC 7252/7641/6690（CoAP）、RFC 6763（DNS-SD）、SIP RFC 3261（部分）；ADR-001/007/009/013/016/021/027/028/029 |
| [031](031-coap-frontend-boundary.md) | CoAP 前端边界：**不 vendor `gen_coap`**、自写 `coap_codec`（4 字节头 + option，规模对齐 `stun_codec`/`mqtt_sn_codec`）；Observe **归订阅层 + cursor**（ADR-013），不另立扇出；CON/ACK 是 **datagram 级确认**，NON=至多一次、CON 只保证报文到达 adapter，禁止等价 QoS 1；资源路径直接映射 `broker_router` destination、不新开 `$coap/` 命名空间；DTLS 凭据接 `broker_security`、默认不自签；出厂 `enabled => false` 零 socket；Block-wise 如实标注对齐 `draft-ietf-core-block-18`；`broker_metrics` 不扩容 | `gen_coap` @245e220 构建 spike（OTP 28 上 `http_uri`/`pg2` 均移除、无客户端 Observe）；RFC 7252/7641/6690；ADR-001/007/009/010/013/016/021/022/029/030 |

> S10 决策只冻结抽象与边界，S10-0~S10-D 已交付（S10-D 于 2026-11-14 收口，`rebar3 ct` 1251/1251）；S11 决策只冻结候选池筛选结论，S11-A/B/C 已全部交付（2026-11-16 收口，`rebar3 ct` 1373/1373、84 套件，含 libcoap v4.3.5 真实客户端证据）。

### S12 决策（已采纳，2026-11-17 冻结）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [032](032-s12-node-view-drain-and-rebalance-boundary.md) | S12 节点视图真相 / drain / 再平衡边界：**ra 为唯一真相**（Mnesia `cluster_node`/`partition_meta` 退役为遗留视图）、节点自身 `up\|draining\|down` **存本地不进 ra**（失去多数派仍可 drain）、**外部 LB + 8090 供契约**不做四层代理/DNS-SD/客户端路由、再平衡器在 `broker_cluster` 内**默认关闭**且目标函数只含分区数（滞后+冷却双门限、一次一轮）、**只迁移分区归属不迁移活进程**、不引入一致性哈希且不改 `phash2` 编号、写可用性矩阵绑定 ADR-007 三档、不内部排队、指标不扩容只修 `connections_current` 记账、ADR-021 两项遗留不并入、**跨节点投递不在 S12 范围（单列 S12-D）** | 收敛报告 §1 的 9 条负向发现（`broker_meta:reconcile/0` 不存在、两份平行元数据、`/readyz` 查 loaded 非 started、跨节点投递不存在、无 drain/无节点级容量闸门/无节点视图）；ADR-001/002/007/008/010/011/013/015/016/019/021 |
| [033](033-online-cluster-membership-change.md) | S12-D 前置·成员在线变更：**接线既有 `ra:add_member`/`remove_member`**（不新增共识/app/端口）、**admin 驱动显式 `join`/`leave` 同步 API 落在 8090 管理面**、再平衡成员取值点从启动配置改为 **`ra:members({local,_})`** 实时视图（落实 ADR-032 那条 TODO）、可用性绑定 ADR-007 三档且「join 成功 ≠ 新成员可用」（被公告成员抬高 quorum）、数据面两步（元数据变更 → 建分区 → `/readyz`+`/api/v1/node` 如实 not-ready 直到就绪）、**不做自动扩缩容/故障剔除**、不改分区数 G/`phash2`、不引入第二套共识 | vendored `ra.erl:582-635` 已提供 `add_member`/`remove_member`；`broker_cluster_meta` 0 处调用（接线缺口非共识缺陷）；ADR-032「成员集取自启动配置」TODO + 「单节点无法加入运行中的组」实测；ADR-007/010/011/019/021/032 |

> S12 决策只冻结边界与形状，**不写代码、不开端口、不新增 app / 依赖**；S12-A/B/C 均已交付（roadmap §14）。跨节点投递（S12-D）本体需新增 ADR、另见 [`s12d-cross-node-delivery-convergence.md`](../design/s12d-cross-node-delivery-convergence.md)，ADR-033 只交付其前置「成员在线变更」。

### S12-D 本体（**已接受**，2026-11-19 评审签认）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [034](034-s12d-cross-node-delivery.md) | S12-D 本体·跨节点消息投递：**owner 权威日志 + 跨节点读写路由（D′）**——一个分区只有 owner 的一份权威日志，publish 路由到 owner 写、订阅者所在节点从 owner **pull** 读；**不做全量复制 / 不做 owner 侧代理 / 不建订阅者节点索引**（因此 **ADR-010 / ADR-019 冻结正文不改**）；写侧在 `broker_queue:append/3` 单点转发、失败一律不 ACK 且**无本地双写**；读侧 `read_from`/`watermarks`/`advance_committed`/`capability`/`subscribe`/`unsubscribe` 路由到 owner，wake 靠跨节点 pid 直投 + 既有 monitor；QoS0 广播到成员、各节点本地 `route`+`dispatch`（ADR-007 L1）；**shared 组跨节点不交付**（显式拒绝，不静默重复）；`committed` 由 owner 对「各节点候选」取最小（ADR-014「永不删过 committed」不变）；迁移继承 S12-C「无字节 handoff」，故前置 **副本集覆盖可能 owner + `replicated_commit`**；**默认关闭**，关闭时单节点行为字节级不变；不新增 app / 端口 / 依赖 / 指标键 | 收敛调查 §2 缺四件与 §3 A~E 路子；代码事实：`broker_queue.erl:123,193,215,270,289`、`broker_cluster.erl:113,135,164`、`broker_cluster_rep.erl:21,28,59`、`broker_queue_partition.erl:66-89`、`broker_subscription.erl:157,222`、`broker_cluster_meta_machine.erl:35-37`、`wal_gc.erl:14-16`、`mqtt_conn_fsm.erl:752,821,833,964`；ADR-007/010/011/013/014/016/019/021/032/033 |
| [035](035-cluster-distribution-tls.md) | 集群跨节点 / 复制通道 TLS：**OTP `-proto_dist inet_tls` + mTLS**，独立 `broker_cluster.dist_tls` 块、默认关闭、保留 cookie、选项只走 optfile、boot 期双向漂移校验。收口 `docs/security.md` §12 第 1 条。诚实边界：CA 是双向准入闸门，**拨出按 SAN 绑定对端、拨入不校验客户端 SAN** | 设计文档 `docs/superpowers/specs/2026-11-20-cluster-distribution-tls-design.md`；实现 `broker_cluster_dist_tls.erl`；CT 29 例（25 纯函数 + 2 真实分布 + 2 负向）；ADR-021/032/034 |

> ADR-034 已于 2026-11-19 评审签认（四项待签认问题全部签认），裁决正文冻结；落地实现（D2/D3/D4/D5/D6/D8）已交付 dist CT **10 例**（语义 7 + 负载 2 + 容量 1），全量 `rebar3 ct` **1472/1472**，容量/延迟证据见 `docs/benchmarks/2026-11-19-s12d-cross-node-delivery.md`，详见 [ADR-034 文末](034-s12d-cross-node-delivery.md)。
>
> **2026-11-25（MQ-15）**：ADR-034 D5 里「放开 shared 跨节点需要分布式 claim」这句预留已由 **MQ-15 共享订阅集群再均衡**填上——分配决策进 ra 元数据组串行化（`shared_assignments`/`shared_consumers` 两表 + 7 命令），开关 `broker_subscription.cluster_shared_rebalance` **默认关闭**（关时与 D5 逐字相同）。MQ-15 以设计稿 + 计划推进、**未新增 ADR**，故 **D5 正文保持冻结**，放开说明见 [ADR-034 §「后续放开的裁决边界」](034-s12d-cross-node-delivery.md) 与 `docs/roadmap.md` §14.4。

### 读侧租户隔离（已采纳，2026-11-29）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [036](036-kafka-pulsar-read-side-tenant-isolation.md) | Kafka / Pulsar 读侧租户隔离：保留 destination 范围共享逻辑 offset，复合租户过滤、消费 ACL、租户私有 group/subscription 状态；接受共享水位与活动量泄漏，禁止跨租户正文泄漏 | Kafka/Pulsar 直读分区日志；ADR-007/010/013/019/034；用户选定保留共享 offset |

### S11-E（已采纳，2026-12-01）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [037](037-coap-oscore.md) | CoAP OSCORE（RFC 8613）：**纯模块实现**（CBOR 只编码两个固定形状、不引 COSE 库、wire 知识留在 `coap_codec`）；上下文来自 `users` 的 `oscore` 子 map，`master_secret` **显式**（不从口令派生，§12.3）；响应**复用请求 nonce** ⇒ broker 不持有发送序列号、唯一持久状态是接收重放窗口；每 listener 姿态 `disabled\|optional\|required`（默认 disabled，`required` 拒绝一切明文含 `/.well-known/core`）；单一 `coap_oscore_store` 进程做原子「读并递增」+ 原子 rename 落盘（`durable` 默认、`memory` 显式弱化）；CON 去重**先于**重放；身份/租户/ACL/吊销与 DTLS 同语义；`require_auth` 可在全 `required` 时只列 `coap`；非目标：OSCORE+Observe/Block-wise、组 OSCORE、Echo 恢复、OSCORE over TCP | RFC 8613（§3.2.1/§4.1.1/§4.2/§5.2–5.4/§7.2/§7.4/§8/§12.3/附录 C）、RFC 5869、RFC 7252 §5.4.1/§4.8.2；OTP 29 `crypto_one_time_aead/7` 支持 `aes_128_ccm` 但**无 HKDF**；libcoap v4.3.5 `-DENABLE_OSCORE=ON`；设计 `docs/superpowers/specs/2026-12-01-coap-oscore-design.md`；ADR-001/007/016/031 |

### 认证 / 凭据（已采纳，2026-12-09）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [049](049-oidc-jwks-client-authentication.md) | OIDC/JWKS 客户端认证：Broker 作为**依赖方**（不签发、不托管 JWKS、不 introspection、不做客户端注册），在统一 token 入口 `authenticate_conn({token, Token})` 增加 JWT 验证；**静态 token 优先**、未命中才验 JWT，既有部署逐字不变；严格算法 allowlist（`RS256`/`ES256`/`EdDSA`），忽略 `jku`/`jwk`/`x5u`/`x5c`，拒 `none`/`HS*`/`b64=false`/`crit` 非空；`iss`/`aud` 必填、`exp`/`nbf` 校验（默认 60 s skew）、`sub` 为 principal、**tenant 必须来自可配 claim**（缺失/空/非字符串拒，不回退 `default_tenant`）；JWKS 显式配置 URI、`https` 默认、`httpc` 拉取 + 缓存 + `kid` 轮换按需刷新（最小间隔）+ 单飞 + 刷新失败 grace 后 fail closed；默认 `enabled=false` 零网络；只取代 ADR-026 §D7「不做 JWT 验签」**仅限** `{token,...}` 路径，A2A/MCP/ACP HTTP 面仍只收不透明 token | RFC 7515（A.2 RS256 / A.3 ES256）、RFC 8037（A.4 EdDSA）官方向量；RFC 7519 §4/§10（claims）；RFC 7515 §2/§3.1（base64url / crit）；RFC 7517（JWK）；RFC 8725（B1/B3 类加固）；OTP 29 `public_key`/`crypto` 实测（ES256 raw `R‖S`→DER、Ed25519）；`docs/superpowers/specs/2026-12-09-oidc-jwks-design.md`；ADR-026 §D7（部分取代）/001/016/037 |

### 可观测性（已采纳，2026-12-09）

| ADR | 主题 | 关键依据 |
|---|---|---|
| [050](050-otlp-metrics-export.md) | OTLP/HTTP 指标推送（`broker_metrics` 之上的导出层）：**push** 出口补齐既有 `GET /metrics` 的 pull；走 OTLP/HTTP **JSON** 编码（`json` 是 OTP stdlib，`inets`/`ssl` 是 OTP app ⇒ 兑现 ADR-016「无外部依赖」）；`resourceMetrics→scopeMetrics→metrics`，counter → `sum`（`aggregationTemporality=2` CUMULATIVE、`isMonotonic=true`）、gauge → `gauge`、histogram → `histogram`（`explicitBounds`+`bucketCounts`），proto3 JSON 的 64 位整数走十进制字符串；`startTimeUnixNano` = **指标纪元**（`broker_metrics:start_time_unix_nano/0`）而非导出器启动时间（避免重启被读成速率尖峰）；**默认关闭**、`enabled=false` 时导出器进程**缺省不存在**；端点 `https` 恒允许、明文 `http` 仅环回或显式 `allow_http`、TLS 默认 `verify_peer`；`export/1` 全程 `try`、**永不失败节点**、只读 `snapshot/0`、**不新增任何 `broker_metrics` 键**；节点本地 / 进程内 / in-memory / CUMULATIVE，**不做 trace/log 导出**（`broker_event_trace` 仍是 W3C 上下文传播） | OTLP `http/json` 与 protobuf 等价接受；OTP 29 `json`（stdlib）、`httpc`/`ssl`；`broker_security_jwks` 的 `httpc`/TLS 约定；ADR-016 §16.1（导出层只读 `snapshot/0`、不改计数点）/§16.4/§16.5；ADR-009（`#broker_message{}` 冻结）；`broker_metrics_otlp_SUITE` 16 例（含真 socket + 采集器 stub + 周期 push + 变异验证） |


## Gate S0 验收清单（roadmap §2）

- [x] S0.1（ra 评估）与 S0.3（WAL）产出明确结论（采用 ra / 采用方案 A 自研 WAL）
- [x] S0.4 的客户端与版本矩阵被采纳为 S5 全部协议测试的基线（`docs/protocol-compatibility.md`）
- [x] ADR-001 ~ ADR-008 从 README 摘要升级为 `docs/adr/00N-*.md` 正式文件
- [x] S0.2 产出分区分组决策（默认每组 16 分区，故障域 = 组大小），见 ADR-008

## Gate S1 验收清单（roadmap §3.4）

- [x] ADR-009 / 010 / 011 三份核心抽象决策定稿并冻结（**2026-10-21 冻结**；API 定义已在 OTP 28.3.1 `erlc` 实测通过，见各 ADR「验证」节；**T17 复核无偏离**）
- [x] 真实 MQTT 客户端完成 publish → subscribe → ack 全链路（**T15**：8/8 用例、46/46 帧字节一致）
- [x] `kill -9` 崩溃恢复断言 R1a/R1b/R2~R7 通过且符合契约（**T14**：双档 16/16 PASS）
- [x] `broker_storage` 的 WAL 与内存实现可互换（**T4/T5**：契约 13 例 × 2；**T13**：端到端双组 12/12）
- [x] ADR-011 附录 11.7「订阅位置不丢」措辞解释正式签认（**2026-11-06，T17**）
- [x] **Gate S1 之前不允许实现第二个协议**（`apps/` 始终只有 `broker_proto_mqtt`，T17 复核）

> **Gate S1 于 2026-11-06 通过**，签认记录见 ADR-011 §11.7、`docs/protocol-compatibility.md` §5 与 `progress.md`「Gate S1 验收结论」。

### 冻结后的真相源顺序

`docs/design/s1-mqtt-vertical-slice.md` §3 是 ADR 摘录，ADR-009/010/011 是决策与语义契约，`apps/broker_core/include/*.hrl` 与 `broker_router.erl` / `broker_storage.erl` 是实现真相。三者关系：ADR 定义契约 → 代码必须满足契约 → 文档摘录跟随 ADR。实现偏离冻结 API 即为缺陷（改实现，不改 ADR）；文档摘录滞后时以 ADR 为准。

修改已冻结 API 属破坏式变更（影响所有已落盘 WAL 段与后续全部 Adapter），必须：① 新开 ADR 标注 supersedes/amends；② 在对应 Gate 显式处置；③ 不得在实现 PR 中静默改签名。
