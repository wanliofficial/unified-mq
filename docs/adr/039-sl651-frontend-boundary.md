# ADR-039：SL651-2014 水文遥测前端边界——自写编解码、只发布上行、确认帧在连接内

- **状态**：已采纳（S13-A 模板实现签认，2026-12-05）
- **日期**：2026-12-05
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-022（MQTT-SN 单 socket / 多会话——UDP 前端的对位）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）
- **关联文档**：[`docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`](../superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md)（总控计划）、[`docs/superpowers/plans/2026-12-05-sl651-frontend.md`](../superpowers/plans/2026-12-05-sl651-frontend.md)（本协议实现计划）、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.24（新增行）、[`docs/roadmap.md`](../roadmap.md) §15（行业遥测协议前端）
- **事实来源**：Gitee 参考仓库**源码**（`SL651-2014` 的 `FrameDecoderImpl.java`、`MessageHeader.java`、`IdentificationAndLength.java`、`PacketInfo.java`、`CRC.java`、`SL651Tool.java`）；README 不可信，一律以解码器/规范为准。线格式结论见本 ADR §背景与实现计划 §3.1。

## 背景（Context）

UnifiedMQ 已有 15 个协议前端，覆盖 MQTT 3.1/3.1.1/5、MQTT-SN、MQTT over WS/QUIC、CoAP(+DTLS/OSCORE)、WSS/WebRTC 信令、STUN/TURN、NATS、AMQP、Kafka、Pulsar、A2A、MCP、ACP。**行业遥测协议**（水文、环保、电力、车联网）一个都不在集合内。

SL651-2014《水文监测数据通信规约》是这类协议的典型：测站在 TCP 上**主动上报**定时/加报报文，中心站校验后入库，必要时回一个很短的**协议级确认帧**（EOT/ACK/NAK）。这与既有前端的模型不同——既有前端多是「客户端连入 → 订阅/发布」的对称消息模型；遥测是「终端自报 → 平台落地」的单向遥测模型。

本 ADR 冻结 **SL651 前端作为行业遥测前端模板**的边界与形状，后续 HJ 212-2017、DL/T 376.1、DL/T 645-2007(TCP)、JT/T 808、JT/T 1078 复用同一骨架。

需求裁决（已与用户确认）：
- **只做非串口协议**；串口 RTU 主/从全部排除。
- **SL651 首期做模板**，其余按总控计划分期复制。
- 新前端 **出厂 `enabled => false`、`listeners => []`**，零 socket。
- **JT/T 1078 只收流落地**（不转码、不 RTP、不 FLV）；**DL/T 645-2007 仅 TCP**。

## 决策

### D1. 独立 app `broker_proto_sl651`，出厂零 socket

- 与 `broker_proto_coap` 同属「一个协议一个 app」家族：`broker_proto_sl651_app` + `_sup` + 编解码/分帧/重组/发布/连接/监听六个模块。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时 `one_for_all` 起每个 listener 一个 ranch child；`enabled => false` 时 supervisor **零子进程**，不是「起了但不 bind」。
- `applications` 显式列出消息内核依赖（`broker_core`/`broker_router`/`broker_queue`/`broker_subscription`/`broker_event`/`broker_security`/`broker_retain`）与 `ranch`。**净新增运行时依赖为 0**（`ranch` 已是 MQTT/A2A 等前端的既有依赖）。

### D2. 自写 `sl651_codec`，线格式以源码/规范为准

- **不 vendor 参考仓库**（Netty 实现、Java，无法原样复用）。自写纯函数编解码器，零进程、零 IO。
- **HEX 模式帧布局**：
  ```
  SOH 7E 7E | 中心站1 | 遥测站5 | 密码2 | 功能码1 | 标识及长度2
  | STX 02 或 SYN 16 [总包数12位 + 包序号12位 = 3 字节] | 正文 L | 结束符1 | CRC16 2
  ```
- **ASCII 模式**：同样的字段，每个字节写成两个十六进制字符，单字节 SOH `0x01`。
- **标识及长度**：高 4 位是方向（上行 `0`、下行 `8`），低 12 位是**正文长度**（解码器与编码器都按正文长度）。参考仓库 `FrameEncoderImpl` 把测站地址写在中心站地址之前、与解码器相反，**以解码器/规范为准：中心站 1 字节在前**。
- **CRC16**：MODBUS（init `0xFFFF`、poly `0xA001`），覆盖**除末 2 字节外的整帧**，大端写入。ASCII 模式的 CRC 覆盖**原始 ASCII 字节**。
- **结束符**：ETX `03`（完整）、ETB `17`（分包未完）、EOT `04`、ACK `06`、NAK `15`、ENQ `05`、ESC `1B`。未知结束符一律拒绝。

### D3. destination 映射与 publish 缝隙——与 `coap_resource.erl` 同构，不新造订阅/游标

- destination = `sl651/<station-hex>/<function-hex>`（站地址与功能码，十六进制大写；前缀可配 `destination_prefix`）。
- 发布路径**完全复用** ADR-010/013 的缝隙：`broker_event:apply_policy/2` → `broker_router:env()` + `broker_router_hash:route/3` → 每个目标分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **禁止**照搬参考仓库的任何「索引/缓存/扇出」结构，也**禁止**新造游标或持久会话；订阅真相只在订阅层（ADR-013）。

### D4. 只发布上行；下行报文忽略

- 只处理 `direction => up` 的报文：完整报（ETX）发布；分包（ETB）先重组。
- `direction => down` 的报文（下行控制/查询响应）只记录、不发布。M4 查询/下行控制留待后续，不在模板范围。
- M3 多包用**纯函数 `sl651_reassembly`**：键 = {中心站, 遥测站, 功能码}；按包序号存正文；ETB 继续、ETX 收齐则按序号拼接、缺包则返回缺失包号。有包数上限（`max_multipart_packets`）与字节上限（`max_multipart_bytes`），超限拒绝。

### D5. 确认帧在连接进程内直接回

- ETB → **ACK**（继续发）；完整 ETX → **EOT**（受 `confirm_uplink` 控制，默认开）；M3 缺包 → **NAK**。
- 确认帧由 `sl651_codec:confirm/2` **纯函数**构造（同一头部、方向下行、空正文），连接进程只负责 IO；测试逐字节比对。
- 确认不是消息内核的 QoS ACK：它不推进任何游标，只回答「这一帧我收到了」。内核侧可靠性由 ADR-007 的 `broker_queue:reliability()` 决定。

### D6. 凭据：2 字节「密码」不是身份，`require_auth` 命名 `sl651` 时拒绝启动

- SL651 头部有 2 字节密码，但它是明文、可重放、无绑定，**不能作为可证明身份**。
- 若 `broker_security.require_auth` 列表里出现 `<<"sl651">>`，本 app **拒绝启动**（`{error, {require_auth_unsupported, sl651}}`）——不能承诺「未认证不跑」却静默起一个匿名前端。
- 其它协议名不影响本 app（外科式门控，不是「拒绝一切」）。
- 部署侧应依赖网络隔离 + `broker_security` 全局姿态；需要身份时在网关层做，不在这个明文协议里假装有。

### D7. 边界：不做业务层解析

- **不做**元素字典、告警、地理围栏、单位换算等业务解析。原始报文正文进 `payload`（`payload_encoding => binary`），解析出的头部（站地址、功能码、方向、传输模式、包信息、结束符）进 `proto_meta`。
- **不把密码写进 `proto_meta`**（避免把弱凭据当元数据扩散）。
- `persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配 `tenant_id`）。

## 后果（Consequences）

- **正向**：后续 HJ212、DL/T 376.1、DL/T 645、JT808、JT1078 复用同一 app/codec/frame/publish 骨架，每个只需换 `*_codec`/`*_frame`/`*_reassembly` 与 destination 映射；出厂零 socket 与凭据门控是模板默认。
- **负向 / 已知限制**：明文 TCP、无 ACL 身份；仅上行、无 M4、无业务元素解析；M3 重组是单连接内状态，跨连接/跨节点不共享；TCP 粘包/拆包靠 `sl651_frame` 的「CRC 通过才前进」与噪声重同步，坏帧丢弃后从下一个起始符重扫。
- **可观测**：连接数、帧错误、重组缺失、发布失败均经 `logger` 告警；指标沿用内核既有口径（ADR-016），本前端不新增外部依赖。
- **验收证据**：`apps/broker_proto_sl651/test/` 六个套件（app / codec / frame / reassembly / publish / listener）覆盖出厂零 socket、逐字节线格式、CRC、粘包拆包噪声、M3 重组、真实 WAL 发布与真实 TCP 确认。变异自检（2026-12-07 实跑）：CRC 初值 `0xFFFF`→`0x0000`、CRC 多项式 `0xA001`→`0xA003`、`frame_size` 的 STX 长度常量 `17+Len`→`16+Len` 三处改动均使 codec 套件变红（分别 7 / 7 / 4 例），源码已还原、干净套件 11/11 全绿。**容量**：SL651 真实 TCP 容量测量见 `docs/benchmarks/2026-12-07-s13-sl651-capacity.md`（ETX 上行发布后回 EOT 确认；RAM 口径 `W=32` ~6.2k 帧/s、生产口径 `W=8` ~2.0k / `W=32` ~4.9k，与 HJ 212 同构、差异源自 codec 便宜约 40 倍）；六族 codec 逐帧成本横评见 `docs/benchmarks/2026-12-07-s13-codec-cost.md`（SL651 `sl651_codec` 解码 ~2.4 µs / 编码 ~3.6 µs，五个二进制族均在个位数 µs/帧，唯 HJ 212 因 ASCII 报文贵一个数量级）。