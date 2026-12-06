# ADR-041：DL/T 376.1 用电信息采集前端边界——自写二进制帧编解码、只发布上行、不做 AFN 业务与协议确认

- **状态**：已采纳（S13 P2 实现签认，2026-12-06）
- **日期**：2026-12-06
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）、ADR-039（SL651 前端边界——行业遥测模板骨架）、ADR-040（HJ 212 前端边界——同骨架的文本帧对位）
- **关联文档**：[`docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`](../superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md)（总控计划）、[`docs/superpowers/plans/2026-12-06-dlt376-frontend.md`](../superpowers/plans/2026-12-06-dlt376-frontend.md)（本协议实现计划）、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.29、[`docs/roadmap.md`](../roadmap.md) §15（行业遥测协议前端）
- **事实来源**：Gitee/GitHub 参考仓库 `go3761` 的**源码**——`src/mx/fep/frameConfig.go` 的 `Frame3761Config` 与 `byteBuf.go` 的 `computeCs` 给出逐字段长度与校验规则，`src/mx/fep/test/TestClient.go` 的 `datagramFromBaidu` 给出真实样例帧（69 字节，`CS=0x53`）用于交叉验算；README 不可信，一律以解码器/样例为准。线格式结论见本 ADR §D2 与实现计划 §1。

## 背景（Context）

DL/T 376.1（与 Q/GDW 376.1 同族）是国内用电信息采集系统的通信规约：采集终端/电能表在 TCP 上**主动向主站上报**数据，主站按 AFN（应用功能码）解析并回确认。它与 SL651-2014、HJ 212-2017 同属「终端自报 → 平台落地」的单向遥测模型，但线格式是**二进制定界帧**：`68` 起始、`16` 结束、长度域用「4 字节 = 两组相同的 2 字节小端值」的怪编码，校验是**算术和**而非 CRC。

本 ADR 冻结 **DL/T 376.1 前端**（总控计划 P2）的边界与形状，沿用 ADR-039 已签认的行业遥测骨架：独立 app、自写纯函数编解码、复用 `coap_resource` 的同一条 publish 缝隙、出厂零 socket、明文寻址不是身份。

需求裁决（沿用总控计划，已与用户确认）：
- **只做非串口协议**；串口 RTU 主/从全部排除。
- 新前端 **出厂 `enabled => false`、`listeners => []`**，零 socket。
- 只做**上行落地**；结果发布到 `broker_router` destination，业务解析在平台侧。

## 决策

### D1. 独立 app `broker_proto_dlt376`，出厂零 socket

- 与 `broker_proto_sl651` / `broker_proto_hj212` 同属「一个协议一个 app」家族：`broker_proto_dlt376_app` + `_sup` + `dlt376_codec`/`dlt376_frame`/`dlt376_publish`/`dlt376_conn`/`dlt376_listener`。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时 `one_for_all` 起每个 listener 一个 ranch child；`enabled => false` 时 supervisor **零子进程**，不是「起了但不 bind」。
- `applications` 显式列出消息内核依赖（`broker_core`/`broker_router`/`broker_queue`/`broker_subscription`/`broker_event`/`broker_security`/`broker_retain`）与 `ranch`。**净新增运行时依赖为 0**（`ranch` 已是既有前端的依赖，复用同一 `broker_security_tls` 分支）。

### D2. 自写 `dlt376_codec`，线格式以源码/真实样例为准

- **不 vendor 参考仓库**（Go/Netty 实现，无法原样复用）。自写纯函数编解码器，零进程、零 IO。
- **帧布局**（`Frame3761Config` / `computeCs`）：
  ```
  68 | L0 L1 L0 L1 | 68 | Control(1) | A1(2 BE) | A2(2 BE) | A3(1)
     | UserData(FLen-6) | CS(1) | 16
  ```
- **长度域**：4 字节 = 两组**相同**的 2 字节小端 16 位值 `L16 = L0 + (L1 bsl 8)`。
  - `FLen = L16 bsr 2`；低 2 位是保留标志 `length_flags = L16 band 3`。
  - `UserDataLen = FLen - 6`；`Total = FLen + 8`（= 14 + UserDataLen）。
- **控制域** 1 字节，本前端**不解析其位**，原样进 `proto_meta`（发送/接收/异常等语义留待业务层）。
- **地址域** = `A1`(2 BE) + `A2`(2 BE) + `A3`(1) = 5 字节，`address = <<A1:16, A2:16, A3:8>>`。
- **用户数据**：首两字节按结构位置读作 `afn`/`seq`，其余为**不透明正文**；整体作为 `payload` 落地，不解析 AFN 业务。
- **校验和**：`CS = (Control + Σ(Addr 5 字节) + Σ(UserData)) band 255`，覆盖控制域到用户数据末。
- **帧尾**：`16`。
- **真实样例**（`datagramFromBaidu`）：`68 F6 00 F6 00 68 A8 03 61 D7 22 22 <55B> 53 16`，总 69 字节，`L16=246`、`FLen=61`、`UserDataLen=55`、`CS=0x53`。**测试逐字节钉死此向量。**

### D3. destination 映射与 publish 缝隙——与 `coap_resource.erl` 同构

- destination = `dlt376/<addr-hex>`（5 字节地址大写十六进制；前缀可配 `destination_prefix`）。
- 发布路径**完全复用** ADR-010/013 的缝隙：`broker_event:apply_policy/2` → `broker_router:env()` + `broker_router_hash:route/3` → 每个目标分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **禁止**照搬参考仓库的任何「连接池/缓存/扇出」结构，也**禁止**新造游标或持久会话；订阅真相只在订阅层（ADR-013）。

### D4. 仅上行落地，不做 AFN 业务层，也不做协议确认

- 本前端只负责：**定界分帧 → 校验 → 解析结构头 → 发布 userData**。
- **不做 AFN 业务解析**：不识别 `AFN` 对应的应用功能（登录、心跳、抄表、参数设置等），不构造应答，不维护终端会话状态。原始 userData 进 `payload`，解析出的结构头进 `proto_meta`。
- **不做协议确认**：DL/T 376.1 的确认（`AFN` 层的确认/否认报文、`DEN` 等）属于应用层交互，超出「上行落地」范围。本前端**不向终端回任何字节**。这一点与 SL651（`EOT`/`ACK`）和 HJ 212（`CN=9014`）不同——那两个协议有明确的链路级/命令级应答，而 376.1 的确认依赖 AFN 语义，本范围不实现。
- 内核侧可靠性由 ADR-007 的 `broker_queue:reliability()` 决定；协议级确认缺失标注为已知限制（见 §后果）。

### D5. 凭据：5 字节地址是标识不是身份，`require_auth` 命名 `dlt376` 时拒绝启动

- 帧内只有 5 字节地址域，它是**终端标识**，不是可证明的秘密；明文、可伪造、无绑定。
- 若 `broker_security.require_auth` 列表里出现 `<<"dlt376">>`，本 app **拒绝启动**（`{error, {require_auth_unsupported, dlt376}}`）——不能承诺「未认证不跑」却静默起一个匿名前端。
- 其它协议名不影响本 app（外科式门控，不是「拒绝一切」）。
- 部署侧应依赖网络隔离 + `broker_security` 全局姿态；需要身份时在网关层做，不在这个明文协议里假装有。

### D6. 边界：不做业务层解析

- **不做**电能示值/费率/事件/参数等业务解析，不做单位换算、告警判定。
- `payload` = 原始 `userData`（`payload_encoding => binary`，**不含**帧头/长度/地址/校验/帧尾）。
- `proto_meta`：`client, control, a1, a2, a3, address, afn, seq, length, length_flags, checksum`。
- `persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配 `tenant_id`）。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板对**二进制定界 + 算术和校验**协议的可复制性——五段骨架不变，只换线格式、长度编码与 destination；出厂零 socket 与凭据门控是模板默认。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **仅上行**，不做下行业务命令。
  - **不做 AFN 业务层与协议确认**：终端若要求应用层确认，需由平台侧另行实现；本前端只落地。
  - 逐帧独立发布，不做跨帧关联。
  - TCP 粘包/拆包靠 `dlt376_frame` 的「校验通过且帧尾为 `16` 才前进」与噪声重同步，坏帧丢弃后从下一 `68` 重扫，无法区分「坏帧」与「噪声里的伪 `68`」。
  - 长度域的解释以 `go3761` 源码与真实样例为准；若遇到非该实现的终端变体，需以实际抓包复核。
- **可观测**：分帧错误、发布失败均经 `logger` 告警；指标沿用内核既有口径（ADR-016），本前端不新增外部依赖。
- **验收证据**：`apps/broker_proto_dlt376/test/` 五个套件（app / codec / frame / publish / listener，共 30 例）覆盖出厂零 socket、逐字节线格式与算术校验（含真实样例帧）、粘包拆包噪声、真实 WAL 发布、真实 TCP 落地与空闲超时。变异自检：校验和算法、`FLen-6`、长度 `bsr 2` 三处改动均使测试变红。