# ADR-043：JT/T 808 车联网前端边界——自写 0x7E 转义帧编解码、分包重组、只发布上行、不做平台应答与主动安全业务

- **状态**：已采纳（S13 P4 实现签认，2026-12-06）
- **日期**：2026-12-06
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）、ADR-039（SL651 前端边界——行业遥测模板骨架，含 `sl651_reassembly` 有界重组）、ADR-040（HJ 212 前端边界）、ADR-041（DL/T 376.1 前端边界）、ADR-042（DL/T 645-2007 前端边界）
- **关联文档**：[`docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`](../superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md)（总控计划）、[`docs/superpowers/plans/2026-12-06-jt808-frontend.md`](../superpowers/plans/2026-12-06-jt808-frontend.md)（本协议实现计划）、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.31、[`docs/roadmap.md`](../roadmap.md) §15（行业遥测协议前端）
- **事实来源**：Gitee/GitHub 参考仓库 `spring-boot-starter-jt808` 的**源码**——`starter/core/Coder.java`（`decode`：先扫到下一个 `0x7E`、`retrans` 转义还原、`verify` XOR、再按 `getMsgBodyLength` 期望长度与实长比对；`encode`：`addVerify` + `trans`）与 `starter/helper/Jt808Helper.java`（`getMsgBodyLength` 低 10 位 `0x03FF`、`isVersion2019` `attr0&0x40`、`hasPackage` `attr0&0x20`、`checkRsa` `attr0&0x04`、`trans`/`retrans` 转义表、`warpPkg` 分包项 = 总包数(2)+包序号(2) 共 **4 字节**）。README 不可信，一律以解码器/辅助类为准。线格式结论见本 ADR §D2 与实现计划 §1。

## 背景（Context）

JT/T 808《道路运输车辆卫星定位系统终端通讯协议》是国内车联网的通信规约：车载终端在 TCP 上**主动向平台上报**定位、心跳、报警、多媒体等报文，平台按消息 ID 解析并可回应。它与 SL651/HJ 212/DL/T 376.1/DL/T 645 同属「行业遥测前端」家族，但线格式有三个独特点：

1. **`0x7E` 定界 + 转义**：消息以 `0x7E` 起止，正文中的 `0x7D`/`0x7E` 分别转义为 `0x7D 0x01`/`0x7D 0x02`，因此**裸 `0x7E` 只出现在帧边界**。
2. **XOR 校验**：CS 是从消息 ID 到消息体末的逐字节异或，不是 CRC、也不是算术和。
3. **分包（"分包"）**：消息体属性 bit13 置位时，一帧是一个分片的携带者，带 4 字节分包项（总包数+包序号），需按 `{手机号, 消息ID, 流水号}` 重组成完整消息。

本 ADR 冻结 **JT/T 808 前端**（总控计划 P4）的边界与形状，沿用 ADR-039 已签认的骨架：独立 app、自写纯函数编解码、复用 `coap_resource` 的同一条 publish 缝隙、出厂零 socket、明文寻址不是身份；分包重组复用 ADR-039 `sl651_reassembly` 的有界纯函数形态。

需求裁决（沿用总控计划，已与用户确认）：
- **只做非串口协议**；串口 RTU 主/从全部排除（JT/T 808 本即 TCP）。
- 新前端 **出厂 `enabled => false`、`listeners => []`**，零 socket。
- 只做**上行落地**；结果发布到 `broker_router` destination，业务解析在平台侧。
- **只做定位/报文转发**；不做区域/苏标/粤标**主动安全业务逻辑**；**不构造平台应答**。

## 决策

### D1. 独立 app `broker_proto_jt808`，出厂零 socket

- 与 `broker_proto_sl651` / `_hj212` / `_dlt376` / `_dlt645` 同属「一个协议一个 app」家族：`broker_proto_jt808_app` + `_sup` + `jt808_codec`/`jt808_frame`/`jt808_reassembly`/`jt808_publish`/`jt808_conn`/`jt808_listener`。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时 `one_for_all` 起每个 listener 一个 ranch child；`enabled => false` 时 supervisor **零子进程**，不是「起了但不 bind」。
- `applications` 显式列出消息内核依赖与 `ranch`。**净新增运行时依赖为 0**。

### D2. 自写 `jt808_codec`，线格式以源码为准

- **不 vendor 参考仓库**（Java/Netty/Mina 实现，无法原样复用）。自写纯函数编解码器，零进程、零 IO。
- **帧布局**（去定界后的内层）：
  ```
  MsgID(2 BE) | BodyAttr(2 BE)
    | [Version(1)=0x01 | Phone(10 BCD)] 或 Phone(6 BCD)
    | Seq(2 BE) | [PkgTotal(2 BE) | PkgSeq(2 BE)]
    | Body(BodyLen) | CS(1)
  ```
- **转义**：`0x7D 0x01`→`0x7D`、`0x7D 0x02`→`0x7E`；发送方向反向。裸 `0x7E` 只出现在首尾定界符。
- **BodyAttr**：低 10 位（`0x03FF`）= BodyLen；bit13（`0x2000`）= 分包；bit14（`0x4000`）= 2019 版；bit10（`0x0400`）= RSA 加密。
- **头长（不含 CS、不含首尾 `0x7E`）**：2013 不分包 12、2013 分包 16、2019 不分包 17、2019 分包 21；分包项 = **4 字节**（总包数+包序号，**无** pkg id）。与参考 `MSG_MIN_LEN*`（含首尾 `0x7E`：15/19/20/24）逐一对齐。
- **Phone**：6 字节（2011/2013）或 10 字节（2019）BCD；是终端标识，不是可证明秘密。
- **真实向量**（与参考算法逐字节一致的生成器算得、并交叉验算 unescape+XOR）：2013 定位 `7E0200000E013912345678000100000000000000000000000000003D7E`（CS `3D`）、2013 通用应答 `7E00010004013912345678000200010001377E`（CS `37`）、2013 分包片 `7E0200200701391234567800010002000100000000000000177E`（pkg `0002 0001`，CS `17`）与 `…00020002…147E`（CS `14`）、2019 定位 `7E0200400E010860123456789012345600010000000000000000000000000000CC7E`（version `01`，10 字节 phone，CS `CC`）。

### D3. destination 映射与 publish 缝隙——与 `coap_resource.erl` 同构

- destination = `jt808/<phone-hex>/<msg-id-hex>`（phone 原始字节大写十六进制；msg-id 4 位大写十六进制；前缀可配 `destination_prefix`）。
- 发布路径**完全复用** ADR-010/013 的缝隙：`broker_event:apply_policy/2` → `broker_router:env()` + `broker_router_hash:route/3` → 每个目标分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **禁止**照搬参考仓库的缓存/会话/分包存储结构，也**禁止**新造游标；订阅真相只在订阅层（ADR-013）。

### D4. 分包重组：有界纯函数，键 `{phone, msg_id, seq}`

- 消息体属性分包位置位时，每帧携带 4 字节分包项；`jt808_reassembly` 以 `{phone, msg_id, seq}` 为键，按 `pkg_seq` 存 body 片。
- 集齐 `pkg_total` 片 → `{complete, LogicalPacket, State'}`，`body` 按序号拼接、`BodyAttr` 清分包位、去 pkg 字段、`reassembled => true`。
- 不分包帧直接 `{complete, Packet, State}` 透传，连接层统一处理。
- 上限：`pkg_total > max_reassembly_pieces` → `too_many_pieces`；累计字节 > `max_reassembly_bytes` → `too_many_bytes`；`pkg_seq` 越界 → `bad_piece_index`。这些上限**在纯函数内**强制执行，无外部状态。
- 形态直接复用 ADR-039 `sl651_reassembly`（`new/2` + `add/2` + state 自带 `limits`）。

### D5. 仅上行落地，不做平台应答，不做主动安全业务

- 本前端只负责：**定界分帧 → 转义还原 → XOR 校验 → 解析结构头 → 分包重组 → 发布消息体**。
- **不回任何字节**：JT/T 808 平台侧应答（`0x8001` 通用应答、`0x8100` 注册应答、`0x8300` 文本下发、`0x9105` 多媒体上传应答等）属于平台业务交互，超出「上行落地」范围。本前端**不向终端回任何字节**。这一点与 SL651（EOT/ACK）、HJ 212（CN=9014）不同——那两个协议有明确的链路级/命令级应答。
- **不做主动安全业务逻辑**：不解析区域/苏标/粤标等扩展（报警位、区域判定、驾驶行为分析），这些属于平台侧业务。
- **不做具体消息体业务解析**：定位、报警、多媒体等消息体的字段含义留待业务层；`payload` 是原始消息体字节。
- 内核侧可靠性由 ADR-007 的 `broker_queue:reliability()` 决定；协议级应答缺失标注为已知限制（见 §后果）。

### D6. 凭据：6/10 字节 BCD 手机号是标识不是身份，`require_auth` 命名 `jt808` 时拒绝启动

- 帧内只有 6/10 字节 BCD 手机号，它是**终端标识**，不是可证明的秘密；明文、可伪造、无绑定。
- 若 `broker_security.require_auth` 列表里出现 `<<"jt808">>`，本 app **拒绝启动**（`{error, {require_auth_unsupported, jt808}}`）——不能承诺「未认证不跑」却静默起一个匿名前端。
- 其它协议名不影响本 app（外科式门控，不是「拒绝一切」）。
- 部署侧应依赖网络隔离 + `broker_security` 全局姿态；需要身份时在网关层做，不在这个明文协议里假装有。

### D7. 边界：不做业务层解析

- **不做**定位精度/里程/油量/报警判定/多媒体描述等业务解析，不做单位换算、告警聚合。
- `payload` = 原始消息体（`payload_encoding => binary`，**不含**帧头/属性/手机号/流水号/分包项/校验/定界）。
- `proto_meta`：`client, phone, phone_hex, msg_id, msg_id_name, version2019, seq, has_pkg, pkg_total, pkg_seq, pkg_pieces, body_attr, body_len, checksum, reassembled`。
- `persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配 `tenant_id`）。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板对**转义定界 + XOR + 分包重组**协议的可复制性——六段骨架稳定，只换线格式、分组键与 destination；出厂零 socket 与凭据门控是模板默认；分包重组直接复用 ADR-039 的有界纯函数形态。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **仅上行**，不做下行业务命令。
  - **不做平台应答**：终端若要求 `0x8001`/`0x8100` 等应答，需由平台侧另行实现。
  - **不做主动安全（区域/苏标/粤标）业务**与消息体业务解析；`payload` 是原始字节。
  - 分包重组以 `{phone, msg_id, seq}` 为键；不同终端复用同一流水号但消息不同时，理论上有串键风险（按协议同一流水号在同一终端同一时刻应唯一）。
  - TCP 粘包/拆包靠 `jt808_frame` 的「候选 `0x7E…0x7E` 转义还原 + XOR 通过 + 长度匹配才前进」与噪声重同步；坏帧丢弃一字节后重扫，无法区分「坏帧」与「噪声里的伪 `0x7E`」。
  - 线格式解释以 `spring-boot-starter-jt808` 源码为准；若遇到 2011 版或厂商扩展变体，需以实际抓包复核。
- **可观测**：分帧错误、重组错误、发布失败均经 `logger` 告警；指标沿用内核既有口径（ADR-016），本前端不新增外部依赖。
- **验收证据**：`apps/broker_proto_jt808/test/` 六个套件（app / codec / frame / reassembly / publish / listener，共 39 例）覆盖出厂零 socket、逐字节线格式与 XOR（含 2013/2019/分包五组向量）、`0x7E` 转义往返、粘包拆包噪声、分包按序/乱序/独立键重组与上限、真实 WAL 发布、真实 TCP 落地（含分包重组）与空闲超时。变异自检：XOR 算法、长度掩码、转义表、2019 手机号长度四处改动均使测试变红。