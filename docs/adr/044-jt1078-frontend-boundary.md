# ADR-044：JT/T 1078 音视频流前端边界——自写媒体包头编解码、按 {sim,channel,pt} 帧聚合、只收流落地、不转码不分发

- **状态**：已采纳（S13 P5 实现签认，2026-12-06）
- **日期**：2026-12-06
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）、ADR-039（SL651 前端边界——行业遥测模板骨架）、ADR-040（HJ 212 前端边界）、ADR-041（DL/T 376.1 前端边界）、ADR-042（DL/T 645-2007 前端边界）、ADR-043（JT/T 808 前端边界——控制信令归属方）
- **关联文档**：[`docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`](../superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md)（总控计划）、[`docs/superpowers/plans/2026-12-06-jt1078-frontend.md`](../superpowers/plans/2026-12-06-jt1078-frontend.md)（本协议实现计划）、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.32、[`docs/roadmap.md`](../roadmap.md) §15（行业遥测协议前端）
- **事实来源**：JT/T 1078-2016 §5.5.3「码流数据报文格式」，与多个 Gitee/GitHub 参考实现**源码**交叉核对——`glaciall/jtt1078-video-server`（`Jtt1078MessageDecoder`）、`zhangpanyi/jtt1078-video-server`（`Packet.decode`）、`SmallChi/JT1078`（README 组包/解包示例逐字节核对）、`lkmio/lkm/jt1078`（Go `Packet.Unmarshal`）。README 不可信，一律以解码器源码 + 规范表为准。线格式结论见本 ADR §D2 与实现计划 §1。

## 背景（Context）

JT/T 1078《道路运输车辆卫星定位系统车载视频通信协议》是 JT/T 808 的**音视频扩展**：平台在信令通道用 `0x9101`（实时音视频传输请求）通知终端「连哪个媒体 IP/端口、哪些逻辑通道、什么码流类型」，终端随后**另开一条 TCP 连接**，直接向媒体端口持续推送 RTP-like 媒体数据包（帧头 `30 31 63 64`）。它与前五个前端同属「行业遥测前端」家族，但性质不同：

1. **媒体流不是信令**：包内没有校验、没有转义、没有应答，只有固定的媒体包头 + 不透明媒体体，包与包首尾相接。分帧只靠 `30 31 63 64` 魔法字与包头里的长度字。
2. **连接无握手**：终端收到 `0x9101` 后连到媒体端口即持续发流；本前端首包即按魔法字识别，不需要协议级握手。
3. **数据量大**：每帧视频体可达数百字节、每秒几十帧；若逐包立即发布，消息数与存储放大，因此必须**按媒体帧聚合**再落地。

本 ADR 冻结 **JT/T 1078 前端**（总控计划 P5）的边界与形状，沿用 ADR-039 已签认的骨架：独立 app、自写纯函数编解码、复用 `coap_resource` 的同一条 publish 缝隙、出厂零 socket；并明确**只收流落地**——控制信令（`0x9101`/`0x9102`/`0x9105`）由 P4 的 `broker_proto_jt808` 负责，本 app 不碰。

需求裁决（沿用总控计划，已与用户确认）：
- **只做非串口协议**；串口 RTU 全部排除（JT/T 1078 本即 TCP）。
- 新前端 **出厂 `enabled => false`、`listeners => []`**，零 socket。
- **只做收流落地**：媒体体按帧聚合成不透明 blob 写 destination；**不解析 RTP 负载、不转码、不封装 FLV/HLS、不做 WS 分发**。
- 控制信令归 P4，本前端只处理媒体数据包。

## 决策

### D1. 独立 app `broker_proto_jt1078`，出厂零 socket

- 与 `broker_proto_sl651` / `_hj212` / `_dlt376` / `_dlt645` / `_jt808` 同属「一个协议一个 app」家族：`broker_proto_jt1078_app` + `_sup` + `jt1078_codec`/`jt1078_frame`/`jt1078_aggregate`/`jt1078_publish`/`jt1078_conn`/`jt1078_listener`。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时 `one_for_all` 起每个 listener 一个 ranch child；`enabled => false` 时 supervisor **零子进程**，不是「起了但不 bind」。
- `applications` 显式列出消息内核依赖与 `ranch`。**净新增运行时依赖为 0**。

### D2. 自写 `jt1078_codec`，线格式以源码 + 规范为准

- **不 vendor 参考仓库**（Java/Go 实现，无法原样复用）。自写纯函数编解码器，零进程、零 IO。
- **媒体包布局**（大端字）：
  ```
  30 31 63 64 | V/P/X/CC(1) | M/PT(1) | SN(2) | SIM(BCD[SimBytes])
    | Channel(1) | DataType/Subpackage(1)
    | [Timestamp(8)]                        (DataType = 4 透传时【无】)
    | [LastIFrame(2) | LastFrame(2)]         (视频 DataType 0/1/2 才【有】)
    | BodyLen(2) | Body(BodyLen)
  ```
- **V/P/X/CC**：`0x81`（V=2,P=0,X=0,CC=1）。**M** = 完整数据帧边界标志；**PT** = 负载类型（98=H264、99=H265、6=G711A 等）。
- **DataType**：0=I 帧、1=P 帧、2=B 帧、3=音频、4=透传。**Subpackage**：0=原子包、1=首包、2=中间包、3=末包。
- **头长（含 4 字节魔法 + 长度字，不含体）**：`SimBytes=6` 时视频 30、音频 26、透传 18。
- **长度字偏移**（`S=SimBytes`，`A=10+S` 即 DataType 字节之后的位置）：透传 `A`、音频 `A+8`、视频 `A+12`。整包长 = 长度字偏移 + 2 + BodyLen。
- **无转义、无校验和、无填充**；包与包首尾相接，只靠 `30 31 63 64` 与长度字分帧。
- **SIM**：`SimBytes` 可配——JT/T 1078-2016 为 BCD[6]，粤标为 BCD[10]，后者使 DataType 之后的所有偏移整体右移。
- **真实向量**（与参考算法逐字节一致的生成器算得、并用 `SmallChi/JT1078` README 官方向量核对）：视频 P 帧 `3031636481E20001011234567810011000000000000003E8028000280005000001AABB`、I 帧三片 `303163648162000B012345678901020100000000000007D0000000000006000000010101` / `…000C…020202` / `…000D…030303`（M=0,0,1，sub=1,2,3）、音频 `303163648186000501123456781001300000000000000BB8000401020304`、透传 `303163648180000601123456781001400003090909`。

### D3. 聚合与落地语义——按媒体帧聚合成不透明 blob

- **分组键**：`{Sim, Channel, PayloadType}`（`streamType = PayloadType`）。同一通道上的视频（PT=98）与音频（PT=6）各走各的累加器，绝不混合字节。
- **聚合粒度 = 媒体帧**：每个包的媒体体按到达顺序追加到键对应的 blob；当 **`M` 位为 1**，或**分包标记为 `0`（原子）或 `3`（末包）**时，**立即 emit 一个 blob**（= 该帧完整媒体体）并清空该键。
- **上限 `max_stream_bytes`**：某键累计字节超限时立即 emit 当前 blob 并标 `truncated => true`，重新开始累加（保证单条消息有界、内存不放大）。
- **连接关闭 / 空闲超时**：`flush` 所有未 emit 的键，逐条发布后关连接（突然停流的半帧不丢）。
- **不解析负载**：blob 就是原始媒体体字节；不区分 NALU、不拼 FLV、不转码。
- 形态为**有界纯函数**（state 自带 `limits`），与 ADR-039 的 `sl651_reassembly` 一致。

### D4. destination 映射与 publish 缝隙——与 `coap_resource.erl` 同构

- destination = `jt1078/<sim-hex>/<channel-hex>`（SIM 原始字节大写十六进制；通道号 2 位大写十六进制；前缀可配 `destination_prefix`）。不同 PT 的 blob 落同一 destination，`proto_meta.payload_type` 区分。
- 发布路径**完全复用** ADR-010/013 的缝隙：`broker_event:apply_policy/2` → `broker_router:env()` + `broker_router_hash:route/3` → 每个目标分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- `payload` = blob 媒体体（`payload_encoding => binary`）；`persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配 `tenant_id`）。
- `proto_meta`：`client, sim, sim_hex, channel, payload_type, payload_type_name, data_type, data_type_name, stream_type, sn_first, sn_last, packet_count, bytes, truncated, frame_boundary, timestamp, last_iframe_interval, last_frame_interval`。
- **禁止**照搬参考仓库的流缓存/播放器/转码管线，也**禁止**新造游标；订阅真相只在订阅层（ADR-013）。

### D5. 只收流落地，不转码、不分发、不回任何字节

- 本前端只负责：**`30 31 63 64` 定界分帧 → 解析固定头 → 按帧聚合 → 发布不透明 blob**。
- **不回任何字节**：媒体连接上没有平台应答；控制信令应答（`0x9101`/`0x9102`/`0x9105`）属 P4 的 JT/T 808 信令通道，本 app 不碰。
- **不转码**：不解析 H264/H265/G711 等码流语义，不重封装 FLV/PS，不做音视频同步。
- **不分发**：不做 RTP/RTSP/FLV/HLS/WS 出流，不做播放器侧协议。流以不透明 blob 落地到 destination，消费侧（转码/分发/播放）在平台外。
- 内核侧可靠性由 ADR-007 的 `broker_queue:reliability()` 决定；流完整性由 §D3 的帧聚合与上限保证。

### D6. 凭据：6/10 字节 BCD SIM 是标识不是身份，`require_auth` 命名 `jt1078` 时拒绝启动

- 媒体包内只有 6/10 字节 BCD SIM，它是**终端标识**，不是可证明的秘密；明文、可伪造、无绑定。
- 若 `broker_security.require_auth` 列表里出现 `<<"jt1078">>`，本 app **拒绝启动**（`{error, {require_auth_unsupported, jt1078}}`）——不能承诺「未认证不跑」却静默起一个匿名媒体口。
- 其它协议名不影响本 app（外科式门控，不是「拒绝一切」）。
- 部署侧应依赖网络隔离 + `broker_security` 全局姿态；需要身份时在网关层做，不在这个明文协议里假装有。

### D7. 边界：不做媒体业务解析

- **不做** NALU 切分、关键帧判定、PS/TS 解封装、时间戳重排、音视频同步等媒体语义。
- `payload` = 该媒体帧的**原始媒体体字节**（不含魔法字/固定头/长度字）。
- 分帧错误、聚合错误均经 `logger` 告警，连接层在缓冲超限时关闭连接（不静默吞字节）。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板对**无定界符、无校验、无应答的纯媒体流**的可复制性——六段骨架稳定，只换「帧边界判定」与「聚合粒度」；出厂零 socket 与凭据门控是模板默认；帧聚合复用 ADR-039 的有界纯函数形态（state 自带 `limits`）。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **只收流落地**：不转码、不重封装（FLV/HLS/PS）、不做 RTP/WS 分发，不解析媒体负载语义。
  - **不回任何字节**：媒体连接无应答；控制信令（`0x9101`/`0x9102`/`0x9105`）由 P4 的 JT/T 808 通道负责，不在本 app。
  - 分帧靠 `jt1078_frame` 的「魔法字 + 长度字」，坏包头（未知 DataType / 不可信长度）丢弃一字节后重扫，无法区分「坏帧」与「噪声里的伪 `30 31 63 64`」。
  - 聚合以 `{sim, channel, pt}` 为键；若终端在同一通道对同一 PT 交错发多帧而未置位边界标志，理论上会跨帧拼接（按协议 M 位与分包标记应正确置位）。
  - 仅支持 JT/T 1078-2016 的 `SimBytes=6` 与粤标的 `SimBytes=10` 两种 SIM 长度；其它厂商变体需以实际抓包复核。
  - 未做外部第三方客户端证据：参考仓库为 Java/Go 服务端实现，非可直连的车载终端模拟；证据为仓内 CT（真实 TCP socket、真实 WAL、真实订阅投递）。（**更新 2026-12-07**：已补 `test/protocol-compatibility/s13/thirdparty/jt1078-go/`——真实公开 Go 库 `github.com/cuteLittleDevil/go-jt808/protocol/jt1078`（作者独立于 JT/T 808 那份）编码的一条真实 G.711A 音频帧被我方 `jt1078_codec` + 真实监听器逐字节接受、发布 8 字节媒体体到 `jt1078/013912345678/01`、并进了回归门禁 `s13_e2e_conformance_SUITE:jt1078_thirdparty_go`；仍是**编码器**而非完整车载终端 SDK 会话，见该目录 README。）
- **可观测**：分帧错误、聚合错误、发布失败均经 `logger` 告警；指标沿用内核既有口径（ADR-016），本前端不新增外部依赖。
- **验收证据**：`apps/broker_proto_jt1078/test/` 六个套件（app / codec / frame / aggregate / publish / listener，共 39 例）覆盖出厂零 socket、逐字节媒体头（视频/音频/透传/SIM=10）、`30 31 63 64` 重同步/粘包/拆包/坏头、按 `{sim,channel,pt}` 帧聚合与上限截断、真实 WAL 发布、真实 TCP 收流落地与半帧关闭 flush。变异自检：视频长度偏移、魔法字校验、帧边界谓词、上限截断阈值、sim-hex 大小写五处改动均使测试变红（sim-hex 为补齐大小写覆盖新增向量后变红）。