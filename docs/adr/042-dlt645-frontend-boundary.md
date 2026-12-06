# ADR-042：DL/T 645-2007 电能表前端边界——仅 TCP、自写二进制帧编解码、只发布上行、不做任何应答

- **状态**：已采纳（S13 P3 实现签认，2026-12-06）
- **日期**：2026-12-06
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）、ADR-039（SL651 前端边界——行业遥测模板骨架）、ADR-040（HJ 212 前端边界）、ADR-041（DL/T 376.1 前端边界——同骨架的二进制对位）
- **关联文档**：[`docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`](../superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md)（总控计划）、[`docs/superpowers/plans/2026-12-06-dlt645-frontend.md`](../superpowers/plans/2026-12-06-dlt645-frontend.md)（本协议实现计划）、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.30、[`docs/roadmap.md`](../roadmap.md) §15（行业遥测协议前端）
- **事实来源**：Gitee 参考仓库 `dlt645` 的**源码**——`python/src/protocol/protocol.py` 的 `build_frame` / `deserialize_with_remaining` / `calculate_checksum` / `encode_data` / `decode_data` 与 `python/src/protocol/frame.py` 的帧结构定义，并用 `python/test/test_protocol_core.py` 的用例交叉验算；Go/C++ 实现同规则。README 不可信，一律以解码器为准。线格式结论见本 ADR §D2 与实现计划 §1。

## 背景（Context）

DL/T 645-2007《多功能电能表通信协议》是国内电能表与采集终端之间的通信规约。原协议以 RS-485 串口 RTU 为主，也存在 TCP 承载（`68` 定界、前导 `FE`）。本前端只做 **TCP**，串口 RTU 主/从全部排除。

它和 SL651/HJ 212/DL/T 376.1 同属「行业遥测前端」家族，但线格式有独特点：数据域每字节 `+0x33` 偏移（一种转义），校验是**算术和**而非 CRC，地址是 6 字节 **BCD 且低字节先发**，并且可以带 0–4 字节 `FE` 前导。

本 ADR 冻结 **DL/T 645-2007（仅 TCP）前端**（总控计划 P3）的边界与形状，沿用 ADR-039 已签认的骨架：独立 app、自写纯函数编解码、复用 `coap_resource` 的同一条 publish 缝隙、出厂零 socket、明文寻址不是身份。

需求裁决（沿用总控计划，已与用户确认）：
- **只做非串口协议**；串口 RTU 主/从全部排除。
- 新前端 **出厂 `enabled => false`、`listeners => []`**，零 socket。
- 只做**上行落地**；结果发布到 `broker_router` destination，业务解析在平台侧。

## 决策

### D1. 独立 app `broker_proto_dlt645`，出厂零 socket

- 与 `broker_proto_sl651` / `_hj212` / `_dlt376` 同属「一个协议一个 app」家族：`broker_proto_dlt645_app` + `_sup` + `dlt645_codec`/`dlt645_frame`/`dlt645_publish`/`dlt645_conn`/`dlt645_listener`。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时 `one_for_all` 起每个 listener 一个 ranch child；`enabled => false` 时 supervisor **零子进程**。
- `applications` 显式列出消息内核依赖（`broker_core`/`broker_router`/`broker_queue`/`broker_subscription`/`broker_event`/`broker_security`/`broker_retain`）与 `ranch`。**净新增运行时依赖为 0**。

### D2. 自写 `dlt645_codec`，线格式以源码/参考用例为准

- **不 vendor 参考仓库**（Python/Go/C++ 多实现，无法原样复用）。自写纯函数编解码器，零进程、零 IO。
- **帧布局**：
  ```
  [Preamble FE*] | 68 | Addr(6) | 68 | Control(1) | DataLen(1)
    | Data(DataLen, each +0x33) | CS(1) | 16
  ```
- **前导**：可选 `FE` 串（参考上限 4）；**不进校验和**。帧层把 `68` 之前的 `FE` 作为前导/噪声跳过；`decode` 接受前导并记录 `preamble_len`。
- **地址**：6 字节 BCD，**低字节先发**；`addr_bcd = reverse(addr)` 为显示序，用于 destination。
- **数据域**：线上每字节 `+0x33`；`data` 为逐字节 `-0x33` 解码后的应用字节（这就是发布载荷）。这与 SL651 ASCII 模式「线上是十六进制转义、落地是原始字节」同理。
- **校验和**：`CS = sum(68 至编码数据末) band 255`，覆盖地址、第二个 `68`、控制、长度与编码数据；**不含前导**。
- **控制码**：不解析业务语义，但 `func_code = Control band 0x7F`、`is_response = (Control band 0x80) =/= 0`、`abnormal = (Control band 0xC0) =:= 0xC0` 作为结构位进 `proto_meta`。
- **真实向量**（逐字节钉死）：READ_DATA `6812107856341268110433333333E716`（CS `0xE7`）、READ_ADDR `68060504030201681300F816`（CS `0xF8`）、RESPONSE `6812107856341268910833333333AB8967454B16`（CS `0x4B`）、以及 `FE×4` 前导变体（CS 不变）。

### D3. destination 映射与 publish 缝隙——与 `coap_resource.erl` 同构

- destination = `dlt645/<addr-bcd-hex>`（显示序 6 字节地址大写十六进制；前缀可配 `destination_prefix`）。
- 发布路径**完全复用** ADR-010/013 的缝隙：`broker_event:apply_policy/2` → `broker_router:env()` + `broker_router_hash:route/3` → 每个目标分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **禁止**照搬参考仓库的「客户端/服务端会话状态」或新造游标；订阅真相只在订阅层（ADR-013）。

### D4. 仅上行落地，不构造任何应答

- 本前端只负责：**分帧 → 校验 → 解析结构头 → 发布解码后的数据域**。
- **不回任何字节**：DL/T 645 本质是主从问答（主站请求、电表响应），但本前端取「上行落地」单侧：它把到达 TCP 连接的每一个合法帧都当作需要落地的上行数据，既不充当主站去发请求，也不充当电表回响应。
- 这一裁决与 DL/T 376.1（ADR-041 D4）同向：协议级交互留给平台侧，前端只做消息入口。
- 内核侧可靠性由 ADR-007 的 `broker_queue:reliability()` 决定；协议级响应缺失标注为已知限制（见 §后果）。

### D5. 凭据：6 字节地址是标识不是身份，`require_auth` 命名 `dlt645` 时拒绝启动

- 帧内只有 6 字节地址，它是**电表标识**，不是可证明的秘密；明文、可伪造、无绑定。
- 若 `broker_security.require_auth` 列表里出现 `<<"dlt645">>`，本 app **拒绝启动**（`{error, {require_auth_unsupported, dlt645}}`）。
- 其它协议名不影响本 app（外科式门控）。
- 部署侧应依赖网络隔离 + `broker_security` 全局姿态；需要身份时在网关层做。

### D6. 边界：不做业务层解析

- **不做**电能量/费率/需量/事件/参数等业务解析，不做单位换算、告警判定、BCD 数值解码。
- `payload` = 解码后的数据域（每字节已 `-0x33`），`payload_encoding => binary`。
- `proto_meta`：`client, addr, addr_bcd, control, func_code, is_response, abnormal, data_len, checksum, preamble_len`。
- `persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配 `tenant_id`）。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板对**转义数据域 + 算术和 + 可选前导**协议的可复制性——五段骨架不变，只换线格式与 destination；出厂零 socket 与凭据门控是模板默认。
- **负向 / 已知限制**：
  - **仅 TCP**，串口 RTU 主/从全部排除。
  - 明文 TCP、无 ACL 身份。
  - **仅上行**，不充当主站发请求，也不回响应；主从问答的协议侧需平台另实现。
  - 逐帧独立发布，不做跨帧关联。
  - TCP 粘包/拆包靠 `dlt645_frame` 的「校验通过且帧尾 `16` 才前进」与噪声重同步，坏帧丢弃后从下一 `68` 重扫，无法区分「坏帧」与「噪声里的伪 `68`」。
  - 前导 FE 被帧层跳过，`preamble_len` 只反映 `decode/1` 直接调用时识别到的数量；流式路径不保留。
- **可观测**：分帧错误、发布失败均经 `logger` 告警；指标沿用内核既有口径（ADR-016）。
- **验收证据**：`apps/broker_proto_dlt645/test/` 五个套件（app / codec / frame / publish / listener，共 32 例）覆盖出厂零 socket、逐字节线格式与算术校验（4 组向量）、`+0x33` 往返、粘包拆包噪声与前导、真实 WAL 发布、真实 TCP 落地与空闲超时。变异自检：校验和算法、`-0x33` 解码、校验覆盖地址三处改动均使测试变红。