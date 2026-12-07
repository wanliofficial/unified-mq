# ADR-045：JT/T 809 平台间数据交换前端边界——自写 5B/5D 转义帧编解码、只收上行、不回任何字节

- **状态**：已采纳（S13 追加实现签认，2026-12-07）
- **日期**：2026-12-07
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）、ADR-039（SL651 前端边界——行业遥测模板骨架）、ADR-043（JT/T 808 前端边界）、ADR-044（JT/T 1078 前端边界）
- **关联文档**：[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.33、[`docs/roadmap.md`](../roadmap.md) §15.10
- **事实来源**：JT/T 809-2011/2019 线格式，与 `SmallChi/JT809` 的 `JT809Package.cs`、`JT809MessagePackReader/Writer.cs`、`JT809Header.cs`、`JT809BusinessType.cs`、`JT809Util.cs`（CRC 表）**源码**逐字节核对；登录报文向量取自其测试项目。

## 背景（Context）

JT/T 809《道路运输车辆卫星定位系统平台数据交换》是**平台与平台之间**的协议（上级平台 ↔ 下级平台），与 JT/T 808 的「终端 ↔ 平台」不同。它沿用 ADR-039~044 的「行业遥测前端」家族形状：独立 app、自写纯函数编解码、复用同一条 publish 缝隙、出厂零 socket。

本前端只承担**下级平台向上级平台**方向的上行报文落地（把收到的帧解出来写进 destination）。登录/注销握手、链路检测应答等平台业务**不实现**——本前端不回任何字节。

## 决策

### D1. 独立 app `broker_proto_jt809`，出厂零 socket

- 模块集：`broker_proto_jt809_app` / `_sup` / `jt809_codec` / `jt809_frame` / `jt809_conn` / `jt809_publish` / `jt809_listener`。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时每个 listener 起一个 ranch child，`one_for_all` 1/5 s；`enabled => false` 时 supervisor **零子进程**。
- 净新增运行时依赖为 0（`ranch` + 消息内核既有 app）。

### D2. 自写 `jt809_codec`，线格式以源码为准

- 不 vendor C# 参考仓库。自写纯函数编解码器，零进程、零 IO。
- **帧布局**：
  ```
  5B | MsgLength(4 BE) | MsgSN(4 BE) | BusinessType(2 BE)
     | MsgGNSSCENTERID(4 BE) | Version(3) | EncryptFlag(1)
     | EncryptKey(4 BE) | [Time(8) 当 2019]
     | Body(MsgLength - 固定长) | CRC16(2 BE) | 5D
  ```
- **转义**（两定界符之间）：`5B→5A01`、`5A→5A02`、`5D→5E01`、`5E→5E02`，裸 `5B`/`5D` 只出现在帧边界。
- **MsgLength** = **未转义**帧的整长，含两定界符与 CRC。固定长 2011 为 26（1+22+2+1）、2019 为 34（1+30+2+1），故 `BodyLen = MsgLength - 固定长`。
- **CRC** = CRC-16/CCITT-FALSE（poly `0x1021`、init `0xFFFF`、无反射、无终值异或），覆盖 header+body，不含定界符与 CRC 本身。
- **2019 版**在 EncryptKey 后插入 8 字节 UTC 时间；线格式不自我标识版本，故由配置 `version2019` 显式选择（默认 false）。
- **真实向量**（C# 测试的登录报文，72 字节）：`5B000000480000008510010133EFB8010000000000270F0133EFB832303138303932303132372E302E302E31000000000000000000000000000000000000000000000003296A915D`，解码出 `business_type=0x1001 / msg_sn=0x85 / gin=0x0133EFB8 / version=<<1,0,0>> / encrypt_key=0x270F / body_len=46 / crc=0x6A91`，重编码逐字节一致。

### D3. 分帧与落地

- `jt809_frame:push/4,5`：找 `5B`，取到下一个裸 `5D` 作候选，`unescape + 长度校验 + CRC` 通过才接受；坏候选丢一字节重扫；`5B` 后超过 `max_frame_bytes` 无配对即丢弃，防止坏定界符卡死；读缓冲超 `max_buffer_bytes` 报 `buffer_too_large`；保留末尾 `5B` 让跨块定界符不丢。
- destination = `jt809/<gnss-center-id-hex>/<business-type-hex>`（8/4 位大写十六进制，前缀可配 `destination_prefix`）。
- `payload` = 报文体原始字节（不含头/CRC/定界符），`payload_encoding => binary`、`persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配）。
- `proto_meta`：`client, msg_sn, business_type, business_type_name, gnss_center_id, version, encrypt_flag, encrypt_key, version2019, time, body_len, checksum`；对交换类业务（`0x1200/0x1300/0x1400/0x1500/0x1600/0x9200/0x9300/0x9400/0x9500/0x9600`）另加 `vehicle_no, vehicle_color, sub_business_type`（体前缀 `车牌号(21)+颜色(1)+子业务类型(2)`），子业务体本身**保持不透明**。
- publish 缝隙与前六个前端**完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。

### D4. 凭据：4 字节 GNSS 中心号是标识不是身份，`require_auth` 命名 `jt809` 时拒绝启动

- 包内只有 4 字节 GNSS 中心接入码与 4 字节报文序列号，均可伪造、无挑战应答；若 `broker_security.require_auth` 含 `<<"jt809">>`，本 app 拒绝启动（`{error, {require_auth_unsupported, jt809}}`），其它协议名不影响本 app。

### D5. 只收上行，不回任何字节，不做平台业务

- 只做：`5B/5D` 定界 → 反转义 → CRC 校验 → 解析头/体 → 发布。
- **不回任何字节**：登录应答（`0x1002`）、注销应答（`0x1004`）、链路检测应答（`0x1006`）、各类下行请求（`0x9xxx`）都属平台业务，本前端不实现。
- **不做 809 业务对象建模**：子业务体（`0x1200` 定位、`0x1400` 报警等）只取公共前缀，体本身作为不透明字节落地。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板对「转义 + CRC16 + 变长消息头 + 版本二态」的可复制性；出厂零 socket 与凭据门控为模板默认。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **只收上行**、**不回任何字节**；平台握手与应答由平台侧另实现。
  - **版本二态**：2019 的 8 字节时间靠配置 `version2019` 选择，线格式不自我标识；两种版本混跑需按对端分别配置实例。
  - 加密报文（`EncryptFlag≠0`）只透传 `encrypt_flag/encrypt_key`，不对体解密——`payload` 是线上原样密文。
  - 分帧靠「裸 `5B`…裸 `5D`」，伪定界符只能靠 CRC 校验筛除。
- **可观测**：分帧错误、发布失败经 `logger` 告警；指标沿用内核口径（ADR-016）。
- **验收证据**：`apps/broker_proto_jt809/test/` 四套件（app 4 / codec 9 / frame 6 / listener 6 = 25 例），覆盖出厂零 socket 与凭据门控、C# 登录向量逐字节、转义往返、2019 时间头、坏 CRC/坏头/短包、粘包拆包噪声、交换类体前缀、真实 WAL 发布、真实 TCP 落地与空闲超时。
