# ADR-046：JT/T 905 出租汽车前端边界——自写 7E 转义帧编解码、只收上行、不回任何字节

- **状态**：已采纳（S13 追加实现签认，2026-12-07）
- **日期**：2026-12-07
- **关联**：ADR-001、ADR-007、ADR-009、ADR-010、ADR-013、ADR-016、ADR-031（publish 缝隙蓝本）、ADR-039（行业遥测模板骨架）、ADR-043（JT/T 808 前端边界）、ADR-045（JT/T 809 前端边界）
- **关联文档**：[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.34、[`docs/roadmap.md`](../roadmap.md) §15.11
- **事实来源**：JT/T 905《出租汽车服务管理信息系统 车载终端通信协议》线格式，与 `SmallChi/JT905` 的 `JT905Package.cs`、`JT905Header.cs`、`JT905Constants.cs`、`JT905MsgId.cs` **源码**逐字节核对；`0x0200` 位置汇报向量取自其测试项目。

## 背景（Context）

JT/T 905 是**出租汽车**车载终端与平台之间的协议，帧形态与 JT/T 808 接近（`7E` 定界、`7D` 转义、XOR 校验），但头部不同：**ISU 是 6 字节 BCD**、**没有 2019 版本头**、**没有分包项**。因此它不能直接复用 `broker_proto_jt808`，需独立 app。

本前端只承担**终端 → 平台**方向的上行报文落地，不回任何字节。

## 决策

### D1. 独立 app `broker_proto_jt905`，出厂零 socket

- 模块集：`broker_proto_jt905_app` / `_sup` / `jt905_codec` / `jt905_frame` / `jt905_conn` / `jt905_publish` / `jt905_listener`。
- 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时每个 listener 一个 ranch child，`one_for_all` 1/5 s；关闭时 supervisor **零子进程**。

### D2. 自写 `jt905_codec`，线格式以源码为准

- 不 vendor C# 参考仓库。自写纯函数编解码器，零进程、零 IO。
- **帧布局**：
  ```
  7E | MsgID(2 BE) | DataLength(2 BE) | ISU(6 BCD) | MsgNum(2 BE)
     | Body(DataLength) | CheckCode(1 XOR) | 7E
  ```
- **转义**（两定界符之间）：`7D 01 → 7D`、`7D 02 → 7E`；裸 `7E` 只出现在帧边界。
- **CheckCode** = MsgID 到 body 末的逐字节异或，不含两定界符与校验字节本身。
- **ISU** 固定 6 字节 BCD；**无 2019 头、无分包项**。
- **真实向量**（C# 测试的 `0x0200` 位置汇报，43 字节）：`7E020000271122334455660001000000010000000200BA7F0E07E4F11C003C002110152110100104000004B00202006F0302006F1C7E`，解码出 `msg_id=0x0200 / isu=112233445566 / msg_num=1 / body_len=39 / checksum=0x1C`，重编码逐字节一致。

### D3. 分帧与落地

- `jt905_frame:push/3,4`：找 `7E`，取到下一个裸 `7E` 作候选，`unescape + XOR` 通过才接受；坏候选丢一字节重扫；超 `max_frame_bytes` 无配对即丢弃；读缓冲超 `max_buffer_bytes` 报 `buffer_too_large`。
- destination = `jt905/<isu-hex>/<msg-id-hex>`（ISU 原始字节大写十六进制 + 4 位消息 ID）。
- `payload` = 消息体原始字节；`payload_encoding => binary`、`persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`。
- `proto_meta`：`client, isu, isu_hex, msg_id, msg_id_name, msg_num, body_len, checksum`。
- publish 缝隙与前七个前端**完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。

### D4. 凭据：6 字节 BCD ISU 是标识不是身份，`require_auth` 命名 `jt905` 时拒绝启动

- 包内只有 6 字节 BCD ISU 与 2 字节流水号，可伪造、无挑战应答；若 `broker_security.require_auth` 含 `<<"jt905">>`，本 app 拒绝启动（`{error, {require_auth_unsupported, jt905}}`），其它协议名不影响本 app。

### D5. 只收上行，不回任何字节

- 只做：`7E` 定界 → 反转义 → XOR 校验 → 解析头/体 → 发布。
- **不回任何字节**：通用应答（`0x8001`）、注册应答（`0x8100`）、参数设置/查询、文本下发、控制等平台侧消息都不实现。
- **不做业务体解析**：消息体保持不透明字节落地。

## 后果（Consequences）

- **正向**：与 JT/T 808 共享 `7E` 纪律，但用独立 codec 处理 6 字节 BCD ISU、无 2019 头、无分包项的差异；模板骨架再次稳定。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **只收上行**、**不回任何字节**；平台应答与下发由平台侧另实现。
  - **仅 6 字节 BCD ISU**：其它厂商把 ISU 做成不同长度/编码的变体需以实际抓包复核。
  - 分帧靠「裸 `7E`…裸 `7E`」，伪定界符只能靠 XOR 校验筛除。
- **可观测**：分帧错误、发布失败经 `logger` 告警；指标沿用内核口径（ADR-016）。
- **验收证据**：`apps/broker_proto_jt905/test/` 四套件（app 4 / codec 9 / frame 6 / listener 5 = 24 例），覆盖出厂零 socket 与凭据门控、C# `0x0200` 向量逐字节、转义往返、坏校验/坏头/短包、粘包拆包噪声、真实 WAL 发布、真实 TCP 落地与空闲超时。
