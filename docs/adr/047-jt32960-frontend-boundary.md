# ADR-047：GB/T 32960 新能源汽车前端边界——自写 `##` + BCC 帧编解码、只收上行、加密体拒绝落地

- **状态**：已采纳（S13 追加实现签认，2026-12-07）
- **日期**：2026-12-07
- **关联**：ADR-001、ADR-007、ADR-009、ADR-010、ADR-013、ADR-016、ADR-031（publish 缝隙蓝本）、ADR-039（行业遥测模板骨架）、ADR-044（JT/T 1078 前端边界，同为长度驱动分帧）、ADR-045/046
- **关联文档**：[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.35、[`docs/roadmap.md`](../roadmap.md) §15.12
- **事实来源**：GB/T 32960《电动汽车远程服务与管理系统技术规范》第 3 部分线格式，与 `SmallChi/JTNewEnergy` 的 `JTNEPackage_DeviceFormatter.cs`、`JTNEPackage_Device.cs`、`JTNEMsgId_Device.cs`、`JTNEEncryptMethod.cs` **源码**逐字节核对；心跳与登入向量取自其设备端测试项目。

## 背景（Context）

`SmallChi/JTNewEnergy` 实现的是 **GB/T 32960** 新能源汽车远程服务协议（非 JT 系列）。它的帧用 `##` 起头、以数据单元长度自定界、末尾一字节 BCC 异或校验，与既有前端都不同：**无定界尾、无转义、无应答码之外的握手**。因此需独立 app。

本前端只承担**车载终端 → 平台**方向的上行报文落地，不回任何字节。

## 决策

### D1. 独立 app `broker_proto_jt32960`，出厂零 socket

- 模块集：`broker_proto_jt32960_app` / `_sup` / `jt32960_codec` / `jt32960_frame` / `jt32960_conn` / `jt32960_publish` / `jt32960_listener`。
- 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时每个 listener 一个 ranch child，`one_for_all` 1/5 s；关闭时 supervisor **零子进程**。

### D2. 自写 `jt32960_codec`，线格式以源码为准

- 不 vendor C# 参考仓库。自写纯函数编解码器，零进程、零 IO。
- **帧布局**：
  ```
  23 23 | MsgID(1) | AskID(1) | VIN(17 ASCII) | EncryptMethod(1)
        | DataUnitLength(2 BE) | DataUnit(DataUnitLength) | BCC(1)
  ```
- **BCC** = 从 MsgID 到数据单元末字节（`[2 .. len-2]`）的逐字节异或，即整帧去掉两个 `#` 与 BCC 自身。
- **无转义**：帧靠 `DataUnitLength` 自定界，数据单元内的 `##` 不是帧起点。
- **EncryptMethod**：`0x01` 不加密、`0x02` RSA、`0x03` AES128、`0xFE/0xFF` 异常/无效。本前端只落地 `0x01`；其它加密方式的体**拒绝落地**（`{error, {unsupported_encryption, M}}`），不静默把密文当明文发布。
- **真实向量**（C# 设备端测试）：
  - 心跳（25 字节）：`232307FE3132333435363738390000000000000000010000C9` → `msg_id=0x07 / ask_id=0xFE / VIN="123456789"+8×NUL / enc=1 / len=0 / BCC=0xC9`。
  - 登入（67 字节，含 42 字节数据单元）：`232301FE313233343536373839000000000000000001002A130116173738000131323334353637383939383736353433323130300304313233343435363739383730FD` → `msg_id=0x01 / len=42 / BCC=0xFD`。两向量均重编码逐字节一致。

### D3. 分帧与落地

- `jt32960_frame:push/3,4`：找 `##`，凑齐 24 字节头后读 `DataUnitLength`，按 `24+Len+1` 等齐整帧；长度 > 65531 或整帧超 `max_frame_bytes` 视为伪魔法字，丢一字节重扫；读缓冲超 `max_buffer_bytes` 报 `buffer_too_large`；保留末尾 1 字节让跨块 `#` 不丢。
- destination = `jt32960/<vin>/<msg-id-hex>`（VIN 去尾部 NUL；空 VIN 落 `unknown`；消息 ID 2 位大写十六进制）。
- `payload` = 数据单元原始字节；`payload_encoding => binary`、`persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`。
- `proto_meta`：`client, vin, msg_id, msg_id_name, ask_id, encrypt_method, data_unit_length, checksum`。
- publish 缝隙与前八个前端**完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。

### D4. 凭据：17 字节 VIN 是标识不是身份，`require_auth` 命名 `jt32960` 时拒绝启动

- 包内只有 17 字节 VIN 与应答标志，可伪造、无挑战应答；若 `broker_security.require_auth` 含 `<<"jt32960">>`，本 app 拒绝启动（`{error, {require_auth_unsupported, jt32960}}`），其它协议名不影响本 app。

### D5. 只收上行，不回任何字节；加密体拒绝落地

- 只做：`##` 定界（长度驱动）→ BCC 校验 → 解析头/体 → 发布。
- **不回任何字节**：平台应答（`0x01/0x02/0x03` 的应答包）、时间同步应答、查询/设置/控制命令都不实现。
- **加密体**：`EncryptMethod ≠ 0x01` 时**不发布**并报错（连接层记 warning、丢弃该帧），不把密文当数据落地。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板对「长度自定界 + 尾部 BCC + 明文/密文二态」的可复制性；长度驱动分帧与 JT/T 1078 同型，`##` 与数据单元内 `##` 的歧义由长度消解。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **只收上行**、**不回任何字节**；平台应答与下发由平台侧另实现。
  - **仅明文数据单元**：RSA/AES 加密体（`0x02/0x03`）不支持解密，落地前即拒绝；若现场启用加密，需平台侧前置解密。
  - **数据单元业务不解析**：`0x02` 实时信息里的整车/驱动电机/电池等明细保持不透明字节。
- **可观测**：分帧错误、加密体拒绝、发布失败经 `logger` 告警；指标沿用内核口径（ADR-016）。
- **验收证据**：`apps/broker_proto_jt32960/test/` 四套件（app 4 / codec 12 / frame 8 / listener 6 = 30 例），覆盖出厂零 socket 与凭据门控、C# 心跳/登入向量逐字节、BCC、VIN 去填充、短头/短体 `more`、坏 BCC/坏头、加密体拒绝、数据单元内 `##`、伪魔法字重同步、真实 WAL 发布、真实 TCP 落地与空闲超时。
