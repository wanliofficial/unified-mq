# ADR-048：JT/T 主动安全附件前端边界——自写 `30 31 63 64` 附件帧编解码、按块落地、不回任何字节

- **状态**：已采纳（S13 追加实现签认，2026-12-07）
- **日期**：2026-12-07
- **关联**：ADR-001、ADR-007、ADR-009、ADR-010、ADR-013、ADR-016、ADR-031（publish 缝隙蓝本）、ADR-039（行业遥测模板骨架）、ADR-043（JT/T 808 前端边界）、ADR-044（JT/T 1078 前端边界——同名魔法字、不同布局）
- **关联文档**：[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.36、[`docs/roadmap.md`](../roadmap.md) §15.13
- **事实来源**：`SmallChi/JTActiveSafety` 的 `JTActiveSafetySerializer.cs`、`JTActiveSafetyPackage.cs`、`JTActiveSafetyMessagePackReader.cs` **源码**逐字节核对；附件向量取自其测试项目。

## 背景（Context）

`SmallChi/JTActiveSafety` 是**主动安全附件服务端**：车载终端把报警附件（图片、音视频、日志等）按文件分块上传，服务端按 `文件名 + 偏移量` 拼回整文件。附件帧用 `30 31 63 64` 起头——**与 JT/T 1078 媒体包同魔法字**，但布局完全不同（50 字节文件名 + 偏移 + 长度），因此必须独立 codec 与独立端口，不能与 1078 复用。

本前端只承担**终端 → 平台**方向的附件块落地；服务端的上传应答与文件查询都不实现。

## 决策

### D1. 独立 app `broker_proto_jtactive`，出厂零 socket

- 模块集：`broker_proto_jtactive_app` / `_sup` / `jtactive_codec` / `jtactive_frame` / `jtactive_conn` / `jtactive_publish` / `jtactive_listener`。
- 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时每个 listener 一个 ranch child，`one_for_all` 1/5 s；关闭时 supervisor **零子进程**。

### D2. 自写 `jtactive_codec`，线格式以源码为准

- 不 vendor C# 参考仓库。自写纯函数编解码器，零进程、零 IO。
- **帧布局**：
  ```
  30 31 63 64 | FileName(50 UTF-8, NUL 填充) | Offset(4 BE)
              | Length(4 BE) | Body(Length)
  ```
- **无定界尾、无转义、无校验**：帧靠 `Length` 自定界；`Offset` 是该块在整文件中的字节偏移，`Length` 是块体长度。
- **头长** = 62 字节（4 魔法 + 50 名 + 4 偏移 + 4 长度），整帧 = `62 + Length`。
- **与 JT/T 1078 的区别**：魔法字相同，但 1078 是媒体包头（V/PT/SN/SIM/通道/时间戳/长度），本协议是文件名 + 偏移 + 长度；二者端口与 codec 分离。
- **真实向量**（C# 测试，67 字节）：`30 31 63 64 61 6C 61 72 6D 2E 78 6C 73 78 00…（40×00）00 00 00 01 00 00 00 05 01 02 03 04 05` → `file_name="alarm.xlsx" / offset=1 / length=5 / body=<<1,2,3,4,5>>`，重编码逐字节一致。

### D3. 分帧与落地

- `jtactive_frame:push/3,4`：找 `30 31 63 64`，凑齐 62 字节头后读 `Length`，按 `62+Length` 等齐整帧；整帧超 `max_frame_bytes`（默认 128 KiB）或长度不可信即丢一字节重扫；读缓冲超 `max_buffer_bytes`（默认 256 KiB）报 `buffer_too_large`；保留末尾 3 字节让跨块魔法字不丢。
- destination = `jtactive/<file-name>`（文件名去尾部 NUL；空名落 `unknown`）。同一文件的不同块落同一 destination，消费侧按 `offset` 顺序拼接。
- `payload` = 该块原始字节；`payload_encoding => binary`、`persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`。
- `proto_meta`：`client, file_name, file_name_raw, offset, length`——消费侧据此按偏移拼回整文件。
- publish 缝隙与前九个前端**完全同构**：`broker_event:apply_policy/2` → `broker_router_hash:route/3` → 每分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。

### D4. 凭据：50 字节文件名 + 偏移不是身份，`require_auth` 命名 `jtactive` 时拒绝启动

- 附件块内只有文件名与偏移，可伪造、无挑战应答；若 `broker_security.require_auth` 含 `<<"jtactive">>`，本 app 拒绝启动（`{error, {require_auth_unsupported, jtactive}}`），其它协议名不影响本 app。

### D5. 只收块，不回任何字节；不做文件重组

- 只做：`30 31 63 64` 定界（长度驱动）→ 解析头 → 按块发布。
- **不回任何字节**：上传应答、文件上传完成应答、文件查询（`0x1210/0x1211/0x1212` 等）都属服务端业务，本前端不实现。
- **不重组文件**：块以 `offset/length` 元数据落地，整文件拼装、校验、存储归消费侧；本前端不维护跨块状态（避免无界内存与跨连接耦合）。
- **不做附件内容解析**：图片/音视频/日志块的语义不解析，`payload` 即原始字节。

## 后果（Consequences）

- **正向**：证明同一魔法字可以承载两种完全不同的布局，只要 codec 与端口分离；长度驱动分帧与 JT/T 1078、GB/T 32960 同型。按块落地 + 偏移元数据把重组责任留给消费侧，前端保持无状态、有界。
- **负向 / 已知限制**：
  - 明文 TCP、无 ACL 身份。
  - **只收块**、**不回任何字节**；上传/查询应答由平台侧另实现。
  - **不重组文件**：乱序、丢块、重复块由消费侧按 `offset` 处理；本前端不保证文件完整。
  - **文件名含路径分隔符时 destination 会带 `/`**：文件名原样进 destination，消费侧需按约定解析；部署侧应先约定文件名规范。
  - **魔法字与 JT/T 1078 相同**：两者必须监听不同端口，不能在同一 socket 上按魔法字区分。
- **可观测**：分帧错误、发布失败经 `logger` 告警；指标沿用内核口径（ADR-016）。
- **验收证据**：`apps/broker_proto_jtactive/test/` 四套件（app 4 / codec 8 / frame 7 / listener 6 = 25 例），覆盖出厂零 socket 与凭据门控、C# 附件向量逐字节、文件名去填充、零长体、同文件多偏移、短头/短体 `more`、坏头、体含魔法字、伪魔法字重同步、真实 WAL 发布、真实 TCP 落地、offset/length 元数据与空闲超时。
