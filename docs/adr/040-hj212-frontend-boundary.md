# ADR-040：HJ 212-2017 污染源前端边界——自写文本帧编解码、只发布上行、CN=9014 应答在连接内

- **状态**：已采纳（S13-B P1 实现签认，2026-12-06）
- **日期**：2026-12-06
- **关联**：ADR-001（协议 Adapter 与消息内核分离）、ADR-007（显式可靠性三档）、ADR-009（`broker_message`）、ADR-010（`broker_router` destination）、ADR-013（订阅类型与 cursor 归属）、ADR-016（可观测最小集、资源上限）、ADR-031（CoAP 前端边界——publish 缝隙的直接蓝本）、ADR-039（SL651 前端边界——行业遥测模板骨架）
- **关联文档**：[`docs/superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md`](../superpowers/plans/2026-12-05-industry-protocol-frontends-roadmap.md)（总控计划）、[`docs/superpowers/plans/2026-12-06-hj212-frontend.md`](../superpowers/plans/2026-12-06-hj212-frontend.md)（本协议实现计划）、[`docs/protocol-compatibility.md`](../protocol-compatibility.md) §4.28、[`docs/roadmap.md`](../roadmap.md) §15（行业遥测协议前端）
- **事实来源**：Gitee 参考仓库源码 `hj212-protocol/protocol/src/main/java/com/github/guocay/hj212/`（`Pack.java`、`CpData.java`、`Data.java`、`DataFlag.java`、`ProtocolGenerator.java`、`ProtocolParser.java`、`PackLevelSerializer.java`、`PackLevelDeserializer.java`、`SegmentToken.java`、`SegmentParser.java`、`SegmentGenerator.java`、`ProtocolCpMapPathValueSegmentSerializer.java`、`ProtocolMapV2017.java`）与官方 PDF《污染源在线监控（监测）系统数据传输标准》（HJ 212-2017）§6.3 / 附录 A / 附录 C 交叉核对；README 不可信，一律以解码器/规范为准。线格式结论见本 ADR §D2 与实现计划。

## 背景（Context）

HJ 212-2017《污染物在线监控（监测）系统数据传输标准》是国内污染源在线监控的强制通信规约：现场机（数采仪）在 TCP 上**主动向平台上报**污染物/工况数据，平台校验后入库，并在命令要求应答时回一个 `CN=9014` 数据应答。它与 SL651-2014 同属「终端自报 → 平台落地」的单向遥测模型，但线格式完全不同——HJ 212 是**全 ASCII 文本**，没有 SL651 的二进制 SOH/STX 与结束符。

本 ADR 冻结 **HJ 212 前端**（总控计划 P1）的边界与形状，沿用 ADR-039 已签认的行业遥测骨架：独立 app、自写纯函数编解码、复用 `coap_resource` 的同一条 publish 缝隙、出厂零 socket、明文凭据不是身份。

需求裁决（沿用总控计划，已与用户确认）：
- **只做非串口协议**；串口 RTU 主/从全部排除。
- 新前端 **出厂 `enabled => false`、`listeners => []`**，零 socket。
- 只做**上行落地**；结果发布到 `broker_router` destination，业务解析在平台侧。

## 决策

### D1. 独立 app `broker_proto_hj212`，出厂零 socket

- 与 `broker_proto_sl651` 同属「一个协议一个 app」家族：`broker_proto_hj212_app` + `_sup` + `hj212_codec`/`hj212_frame`/`hj212_publish`/`hj212_conn`/`hj212_listener`。
- `.app.src` 出厂 `{enabled, false}`、`{listeners, []}`；`enabled => true` 时 `one_for_all` 起每个 listener 一个 ranch child；`enabled => false` 时 supervisor **零子进程**，不是「起了但不 bind」。
- `applications` 显式列出消息内核依赖（`broker_core`/`broker_router`/`broker_queue`/`broker_subscription`/`broker_event`/`broker_security`/`broker_retain`）与 `ranch`。**净新增运行时依赖为 0**（`ranch` 已是既有前端的依赖，HJ 212 复用短信令前端同一 `broker_security_tls` 分支）。

### D2. 自写 `hj212_codec`，线格式以源码/规范为准

- **不 vendor 参考仓库**（Java/Jackson/Netty 实现，无法原样复用）。自写纯函数编解码器，零进程、零 IO。
- **帧布局**（规范 §6.3 表 2 + `ProtocolGenerator`/`ProtocolParser`）：
  ```
  "##" | 数据段长度4（十进制，左补零） | 数据段 L | CRC4（十六进制，大写） | CR LF
  ```
- **数据段**（表 3）：
  ```
  QN=..;ST=..;CN=..;PW=..;MN=..;Flag=..;[PNUM=..;PNO=..;]CP=&&..&&
  ```
  - 长度字段是**数据段 ASCII 字节数**（UTF-8 中文按字节计，不是字符数），`0 ≤ n ≤ 1024`；本实现上限 `max_frame_bytes`（默认 4096，留余量）。
  - `Flag` 位：`A=1`（命令是否应答）、`D=2`（是否带 `PNUM/PNO`）、`V0=4`（2017 版；0 表示 2005 版）。`version` = 2017 当第 4 位（`band 4`）置位，否则 2005。
  - 数据区 `CP=&&...&&`：`字段=值`，**不同项目用 `;`，同一项目不同分类值用 `,`**；`&&` 包围。解析时外层字段与 CP 分别成有序 `[{Key,Value}]`，保留顺序与重复键。
- **CRC16/IBM（附录 A）**：init `0xFFFF`、poly `0xA001`，覆盖**整个数据段**（不含 `##`/长度/CRC/CRLF）；按**完整 16 位、4 位大写十六进制、左补零**写出（参考实现 `writeHexInt32(crc)`）。**字节异或进寄存器高字节**（`crc_reg = (crc_reg >> 8) ^ byte`），与标准 Modbus（异或进低字节）不同。
- **规范正文示例与算法自洽**（`...RtdInterval=30&&` 按 `(crc>>8)^byte` 得 `1C80`，与示例帧一致）。**勘误（2026-12-07）**：早期把 CRC 误实现为标准 Modbus、并误判标准示例为「已知勘误」；真实第三方实现（`test/protocol-compatibility/s13/thirdparty/hj212-go/`）暴露该 bug 后已修正 `hj212_codec:crc16/1` 并重算全部样例 CRC。

### D3. destination 映射与 publish 缝隙——与 `coap_resource.erl` 同构

- destination = `hj212/<MN>/<CN>`（设备唯一标识 + 命令编码；前缀可配 `destination_prefix`）。
- 发布路径**完全复用** ADR-010/013 的缝隙：`broker_event:apply_policy/2` → `broker_router:env()` + `broker_router_hash:route/3` → 每个目标分区 `broker_queue:append/3` → `broker_subscription:dispatch/2`。
- **禁止**照搬参考仓库的任何「索引/缓存/扇出」结构，也**禁止**新造游标或持久会话；订阅真相只在订阅层（ADR-013）。

### D4. 逐帧独立发布，不做字节级重组

- HJ 212 的 `D` 位只表示该帧**带有 `PNUM/PNO` 记录分组字段**，不表示字节级分包。规范附录 C.49/C.50 的「拆分包」示例里，**每个包都是一条完整的数据记录**（各自带 `QN`、`CP` 与 CRC），平台按 `PNUM/PNO` 排序归档即可。
- 因此本前端**每一帧独立解码、独立发布**，不做 SL651 那样的字节级重组状态机。`PNUM/PNO` 进 `proto_meta`，平台侧按需排序。
- 这一裁决缩小了 P1 的状态面：没有跨帧重组缓存、没有缺包报告、没有连接级重组状态。

### D5. `CN=9014` 数据应答在连接进程内直接回

- 当 `Flag` 的 `A` 位置位，且命令编码不属于应答类（`9011/9012/9013/9014`）时，回 `CN=9014;Flag=4;CP=&&&&`，**回显** `QN/ST/PW/MN`（与参考 `MonitorService` 一致）。
- 应答由 `hj212_codec:response/1` **纯函数**构造（复用同一 `encode/1`，长度与 CRC 自动重算），连接进程只负责 IO；测试逐字节比对。
- **不对应答类命令再应答**（防应答环）；缺少 `QN/ST/PW/MN` 任一身份字段时 `ignore`（无法构造合规回包）。
- 应答不是消息内核的 QoS ACK：它不推进任何游标，只回答「这一帧我收到了」。内核侧可靠性由 ADR-007 的 `broker_queue:reliability()` 决定。

### D6. 凭据：`PW` 是明文口令不是身份，`require_auth` 命名 `hj212` 时拒绝启动

- HJ 212 数据段有 `PW` 字段，但它是明文、可重放、无绑定的访问口令，**不能作为可证明身份**。
- 若 `broker_security.require_auth` 列表里出现 `<<"hj212">>`，本 app **拒绝启动**（`{error, {require_auth_unsupported, hj212}}`）——不能承诺「未认证不跑」却静默起一个匿名前端。
- 其它协议名不影响本 app（外科式门控，不是「拒绝一切」）。
- 部署侧应依赖网络隔离 + `broker_security` 全局姿态；需要身份时在网关层做，不在这个明文协议里假装有。

### D7. 边界：不做业务层解析

- **不做**污染物编码/因子字典、浓度换算、超标判定、告警等业务解析。原始数据段进 `payload`（`payload_encoding => binary`，**不含** `##`/长度/CRC/CRLF），解析出的头部（`QN/ST/CN/MN/Flag/flags/PNUM/PNO/DataTime/CRC/段长`）进 `proto_meta`。
- **不把 `PW` 写进 `proto_meta`**（避免把弱凭据当元数据扩散）。
- `persistence => durable`、`reliability => broker_queue:reliability()`、`tenant_id` 默认 `broker_security:default_tenant/0`（可配 `tenant_id`）。

## 后果（Consequences）

- **正向**：验证了 ADR-039 模板的可复制性——`codec`/`frame`/`publish`/`conn`/`listener` 五段骨架可原样套用，只需换线格式与 destination；出厂零 socket 与凭据门控是模板默认。P2–P5 可继续沿这条路径推进。
- **负向 / 已知限制**：明文 TCP、无 ACL 身份；**仅上行**，不做下行业务命令与业务解析；逐帧独立发布，不按 `PNUM/PNO` 在 broker 内重排（排序在平台侧）；TCP 粘包/拆包靠 `hj212_frame` 的「CRC 通过才前进」与噪声重同步，坏帧丢弃后从下一 `##` 重扫，无法区分「坏帧」与「噪声里的伪 `##`」；规范示例 CRC 有勘误，只能以算法自洽的向量为准。
- **可观测**：分帧错误、发布失败均经 `logger` 告警；指标沿用内核既有口径（ADR-016），本前端不新增外部依赖。
- **验收证据**：`apps/broker_proto_hj212/test/` 五个套件（app / codec / frame / publish / listener，共 36 例）覆盖出厂零 socket、逐字节线格式与 CRC、粘包拆包噪声、真实 WAL 发布与真实 TCP `9014` 应答、坏帧后连接存活、空闲超时。变异自检（2026-12-07 实跑）：CRC 初值 `0xFFFF`→`0x0000`、`A` 位判定 `band 1`→`band 2`、`CP=&&` 段内逗号展开移除三处改动均使 codec 套件变红（分别 9 / 2 / 1 例），源码已还原、干净套件 16/16 全绿。**容量测量**（2026-12-07，本协议族，真实 TCP 路径）：见 `docs/benchmarks/2026-12-07-s13-hj212-capacity.md`——单核 codec ~150 µs/帧、`W=32` 前端上限 ~5.5k 帧/s，durable+fsync 生产口径单独列。**codec 成本横评**（2026-12-07，六族同一 harness）：见 `docs/benchmarks/2026-12-07-s13-codec-cost.md`——`hj212_codec` 解码 ~131 µs / 编码 ~18 µs，是六个前端里唯一 codec CPU 可能摸到单核天花板的族（ASCII 键值报文解析成本），五个二进制族均在个位数 µs/帧。