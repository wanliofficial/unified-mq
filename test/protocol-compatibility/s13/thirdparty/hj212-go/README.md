# HJ 212 第三方实现互操作证据（`flash520/hj212`）

本目录是 S13 行业遥测前端里 HJ 212 的**双向**第三方实现证据（写于 2026-12-07，当时只有六族、现为十族；全量清单见 `../../conformance/README.md`）：一份真实公开的 Go 库既**产出**
HJ 212-2017 上行帧喂给我们的 server，又能**解码我们的应答**并独立校验其 CRC。

## 先说这段证据抓到了什么（重要）

引入这份第三方实现后，它**立刻抓到了我们 `hj212_codec` 的一个真实、会阻断互操作的 CRC bug**：

- 我们原先把 CRC 实现成**标准 Modbus**（`crc ^= byte` 后再右移 8 位异或 `0xA001`）。
- 但 HJ 212-2017 **附录 A** 明确规定的是 `crc_reg = (crc_reg >> 8) ^ byte`——即把字节异或进**高**字节，
  **不是**低字节。标准自带的**示例报文**（`...CP=&&RtdInterval=30&&1C80`）只有用 `(crc>>8)^byte`
  才能算出 `1C80`；用 Modbus 会算出 `0759`，**标准示例会被我们拒绝（`bad_crc`）**。
- 三个互相独立的第三方实现（本目录的 `flash520/hj212`、`gitee.com/lu_jian_wei/hj212`、
  C 语言 `tang0-0/HJ212-Pack`，后者随附标准 PDF）在这个点上一**致**，且都与标准示例一致——
  所以**错的是我们**，不是它们。

我们此前的 golden vectors / 各 `codec_SUITE` 样例都是**用这个错误 codec 生成**的（自洽闭环），
所以四套 CT 一直绿。真实第三方实现是第一条**外部**校验，才把这个 bug 暴露出来——正是这类
证据存在的意义。修复见提交：`hj212_codec:crc16/1` 改为 `(crc >> 8) ^ byte`，并按标准示例
`1C80` 重写了 `crc16_known_vector`（原先钉的是 Modbus 的 `4B37`，等于把 bug 钉成了「已知向量」），
全部 pin 住的样例 CRC 也随之重算。

## 第三方实现

- 库：`github.com/flash520/hj212` v0.0.6（公开 HJ 212 Go 服务端框架，MIT）。注意其 `go.mod`
  未声明依赖（不完整），本目录 `go.mod` 显式补上 `sirupsen/logrus` / `golang.org/x/sys`。
- 用途：
  1. **编码器**（`protocol.Message{Header, Body: *MonitorAtmospheric}.Encode()`）产出真实
     `CN=2011 / ST=32 / Flag=5`（A 位置 1）的实时数据上行帧——真实现场机会上送的那种帧；
  2. **解码器 + CRC 校验器**（`Header.Decode()` + `CRCCheckout()`）解析并校验**我们**回的
     `CN=9014` 数据应答。

`main.go`：
- 默认模式：编码上行，输出 `frame.json`（`inbound_hex` 152 字节线上帧、`segment_hex` 140 字节
  数据段=我们会发布到 `hj212/010000A8900016F000169DC0/2011` 的 body）。
- `--decode HEX` 模式：解析一条应答帧，打印 `cn/st/mn/pw/flag/qn/crc_field/crc_computed/crc_ok`。
- `--session HOST:PORT [N]` 模式：在**一条** TCP 连接上按序发 N 条上行（QN 逐条递增），逐条读回
  `CN=9014` 应答、用库自己的 `Header.Decode` + `CRCCheckout` 解码，并断言应答回显了该请求的
  QN/ST/MN；输出会话转录（`session.json`）。由 `run_session.sh` 驱动。

## 双向实测（`./run.sh` 全绿）

```
$ ./run.sh
PASS: flash520/hj212 reproduces frame.json byte-for-byte
PASS: flash520/hj212 decodes our CN=9014 reply, crc_ok=true
```

1. **第三方 → 我们**（我们的 codec 校验它们的 CRC）：`frame.json` 的 152 字节帧喂给
   `hj212_codec:decode/1` → `{ok, cn=2011, st=32, flag=5, mn=010000A8900016F000169DC0, cp_raw=...}`；
   修复后**接受**（修复前会被 `bad_crc` 拒绝——那正是 bug）。
2. **我们 → 第三方**（它的 `CRCCheckout` 校验我们的 CRC）：把 `run.sh` 里钉住的 `CN=9014` 应答
   `##0087QN=20240101123045000;ST=32;CN=9014;PW=123456;MN=010000A8900016F000169DC0;Flag=4;CP=&&&&9241`
   交给 `main.go --decode`，得到 `cn=9014, crc_computed=9241, crc_field=9241, crc_ok=true`，
   并读回 `mn/qn/st`。即**第三方库用自己的 CRC 实现确认了我们的应答 CRC 正确**。

CT 回归门禁：`s13_e2e_conformance_SUITE:hj212_thirdparty_go` 把这条第三方上行帧原样送进**真实
监听器**，断言发布 body 逐字节 == `segment_hex`、且真实回包逐字节 == 钉住的 `CN=9014` 帧。
第三方库/我们 codec 任一侧漂移，`rebar3 ct` 变红。

`--decode` 读回的 `flag` 是该库把 `Flag=4` 当 ASCII 字符读成 `52`（`'4'`）的解码瑕疵；不影响
`cn/mn/qn/st` 与 `crc_ok`，故如实标注、不改第三方代码。

## 持久连接多帧会话（`./run_session.sh`）

单帧 `run.sh` 证明「一帧上行 → 一条应答」；真实终端是在**一条长连接**上连续上送、逐帧收应答。
`run_session.sh` 把这条会话轴也补上，且协议编解码仍由第三方库独立完成：

```
$ ./run_session.sh 3
[session] S13-HJ212-READY port=...
OK: 3 uploads on one connection, each CN=9014 ack decoded and QN-correlated by flash520/hj212
PASS: flash520/hj212 drove a 3-frame session and reproduced session.json byte-for-byte
```

它做三件事：

1. 用 `hj212_session_node.erl` 起一个**只开 HJ212 前端**的真实节点（临时端口；启动配方与
   `s13_e2e_conformance_SUITE` 相同），打印 `S13-HJ212-READY port=<n>`；
2. `main.go --session` 在**同一条** TCP 连接上发 3 条 `CN=2011/Flag=5` 上行（QN
   `20240101123045/46/47`），每发一条就读回一条 `CN=9014`，用库自己的 `Header.Decode` +
   `CRCCheckout` 解码，断言 `cn=9014`、`qn/st/mn` 回显该请求、`crc_ok=true`；
3. 把转录逐字节 diff 已提交的 `session.json`——任一侧漂移即红。

这补的是单帧证据测不到的**连接复用 + 逐帧应答关联**（3 条 QN 不同、若应答串位/取到旧包即 QN
不符）。**边界**：socket 循环是一层薄驱动，协议编解码是第三方库；它把「HJ 212 只有单帧」收窄为
「持久连接多帧、逐帧 ack 关联，且由独立第三方库解码确认」，但仍**不是**打包的终端 SDK。

**在运行会话时又发现该库一个真实缺陷（如实记录）**：`CRCCheckout` 的 `[]byte` 分支写成
`for bb := range msg.([]byte)`——`range` 得到的是**下标**而非字节值，故传 `[]byte` 算出的 CRC 是错的；
传 `string` 的分支才正确。本 harness 统一传 `string`（`--decode` 与 `--session` 一致），不改第三方代码，
只把这个坑记下来：**第三方库也要交叉验证，不能盲信**。

## 边界（如实）

- 这是**第三方库编码器 + 头部/CRC 解码器**参与的证据（含一条**持久连接多帧**会话），**不是**一台
  完整第三方终端 SDK 跑的「上电→登录→实时数据→断线重连」全流程会话：会话循环是一层薄驱动，
  **没有**做断线重连、也没有终端 SDK 的登录/鉴权状态机。该库本身是服务端框架，这里用它编解码。
- 覆盖 **HJ 212 上行（CN=2011）触发、我们回 CN=9014** 这一条双向链路；其它 CN 不在本 harness 范围内。本 harness 只证 HJ 212 一族——其余五族的第三方证据见各自目录（`../jt808-go/` / `../jt1078-go/` / `../dlt645-py/` / `../sl651-go/` / `../dlt376-java/`），六个非串口族现已全部有真实第三方实现参与。
- 它**不关闭**「需要一台真正外部终端 SDK 做完整会话」这一项，但把「HJ 212 无第三方实现参与」
  收窄为「HJ 212 上行+应答双向已有第三方库逐字节参与、且其 CRC 与标准一致、并进了回归门禁；
  另有一条**持久连接多帧、逐帧 ack 关联**的会话证据」。
