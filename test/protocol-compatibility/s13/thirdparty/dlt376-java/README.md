# DL/T 376.1 第三方实现互操作证据（Java `turtlerrrrr/protocol376.1`）

本目录是 S13 用电信息采集前端的**第三方实现**证据，且是**独立、双向互认**的取证：一份
真实公开的 Java 代码库 `github.com/turtlerrrrr/protocol376.1`（作者 `turtlerrrrr`，与仓内任何
测试代码、也与仓内 `dlt376_codec` 建模所参考的 Go `go3761` 都无关）同时扮演两个角色——

- **(A) 编码方向**：用库自己的 `IProtocal.encode` 造出真实终端→主站帧（Confirm / Deny /
  login / logout / terminalTime 等多个 AFN），交给我们的 `dlt376_codec` + 真实监听器验收；
- **(B) 解码方向**：用库自己的 `IProtocal.decode` 把其中较简单的帧解回来，报告 command/地址，
  与我们对同一串线上字节的解码一致。

## 第三方实现

- 库：`github.com/turtlerrrrr/protocol376.1`，Java / Maven 工程，钉死提交
  `fab6207f77f5fe07cc66f049b414251498a36a3b`。
- 关键 API（`com.sx.frontend.protocal376_1.IProtocal`）：
  - `int encode(Packet in, BinPacket out)` —— 按 `Packet{command, data, terminalAddress}` 编一整帧；
  - `int decode(ByteBuffer in, Packet out)` —— 解一整帧，回填 `command / line / terminalAddress / data`。
  - 立入口：`ProtocalManagerFactory.getProtocalManager("rgm_376_1", codecConfig)`，规约模板由 `rgm_376_1/rgm_afnXXh.xml` 配置驱动。

## 为什么 clone + javac（许可与构建说明）

- 该库**没有 `LICENSE` 文件**。因此我们**不 vendor、不重分发**其源码：`run.sh` 把钉死提交的
  **真实仓库** clone 到**仓树之外**的缓存目录（`_build/test/extras` 遇到树内只读 `.git` 会
  `cp: 权限不够`），编好后只在本地驱动，与 `go get`/`mvn dependency` 的性质一致。这一含糊点
  如实记于此，不假装它是标准许可文件。
- 上游是 Maven 工程，但它的**父 POM 未发布**（`com.sx:frontend`），`mvn` 无法直接构建。
  故 `run.sh` 改为：从 Maven Central 取它声明的 8 个依赖 + 代码里实际用到但 pom **漏列**的
  `spring-expression`（`SpelExpressionParser`），用 `javac` 编译**未改动的上游源码**。
  依赖版本全部钉死，`frame.json` 的输出去重后逐字节可复现。

## 本证据做了什么（`driver/Evidence.java`）

对每个命令，用**全新**的 `IProtocal`（`pfc` 归零，故帧序号确定）编码一次、再把结果解回来：

| 命令 | AFN | 编码 hex | 我们 codec 发布 body | 库自己解码 |
|---|---|---|---|---|
| `Confirm` | 0 | `68330033006840341278562C006100000100E216` | `006100000100` | `result=3`、`command=Confirm`、`addr=12345678` |
| `Deny` | 0 | `68330033006840341278562C006100000200E316` | `006100000200` | `result=3`、`command=Deny` |
| `login` | 2 | `68330033006849341278562C026100000100ED16` | `026100000100` | `result=3`、`command=login` |
| `logout` | 2 | `68330033006849341278562C026100000200EE16` | `026100000200` | `result=3`、`command=logout` |
| `terminalTime` | 12 | `6833003300684B341278562C0C6100000200FA16` | `0C6100000200` | 解码抛 `BufferUnderflowException`（库自身对该帧解码不完整，如实记录） |

**我们 codec 侧**：五帧全部 `decode/1` 接受（`rest=0`、结构/校验通过），`encode/1` **逐字节回环**
（`encode(decode(x)) =:= x`），destination 全为 `dlt376/341278562C`，`user_data` 即上表 body。

## 地址字节序（如实说明，非缺陷）

库按**低字节在前**渲染 A1/A2：其逻辑 `terminalAddress="12345678"` 在线上写作 `34 12 78 56`
（再加 A3=`2C`）。我们的前端**发布原始地址字节**，即 destination `dlt376/341278562C`——
两边在**线上字节层**一致；差异只在「逻辑地址串 ↔ 线上字节」的表示，不影响收数与转发。
（这也是本证据独立的价值：它把地址表示讲清楚，而不是假设。）

## 实测（`./run.sh` 全绿）

```
$ ./run.sh
PASS: turtlerrrrr/protocol376.1 reproduces frame.json
```

CT 回归门禁：`s13_e2e_conformance_SUITE:dlt376_thirdparty_java` 把**一条**库编出的 `Confirm`
帧（20 字节，body `006100000100`）原样送进**真实监听器**，断言发布 body 逐字节命中、目标
`dlt376/341278562C`、且前端**不回包**（DL/T 376.1 为 ingest-only，ADR-041 D4）。库或我们
codec/发布路径任一漂移，`rebar3 ct` 变红。非空证明：期望 body 改成等长全零即红
（`got <<0,97,0,0,1,0>>`），随后还原为绿。

## 依赖 / 可复现

`run.sh` 首次运行需联网：clone 钉死提交 + 从 Maven Central 取 10 个 jar（8 依赖 + spring 两个）
到**仓树之外**的缓存目录；之后**完全离线**即可复现（`frame.json` 逐字节 diff）。缓存目录与
`__pycache__/` 由本目录 `.gitignore` 排除，不入库。

## 边界（如实）

- 这是**第三方库的帧编解码器**参与的证据，**不是**一台完整第三方终端 SDK 跑
  「上电→登录→上报→确认→断线重连」的全流程会话；该库这里当帧编解码器用。
- 覆盖 **DL/T 376.1 终端→主站**多个 AFN（0/2/12）的**编码**，与其中较简单帧（AFN 0/2）的
  **解码**；`terminalTime` 的库内解码不完整（`BufferUnderflowException`）已如实记录，未拿它充数。
- 该库**没有 `LICENSE` 文件**；我们因此不 vendor、只按提交号 clone 编译驱动，并把这一边界写清楚。
- 它**不关闭**「需要一台真正外部终端 SDK 做完整会话」这一项，但把「DL/T 376.1 无第三方实现参与」
  收窄为「DL/T 376.1 终端→主站多 AFN 编码 + 简单帧解码已被第三方独立实现逐字节互认，并进了回归门禁」。
