# SL651-2014 第三方实现互操作证据（Go `comger/sl651`）

本目录是 S13 水文遥测采集前端的**第三方实现**证据，且是**主从族里双向互认**的取证：
一份真实公开的 Go 代码库 `github.com/comger/sl651` 同时扮演两个角色——

- **(A) 解码方向**：用库自己的 `Parse` 解我们已提交的 golden 上行帧；
- **(B) 编码方向**：用库自己的 `BuildMessage` 造一条真实的终端→中心 `0x31` 定时报帧，
  交给我们的 `sl651_codec` + 真实监听器验收。

## 第三方实现

- 库：`github.com/comger/sl651`，Go 模块 `sl651-platform`，钉死提交
  `a20a6ae8bd2eb417662461e070caddef4abb133b`。作者 `comger`，与仓内任何测试代码无关，
  是真正的外部实现。
- 关键代码：协议编解码在 `internal/sl651/protocol.go`，对外 API 为：
  - `(*Protocol).Parse(hexData string) (*Message, error)` —— 解一整帧（校验 CRC、拆
    station/function/Payload）。
  - `(*Protocol).BuildMessage(stationID string, functionCode byte, bodyElements []byte) ([]byte, error)`
    —— 造一整帧上行报。
  - `(*Protocol).BuildTLV(tag byte, val float64, decimals int) []byte` —— 造一个 TLV 数据元。
  该文件只依赖 Go 标准库，自包含。

## 为什么“注入 driver”（关键做法与许可说明）

`internal/` 包按 Go 规则**不能被模块外导入**，所以不能像前四个族那样直接 `go get` 一个
可 import 的包。本 harness 的做法与 `go get` 同构、都不复制上游源码入库：

- `run.sh` 把**钉死提交**的真实仓库 clone 到**仓树之外**的缓存目录
  `${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-sl651-go/upstream`；
- 只把本目录的 `driver/main.go` 拷进 `<checkout>/zz_evidence/main.go`（位于模块**内部**，
  因而可以 `import "sl651-platform/internal/sl651"`）；
- 上游编解码代码**逐字节未改**，我们只新增一个 driver 文件；仓库**不落任何上游源码**。

许可：该仓库**没有 `LICENSE` 文件**，仅在 `README.md` 的「## 许可证」一节点明 `MIT License`。
因此我们**不 vendor、不重分发**其源码，只在使用时按提交号 clone 驱动（与 `go get` 下载
依赖的性质一致），并把这一含糊点如实记在这里，不假装它是一份标准许可文件。

## 本证据做了两件事（`driver/main.go`）

**(A) 解码方向（库解我们的帧）**
`p.Parse("7E7E013031323334000032000302010203032C7A")`（我们的 golden `timing_etx`）→
库返回 `StationID=3031323334`、`FunctionCode=32`、`Payload=010203`，与 `sl651_codec` 解码
**完全一致**（station `<<"01234">>`、function `0x32`、body `<<01,02,03>>`）。

**(B) 编码方向（库造帧，我们收）**
`p.BuildMessage("3031323334", 0x31, BuildTLV(...)...)` → 一条 51 字节上行定向报帧；
`sl651_codec:decode/1` 接受它，解出 `direction=up`、`station=<<"01234">>`、
`function=0x31`、body 34 字节，`sl651_publish:destination/1` = `sl651/3031323334/31`。
即库的编码器与我们的解码器相互吻合，**不是只验一个方向**。

## 为什么 frame.json 只钉确定性字段

库的 `BuildMessage` 会把**真实发送时刻**（`time.Now()`）与**随机流水号**（`rand.Intn`）
写进不透明的 body，所以**逐字节输出每次都会变**，这是库的设计，不是缺陷。因此：

- `frame.json` 只记录**确定性字段**：golden 解码结果（`golden_parse`）+ 造帧的结构
  （`built_structure`：station/function/body_len 字段值/frame 总长）。
- `run.sh` 用 `diff` 比对这份确定性字段；每次运行 `sample_hex` 仅作为提示打到 stderr，
  不参与比对。
- CT 用例固定**一份**真实抓取的库造帧样本，断言我们原样发布其 body。

## 实测（`./run.sh` 全绿）

```
$ ./run.sh
PASS: comger/sl651 reproduces frame.json (deterministic fields)
```

CT 回归门禁：`s13_e2e_conformance_SUITE:sl651_thirdparty_go` 把**一份**库造帧
（body `34E3261207161628F1F1303132333450F0F026120716162219000122392100000252`，34 字节）
原样送进**真实监听器**，断言发布 payload 逐字节 == 该 body，目标 `sl651/3031323334/31`。
库或我们 codec/发布路径任一漂移，`rebar3 ct` 变红。非空证明：期望 body 改成等长全零即红
（`Failed 1 tests`，payload 不匹配），随后还原为绿。

## 依赖 / 可复现

`run.sh` 首次运行需联网，把**钉死提交** `a20a6ae8...` 的真实仓库 clone 到上述**仓树之外**的
缓存目录；之后**完全离线**即可复现（编解码为标准库自包含，无需再下模块）。上游 checkout
**刻意放在仓树外**：`rebar3 ct` 会把 `test/` 拷进 `_build/test/extras/`，若树内含只读 `.git`
对象会触发 `cp: 权限不够`。缓存目录与 `__pycache__/` 由本目录 `.gitignore` 排除，不入库。

## 边界（如实）

- 这是**第三方库的帧编解码器**参与的证据，**不是**一台完整第三方遥测终端 SDK 跑
  「上电→上报→应答→断线重连」的全流程会话；该库这里当帧编解码器用。
- 覆盖 **SL651-2014 终端→中心 `0x31` 定时报上行**（编码方向）与 **`0x32` 上行帧解码**
  （解码方向）两条链路。中心→终端的下行查询命令方向未纳入本目录（golden vectors 覆盖了
  我们自造的样例，但那是**我们**产出的）。
- 该库**没有 `LICENSE` 文件**，只在 README 声明 MIT；我们因此不 vendor、只按提交号 clone 驱动，
  并把这一边界写清楚。
- 它**不关闭**「需要一台真正外部终端 SDK 做完整会话」这一项，但把「SL651 无第三方实现参与」
  收窄为「SL651 上行报方向已有第三方帧编解码器产出/解码被逐字节互认，并进了回归门禁」。
