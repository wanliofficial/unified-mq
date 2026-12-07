# JT/T 905 第三方实现互操作证据（C# `SmallChi/JT905`）

本目录是 S13 JT/T 905（出租汽车）前端的**第三方实现**证据：一份真实公开的 C# 代码库
`github.com/SmallChi/JT905`（MIT，Copyright (c) 2021 SmallChi(Koike)，钉死提交
`8fe20a5ad02ae92dba09710801c4605214f9f464`）扮演两个角色——

- **(A) 编码方向**：用库自己的 `JT905Serializer.Serialize` 造出真实**终端 → 平台**
  `0x0200` 位置汇报帧（ISU `103456789012`、流水号 126），交给我们的 `jt905_codec` +
  **真实监听器**验收；
- **(B) 解码方向**：用库自己的 `JT905Serializer.Deserialize` 把该帧与**我们已提交的
  golden `location_0200` 向量**解回来，逐字段对照。

## 边界先说清楚（别误读）

我们的 `jt905_codec` **是以这份 C# 库为建模参考**写出来的。所以这条证据是**对参考实现的
逐字节交叉核对**，**不是**独立实现的互认，也不替代「真正外部终端 SDK 做完整会话」。它的
价值在于：第一次证明**非 Erlang 实现**产出的 JT/T 905 帧能被我们的前端逐字节接受并落库，
而且这条帧的**流水号 126 = 0x007E**，会在线上触发 `7D 02` 转义——把转义/还原路径也带上，
不是只发一条「刚好没有保留字节」的顺风帧。

## 第三方实现

- 库：`github.com/SmallChi/JT905`，C#、MIT。
- 关键 API：`JT905Serializer.Serialize(JT905Package)` / `Deserialize<JT905Package>(bytes)`；
  配置用库的公共基类 `JT905GlobalConfigBase`（具体实现 `DefaultGlobalConfig` 是 internal，
  驱动没有借用测试程序集的 `InternalsVisibleTo`，而是正常继承公共基类）。

## 构建说明（如实）

- 上游 `Info.props` 是 `net10.0` / `LangVersion 13`，本机 SDK 为 8.0。`run.sh` 在**仓树之外**
  的私有副本里把目标框架**改配**为 `net8.0` / `latest`——**只改构建配置，不改任何一行源码**，
  也不把上游源码 vendor 进本仓。
- 该库的 `net8.0` 目标会刷几百条 `CS1591`（缺 XML 注释）警告，`run.sh` 先 `dotnet build`
  把构建输出收进日志、再执行产物，避免警告污染要 diff 的 JSON。

## 本证据做了什么（`driver/Program.cs`）

### (A) 库编码的真实终端帧（`location_0x0200`）

```
7E02000023103456789012007D02
000000010000000200BA7F0E07E4F11C003C00
2110152110100104000000640202007D01347E
```

- 我们的 `jt905_codec` 接受，`encode/1` **逐字节回环**（含转义）；
- destination `jt905/103456789012/0200`；payload（订阅端 body）
  `000000010000000200BA7F0E07E4F11C003C002110152110100104000000640202007D`；
- 前端**不回任何字节**。

### (B) 库解码

| 帧 | 库解出的关键字段 |
|---|---|
| 上面那条自产帧 | `msg_id=512(0x0200)`、`isu=103456789012`、`msg_num=126`、`alarm_flag=1`、`gps_time=2021-10-15 21:10:10`、`lat=12222222`、`lng=132444444`、`speed=60`、`status_flag=2`、里程 100、油量 125 |
| 我们的 golden `location_0200` | `isu=112233445566`、`msg_num=1`、`data_length=39`、`gps_time=2021-10-15 21:10:10`、附加信息 3 条 |

## 复现

```bash
cd test/protocol-compatibility/s13/thirdparty/jt905-csharp
./run.sh          # PASS: SmallChi/JT905 reproduces frame.json byte-for-byte
```

- 需要 .NET SDK（本机 8.0.401）。缺失则 `run.sh` 以 2 退出（SKIP，不算 PASS）。
- 首次运行需要网络（或已填充的 NuGet 缓存）；之后离线可跑。
- **离线环境**：`JT905_UPSTREAM=/path/to/JT905 ./run.sh` 指向已存在的、HEAD 恰好为钉死提交
  的 clone；HEAD 不符直接拒绝。`run.sh` 只在该 clone 的**私有副本**上改目标框架，不动它本身。
