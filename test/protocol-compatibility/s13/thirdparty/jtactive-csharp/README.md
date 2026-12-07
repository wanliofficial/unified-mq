# JT/T 主动安全附件协议 第三方实现互操作证据（C# `SmallChi/JTActiveSafety`）

本目录是 S13 JT/T 主动安全**附件服务器**前端的**第三方实现**证据：一份真实公开的 C# 代码库
`github.com/SmallChi/JTActiveSafety`（MIT，Copyright (c) 2019 SmallChi(Koike)，钉死提交
`c75e065d27426e30be804f36ec43cb2ce6f42b3c`）扮演两个角色——

- **(A) 编码方向**：用库自己的 `JTActiveSafetySerializer.Serialize` 造出真实**终端 → 附件服务器**
  帧——`alarm.xlsx` 的**第二块** 6 字节分片（`offset=5`），交给我们的 `jtactive_codec` +
  **真实监听器**验收；
- **(B) 解码方向**：用库自己的 `JTActiveSafetySerializer.Deserialize` 把**我们已提交的
  golden 向量**（`attachment_alarm_xlsx`、`attachment_empty_bin`）解回来，逐字段对照。

## 边界先说清楚（别误读）

我们的 `jtactive_codec` **是以这份 C# 库为建模参考**写出来的。所以这条证据是**对参考实现的
逐字节交叉核对**，**不是**独立实现的互认，也不替代「真正外部终端/附件 SDK 做完整会话」。它的
价值在于：

- 第一次证明**非 Erlang 实现**产出的主动安全附件帧能被我们的前端逐字节接受并落库；
- 覆盖 golden 向量没有的**非零 `offset`** 分片（golden 只有 `offset=0` 的首块和零长度块）；
- 把 `frame.json` 钉死、`run.sh` 可一条命令复现。

## 第三方实现

- 库：`github.com/SmallChi/JTActiveSafety`，C#、MIT。它只覆盖「附件服务器」这一半（另一半是
  JT/T 808 主链路，本仓已有独立的 JT/T 808 前端）。
- 关键 API：`JTActiveSafetySerializer.Serialize(JTActiveSafetyPackage)` /
  `Deserialize(ReadOnlySpan<byte>)`。
- 本目录只放**驱动**（`driver/`）与**产物**（`frame.json`），**不 vendor、不重分发**上游源码：
  `run.sh` 把钉死提交 clone 到仓树之外的缓存目录，用 `ProjectReference` 指过去编译。

## 构建说明（如实）

- 上游是 `net10.0` / `LangVersion 13`，本机 SDK 为 8.0。`run.sh` 在**仓树之外**的私有副本里把
  目标框架**改配**为 `net8.0` / `latest`——**只改构建配置，不改任何一行源码**，也不把上游源码
  vendor 进本仓。共享的 `JTACTIVE_UPSTREAM` clone 本身不被改动。

## 本证据做了什么（`driver/Program.cs`）

### (A) 库编码的真实终端帧（`chunk2`）

```
30316364616C61726D2E786C7378 0000…（文件名 50 字节，NUL 填充）
00000005 00000006 060708090A0B
```

- 我们的 `jtactive_codec` 接受，`encode/1` **逐字节回环**；
- destination `jtactive/alarm.xlsx`；payload `060708090A0B`；`proto_meta` 里 `offset=5`、
  `length=6`（分片由 broker 落库、由消费方重组）；
- 前端**不回任何字节**（附件协议 ingest-only，ADR-048）。

### (B) 库解码我们已提交的 golden 帧

| golden 向量 | 库解出的字段 |
|---|---|
| `attachment_alarm_xlsx` | `fh_flag=30316364`、`file_name=alarm.xlsx`、`file_name` 字段 50 字节、`offset=1`、`length=5`、`body=0102030405` |
| `attachment_empty_bin` | `fh_flag=30316364`、`file_name=empty.bin`、`offset=0`、`length=0`、`body` 空 |

## 实测中如实记录的库侧行为

- **`Length` 字段由库按 `Bodies.Length` 重算**：`JTActiveSafetySerializer.Serialize` 写的是
  `(uint)package.Bodies.Length` 而不是 `package.Length`，所以调用方设的 `Length` 会被忽略。
  驱动因此只设 `Bodies`，不假装能控制长度字段。
- **零长度体**：`Deserialize` 对 `length=0` 的帧把 `Bodies` 解成空数组而非 `null`，golden
  `empty.bin` 的库侧输出即 `body=""`，如实记录。

## 复现

```bash
cd test/protocol-compatibility/s13/thirdparty/jtactive-csharp
./run.sh          # PASS: SmallChi/JTActiveSafety reproduces frame.json byte-for-byte
```

- 需要 .NET SDK（本机 8.0.401）。缺失则 `run.sh` 以 2 退出（SKIP，不算 PASS）。
- 首次运行需要网络（或已填充的 NuGet 缓存）；之后离线可跑。
- **离线环境**：`JTACTIVE_UPSTREAM=/path/to/JTActiveSafety ./run.sh` 指向已存在的、HEAD 恰好
  为钉死提交的 clone；HEAD 不符直接拒绝。`run.sh` 只在该 clone 的**私有副本**上改构建配置。
