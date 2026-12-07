# JT/T 809 第三方实现互操作证据（C# `SmallChi/JT809`）

本目录是 S13 JT/T 809（平台间数据交换）前端的**第三方实现**证据：一份真实公开的 C#
代码库 `github.com/SmallChi/JT809`（MIT，Copyright (c) 2018 SmallChi，钉死提交
`4e3d2ce2c7bcdd914bdf8754201079dfe3b6a897`）扮演两个角色——

- **(A) 编码方向**：用库自己的 `JT809Serializer.Serialize` 造出真实**下级平台 → 上级平台**
  帧——业务类型 `0x1200`（UP_EXG_MSG）承载子业务 `0x1201`（上传车辆注册信息），交给我们的
  `jt809_codec` + **真实监听器**验收；
- **(B) 解码方向**：用库自己的 `JT809Serializer.Deserialize` 把**我们已提交的 golden
  `login_2011`（`0x1001`）向量**解回来，逐字段对照。

## 边界先说清楚（别误读）

我们的 `jt809_codec` **是以这份 C# 库为建模参考**写出来的（与 GB/T 32960 / JT/T 905 两族
相同）。所以这条证据是**对参考实现的逐字节交叉核对**，**不是**独立实现的互认，也不替代
「真正外部平台/终端 SDK 做完整会话」。它的价值在于：

- 第一次证明**非 Erlang 实现**产出的 JT/T 809 平台间帧能被我们的前端逐字节接受并落库；
- 覆盖 golden 向量没有的 `0x1200 / 0x1201`（车辆注册信息上传）；
- 把 `frame.json` 钉死、`run.sh` 可一条命令复现，而不是一句「我跑过」。

## 第三方实现

- 库：`github.com/SmallChi/JT809`，C#、MIT。
- 关键 API：`JT809Serializer.Serialize(JT809Package)` / `Deserialize(ReadOnlySpan<byte>)`；
  头部 `JT809Header`、业务体 `JT809_0x1200`、子业务体 `JT809_0x1200_0x1201`。
- 本目录只放**驱动**（`driver/`）与**产物**（`frame.json`），**不 vendor、不重分发**上游源码：
  `run.sh` 把钉死提交 clone 到仓树之外的缓存目录，用 `ProjectReference` 指过去编译。

## 构建说明（如实）

- 上游是多目标 `net10.0;netstandard2.0;net8.0;net9.0`，并用 `global.json` 钉死 SDK
  `10.0.100`。本机 SDK 为 8.0，所以 `run.sh` 在**仓树之外**的私有副本里 (a) 删掉 `global.json`、
  (b) 把 `TargetFrameworks` 收窄为 `net8.0`——**只改构建配置，不改任何一行源码**，也不把上游
  源码 vendor 进本仓。共享的 `JT809_UPSTREAM` clone 本身不被改动。

## 本证据做了什么（`driver/Program.cs`）

### (A) 库编码的真实下级平台帧（`exg_0x1200_0x1201`）

帧头 `EncryptKey` 被设为 `0x5B5A5D5E`，于是库自己的转义会**把四种转义对全部写进线上字节**
（`5A 01` / `5A 02` / `5E 01` / `5E 02`），不是发一条「刚好没有保留字节」的顺风帧。线上 hex：

```
5B00000073 00000682 1200 0133EFB8 010000 00 5A015A025E015E02
D4C1413132333435 000000000000000000000000 02 1201 0000003D
…（21 字节车牌 + 子业务体）… BD7F 5D
```

- 我们的 `jt809_codec` 接受（含反转义），`encode/1` **逐字节回环**（含重新转义）；
- destination `jt809/0133EFB8/1200`；payload = 原始数据体（不含帧头/CRC/定界）；
- 前端**不回任何字节**（JT/T 809 ingest-only，ADR-045）。

### (B) 库解码我们已提交的 golden 帧

| golden 向量 | 库解出的字段 |
|---|---|
| `login_2011`（`0x1001`） | `msg_length=72`、`msg_sn=133`、`business_type=4097(0x1001)`、`gnss_center_id=20180920`、`version=1.0.0`、`encrypt_flag=None`、`encrypt_key=9999`、`user_id=20180920`、`password=20180920`、`down_link_ip=127.0.0.1`、`down_link_port=809` |

## 复现

```bash
cd test/protocol-compatibility/s13/thirdparty/jt809-csharp
./run.sh          # PASS: SmallChi/JT809 reproduces frame.json byte-for-byte
```

- 需要 .NET SDK（本机 8.0.401）。缺失则 `run.sh` 以 2 退出（SKIP，不算 PASS）。
- 首次运行需要网络（或已填充的 NuGet 缓存）；之后离线可跑。
- **离线环境**：`JT809_UPSTREAM=/path/to/JT809 ./run.sh` 指向已存在的、HEAD 恰好为钉死提交
  的 clone；HEAD 不符直接拒绝。`run.sh` 只在该 clone 的**私有副本**上改构建配置，不动它本身。
