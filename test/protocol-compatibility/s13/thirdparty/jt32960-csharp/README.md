# GB/T 32960 第三方实现互操作证据（C# `SmallChi/JTNewEnergy`）

本目录是 S13 GB/T 32960（新能源汽车）前端的**第三方实现**证据：一份真实公开的 C#
代码库 `github.com/SmallChi/JTNewEnergy`（MIT，Copyright (c) 2018 SmallChi，钉死提交
`16c058c89d42f124f4653328c24fc74f6d9372e5`）扮演两个角色——

- **(A) 编码方向**：用库自己的 `JTNESerializer_Device.Serialize` 造出真实
  **终端 → 平台**帧（登录 `0x01`、登出 `0x04`），交给我们的 `jt32960_codec` +
  **真实监听器**验收；
- **(B) 解码方向**：用库自己的 `JTNESerializer_Device.Deserialize` 把**我们已提交的
  golden 向量**（`login_01`、`heartbeat_07`）解回来，逐字段对照。

## 边界先说清楚（别误读）

我们的 `jt32960_codec` **是以这份 C# 库为建模参考**写出来的（与 DL/T 376.1 之于 Go
`go3761` 的关系相同）。所以这条证据是**对参考实现的逐字节交叉核对**，**不是**独立实现的
互认，也不替代「真正外部终端 SDK 做完整会话」。它的价值在于：

- 第一次证明**非 Erlang 实现**产出的 GB/T 32960 帧能被我们的前端逐字节接受并落库；
- 覆盖 golden 向量没有的 `0x04`（登出）消息；
- 把 `frame.json` 钉死、`run.sh` 可一条命令复现，而不是一句「我跑过」。

## 第三方实现

- 库：`github.com/SmallChi/JTNewEnergy`，C#、`netstandard2.0`、MIT。
- 关键 API：`JTNESerializer_Device.Serialize/Deserialize`（包体 + 数据单元分别序列化）。
- 本目录只放**驱动**（`driver/`）与**产物**（`frame.json`），**不 vendor、不重分发**上游源码：
  `run.sh` 把钉死提交 clone 到仓树之外的缓存目录，用 `ProjectReference` 指过去编译。

## 本证据做了什么（`driver/Program.cs`）

### (A) 库编码的真实终端帧

| 消息 | 线上 hex | 我们 codec 结果 |
|---|---|---|
| 登录 `0x01` | `232301FE…383730FD`（67 字节） | 接受；destination `jt32960/123456789/01`，payload 为 42 字节数据单元，`encode/1` 逐字节回环 |
| 登出 `0x04` | `232304FE…0007D9`（33 字节） | 接受；destination `jt32960/123456789/04`，payload `1301161737380007`，`encode/1` 逐字节回环 |

登出帧的 payload 是「登出时间 6 字节 BCD + 登出流水号 2 字节 BE」，与我们 golden 里的
登录时间编码一致，`0x04` 这一消息此前没有任何 golden 覆盖。

### (B) 库解码我们已提交的 golden 帧

| golden 向量 | 库解出的字段 |
|---|---|
| `login_01` | `vin=123456789`、`msg_id=1`、`ask_id=254`、`encrypt_method=1`、`data_unit_length=42`、`pda_time=2019-01-22 23:55:56`、`login_num=1`、`sim=12345678998765432100` |
| `heartbeat_07` | `vin=123456789`、`msg_id=7`、`ask_id=254`、`data_unit_length=0`、`bodies_is_null=true` |

## 实测中如实记录的库侧行为

- **心跳 `0x07` 无法用该库编码**：`JTNE_0x07_Device` 没有挂 `[JTNEFormatter]`，
  `JTNESerializer_Device.Serialize` 走 `GetFormatter<T>()` 得到 `null` → `NullReferenceException`。
  这是上游库的真实限制（我们的 `heartbeat_07` golden 是手写的、库能**解**但不能**编**）。
- **零长度数据单元解出 `Bodies = null`**：库对 `data_unit_length=0` 的心跳把 `Bodies` 留空，
  驱动以 `bodies_is_null=true` 如实记录，不替上游粉饰。

这两点都不影响我们前端的收数结论，但能说明「第三方库也要交叉验证」。

## 复现

```bash
cd test/protocol-compatibility/s13/thirdparty/jt32960-csharp
./run.sh          # PASS: SmallChi/JTNewEnergy reproduces frame.json byte-for-byte
```

- 需要 .NET SDK（本机 8.0.401；上游是 `netstandard2.0`，任何现代 SDK 均可）。缺失则
  `run.sh` 以 2 退出（SKIP，不算 PASS）。
- 首次运行需要网络（或已填充的 NuGet 缓存）拉上游的几个包；之后离线可跑。
- **离线环境**：`JT32960_UPSTREAM=/path/to/JTNewEnergy ./run.sh` 指向一个已存在的、
  HEAD 恰好为钉死提交的 clone；HEAD 不符直接拒绝，不做静默漂移。
- `frame.json` 的输出去重后逐字节可复现：驱动不含随机量、时间固定为 `2019-01-22 23:55:56`。
