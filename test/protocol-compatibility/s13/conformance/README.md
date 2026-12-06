# S13 第三方互操作证据脚手架（第三方客户端 conformance）

本目录是 S13 六个非串口行业协议前端（SL651 / HJ 212 / DL/T 376 / DL/T 645 / JT/T 808 / JT/T 1078）**第三方客户端互操作证据**的脚手架。

## 先说清楚边界（别误读）

S13 收官时**没有**第三方客户端证据 —— 没有任何真实 Java/Go 参考终端、SDK 或厂家模拟器跑打过这六个前端。这个缺口在 ADR-039~044 与各报告里**如实声明**，本目录**不关闭**它（关闭它需要一台真正的外部客户端，本环境没有）。

本目录做的是另一半：把「一个合规客户端**必须**对上的契约」用**出厂代码本身**钉死成 golden vectors。也就是说：

- 这些字节**不是编造**的 —— 每一条都由对应 app 的 `*_codec`（listener 跑的就是这份代码）从一个真实样例帧解析而来；样例帧逐字取自该协议的 `*_codec_SUITE`。
- 一个 Java/Go 客户端「合规」当且仅当：它能**产出**这些 inbound 字节，并且**理解**这些 outbound 字节（对两族应答而言）与本契合同一致。

`results/golden_vectors.json` 是交给实现者的东西；下面的清单是真实客户端到位后**填**的东西（**没填 = 没证据**，不要预先勾选）。

## 生成了什么

`run_conformance.sh` 对每个协议记录（全部来自出厂 codec）：

| 字段 | 含义 |
|---|---|
| `inbound_hex` | 前端接受的**确切上行字节**（该协议 `codec_SUITE` 的真实样例） |
| `decoded` | 前端从这些字节解析出的 **parse map**（「我们理解成了什么」） |
| `round_trip_ok` / `reencoded_hex` | 把 parse map 重新编码，能否**逐字节**复现样例（codec 是否可逆） |
| `outbound_reply_hex` | 两族应答的**确切回包字节**（SL651 `EOT` 确认 / HJ 212 `CN=9014` 应答）；其余四族为 `null`（只入不应答） |
| `destination` | 前端把解出的帧路由到的 topic |

本轮生成（2026-12-07，OTP 29）：

| 协议 | 样例来源 | decode | round-trip | 应答 | destination |
|---|---|---:|---:|---|---|
| SL651-2014 | `sl651_codec_SUITE ?TIMING` | ✅ | ✅ | `EOT` 确认 | `sl651/3031323334/32` |
| HJ 212-2017 | `hj212_codec_SUITE ?UPLOAD` | ✅ | ✅ | `CN=9014` 应答 | `hj212/010000A8900016F000169DC0/2011` |
| DL/T 376.1 | `dlt376_codec_SUITE ?SYNTH_A` | ✅ | ✅ | — | `dlt376/123456789A` |
| DL/T 645-2007 | `dlt645_codec_SUITE ?READ_DATA` | ✅ | ✅ | — | `dlt645/123456781012` |
| JT/T 808 | `jt808_codec_SUITE ?LOC2013` | ✅ | ✅ | — | `jt808/013912345678/0200` |
| JT/T 1078 | `jt1078_codec_SUITE ?VIDEO_P` | ✅ | ❌（媒体体不透明，无 1:1 重编码） | — | `jt1078/011234567810/01` |

> 二进制字段（CRC 字节、BCD 地址、媒体体）在 JSON 里以 `\u00NN` 转义逐字节记录（合法 JSON 且无损）；可读文本字段（如 `station=01234`、`cn=2011`）是原样文本。

## 怎么跑

```bash
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
bash test/protocol-compatibility/s13/conformance/run_conformance.sh
# 产物：test/protocol-compatibility/s13/conformance/results/golden_vectors.json
```

纯 codec 级：不起 broker、不绑端口、不进 `rebar3 ct`。

## 第三方客户端证据清单（**真实客户端到位后逐条填**）

对每个协议，把外部客户端（真实 Java/Go 参考终端 / 厂家模拟器）指向一个 `enabled => true` 的本前端实例（端口见各 `config/sys.config.src`），然后记录：

- [ ] **客户端 → 前端（inbound）**：客户端发出的上行字节 == `inbound_hex`（或其同构等价帧，语义一致）；前端 `decoded` 与该客户端自报的字段逐一吻合。
- [ ] **前端 → 客户端（outbound）**：前端回包字节 == `outbound_reply_hex`（仅 SL651 / HJ 212 有应答）；客户端能解析并认可该应答。
- [ ] **发布落地**：前端把帧路由到 `destination` 所示 topic（订阅端可收到、`proto_meta` 正确）。
- [ ] **异常帧**：客户端发一个坏 CRC / 坏分帧的帧，前端按该协议 `codec_SUITE` 记录的 `{error, bad_crc|bad_end|...}` 行为拒绝（连接不崩）。
- [ ] **客户端实现信息**：记下客户端名称 + 版本 + 运行命令 + 原始抓包（pcap/日志），附在本目录 `results/` 下。

只有当以上每格都是**真跑过一次**并留下抓包/日志，S13 的第三方互操作才算有证据。**不跑不填，不要用「理论上兼容」冒充证据。**

## 与既有证据的关系

- 前端**容量**（两族 socket 实测）：`docs/benchmarks/2026-12-07-s13-hj212-capacity.md`、`docs/benchmarks/2026-12-07-s13-sl651-capacity.md`。
- 六族 **codec 逐帧成本**：`docs/benchmarks/2026-12-07-s13-codec-cost.md`。
- 本目录补的是**互操作契约**（不是容量、不是 codec 成本），并明确标注「无第三方客户端已跑」。