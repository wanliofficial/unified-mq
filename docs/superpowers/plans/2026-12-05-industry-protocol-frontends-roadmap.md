# 行业遥测协议前端 总计划（Roadmap）

> **For agentic workers:** 本文件是**总控计划**，不是单一可执行计划。每个协议族另有独立实现计划（本目录下 `2026-12-05-<family>-frontend.md`），每个计划都产出**可独立编译、可测试、可发布**的前端 app。执行顺序严格按本文 §5 的分期，SL651-2014 是模板。

**Goal:** 为 UnifiedMQ 增加 5 个行业遥测协议族（SL651-2014、HJ 212-2017、JT/T 808 + JT/T 1078、DL/T 376.1、DL/T 645-2007）的**非串口**前端，复用现有 15 个前端（MQTT/CoAP/…）的 `broker_router` destination + `broker_queue` WAL + `broker_subscription` 投递语义。

**Architecture:** 每个协议族一个 `apps/broker_proto_<name>/`：
- `*_codec.erl` — 纯函数编解码（帧 / 校验 / 元素），零 IO，完全可单测；
- `*_frame.erl`（按需）— 流式分帧：处理 TCP 粘包/拆包/噪声重同步；
- `*_conn.erl` — 每连接一个进程（`ranch_protocol`），读请求、回确认、发布；
- `*_listener.erl` — `ranch` 适配器（CoAP 这类 UDP 协议用 socket 自有进程）；
- `*_publish.erl` — 把协议报文映射成 `#broker_message{}`，走与 CoAP `coap_resource.erl` **同一条** publish 缝隙；
- `broker_proto_<name>_app.erl` / `_sup.erl` / `.app.src` — 出厂 `enabled => false`（或 `listeners => []`），零 socket。

**Tech Stack:** Erlang/OTP 29、`ranch` 2.3、`broker_core` / `broker_router` / `broker_queue` / `broker_subscription` / `broker_event` / `broker_retain` / `broker_security`、Common Test。

**依据：** 12 个 Gitee 参考仓库的**源码**（README 多为 AI 生成，不可信）。帧格式结论见 §3 与各子计划。

---

## 1. 范围裁决（已确认）

| 协议族 | 纳入 | 传输 | 明确排除 |
|---|---|---|---|
| SL651-2014 水文遥测 | ✅ 首期模板 | TCP（HEX + ASCII 两种编码） | — |
| HJ 212-2017 污染源 | ✅ | TCP | — |
| JT/T 808 车联网 | ✅ | TCP（服务端） | 区域/苏标/粤标主动安全业务逻辑（只做定位/报文转发） |
| JT/T 1078 音视频 | ✅ **只收流落地** | TCP | 转码 / RTP / FLV / HLS / WS 分发（流作为不透明 blob 存 destination） |
| DL/T 376.1 用电采集 | ✅ | TCP | — |
| DL/T 645-2007 电能表 | ✅ **仅 TCP** | TCP | 串口 RTU 主/从（`rtu_*` 全部排除） |

**共同边界：** 所有协议都是「终端/测站上报 → 平台入库」的遥测模型，映射为 `#broker_message{}` 发布；协议级确认帧在连接进程内直接回；不做业务层解析（元素字典、告警、地理围栏）——原始 body 保留在 payload，解析结果放 `proto_meta`。

---

## 2. 与现有前端的零重叠

现有 15 个前端 app（`broker_proto_*` + `broker_ice`）覆盖 MQTT 3.1/3.1.1/5、MQTT-SN、MQTT over WS/QUIC、CoAP(+DTLS/OSCORE)、WSS/WebRTC 信令、STUN/TURN、NATS、AMQP、Kafka、Pulsar、A2A、MCP、ACP、CloudEvents 绑定。上述 6 个行业协议族**一个都不在现有集合内**，全部净新增。

---

## 3. 各协议族线格式（源码核对结论）

> 这些是写子计划与测试向量的**唯一依据**；执行时若与源码不符，以源码为准并更新本表。

### 3.1 SL651-2014（详见 `2026-12-05-sl651-frontend.md`）
```
[SOH] [中心站地址1] [遥测站地址5] [密码2] [功能码1] [标识及长度2] [STX|SYN] [正文...] [结束符] [CRC16]
```
- SOH：HEX 模式 `7E 7E`；ASCII 模式 `01`。
- 标识及长度：高 4 位方向（上行 `0`、下行 `8`），低 12 位 = **正文长度**（编码器与解码器均按正文长度，`IdentificationAndLength.java` / `FrameEncoderImpl.java`）。
- STX=`02`（M1/M2/M4 不分包）或 SYN=`16`（M3 分包，后跟 3 字节：总包数 12 位 + 包序号 12 位）。
- 结束符：ETX=`03`（完整）、ETB=`17`（分包未完）、EOT=`04`、ACK=`06`、NAK=`15`、ENQ=`05`、ESC=`1B`。
- CRC16：init `0xFFFF`、poly `0xA001`，覆盖**除末 2 字节外的整帧**，大端写入（`CRC.java` / `SL651Tool.validSl651Crc`）。
- 注意：参考仓库 `FrameEncoderImpl` 把「测站地址」写在「中心站地址」之前，与解码器和规范相反——**我们以解码器/规范为准：中心站 1 字节在前**。

### 3.2 HJ 212-2017
```
## [长度4 ASCII] CP=&&[字段...]&& [CRC4 hex] \r\n
```
- 长度 = `CP=&&...&&` 的 ASCII 字节数（4 位十进制，左补零）。
- CRC16/IBM（poly `0xA001`）取 **低 8 位**的 4 位大写十六进制。
- `CP` 为嵌套键值段：`字段=值`，子段用 `;` 分隔，复合值用 `,` 分隔；`&&` 包围。

### 3.3 JT/T 808
```
7E [消息ID2] [消息体属性2] [终端手机号 BCD] [消息流水号2] [可选包封装项] [消息体] [校验码1 XOR] 7E
```
- 0x7E 定界；转义 `7D 02`→`7E`、`7D 01`→`7D`。
- 消息体属性低 11 位 = 体长度；2019 版加版本标识与分包位。
- 校验：从消息 ID 到消息体末的逐字节 XOR。

### 3.4 JT/T 1078（只收流）
- 控制信令复用 JT808 帧（0x9101/0x9102/0x9105 等）；媒体流为独立 TCP 连接，负载是不透明字节流。
- 前端只做：识别媒体连接、按 `sim + channel + streamType` 聚合成 blob 并写 `jt1078/<sim>/<channel>` destination；**不解析 RTP 负载、不转码、不分发**。
- 已知限制写入 `docs/protocol-compatibility.md`。

### 3.5 DL/T 376.1
```
68 [长度2 LE] [控制域1] [地址域6] [AFN1] [帧序号2] [...数据单元...] [CS1 校验和] 16
```
- `68` 起始、`16` 结束；长度域为**大端/小端按 376.1 规定**（写子计划时以 `go3761` / Java 源码为准逐字段钉死）。
- 校验和：从控制域到数据单元末的算术和取低 8 位。

### 3.6 DL/T 645-2007（仅 TCP）
```
[前导 FE*] 68 [地址6 BCD] 68 [控制码1] [数据长度1] [数据域 每字节+0x33] [校验和1] 16
```
- 校验和：从**第一个 0x68**到数据域末的模 256 累加和。
- 数据域每字节 +0x33 偏移；解码反向 −0x33。
- 串口 RTU 主/从全部排除。

---

## 4. 共享前端模板（所有子计划必须遵守）

以 `apps/broker_proto_coap/` 为蓝本，逐项对齐：

1. **app.src**
   - `{applications, [kernel, stdlib, sasl, ssl, ranch, broker_core, broker_metrics, broker_router, broker_queue, broker_subscription, broker_event, broker_security, broker_retain]}`
   - `{env, [{enabled, false}, {listeners, []}, {max_message_bytes, ...}, ...]}` —— 出厂零 socket。
2. **app.erl**
   - `start/2`：`enabled() =:= false` → 只起空 sup；否则先过 `broker_security` 的 `require_auth` 门控，再起 sup。
   - `stop/1` 返回 `ok`。
3. **sup.erl**
   - `one_for_all` / 1 / 5；`enabled=false` → `[]`；否则 `[listener_spec(S) || S <- listeners()]`。
   - 每个 listener 是 `ranch:child_spec/5`（TCP）或自有 socket 进程（UDP）。
4. **codec**
   - 纯函数，无进程、无 IO；导出 `decode/1`、`encode/1`（或 `frame/…`）、`crc/1`。
   - 错误一律 `{error, Reason}`，**不抛异常**穿透到连接进程。
5. **publish 缝隙**（与 `coap_resource.erl` 完全同构）
   ```erlang
   Msg = #broker_message{message_id = crypto:strong_rand_bytes(16),
                         tenant_id = broker_security:default_tenant(),
                         destination = Dest, partition_id = 0,
                         payload = Body, payload_encoding = binary,
                         headers = #{}, proto_meta = #{client => <<"...">>},
                         persistence = durable,
                         reliability = broker_queue:reliability(),
                         created_at = erlang:system_time(millisecond),
                         expires_at = undefined, event = undefined},
   {ok, Env} = broker_router:env(),
   Ctx = #route_ctx{tenant_id = Msg#broker_message.tenant_id,
                    publisher = maps:get(client, Msg#broker_message.proto_meta),
                    reliability = Msg#broker_message.reliability},
   {ok, Routes} = broker_router_hash:route(Dest, Ctx, Env),
   %% 每个 {Partition, Refs}: broker_event:apply_policy → broker_queue:append
   %%   → (可选 broker_retain) → broker_subscription:dispatch
   ```
   **不要**新造订阅/游标机制（ADR-013）；**不要**绕过 `broker_event:apply_policy/2`。
6. **测试**
   - `*_codec_SUITE`：逐字节钉线格式 + CRC + 畸形输入；
   - `*_frame_SUITE`（按需）：粘包/拆包/噪声重同步；
   - `*_publish_SUITE`：真实 WAL + 订阅者收到；
   - `*_listener_SUITE`：真实 TCP socket（`port => 0`），对手方手写字节；
   - `*_app_SUITE`：`enabled=false` 零子进程、`enabled=true` 起 listener、`require_auth` 门控。
   - 每个关键用例须能被「一个源码级变异」打红（写入计划）。
7. **release 注册**：`rebar.config` 的 `relx` 与 `quic` profile 两个 app 列表都要加。
8. **文档**：`docs/protocol-compatibility.md` 追加 §4.x 行；`docs/roadmap.md` 追加一节；每个协议族一份 ADR。

---

## 5. 分期与验收

| 期 | 协议族 | 交付物 | 前置 |
|---|---|---|---|
| **P0** | SL651-2014 | 模板 app + ADR + CT + 兼容性文档 | 本文件 |
| P1 | HJ 212-2017 | 复用 P0 模板（文本键值段 + ASCII 帧） | P0 验收通过 |
| P2 | DL/T 376.1 | 复用 P0 模板（二进制帧 + 控制域） | P0 验收通过 |
| P3 | DL/T 645-2007（TCP） | 复用 P0 模板（`+0x33` 数据域、前导 FE） | P0 验收通过 |
| P4 | JT/T 808 | 复用 P0 模板（0x7E 转义 + XOR + BCD 手机号 + 分包） | P0 验收通过 |
| P5 | JT/T 1078（收流） | 复用 P4 控制信令 + 独立媒体连接聚合落地 | P4 验收通过 |

**每期验收门禁（全绿才算完成）：**
- `rebar3 ct` 全量通过（基线见执行时 `main` 的实测数字）；
- `rebar3 dialyzer` 无新增告警（基线仅有 `pulsar_conn.erl:238` 一条历史告警）；
- `rebar3 xref` 无新增 unused export；
- `rebar3 release` 成功且默认 release 启动时该前端零 socket；
- 新 app 的 `enabled=false` 零子进程用例、`enabled=true` 真实 socket 用例均通过；
- `docs/protocol-compatibility.md` 与 `docs/roadmap.md` 已更新。

**提交纪律：** 每个 Task 一次提交，英文 commit message，末尾 `Co-Authored-By: Claude Opus 4.8 <noreply@anthropic.com>`；文档中文；只在 feature 分支。

---

## 6. 通用风险与对策

| 风险 | 对策 |
|---|---|
| TCP 粘包/拆包/半包 | 独立 `*_frame` 纯模块；候选帧 CRC 校验后才前进；坏帧重同步到下一个起始符 |
| 畸形/超长帧导致内存放大 | `max_message_bytes` 上限在分帧阶段就拒绝；M3 重装配缓冲有上限与超时 |
| 未认证发布 | 出厂 `enabled=false`；`require_auth` 命名该协议时启动拒绝（若协议无凭据字段）；发布走 `broker_security:authorize/2` |
| 确认帧回错 | 确认帧由 codec 纯函数构造，监听器只负责 IO；测试逐字节比对 |
| 租户串味 | destination 前缀 + `tenant_id` 从配置/身份取；读侧租户过滤由现有内核保证 |
| 流媒体撑爆存储 | JT1078 设 `max_stream_bytes` / `stream_idle_timeout_ms`，超限截断并计数 |