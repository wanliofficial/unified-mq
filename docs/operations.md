# 运维手册（S6）

- **状态**：S6 交付事实文档 v1.0（2026-11-09）；S8-B/S8-C/S8-D 追加 §1 的 8083、UDP 1884 与 UDP 14567；S9-A/B/C/D/E 追加 §1.3~§1.5；S10-A 追加 §1.6 与端口表的 WebRTC 信令行（出厂 `listeners => []`，零端口）；S10-B 把 §1.6 补成连接层 + 房间/事件/`to` 转发/ACL；**S10-C 追加 §1.7（`broker_ice`，3478/UDP + relay 段 + 防火墙与 `iceServers` 示例，出厂 `enabled => false`，零 socket）；S10-D D.1/D.2 交付真实第三方 aiortc 证据与不落盘证明，D.3 交付安全专项（8 冻结用例 + 缺口/不可达留痕），D.4 交付结构化脱敏日志（`webrtc_conn`/`turn_allocation`，永不记 data/口令/SDP，`broker_metrics` 冻结键集不扩容），D.5 更新 §2 能力矩阵两行口径 + 追加 §4.23 S10 能力/限制清单与 ADR-028/029 一致性；S11-A/B/C 追加 §1.8 与端口表两行（CoAP 明文 UDP 5683 与 `coaps` DTLS 1.2/PSK 5684，同一 app、逐 listener `transport => dtls` 开启，出厂 `enabled => false` 零 socket；含 PSK 派生与 realm 绑定、`require_auth` 分协议门控、串行握手 ~41/s 的冷启动错峰、诱饵密钥挡用户名枚举、九张表关闭清理，以及 §9 容量报告指针与 §10 四条真实症状）**。2026-11-16 追加：`test/protocol-compatibility/s11c/libcoap/` 落盘 **libcoap v4.3.5 真实客户端证据**，并据其修正两条 Block1 互操作缺陷（`2.31` 回收到的块号、重组流键改用 `Request-Tag`）；**Block2 未实现，因此单个响应实际上限约 1 KB**（§1.8 已改写旧的「65535」措辞）。**S11-E（2026-12-02）追加 §1.8 的 OSCORE 段**：`oscore => disabled|optional|required` 三态、`users[].oscore` 上下文（`master_secret`/`master_salt`/`id_context`/`local_id`/`peer_id`/`replay_window`，全 hex 字符串、需 `openssl rand -hex 16`）、`local_id`/`peer_id` 配反警告、窗口文件路径 `<data_dir>/oscore/` 与删文件的后果、`oscore_flush_advances` 的耐久/吞吐权衡、`memory` 模式的显式风险、错误应答不加密、v1 不叠加 Observe/Block-wise（`required` 无通知、>单数据报表示不可分块读），并追加端口表两行口径、§9 容量指针与 §10 四条 OSCORE 症状。
- **对应**：`docs/roadmap.md` §8.2；Gate S6 第 4 项（运维手册与告警规则）
- **实现**：`apps/broker_admin/`（`broker_admin_http`、`broker_admin_listener`、`broker_backup`、`broker_config_audit`、`broker_version`）
- **告警规则**：[`config/alerts.yml`](../config/alerts.yml)
- **相关**：`docs/storage-and-recovery.md`（WAL/会话恢复）、`docs/security.md`（TLS/ACL）

本手册只描述已实现的管理面。命令示例以默认配置（admin `127.0.0.1:8090`，空 token）为准；生产环境必须设置 token 并限制 bind。**非回环 `bind` 配空 `token` 会在启动时直接失败**（`{insecure_bind, Bind, empty_token}`）——这条不变式由代码强制，不再是注释约定。

---

## 1. 组件与端口

| 组件 | 默认端口 | 协议 | 说明 |
|---|---|---|---|
| MQTT | 1883 | 明文（可 TLS） | `broker_proto_mqtt` |
| WebSocket | 8080 | 明文（可 TLS） | `broker_proto_ws`（Broker 自有 JSON/binary 消息 API） |
| MQTT over WebSocket | 8083 | 明文（可 TLS，wss） | `broker_proto_mqtt_ws`（S8-B；MQTT 3.1.1 §6 / 5.0 §6） |
| MQTT-SN | 1884/**UDP** | 明文（无 TLS） | `broker_proto_mqtt_sn`（S8-C；MQTT-SN 1.2，无 DTLS） |
| MQTT over QUIC | 14567/**UDP** | **强制 TLS 1.3**（无明文模式） | `broker_proto_mqtt_quic`（S8-D；CN Draft 3 单流模式，`rebar3 as quic` 才构建） |
| NATS | 4223 | 明文（可 TLS） | `broker_proto_nats` |
| AMQP | 5673 | 明文（可 TLS） | `broker_proto_amqp` |
| Kafka | 9093 | 明文（可 TLS） | `broker_proto_kafka` |
| Pulsar | 6650 | 明文（可 TLS） | `broker_proto_pulsar` |
| A2A (JSON-RPC) | **无（默认不监听）** | HTTP/1.1 明文（可 TLS） | `broker_proto_a2a`（S9-A/B/C）。示例部署端口 8081，`listeners => []` 是出厂值；出站 Push webhook 单独由 `push_enabled` 门控（默认关） |
| MCP (Streamable HTTP) | **无（默认不监听）** | HTTP/1.1 明文（可 TLS） | `broker_proto_mcp`（S9-D）。示例部署端口 8082，`listeners => []` 是出厂值；stdio 前端另由 `stdio_enabled` 门控（默认关） |
| ACP (v1) | **无（仅 stdio，无 listener）** | 子进程管道（无网络） | `broker_proto_acp`（S9-E）。出厂 `agents => []`，不跑任何 agent；语义是 Broker 作 Client、agent 是本地子进程。见 §1.5 |
| WebRTC 信令 (WSS) | **无（默认不监听）** | WebSocket（明文可 TLS，wss） | `broker_proto_webrtc`（S10-A/B）。示例部署端口 8084，`listeners => []` 是出厂值。连接层（子协议 `webrtc.v1`、认证窗口、保活、帧上限）+ 房间注册表 + 五类事件 + `to` 进程直投 + 房间隔离/ACL；**媒体面不做**。见 §1.6 |
| STUN / TURN | **无（默认不监听）** | STUN/TURN over **UDP**（无 TLS、无 DTLS） | `broker_ice`（S10-C）。出厂 `enabled => false`，**零 socket**；开了之后是 `3478/UDP`（STUN Binding + TURN）+ relay 段 `49152-65535/UDP`（可配窄区间）。TURN over TCP / 5349/TLS 与 DTLS **不做**（ADR-029 §D2）。见 §1.7 |
| CoAP（明文 UDP） | **无（默认不监听）** | **UDP**（无 TLS；CON 去重 + Block1；**可选 OSCORE 端到端保护**）。见 §1.8 | `broker_proto_coap`（S11-A/B/E）。出厂 `enabled => false` **零 socket**；开了之后 `5683/UDP`。明文方向没有 TLS 路径（见下行 coaps），但**可用 `oscore => required` 提供应用层保护**（S11-E）。见 §1.8 |
| CoAP over DTLS（coaps） | **无（默认不监听）** | **DTLS 1.2，PSK 或证书/mTLS（S11-D 起可选）** | `broker_proto_coap`（S11-C/D/E，同一 app）。listener 用 `transport => dtls` 逐个开启，建议端口 5684。配了证书走 mTLS、否则 PSK，`broker_security.coaps.credential_mode` 可覆盖；**可叠加 OSCORE**（`transport => dtls` + `oscore => required`，双层）。见 §1.8 |
| SL651-2014（水文遥测） | **无（默认不监听）** | TCP（服务端） | `broker_proto_sl651`（S13-A）。示例部署端口 5000，`enabled => false` / `listeners => []` 是出厂值（零子进程、零 socket）；开了之后每个 listener 一个 ranch TCP 接受器。自写 `sl651_codec`/`sl651_frame`/`sl651_reassembly`，**只发布上行**，确认帧在连接内收发；destination `sl651/<station>/<fn>` |
| HJ 212-2017（污染源） | **无（默认不监听）** | TCP（服务端） | `broker_proto_hj212`（S13-B）。示例部署端口 5001，出厂 `enabled => false` 零 socket。自写 `hj212_codec`/`hj212_frame`（文本帧 + 数据段/CRC 校验），**只发布上行**，`CN=9014` 应答在连接内；destination `hj212/<MN>/<CN>` |
| DL/T 376.1（用电信息采集） | **无（默认不监听）** | TCP（服务端） | `broker_proto_dlt376`（S13 P2）。示例部署端口 5002，出厂 `enabled => false` 零 socket。自写 `dlt376_codec`/`dlt376_frame`（二进制帧），**只发布上行**、**不做 AFN 业务与协议确认**；destination `dlt376/<addr>` |
| DL/T 645-2007（电能表） | **无（默认不监听）** | TCP（服务端，**仅 TCP**） | `broker_proto_dlt645`（S13 P3）。示例部署端口 5003，出厂 `enabled => false` 零 socket。自写 `dlt645_codec`/`dlt645_frame`（二进制帧），**只发布上行**、**不做任何应答**；destination `dlt645/<addr-bcd-hex>`。串口 RTU 模式不做 |
| JT/T 808（车联网） | **无（默认不监听）** | TCP（服务端） | `broker_proto_jt808`（S13 P4）。示例部署端口 5004，出厂 `enabled => false` 零 socket。自写 `jt808_codec`/`jt808_frame`（`0x7E` 定界 + `7D 01`/`7D 02` 转义 + XOR）+ `jt808_reassembly`（分包重组），**只收上行**、**不回平台应答**、不做主动安全业务；destination `jt808/<phone-hex>/<msg-id-hex>` |
| JT/T 1078（音视频流） | **无（默认不监听）** | TCP（服务端，**只收流落地**） | `broker_proto_jt1078`（S13 P5）。示例媒体端口 1078，出厂 `enabled => false` 零 socket。自写 `jt1078_codec`/`jt1078_frame`（`30 31 63 64` 定界）+ `jt1078_aggregate`（按 `{sim,channel,pt}` 帧聚合为不透明 blob），**只收流落地**——不转码、不重封装、不做 RTP/WS 分发、**不回任何字节**（控制信令 `0x9101` 归 `broker_proto_jt808`）；destination `jt1078/<sim-hex>/<channel-hex>` |
| JT/T 809（平台间数据交换） | **无（默认不监听）** | TCP（服务端） | `broker_proto_jt809`（S13 追加，ADR-045）。示例部署端口 8509，出厂 `enabled => false` 零 socket。自写 `jt809_codec`/`jt809_frame`（`5B`/`5D` 定界 + `5A`/`5E` 转义 + CRC-16/CCITT-FALSE），**只收上行、不回任何字节**（登录/链路检测等平台应答留给平台侧）；2019 版多 8 字节 UTC 时间、线格式不自我标识，靠 `version2019 => true` 显式选择（默认 2011）；加密体只透传不解密；destination `jt809/<gnss-center-id-hex>/<business-type-hex>` |
| JT/T 905（出租汽车） | **无（默认不监听）** | TCP（服务端） | `broker_proto_jt905`（S13 追加，ADR-046）。示例部署端口 8905，出厂 `enabled => false` 零 socket。自写 `jt905_codec`/`jt905_frame`（`7E` 定界 + `7D 01`/`7D 02` 转义 + XOR），ISU 为 **6 字节 BCD**、无 2019 头与分包项，**只收上行、不回任何字节**；destination `jt905/<isu-hex>/<msg-id-hex>` |
| GB/T 32960（新能源汽车） | **无（默认不监听）** | TCP（服务端） | `broker_proto_jt32960`（S13 追加，ADR-047）。示例部署端口 32960，出厂 `enabled => false` 零 socket。自写 `jt32960_codec`/`jt32960_frame`（`##` + 2 字节长度 + BCC 异或，VIN 17 字节），**只收上行、不回任何字节**；**只落明文**（`EncryptMethod=0x01`），RSA/AES 加密体显式拒绝而**不**静默落密文；destination `jt32960/<vin>/<msg-id-hex>` |
| JT/T 主动安全附件 | **无（默认不监听）** | TCP（服务端，**按块落地**） | `broker_proto_jtactive`（S13 追加，ADR-048）。示例部署端口 8618，出厂 `enabled => false` 零 socket。自写 `jtactive_codec`/`jtactive_frame`（`30 31 63 64` + 50 字节文件名 + offset/length 分块头，62 字节头 + 至 64 KiB 体，`max_frame_bytes` 131072），**只收块、不重组文件**（拼接归消费侧）、**不回任何字节**；魔法字与 JT/T 1078 相同但布局不同，故独立 app、独立端口；destination `jtactive/<file-name>` |
| 管理 API | 8090 | HTTP | `broker_admin`，默认只绑 `127.0.0.1` |

TLS 由 `broker_security.tls.enabled` 一个开关统一控制，所有协议 listener 共用同一份证书配置同时切换（含 S10-A 起的 WebRTC 信令 listener）。见 `docs/security.md` §9。两个例外是 MQTT-SN（UDP 无 TLS，见下）与 MQTT over QUIC（只读证书，开关不是开关）。

**例外是 MQTT-SN**：它的 payload 走 **UDP**，TLS 在这里不适用（需要 DTLS）。`broker_security.tls.enabled` **不影响 1884**，1884 永远是明文 UDP，DTLS 列为后续待办（`docs/security.md` §12 第 8 条）。**它不再是唯一**「明文且没有 TLS 路径」的端口——CoAP 的明文 UDP listener（5683）同样如此（见下一段）。

**CoAP 是 UDP，但两个方向都有**：明文 UDP listener（默认 5683）与 `coaps`（DTLS 1.2，默认建议 5684）由**同一个** `broker_proto_coap` 提供。明文 UDP 这条和 MQTT-SN 一样没有 TLS 路径，但 CoAP 整体不算「只有明文」——它另有 DTLS 方向，**并且任意 listener 都可以叠加 OSCORE**（S11-E）：`oscore => required` 时拒绝一切未保护报文（含 `/.well-known/core`），可单独跑在明文 UDP 上，也可与 DTLS 叠成双层保护。`coaps` 自 S11-D 起支持**证书 / mTLS**：`broker_security.tls` 配了服务器证书就走 cert 模式（复用同一份证书与 CA，客户端证书 subject CN 查 `users` 表），否则走 PSK（由 `users` 表派生、realm 绑定），`broker_security.coaps.credential_mode => auto|psk|cert` 可显式覆盖（见 §1.8）。**请求方向支持 Block1 分块，响应方向支持 Block2 分块**（不带 `block2` 时整条一个数据报，受客户端默认 1500 B 接收上限约束，实际约 1 KB——见 §1.8）。

**QUIC 是另一个方向的例外**：它**没有明文模式**，握手本身就是 TLS 1.3，所以 `broker_security.tls.enabled` 对它不是「开关」而是「证书来源」——关掉这个开关不会让 14567 变明文，只会让 listener 找不到证书而**拒绝启动**（`{quic_requires_tls, Key}`，只影响这一个 app）。

`broker_ws`（S8-A 起）是**纯库 app**：无进程、无监听端口、无运行时配置，只提供 `ws_frame`（RFC 6455 帧编解码）与 `ws_handshake`（握手），供 `broker_proto_ws`、`broker_proto_mqtt_ws` 与 `broker_proto_webrtc`（S10-A）共用。运维上无需任何配置项，也不出现在上表。

`broker_proto_agent_rpc`（S9-A 起）同样是**纯库 app**：无进程、无端口、无自有 env，只提供 JSON-RPC 2.0 信封、HTTP/1.1 帧、SSE 帧、`A2A-Version` 协商与凭据 helper，供将来的 A2A/MCP/ACP 三个前端共用。运维上无需配置，也不出现在上表。

**两个 WebSocket 端口不是一件事**。`8080` 是 Broker 自己的 JSON/binary 消息 API（S5），`8083` 是标准 MQTT over WebSocket（S8-B）：同一个 `mqtt_conn_fsm` 跑在 RFC 6455 binary 帧里，客户端是普通 MQTT 库（如 paho-mqtt 的 `transport="websockets"`）。端口内容互不兼容，**不要**把 MQTT 客户端指向 8080。

`broker_proto_mqtt_ws` 的配置（`config/sys.config.src`）：

```erlang
{broker_proto_mqtt_ws, [
  {listeners, [#{port => 8083,
                 ref => {mqtt_ws, 8083},
                 num_acceptors => 10,
                 max_connections => 1024}]},
  {subprotocols, [<<"mqtt">>, <<"mqttv3.1">>, <<"mqttv3.1.1">>]},
  {max_frame_bytes, 16777216}
]}.
```

- **任一 URL path 都接受**（`/`、`/mqtt`、`/ws/...`）：MQTT over WebSocket 规定的是子协议，不是路径。客户端库里的 path 只需与服务端部署约定一致即可。
- **子协议是硬门槛**：握手没带 `Sec-WebSocket-Protocol`，或带的不是 `subprotocols` 里的任一项，服务端回 **HTTP 400** 而不是升级。这是有意的——浏览器随手连的 WebSocket 不该被当成 MQTT 连接。
- `max_frame_bytes` 限制**单个 WebSocket 帧**；MQTT 报文级上限仍是 `broker_proto_mqtt.mqtt_max_packet_size`。帧超大 → close `1002`；text 帧 → close `1003`。
- TLS 与其他 listener 一样由 `broker_security.tls.enabled` 一个开关控制（wss）；没有单独的 WS TLS 配置。

### 1.1 MQTT-SN（UDP 1884）

`broker_proto_mqtt_sn` 的配置（`config/sys.config.src`）：

```erlang
{broker_proto_mqtt_sn, [
  {listeners, [#{port => 1884}]},
  {predefined_topics, #{}},
  {gateway_id, 1},
  {advertise_interval_ms, 0},
  {advertise_address, {255, 255, 255, 255}},
  {advertise_port, 1884},
  {max_asleep_clients, 1024},
  {max_topic_ids_per_client, 1024},
  {max_inflight, 20},
  {max_duration_s, 3600}
]}.
```

- **一个 socket 服务整个网关**：UDP 没有连接，会话按 `{IP, Port}` 区分、`client_id` 在 CONNECT 时绑定。因此 `listeners` 里只有一条，且**没有** `num_acceptors` / `max_connections` —— 那两个旋钮属于 TCP。`port => 0` 时由内核分配，`mqtt_sn_listener:port/1` 可读回真实端口（CT 与兼容性套件都这么用）。
- **`predefined_topics`**：`#{1 => <<"t0/sensor/temp">>}` 形状的表，**全局共享、只读**，客户端用 TopicIdType=predefined 直接引用，不需要 REGISTER。id `0`、`0xFFFE`、`0xFFFF` 是保留值，写进去会在**启动时**失败（不静默丢弃）。改这张表要重启。
- **`advertise_address` / `advertise_port` 不是本 listener 的地址**：ADVERTISE 是广播给**客户端监听端口**的（默认 `{255,255,255,255}`:1884，即 MQTT-SN 惯用端口）。单机部署把地址指到 `127.0.0.1`；`advertise_interval_ms = 0`（默认）表示永不主动广播，但仍会应答任何 SEARCHGW。
- **`max_inflight`**（默认 20）：每会话未 ACK 的下行 QoS 1/2 条数。窗口满时消息**留在分区里、不落会话缓冲**，下一次 PINGREQ 从 cursor 重试；不会因为客户端慢而丢消息，也不会无限吃内存。
- **`max_asleep_clients`**（默认 1024）：休眠会话登记上限。超限时拒绝进入休眠并按**正常断开**处理（计数 `mqtt_sn_sleep_denied`），不假装睡着后丢掉期间的所有消息。
- **`max_duration_s`**（默认 3600）：客户端请求的 keepalive/sleep 时长的上限，防止一个荒谬值把会话钉一星期。keepalive 实际是 1.5× 探测 / 2× 判死。
- **`gateway_id`**：GWINFO 里回的网关 id。
- **DTLS 不支持**：`broker_security.tls.enabled` 对 1884 不生效（见 §1 的例外说明）。请不要把 MQTT-SN 暴露到不可信网络。

**指标**：`mqtt_sn_asleep`（当前休眠会话数，gauge）、`mqtt_sn_sleep_denied`（被拒的休眠请求，counter）、`mqtt_sn_keepalive_timeout`（2× 静默判死，counter）。三个 key 都在 `broker_metrics` 的封闭集里，`/metrics` 直接可见。

**排查**：
- 客户端连不上时先确认是 **UDP** 且端口对得上（`ss -lunp | grep 1884`）；拿 `1883`（TCP MQTT）去连必然超时。
- 客户端反复 REGISTER 却收不到 REGACK：检查 `predefined_topics` 启动是否成功（id 0 会让 app 拒绝启动）。
- 会话莫名消失：看 `mqtt_sn_keepalive_timeout` 是否在涨——MQTT-SN 客户端必须在自己声明的 keepalive 内发 PINGREQ。

### 1.2 MQTT over QUIC（UDP 14567，默认关闭）

`broker_proto_mqtt_quic` 实现 OASIS MQTT TC《MQTT over QUIC — Single Stream Mode》CN Draft 3：MQTT 报文零改动，整条连接走**一条客户端发起的双向流**，ALPN 固定 `mqtt`。

**构建前提**：`quicer`（msquic + quictls 的 NIF）只在 `quic` profile 里，且第一次构建要编 C 依赖（`cmake`/`ninja`/`cc`，约 10–15 分钟）：

```sh
rebar3 as quic compile      # 或 rebar3 as quic ct / release
```

默认 profile（`rebar3 compile/ct/release`）**完全不拉 quicer**，`broker_proto_mqtt_quic` 照常编译并启动（它出现在两个 release 的 app 列表里，`optional_applications => [quicer]`），只是列表里没有 listener；手工开 listener 会得到 `{error, quicer_not_available}`。

**配置**（`config/sys.config.src` 里默认 `listeners => []`）：

```erlang
{broker_proto_mqtt_quic, [
  {listeners, [#{port => 14567,         % 默认 []，见下
                 max_connections => 1024}]},
  {alpn, [<<"mqtt">>]},
  {handshake_timeout_ms, 5000},
  {idle_timeout_ms, 30000},
  {max_streams_per_conn, 4}
]}.
```

**listener map 的 key**（`mqtt_quic_listener` 的 `init/1` 读；`port` 必需，其余可省）：

| key | 缺省 | 说明 |
|---|---|---|
| `port` | — | **必填**。UDP 端口，`0` 由内核分配。 |
| `max_connections` | 1024 | 该 listener 的连接上限，超限的新连接被拒。 |
| `certfile` / `keyfile` | 取自 `broker_security.tls` | 写在 map 里就**只**对这个 listener 生效，且不要求 `tls.enabled => true`。两者必须同时给，缺一个仍以 `{quic_requires_tls, Key}` 拒绝启动。 |
| `max_streams_per_conn` | app 级同名的值（4） | 只覆盖这一个 listener 的流信用。 |
| `handshake_timeout_ms` / `idle_timeout_ms` | app 级同名的值（5000 / 30000） | 同上，按 listener 覆盖。 |

**为什么默认不监听**：QUIC 没有明文模式，没有证书时 listener 会以 `{quic_requires_tls, certfile}` 拒绝启动，而**拒绝启动是该 app 的启动失败**——即装出来的 release 起不来。所以默认 `[]`，启用顺序是：

1. 给 `broker_security.tls` 配 `certfile`/`keyfile` 并 `enabled => true`（见 `docs/security.md` §9）；
2. 把 `listeners` 改成 `[#{port => 14567}]` 再重启。

证书也可以直接写在 listener map 里（`#{port => 14567, certfile => "...", keyfile => "..."}`），那样不依赖 `broker_security.tls`——但 QUIC 仍然是 TLS 1.3，这一点不会变。14567 是 EMQX 的 QUIC 惯用端口，便于与 EMQX 对照测试。

- **`alpn`**：CN Draft 3 §2.1 只定义 `mqtt` 一个值，客户端不带它就**握手失败**（`{error, transport_down, #{status := alpn_neg_failure}}`），不会静默降级。
- **`max_streams_per_conn`**：每条 QUIC 连接在建连时一次性拿到的双向流信用，语义是「**同一连接上最多重连几次**」（流关闭 ≠ 连接关闭，客户端可以开新流重新 CONNECT），不是并发流数——单流模式同一时刻只有一条活动 MQTT 流。quicer 0.4.12 不支持运行期补充信用，所以它是一次给足的配额。
- **`idle_timeout_ms`** 是 QUIC 连接级的 idle timeout；MQTT 自己的 keepalive 仍在 CONNECT 里协商，两者互不替代。
- **没有 0-RTT、没有多流（EMQX 私有扩展）**：本实现只做规范的单流模式。

**指标**：QUIC 连接与 MQTT 会话走同一套引擎指标（`connections_current`、`publish_total`、`protocol_errors` 等）；`protocol_errors` 在这一层尤其值得看——它涨说明传输层把事件当成了协议数据（S8-D 收尾就修过一处：`active, 1` 被 quicer 当作 multi 模式，每包多一个 `{quic, passive, ...}` 事件）。

**排查**：
- 先确认是 **UDP**：`ss -lunp | grep 14567`。QUIC listener 不出现在 `inet:i/0` 里，TCP 客户端连不上是正常的。
- 握手瞬间失败但 UDP 端口在听：多半是 **ALPN 不是 `mqtt`**，或客户端不信任证书（自签证书需客户端显式 `verify => none` 或导入 CA）。
- `rebar3 as quic release` 出来的 release 起不来且日志里有 `{quic_requires_tls, _}`：证书没配，见上面的启用顺序。
- 客户端在同一 QUIC 连接上重连超过 `max_streams_per_conn` 次后新流不再到达：日志里会有 `quic: stream credit exhausted`，让客户端新建 QUIC 连接（或调大该值）。
- 真实客户端对照：`test/protocol-compatibility/mqtt_quic/` 用 EMQX 的 `emqtt` 1.16.1 跑 8 个用例，见 `docs/protocol-compatibility.md` §4.12。

### 1.3 A2A JSON-RPC 前端（默认关闭，S9-A / S9-B / S9-C）

`broker_proto_a2a` 是 A2A 1.0.0 的 JSON-RPC 传输绑定前端。**S9-C 起**它有一整套：**Task 生命周期**（`SendMessage` 建 Task、`GetTask`/`ListTasks`/`CancelTask` 读投影）、**Agent Card 发现面**（`/.well-known/agent-card.json`、`/agents`、`GetExtendedAgentCard`）、**SSE 流式**（`SendStreamingMessage`/`SubscribeToTask` 回 `text/event-stream`）、**出站 Push webhook**（Push 四方法 + 终态投递/重试/DLQ，默认关闭）。它**默认不监听**（ADR-026 §D4）：app 装进 release、随节点启动，但 `listeners => []` 时不开任何端口。

**配置**（`config/sys.config.src`，出厂值）：

```erlang
{broker_proto_a2a, [
  {listeners, []},                       % 默认零 listener
  {require_auth, true},                  % 新面没有历史包袱，失败关闭
  {max_body_bytes, 1048576},             % 与 max_message_bytes 取 min
  {max_connections, 1024},
  {request_timeout_ms, 30000},
  {supported_versions, [<<"1.0">>]},
  {task_reliability, fsync},             % Task 事件的可靠性档（ADR-025 §D4）
  {task_shards, undefined},              % undefined => schedulers_online
  {task_timeout_ms, 30000},
  {task_auto_complete, true},            % 内建 echo agent 同步跑完；外部执行器设 false
  {agent_cards, []},                     % boot 种子卡（写 broker_meta.agent_card）
  {agent_card_max_age, 60},              % Cache-Control: max-age
  {sse_max_event_bytes, 1048576},        % 单帧上限（S9-C 已接到方法）
  {sse_heartbeat_ms, 15000},             % 空闲心跳（SSE 注释行）
  {sse_max_duration_ms, 1800000},        % 一条流的硬上限（模块默认 600000）
  {push_enabled, false},                 % 出厂关闭：worker 不进监督树，Push 四方法回 -32003
  {egress_allowlist, []},                % 全局出站白名单（空 = 全部拒绝）
  {push_tenant_allowlist, #{}},          % 租户级白名单；与全局取交
  {push_auth_secrets, #{}},              % 按 scheme 名放 HMAC 密钥（不在 broker_meta 里）
  {push_allow_http, false},              % 明文 webhook 默认拒绝（只给本地测试开）
  {push_max_attempts, 5},                % 重试上限
  {push_base_backoff_ms, 500},           % 指数退避基数
  {push_max_backoff_ms, 30000},          % 退避封顶
  {push_ttl_ms, 900000},                 % 一条投递的总时限（模块默认 300000）
  {push_timeouts, #{connect_ms => 5000, recv_ms => 10000}},
  {push_max_response_bytes, 65536},      % 只读状态行，但仍给响应体一个上限
  {push_inet_family, inet}
]}.
```

**启用顺序**：

1. 在 `broker_security.users` 里给调用方建一条带 `token` 的用户记录（`{<<"agent">>, #{token => <<"...">>, tenant_id => <<"t1">>}}`）——A2A 只接受 `broker_user` 里的**不透明 bearer token**，不验 JWT、不取 JWKS。**租户决定可见范围**：t1 的调用方看不到 t2 的 Task 与 Agent Card。
2. 如需按主体限制，配 `broker_security.acl` 的 `publish`（`SendMessage`/`CancelTask`）与 `subscribe`（`GetTask`/`ListTasks`/`GetExtendedAgentCard`）规则——resource 是真实 destination `$a2a/task/<id>`（`SendMessage` 用 `$a2a/task/new`）；ACL 拒绝回裸 `403`。
3. 要暴露 Agent Card，配 `agent_cards` 种子（或先让 `broker_meta.table_storage = disc_copies` 再用管理面/直接写表）。种子在 app 启动时幂等写入；内容不变不会 bump `version`（ETag 稳定）。
4. **要开 Push**（默认关）：`push_enabled => true` + 非空 `egress_allowlist`（否则所有出站都被拒），需要私网/loopback 目标时在该条目上显式 `allow_private => true`；按需在 `push_tenant_allowlist` 里对租户再收窄。客户端声明的 `authentication.scheme` **必须在 `push_auth_secrets` 里有同名条目**，否则该条投递被跳过（`auth_not_configured`）——不会降级为明文投递。
5. 把 `listeners` 改成 `[#{port => 8081, ref => {a2a, 8081}, num_acceptors => 10, max_connections => 1024}]`（`ip` 默认 `{127,0,0,1}`）再重启。
6. 探活：`curl -sS http://127.0.0.1:8081/health` → `{"status":"ok"}`，不需要凭据。

**`require_auth => false` 只在回环绑定下允许**：boot 时校验所有 listener 的 `ip`，非回环直接 `{error, {insecure_listener, Port, Ip}}`，整个 app 起不来。这是刻意的——与其起一个无认证的任务 API，不如让节点起不来。

**客户端调用形态**：

```sh
curl -sS -X POST http://127.0.0.1:8081/ \
  -H 'Content-Type: application/json' \
  -H 'A2A-Version: 1.0' \
  -H 'Authorization: Bearer <token>' \
  -d '{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{
        "messageId":"m1","role":"ROLE_USER","contextId":"ctx-1",
        "parts":[{"text":"hi"}]}}}'
```

返回 `result.task`（含 `id`/`contextId`/`status.state`/`history`）。`task_auto_complete=true` 时 `status.state` 直接是 `TASK_STATE_COMPLETED`。

- `A2A-Version` **必须带**：缺失时按 `0.3` 读入，而服务端只声明支持 `1.0`，所以缺失会回 `-32009`（HTTP 400）。这是 spec 要求客户端带版本头的直接结果。
- `Content-Type` 必须是 `application/json` 或 `application/a2a+json`，否则 `415`。
- 请求体上限 = `min(max_body_bytes, broker_security.limits.max_message_bytes)`；`Content-Length` 超限时**不读体**直接 `413` + `Connection: close`。
- **Agent Card 发现端点不需要 `A2A-Version`**：`GET /.well-known/agent-card.json` 与 `GET /agents` 走独立的 GET 路由（浏览器/缓存不会带版本头）。它们也不需要凭据，但**匿名身份是默认租户**（`broker_security.default_tenant`，默认 `t0`）——「匿名可读」不等于"跨租户可读"。

**排查**：

- 端口没起来：先看 `listeners` 是不是还是 `[]`；再看日志里有没有 `insecure_listener`（`require_auth=false` + 非回环）。
- 全部请求 `401`：`Authorization: Bearer` 的 token 与 `broker_security.users` 里的 `token` 不一致，或用户表为空（用户表为空时任何凭据都失败）。
- 全部请求 `-32009`：客户端没带 `A2A-Version: 1.0`（或带了 `2.0`）。
- `SendMessage` 回 `-32602`：`params.message` 缺 `messageId`/`role`/`parts`，或某个 Part 不是「恰好一个内容键」（`text`/`raw`/`url`/`data` 选一）。
- `GetTask` 回 `404` + `-32001`：Task id 不存在，**或属于别的租户**（两者故意同码，不暴露存在性）。
- `CancelTask` 回 `400` + `-32002`：Task 已进入终态（`COMPLETED`/`FAILED`/`CANCELED`/`REJECTED`），终态不可变。
- `GetExtendedAgentCard` 回 `400` + `-32007`：该卡没有 `extended_card`。
- `GET /.well-known/agent-card.json` 回 `404 {"error":"agent_card_not_found"}`：当前租户下没有 active 卡。**匿名请求看的是 `default_tenant`**，所以「配了卡但匿名拿不到」通常是卡配在 t1 而匿名是 t0。
- Agent Card 改了但客户端还拿旧的：`If-None-Match` 命中会回 `304`；ETag 由 `version` + 内容哈希组成，所以只有**真改**才会变。`ram_copies` 下重启会让 `version` 从头开始。
- 重启后任务"没了"：先确认 `broker_queue` 的 WAL 目录是同一个（`broker_storage.data_dir`），再看日志里 `a2a_recovery_failed`。A2A 的投影完全来自日志，日志换了目录就等于换了一个节点。
- 重启后任务变 `FAILED` 且带 `history_lost`：创建事件已被 retention 回收。调大 `broker_storage.retention` 或按 §5.1 的估算预留容量。
- `-32601`：方法名不在 A2A 1.0 的方法集里（S9-C 之后 `SendStreamingMessage`/`SubscribeToTask`/Push 四方法都已实现，不再回 `-32601`）。
- **SSE 流没有 `data:` 帧**：`SubscribeToTask` 传的 id 存在但事件都已被 retention 回收（`history_lost` 会先发一帧 `status=failed` 再关流）；或 Task 从未产生过新事件，只看到 `: ping` 心跳。
- **webhook 没收到 POST**：按顺序看——`push_enabled` 是否 `true`；`egress_allowlist` 是否非空且 host 后缀匹配（日志 `{guard_refused, host_not_allowlisted}` / `empty_tenant_allowlist`）；`push_allow_http` 是否允许明文（`https` 不需要）；客户端声明的 `authentication.scheme` 是否在 `push_auth_secrets` 里有同名条目（日志 `{auth_not_configured, not_configured}`——**这是跳过，不是失败投递**）。
- **webhook 收到多次 POST**：按 `push_max_attempts` 的指数退避重试，正常现象；端点幂等靠 `X-A2A-Task-Id` + `X-A2A-Config-Id` + `X-A2A-Nonce` 去重。
- **投递耗尽后消息去哪了**：写进 `$a2a/push/dlq/<tenant>`（租户名替换）。它是普通消息——用任一前端订阅该 destination 即可审计；payload 里有 `taskId`/`configId`/`url`/`attempts`/`reason`。
- 真实请求/响应原文见 `docs/protocol-compatibility.md` §4.14（S9-A）、§4.15（S9-B）与 §4.16（S9-C）。

### 1.4 MCP 前端（默认关闭，S9-D）

`broker_proto_mcp` 是 MCP `2026-07-28` 的前端，形态是**网关**：`server/discover` 与 `subscriptions/listen` 由 Broker 本地回答，其余原语（`tools/*`、`resources/*`、`prompts/*`、`completion/complete`）原样发布到 `$mcp/<method>`，由后端消费并回复。**Broker 不执行工具语义**；`sampling`/`elicitation` 不支持。默认不监听，stdio 也默认关闭。

**配置**（`config/sys.config.src`，出厂值）：

```erlang
{broker_proto_mcp, [
  {listeners, []},                    % 默认零 listener
  {require_auth, true},               % 新面没有历史包袱，失败关闭
  {path, <<"/">>},                    % 单端点（2026-07-28 只接受 POST）
  {max_body_bytes, 1048576},          % 与 max_message_bytes 取 min
  {max_connections, 1024},
  {request_timeout_ms, 30000},        % 一次透传调用的等待上限（超时 -> -32603）
  {features, []},                     % 诚实空：没挂后端就没有能力
  {discover_ttl_ms, 3600000},         % server/discover 的 ttlMs
  {instructions, undefined},          % 可选的自然语言说明
  {allowed_origins, []},              % Origin 白名单（loopback 总是允许）
  {stdio_enabled, false},             % 不抢占 release 的 stdin
  {sse_max_event_bytes, 1048576},     % 单帧上限
  {sse_heartbeat_ms, 15000},          % 空闲 ": ping"
  {sse_max_duration_ms, 600000},      % 一条流的硬上限
  {request_reliability, fsync}        % 请求消息的可靠性档（ADR-007）
]}.
```

**启用顺序**：

1. 在 `broker_security.users` 里给调用方建一条带 `token` 的用户记录；MCP HTTP 只接受 `Authorization: Bearer <token>`（`broker_security` 的不透明 token），`X-API-Key` 也识别。租户由用户记录决定，客户端不能自选。
2. 配 `features`：`[tools, resources, prompts, completions]` 的子集。**没配的 family 一律 `404 + -32601`**（`data.reason="feature not advertised"`）；空列表是诚实的出厂值（`server/discover` 的 `capabilities` 也为空）。
3. 让后端消费 `$mcp/<method>`：消息是普通 `#broker_message{}`（`payload_encoding=json`），payload 是客户端 JSON-RPC 原文，`_meta.unified-mq` 里带 `replyTo`/`requestToken`/`tenantId`；`headers` 里另有 `reply_to`/`tenant_id`/`request_token`。后端把 `{"result":…}` 或 `{"error":{…}}` 发到 `replyTo`；要发进度就在 `_meta.unified-mq.kind` 写 `progress`，要发通知就写 `notification`。
4. 如需按主体限制，配 `broker_security.acl` 的 `publish`（原语调用，resource 是 `$mcp/<method>`）与 `subscribe`（`subscriptions/listen`，resource 是 `$mcp/notify`）规则。**MCP 的 ACL 检查不做租户比较**（`$mcp/*` 是网关自己的命名空间，租户由网关写入），HTTP ACL 拒绝回裸 `403`。
5. 把 `listeners` 改成 `[#{port => 8082, ref => {mcp, 8082}, num_acceptors => 10, max_connections => 1024}]`（`ip` 默认 `{127,0,0,1}`）再重启。`require_auth => false` 只在回环绑定下允许（同 A2A 的 boot 校验）。

**客户端调用形态**（HTTP；三个镜像头都必填）：

```sh
curl -sS -N -X POST http://127.0.0.1:8082/ \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  -H 'MCP-Protocol-Version: 2026-07-28' \
  -H 'Mcp-Method: tools/call' \
  -H 'Mcp-Name: my-tool' \
  -H 'Authorization: Bearer <token>' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{
        "name":"my-tool","arguments":{},
        "_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28",
                 "io.modelcontextprotocol/clientCapabilities":{},
                 "progressToken":"p1"}}}'
```

- `server/discover` 回**单帧** `application/json`；所有透传方法回 `text/event-stream`（进度帧在前，终止帧是带客户端 `id` 的 Response；空闲 `: ping`）。
- `subscriptions/listen` 第一帧固定是 `notifications/subscriptions/acknowledged`；到达 `sse_max_duration_ms` 时先回 `resultType: complete` 再关流。
- **通知 POST**（`notifications/*`）回 `202` 无 body；服务端不回复。

**stdio 部署**：`stdio_enabled => true` 且 `listeners => []`（或保留 HTTP 也行，但同机通常二选一）。协议帧写 `stdout`，**部署必须把 logger 的 `default` handler 指向 `stderr`**，否则日志会污染协议流：

```erlang
%% vm.args / -eval 里（OTP 不允许原地改 type）
logger:remove_handler(default),
ok = logger:add_handler(default, logger_std_h,
                        #{config => #{type => standard_error}}).
```

一行一条 JSON（不得内嵌换行）；EOF 即优雅退出。stdio **没有认证**：身份固定是匿名（默认租户），信任边界是进程访问权。`notifications/cancelled` 按 listen 请求 id 取消订阅子进程。

**排查**：

- 端口没起来：先看 `listeners` 是否为 `[]`，再看日志里有没有 `insecure_listener`。
- 全部 `401`：token 与 `broker_security.users` 不一致，或用户表为空。401 带 `WWW-Authenticate: Bearer realm="mcp"`、无 body。
- 全部 `400 + -32020`：`MCP-Protocol-Version`/`Mcp-Method`/`Mcp-Name` 缺失或与 body 不一致（`Mcp-Name` 只要求在 `tools/call`/`resources/read`/`prompts/get` 上出现）。三个头都**必填**，不是可选。
- `400 + -32602`：body 缺 `_meta.io.modelcontextprotocol/protocolVersion` 或 `clientCapabilities`。
- `400 + -32022`：`supportedVersions` 只声明 `2026-07-28`；`data.supported/requested` 会给出对照。
- `404 + -32601`：方法不存在、`initialize`（无握手）、`sampling`/`elicitation`（明确拒绝），或该方法所属 feature 没配（`data.reason="feature not advertised"`）。
- 客户端拿不到结果、只看到 `: ping`：确认后端消费了 `$mcp/<method>` 并发布到 `replyTo`；`request_timeout_ms` 到点会收到 `-32603` + `data.reason="timeout"`。
- `406`：`Accept` 必须**同时**含 `application/json` 与 `text/event-stream`（或 `*/*`）。`415`：`Content-Type` 必须是 `application/json`。`403`：`Origin` 存在但不在 `allowed_origins` 且不是 loopback。
- stdio 的 stdout 混进日志：按上面的 logger 配置把 `default` handler 换到 `standard_error`；本 app 不会自动改。
- 真实请求/响应原文见 `docs/protocol-compatibility.md` §4.17；**官方 `mcp 2.3.0` 客户端矩阵见 §4.17.9（S9-F 已交付）**。



---

### 1.5 ACP 前端（仅 stdio，默认不跑 agent，S9-E）

`broker_proto_acp` 是 ACP v1 的前端，语义是 **Broker 作 Client**：Broker 启动并扮演一个本地 ACP agent 子进程，主动发 `initialize` / `session/new` / `session/prompt`，只接一个强制回调 `session/request_permission`（交 `acp_policy` 裁决），并处理 Agent 发来的 `session/update`（折叠成 turn 投影写内核）与 `session/cancel`。**仅 stdio**——没有 HTTP/WebSocket listener、没有 `listeners` 配置项。出厂 `agents => []`，即干净启动但**不跑任何 agent**；要跑就显式声明 agent 子进程。

**配置**（`config/sys.config.src`，出厂值）：

```erlang
{broker_proto_acp, [
  %% 空 = 干净启动但不跑 agent；每条是 broker_proto_acp_sup 启动的一个子进程
  {agents, []},
  %% session/request_permission 策略：默认拒绝 + allowlist + 无等待
  {permission_policy, #{
      default      => deny,             %% 未匹配即拒（即使写 allow 也拒，冻结姿态）
      allow        => [],               %% allowlist：#{tool, title}，两轴都须匹配
      timeout_ms   => 30000,            %% ElapsedMs > timeout_ms 判超时拒绝
      notify_dest  => <<"$acp/permission">>  %% 每次决策的审计目的地
  }},
  {supported_protocol_version, 1}       %% 只接受 protocolVersion 1
]}.
```

每个 `agents` 条目是一个子进程 spec：

```erlang
#{name    => my-agent,          %% supervisor child id
  command => "/abs/path/agent", %% 绝对路径、无 shell（spawn_executable 直接起）
  args    => ["--stdio"],        %% argv 尾
  env     => [{"KEY","VALUE"}],  %% 环境变量 allowlist
  cwd     => undefined,          %% 工作目录（缺省继承 broker）
  restart => temporary}          %% 一个崩溃的 agent 永不重启
```

- `command` **必须绝对路径、无 shell**：`acp_port` 用 `spawn_executable` 不经 `/bin/sh`，路径/元字符无法变成命令注入。
- `agents` 非良构 map 列表、或 allowlist 条目命名非 binary 时，**app 启动即拒绝**（`broker_proto_acp_app:start/2`）——misconfig 不该 later 变成不透明的 spawn 失败。
- **无 `require_auth`**：ACP stdio 的信任边界是「谁能启动这个进程」，身份固定为匿名本地身份，与 `broker_proto_mcp` 的 stdio 前端同。agent 由运维静态声明，**绝不由远程请求指定**。

**目的地（数据面，均 `os_buffer`、经 `broker_router_hash:route/3` + `broker_queue:append/3`）**：

| 目的地 | 承载 |
|---|---|
| `$acp/in/<agent>` | `session/prompt` 请求（`sessionId` + prompt content blocks） |
| `$acp/session/<sessionId>` | turn 投影（`stopReason`、`counts`、`updates` 全文） |
| `$acp/permission` | 每次权限裁决的审计（请求上下文 + `decision` + 匹配到的 allowlist 条目） |

**prompt 生命周期**：调用方把 `session/prompt` 请求体发到 `$acp/in/<agent>`；该 agent 的瞬态读者（`broker_queue:subscribe/2` + `read_from/3`，无 SubRef、无 retention pin，承 ADR-025 §D7）按 **destination 过滤**后回读——只处理 `in/<agent>`，绝不把自身发布的 `$acp/session/*` / `$acp/permission` 回读成 prompt（否则自激循环）。`prompt/3` 写完即返回，结果异步从 `$acp/session/<id>` 的 turn 投影（`stopReason`）送达。

**权限策略（`acp_policy`）**：`session/request_permission` 到达时按顺序：allowlist 精确匹配（`toolCall.kind` + `toolCall.title` 两轴都须命中，`any` 通配、不做子串/正则）→ 超时拒绝（`ElapsedMs > timeout_ms`，等于不算超时）→ 默认拒绝（即使 `default => allow` 也拒）。授权选项优先 `allow_once`、其次 `allow_always`、否则请求带的第一个 `optionId`。拒绝 → `outcome=cancelled`、会话置 `gone`、turn `stopReason=refusal`。**无论授权还是拒绝，`$acp/permission` 都写一条**（transient/os_buffer，写失败只 `logger:error`，绝不阻塞权限回合）。

**不支持的方法**：`fs/*`、`terminal/*`、`elicitation/*`（`session/request_escalation`）一律回 `-32601`（`data.reason="capability not advertised"`），**但保持会话**（不因单个未支持能力销毁已协商会话）。Broker 作为 Client 不代理文件/终端/提权副作用——`clientCapabilities` 恒为空 `{}`，`_meta.unified-mq` 注明 `fs/terminal/elicitation=false`。

**排查**：

- agent 没起来 / 启动即拒绝：查 `agents` 每条是否良构 map、`command` 是否绝对路径且可执行；启动失败会在日志里留 `failed_to_start_child` / `transport_open_failed`。
- 握手后立刻 `stop=unsupported_protocol_version`：agent 回的 `protocolVersion` 不是 `supported_protocol_version`（默认 1）；Broker **不发** `session/new`。
- 权限回合一直等到超时：agent 发 `session/request_permission` 但 `allow` 空且 `default => deny`；调大 `timeout_ms` 或往 allowlist 加 `#{tool, title}`。
- prompt 无响应：确认调用方发到了 `$acp/in/<agent>`（不是别的目的地），且该 agent 的瞬态读者订阅已成功（同分区，读者在 `session/new` 回复 cast 之后才装订阅，调用方需在握手完成后再发）。
- agent 崩溃：`restart => temporary` 不重启；日志会有 `agent_exited` + exit_status。重启 agent 由运维在编排层做。
- 真实六场景（handshake / plain / permission-allow / fs-reject / cancel / permission-deny）+ 11 帧 client→agent 原文见 `docs/protocol-compatibility.md` §4.18.5；**官方 `agent-client-protocol 1.0.0` Agent 侧证据（S9-F 已交付）见 §4.18.8**。

### 1.6 WebRTC 信令前端（WSS，默认关闭，S10-A + S10-B）

`broker_proto_webrtc` 是 WebRTC 的**信令接入前端**（**信令面**：房间、事件转发；**媒体面不做**）：WSS 握手、子协议协商、认证窗口、保活、帧上限、房间注册表、五类事件、`to` 进程直投、房间隔离与 ACL。复用 `broker_ws` 的 `ws_handshake` / `ws_frame`（不写第二份 RFC 6455），**不碰消息内核**（ADR-028：不产生 `#broker_message{}`、不调 `broker_queue` / `broker_router`）。出厂 `listeners => []`，装配进 release 但**零 socket**——`application:ensure_all_started(broker_proto_webrtc)` 后监督树下只有一个 `webrtc_room_registry`（房间分片，全在内存），`webrtc_room_registry:rooms() → []`。

**配置**（出厂值在 `broker_proto_webrtc.app.src`，`config/sys.config.src` 里没有这一段，要开就自己加）：

```erlang
{broker_proto_webrtc, [
  {listeners,       []},              %% 空 = 不监听；要开就填一条 spec（示例端口 8084）
  {require_auth,    true},            %% 本 app 自己的开关，不是 broker_security.require_auth
  {subprotocols,    [<<"webrtc.v1">>]},
  {handshake_read_timeout_ms, 5000},  %% Upgrade 前 HTTP 请求头总读窗口；超时直接关 socket，无 WS close 帧
  {auth_timeout_ms, 5000},            %% 握手完成后必须在此窗口内认证，超时 close 1008
  {idle_timeout_ms, 60000},           %% 已认证后空闲窗口，超时 close 1001；infinity = 不起计时器
  {binary_frames,   reject},          %% reject -> close 1003；ignore -> 丢帧并保持连接
  {max_frame_bytes, 262144},          %% 超限 close 1009
  {max_connections, 1024},            %% 每 listener 的 ranch 上限（代码兜底，app.src 未声明；可由 spec 覆盖）
  {max_peers_per_room, 2},            %% 每房间成员上限（代码兜底，app.src 未声明）；超额 close 1008
  {room_shards,     undefined}        %% 房间分片数；undefined = schedulers_online。改值必须重启
]}.
```

listener spec 形状：`#{port => 8084, ip => {127,0,0,1}, num_acceptors => 10, max_connections => 1024}`（另可给 `ref`，缺省 `{webrtc, Port}`；`ip` 缺省 `{127,0,0,1}`；TLS 走 `broker_security.tls` 的同一份证书，无按 listener 覆盖）。

- **房间来自 URL 路径**（R-T1）：`GET /websocket/<room>`，只接受两段；其它形状（缺房间、多段、无 `/websocket`）→ **HTTP 400 不升级**。同一个 room 字符串就是同一个房间。
- **`require_auth => false` 只在全部 listener 都绑回环时被接受**，否则 app 起不来（`{error, {insecure_listener, Port, Ip}}`）。该模式下握手完成即主动下发一条 `authenticated`（客户端要拿 `peer_id`），随后直接进活跃态——这是给单机开发用的，不是安全边界。
- **`require_auth` 不是布尔值的典型事故**：从 `broker_security` 抄来 `require_auth`（那是**协议名列表**，出厂 `[]`）会让装配好的 release 一启动就 `{error, {invalid_require_auth, []}}`。
- 认证帧是 JSON 文本 `{"event":"authenticate","data":{"username":U,"password":P}}`，走 `broker_security:authenticate_conn/1`，与其余六协议**同一张 `users` 表**；`peer_id` 由服务端铸造（`base64(strong_rand_bytes(10))`，16 字符），客户端不能指定。
- 缺子协议 / 子协议不在白名单 → **HTTP 400 不升级**。

**信令语义（S10-B）**：

- **五类服务器事件**（设计 §2.3，冻结）：`authenticated`（带 `peer_id`）、`joined` / `left`（带 `username` + `peer_id`）、`unauthorized` / `invalid_message`（**无 `data`**）。全部是 text 帧。
- **广播集合**（R-S3）：`joined` 只发给**加入前已有**的成员（加入者自己不收）；`left` 发给**剩余**成员（离开者不收）。`authenticated`/`unauthorized`/`invalid_message` 只回请求者。
- **`to` 转发**（R-X4）：客户端发 `{"event":...,"to":"<peer_id>","data":{...}}`，服务端解析同房间的 `to` 并原样转发（追加/覆盖 `from`、**保留 `to`**、`event`/`data` 不改写）。**未知 `peer_id` 与「另一房间的 `peer_id`」都回同一条 `invalid_message`**（防止被当作 peer 存在性预言机），连接保持可用。
- **ACL**：join 与 relay 共用主体 `#{action => signal, tenant_id, destination => "$webrtc/room/<room>"}`；**join 被拒 → `unauthorized` + close 1008**（客户端拿不到用不了的 `peer_id`），**relay 被拒 → `invalid_message`**（连接保持）。由于共用主体，ACL 只能对整个房间允许/拒绝，不能拆 join/relay。
- **人数上限**：`max_peers_per_room` 默认 **2**（首期 1:1）；超额 → `invalid_message` + close 1008。
- **断线清理**（R-C2）：正常断开走 `terminate/2` → `leave` → `left` 扇出；进程被 `kill` 时靠分片 `monitor` 兜底（`left` 恰一次）；分片重启后由 30 s `sweep` 清残留。

**排查**：

- 连不上：先确认 `listeners` 非空且端口未被占用（`eaddrinuse` 会让整个 app 起不来，与其它 ranch listener 一致）。
- 升级被拒（400）：客户端没带 `Sec-WebSocket-Protocol: webrtc.v1`，或带了白名单外的值；或路径不是 `/websocket/<room>` 两段。
- Upgrade 请求头被无 close 帧地断开：`handshake_read_timeout_ms`（默认 `5000` ms）总窗口已从 TCP/TLS 握手完成后开始计时；部分字节或逐字节慢发不会续期，完整 `\r\n\r\n` 到达才撤销。超时只关底层 socket，Ranch 连接槽随连接进程正常退出释放。
- 握手成功后立刻断开（close 1008）：`auth_timeout_ms` 内没有发 `authenticate`，或发了别的帧；也可能是 join 被 ACL 拒（回的是 `unauthorized` 而不是 `invalid_message`）。
- 认证一直 `{"event":"unauthorized"}`：`broker_security.users` 里没有该用户名/密码对，**连接会保持**可以重试；看看是不是把 `broker_security.require_auth` 当成了本 app 的开关。
- 回 `{"event":"invalid_message"}`：`to` 指向的 `peer_id` 不在本房间、`to` 为空、缺 `event`、relay 被 ACL 拒，或房间已满（close 1008）——都是连接层拒绝，不是崩溃；连接保持可用（房间满与 join 被拒除外）。
- 房间满 close 1008：`max_peers_per_room`（默认 2）到了；首期按 1:1 设计，多人房间是 P2。
- 空闲被 close 1001：`idle_timeout_ms` 到了；客户端要按周期发文本 `ping` 保活（服务端回文本 `pong`，同房间 peer 的信令也算活动）。

**日志（S10-D D.4，结构化脱敏）**：`webrtc_conn` 发 `?LOG_INFO`——`authenticated`（`room`/`peer_id`/`username`）、`auth_refused`（带粗粒度 `reason`：`bad_credentials`/`acl_denied`/`{join_refused,_}`）、`relay`（`room`/`from`/`bytes`，**永不记 `data`**）、`signal_refused`、`disconnect`（`room`/`peer_id`/`code`）。排查认证失败看 `auth_refused` 的 `reason`；排查信令量看 `relay` 的 `bytes`。**口令 / SDP / candidate 绝不进日志**（R-X6）。`broker_metrics` 未为这些路径加键（ADR-016 冻结键集不扩容）。

### 1.7 ICE 辅助服务（STUN / TURN，默认关闭，S10-C）

`broker_ice` 是 WebRTC 的 **ICE 辅助服务**：STUN Binding（给浏览器拿 `srflx` 候选）+ TURN over UDP（中继）。**与信令面互不依赖**（ADR-029 §D1）——`broker_proto_webrtc` 不开也不影响它，反之亦然。出厂 `enabled => false`：app 随 release 装配，但 `config/0` 直接返回 `#{enabled => false}`，**不 bind 任何 socket、不起任何进程**（`supervisor:which_children(broker_ice_sup) → []`）。

**配置**（出厂值在 `broker_ice.app.src`，`config/sys.config.src` 里没有这一段，要开就自己加）：

```erlang
{broker_ice, [
  {enabled,          true},                    %% 出厂 false；true 才会走下面四项校验
  {port,             3478},                    %% STUN + TURN 的 UDP 监听端口
  {turn_ip,          {192,0,2,10}},            %% 必填：写进 XOR-RELAYED-ADDRESS 的地址
  {hostname,         undefined},               %% 仅当 turn_ip 缺失时用来解析 A 记录
  {realm,            <<"unified-mq">>},        %% 必填：参与长期凭据密钥派生
  {nonce_secret,     undefined},               %% undefined = 每 boot 随机 32 字节
  {relay_port_range, {49152, 65535}},          %% 可配窄区间，如 {49200, 49300}
  {max_allocations,  1024},                    %% 超出 -> 486
  {allocation_lifetime_s, 600},                %% 客户端请求的 lifetime 被 clamp 到此值
  {max_permissions_per_allocation, 16},        %% 超出 -> 508
  {max_channels_per_allocation,    16},        %% 超出 -> 508
  {recbuf_bytes,     262144}                   %% socket 收发缓冲
]}.
```

**四项启动期显式失败**（不会带病启动，配置错了就是起不来）：

| 条件 | 错误 |
|---|---|
| `turn_ip` 缺失，且 `hostname` 也没配或解析不出 A 记录 | `{missing_config, turn_ip}` / `{turn_ip_unresolved, Host}` |
| `turn_ip` 不是 IPv4 四元组（IPv6 首期不做，R-I6） | `{invalid_turn_ip, V}` |
| `relay_port_range` 越出 `49152-65535`，或 `Min > Max`，或不是二元组 | `{invalid_relay_port_range, {Min, Max}}` |
| `realm` 缺失/非 binary/空；或显式配置了 `nonce_secret` 但不足 16 字节 | `{missing_config, realm}` / `{invalid_realm, V}` / `{invalid_nonce_secret, V}` |

`enabled => false` 时**不做上面任何一项校验**——禁用状态的 app 不该要求一个它用不到的 realm。

**防火墙**（ADR-029 §D2 / §D6）。只开 UDP，且**两段都要开**：

| 端口 | 传输 | 方向 | 说明 |
|---|---|---|---|
| 3478 | UDP | 入站 + 出站 | STUN Binding 与 TURN 控制面（`Allocate`/`Refresh`/`CreatePermission`/`ChannelBind`），也是 TURN 响应的源端口 |
| `relay_port_range` | UDP | 入站 + 出站 | TURN 中继端口。默认整段 `49152-65535`；收敛到窄区间（如 `{49200, 49300}`）能显著缩小暴露面，但**同时会降低可并发的 allocation 数**（每条 allocation 占一个端口） |

- **不要**为 TURN 开 5349 或 3478/TCP：这两个形态首期不做，开了也不会有服务响应（`REQUESTED-TRANSPORT ≠ 17` 回 442）。
- `recbuf_bytes` 默认 262144（高于内核 128 KB 默认值）；高并发 allocation 时按实际吞吐再调，单向丢包优先查这里与内核 `net.core.rmem_max`。
- **`turn_ip` 必须是客户端能路由到的地址**，不是 `0.0.0.0`，也不是只在容器内部可见的地址。写错的表现是「TURN 分配成功但媒体不通」——这是本模块宁可启动失败也不静默兜底的原因。

**浏览器侧 `iceServers`**：

```js
const pc = new RTCPeerConnection({
  iceServers: [
    { urls: "stun:broker.example.com:3478" },
    { urls: "turn:broker.example.com:3478",
      username: "alice", credential: "alicepw" }   // 与 broker_security.users 同一张表
  ],
  // 强制走中继（验证 TURN 是否真的通）：iceTransportPolicy: "relay"
});
```

- **凭据与信令同账号**（R-I3）：`broker_security.users` 里的 `password` 直接作为 TURN 长期凭据的口令；服务端派生 `key = MD5(username ":" realm ":" password)`。**没有单独的 TURN 用户表，也不引入 KMS**。
- **凭据轮换**：改用户记录 + 客户端 `Refresh` 重认证即生效（`key` 在每次认证的请求上重新派生，不缓存）。已经建立的 allocation 在轮换后不会主动断开——它下一次 `Refresh` 会带上新口令。
- `realm` 一旦上线就**不要改**：改了等于让所有客户端手里的口令全部失效（同一口令派生出不同 key）。真要改，按「停机 + 通知客户端换配置」处理。

**排查**：

- 客户端完全拿不到 `srflx`：先 `ss -lunp | grep 3478` 确认端口真的在听；再确认防火墙放行了 3478/**UDP**（不是 TCP）。
- Binding 通、TURN `Allocate` 失败：看错误码。`401` 是正常的挑战（客户端会带凭据重试）；连续 `401` 说明口令错或 `realm` 与客户端配置不一致（realm 不符回 `441`）；`486` 是 `max_allocations` 到了；`508` 是 relay 端口段被别的进程占着或太窄。
- `Allocate` 成功但媒体不通：`turn_ip` 写错（最常见），或 `relay_port_range` 没在防火墙上放行——客户端拿到 relay 候选却连不上。
- allocation 自己消失（`Refresh` 得到 `437`）：进程是 `temporary`，随崩溃/过期消失，不会自动重建（这是 ADR-029 §D4 的既定语义，客户端应重新 `Allocate`）；`allocation_lifetime_s`（默认 600 s）到期而客户端没 `Refresh` 也会这样。
- `enabled => false` 时 `broker_ice_udp` 未注册、3478 不被占用——这是出厂状态，不是故障。要确认当前是否开着：`whereis(broker_ice_udp)`，或 `broker_ice_udp:allocations/0` 看快照（`#{client, relay_port, username}`，**不含口令**）。

**日志（S10-D D.4，生命周期）**：`turn_allocation` 发两条 `?LOG_INFO`——`allocated`（`client` 5-tuple + `relay_port` + `username`）与 `released`（同上 + 粗粒度 `reason`：`normal`/`shutdown`/`abnormal`）。**永不记 key / 口令**（key 只在进程状态里）。排查 allocation 为何消失看 `released` 的 `reason`；排查建立速率看 `allocated` 的频率。`turn_auth` 仍是零 `logger` 调用（认证失败照旧纯状态转移）。

### 1.8 CoAP / coaps（UDP 5683 明文 · 5684 DTLS：PSK 或证书/mTLS · OSCORE，默认关闭，S11-A/B/C/D/E）

`broker_proto_coap` 是 CoAP（RFC 7252）的 UDP 前端，同一 app 提供三个方向：**明文 UDP**（S11-A，5683）、**`coaps`（DTLS 1.2 / PSK 或证书，S11-C/D，建议 5684）**、以及**OSCORE 端到端保护**（S11-E，RFC 8613，可单独跑在明文 UDP 上，也可叠在 DTLS 之上）。资源路径**就是** `broker_router` 的 destination，没有第二套命名空间；`/.well-known/core` 由 retain / router / event 自动汇聚。出厂 `enabled => false` **零 socket**，装配进 release 但 `listeners => []` 时不开任何端口。

**配置**（出厂值在 `broker_proto_coap.app.src`；`config/sys.config.src` 里**没有这一段**，要开就自己加，最小形态是 `{enabled, true}, {listeners, [#{port => 5683}]}`）：

```erlang
{broker_proto_coap, [
  {enabled, false},
  %% 明文 UDP listener；coaps listener 见下。port => 0 由内核分配。
  {listeners, [#{port => 5683},                          %% 明文
                #{port => 5684, transport => dtls}]},     %% coaps：DTLS（PSK 或证书/mTLS）
  {max_message_bytes, 65535},
  {dedup_window_ms, 247000},                              %% RFC 7252 §4.8.2 EXCHANGE_LIFETIME
  {max_dedup_entries, 4096},
  {max_requests_per_second, 100},                         %% 每端点令牌桶（放大防御）
  {max_endpoints, 4096},                                 %% 新来源上限，满了拒绝新桶而非驱逐
  {block_size, 1024},                                     %% 未被消费：块大小完全由客户端 block2 的 ReqSize 决定（Block1 用客户端 SZX）
  {max_block1_bytes, 262144},                             %% 每端点 Block1 重组缓冲上限
  {resources, []},                                        %% 静态资源（保留态自动通告）
  {recbuf_bytes, 65536},
  %% Observe（RFC 7641，S11-B）
  {max_observes, 4096},
  {observe_ack_timeout_ms, 2000},
  {observe_max_retrans, 3},
  {observe_max_age_s, 30},
  %% DTLS（S11-C）
  {dtls_transport_accept_timeout_ms, 1000},               %% accept 超时
  {dtls_handshake_timeout_ms, 2000},                      %% 握手超时
  {max_dtls_sessions, 1024},                              %% DTLS 会话表上限
  {dtls_max_sessions_per_principal, 16},                  %% 每身份会话上限
  %% OSCORE（S11-E，RFC 8613）
  {oscore_replay_mode, durable},                          %% durable | memory（memory 重启后旧 PIV 可重放，默认不选）
  {data_dir, "data"},                                     %% 重放窗口落在 <data_dir>/oscore/
  {oscore_flush_ms, 1000},                                %% 定时刷盘上界
  {oscore_flush_advances, 64}                             %% 每 N 次前进写一次；=1 每请求 fsync（高保证）
]}.
```

OSCORE 的**上下文与密钥**不在上面这段 app env 里——它们在 `broker_security.users` 的每条用户记录的 `oscore` 子 map 里（`master_secret` / `master_salt` / `id_context` / `local_id` / `peer_id` / `replay_window`），因为一个 `users` 条目就是一个主体，OSCORE 上下文是主体的属性：

```erlang
{broker_security, [
  {users, [
    {<<"sensor-1">>, #{password => <<"unused-for-oscore">>,
       oscore => #{master_secret => <<"0102030405060708090a0b0c0d0e0f10">>,
                   master_salt   => <<"9e7ca92223786340">>,
                   id_context    => <<"">>,
                   local_id      => <<"01">>,          %% 服务端自己的 sender id（hex 字符串）
                   peer_id       => <<"07">>,          %% 客户端 sender id（hex 字符串，与 local_id 互换）
                   replay_window => 32}}}
  ]}
]}.
```

- **生成密钥**：`master_secret` 必须是 **16 字节（32 个 hex 字符）**；用 `openssl rand -hex 16` 生成。**只允许显式配置**——缺失或长度不对直接启动失败（`{error, {oscore_config, {bad_length, master_secret, _}}}`），不会从 `password` 派生（RFC 8613 §12.3 的熵要求）。`master_salt` 同理（8 字节 / 16 hex），`local_id` / `peer_id` / `id_context` 全部是 **hex 字符串**（裸二进制被拒，`{bad_hex, local_id}`）。
- **`local_id` 与 `peer_id` 最容易配反**：`local_id` 是**服务端**自己的 sender id，`peer_id` 是**客户端**的。客户端的上下文里两者正好互换——客户端把 `local_id` 设成服务端的 `peer_id`、把 `peer_id` 设成服务端的 `local_id`。配反的后果是**每一帧都解保护失败（4.01）**，客户端看起来「密钥错了」，其实是 sender id 反了。这是唯一需要跨两端对齐的两处之一（另一处是 `master_secret`/`master_salt`/`id_context` 三件套必须完全一致）。
- **`id_context` 可以共享**：多个设备可以用同一个 `master_secret` + `master_salt`，靠不同的 `peer_id`（sender id）区分——这样轮换一台设备的密钥不必动全部。想彻底隔离就每个用户一份独立的 `master_secret`。

- **两个方向由 listener spec 决定**：`listeners` 里一条 spec 就是一个 socket，`transport => dtls` 的走 DTLS、其余走明文 UDP。想只开明文、只开 coaps、或都开都行；**默认 `[]` 一个都不开**。
- **`coaps` 的 PSK 来自 `users` 表，realm 绑定**：`broker_security:psk_for_identity/1` 对 identity 查 `users` 的 `password`，派生 `SHA-256("unifiedmq-coaps-psk" ‖0‖ identity ‖0‖ realm ‖0‖ password)`（域分隔，含 0 分隔符防拼接歧义）。**realm 取自 `broker_security.coaps.realm`（默认 `<<"unifiedmq">>`，与 `broker_security.tls` 那份证书配置完全无关）**；realm 一旦上线不要改——改了等于让所有客户端手里的 PSK 失效（realm 是 key 的一部分）。
- **`require_auth` 对两个方向分别校验**（`broker_proto_coap_app:guard/0`）：`coap`（明文）**不可能携带凭据**，出现在 `require_auth` 里直接启动失败 `{error, {require_auth_unsupported, coap}}`；`coaps` 要求认证时，**所有** enabled listener 必须都是 DTLS，否则 `{error, {require_auth_needs_dtls, coaps}}`。想强制认证就只开 coaps、并把 `coaps` 放进 `broker_security.require_auth`。
- **PSK 或证书/mTLS 二选一（按配置自动分叉，S11-D）**：`broker_security.tls` 配了服务器证书（`enabled => true` + `certfile` + `keyfile`）时 `coaps` 走 cert/mTLS——复用与 MQTT/WSS **同一份**证书与 CA，客户端证书 subject CN 作为 username 查 `users` 表（`principal = CN`、`tenant = tenant_id(CN)`），`verify_peer` + `fail_if_no_peer_cert` 控制是否强制 mTLS；否则（`tls` 未启用 / 无证书）走现有 PSK。`broker_security.coaps.credential_mode => auto | psk | cert`（默认 `auto`）可显式钉死模式——例如 MQTT 开 TLS 但想 `coaps` 留 PSK 就设 `psk`。`verify_none` 为加密-only（无客户端身份、`principal = undefined`、ACL 无法拒绝，与明文 UDP 同口径）。**不默认自签**：生产走既有 CA 链。CoAP over TCP/WebSocket **仍不做**（ADR-031 非目标）。
- **OSCORE 是独立的安全姿态（S11-E，RFC 8613）**：每条 listener spec 加 `oscore => disabled | optional | required`（**默认 `disabled`**）——`disabled` 的监听器对带 OSCORE option（9，关键选项）的报文回 **4.02**（不假装能忽略它）；`optional` 同时接受保护与明文；`required` **拒绝一切未保护的报文**（含 `/.well-known/core`，回 4.01）。与 DTLS **正交**：`transport => udp` + `oscore => required` 是「纯应用层保护」，`transport => dtls` + `oscore => required` 是「DTLS 先握手、OSCORE 再端到端」两层。一旦有 listener 是 `optional | required`，app 启动时会先起**一个** `coap_oscore_store`（单进程，持有全部上下文与重放窗口、负责 fsync）。
- **重放窗口是唯一持久状态**：接收方向的窗口写在 `<data_dir>/oscore/<user>.<kid>.window`（默认 `data/oscore/`）。**删掉这个文件 = 该上下文的窗口清零 = 旧 PIV 在重启后可能被重放**；窗口文件损坏则**上下文不可用**（fail-closed，回 4.01，不会当新窗口放行）。**nonce 唯一性 ⇔ 同一 `(kid, PIV)` 至多被接受一次；崩溃最多丢 `oscore_flush_advances - 1` 次前进**——默认 64，即崩溃前最多 63 个已接受 PIV 可能重放；要一条都不丢就设 `oscore_flush_advances => 1`（每请求一次 fsync，吞吐降到约 390 req/s，见容量报告）。`oscore_replay_mode => memory` **重启后任一旧 PIV 可被重放，默认不选**（只有 `durable` 写盘）。
- **轮换 `master_secret`**：换钥需要客户端与服务端**同步**换成新的 `master_secret`/`master_salt`/`local_id`/`peer_id`，并删掉该用户旧的窗口文件（否则旧窗口对不上新上下文）。**没有**在线轮换 API、没有 KMS 集成；`master_secret` 泄露时应视为该 `(id_context, peer_id)` 下的历史流量全部失守，换钥后旧密文不再可解（因为 nonce 由 PIV 派生，换钥不重放 PIV）。
- **错误应答一律明文、不带 OSCORE option**（RFC 8613 §6）：4.02（option 9 不被 `disabled` 监听器理解 / 非规范内部报文 / 关键选项无法处理）、4.01（未知上下文 / 解密失败 / 内部带 OSCORE option / 重放 / 上下文不可用 / 主体不在 `users` / `required` 下收到明文）、5.03（主体 ACL 拒绝）全部**不加密**——失败应答不能依赖一个调用方可能已经丢失的上下文。排查时看到「带 OSCORE 的请求回了一个明文 4.01」是**预期行为**，不是配置错误。
- **v1 不叠加 OSCORE 与 Observe / Block-wise**：**OSCORE + Observe/Block-wise v1 不叠加；`required` 部署没有通知能力，大于单数据报的表示无法分块读取**。Inner Observe 被忽略（响应不带 Observe，不注册），Inner Block1/Block2 回 4.02，Outer Block1/Block2 与 Size1/Size2 透传/忽略，Proxy-* 回 4.02。需要推送或大表示读回的部署，请把 `Observe`/`Block2` 放在**明文 / DTLS** listener 上做（那些 listener 不受本条限制），而不是 `required` 的纯 OSCORE 端口。group OSCORE、附录 B.1.2 Echo、OSCORE over TCP、AES-CCM 以外的 COSE 算法均不做。
- **Block1 与 Block2 均已支持（2026-11-20 更新）**：请求方向按 RFC 7959 分块重组（流键优先 `Request-Tag`、缺省 token；`2.31` 回**收到的**块号）。**响应方向支持 Block2 分块**：GET 带 `block2:{Num,_,ReqSize}` 时按客户端请求的块大小切片回送，末块 `More=false`；块大小完全由客户端 `ReqSize` 决定。**不带 `block2` 的 GET 行为不变**——整条响应一个数据报发出，此时真实客户端（libcoap v4.3.5，默认接收 PDU 1500 B）仍会丢弃超过约 1.1 KB 的响应（`coap_pdu_resize: pdu too big`），这是**非分块客户端的**限制，不是服务端上限：`max_message_bytes`（65535）也不是。**要想读回 >1.1 KB 的 retained 表示，请让客户端带 `block2` 选项**。**仍不做**：跨块响应缓存/重传（每块是当前 retained 状态的自包含投影）、Observe 通知的分块推送（通知仍是单数据报）。Block1 实测证据见 `test/protocol-compatibility/s11c/libcoap/`；Block2 见 `apps/broker_proto_coap/test/coap_block2_SUITE.erl`。
- **串行握手是硬约束，不是可调旋钮**：PSK identity 只能被同步 `user_lookup_fun` 观察到，并发握手会串身份，因此 DTLS acceptor **单进程串行**跑 `accept → handshake → drain identity → offer → controlling_process → 移交`。代价是**握手速率约 41 次/秒**（p50 ~22 ms）——**冷启动时大批设备必须错峰上线**（见下「排查」与容量报告）。
- **会话有界**：DTLS 会话表（`{IP,Port}` → socket）与每主体计数（`principal`/`tenant` → 会话数）都是**硬上限**（`max_dtls_sessions` / `dtls_max_sessions_per_principal`），超限拒绝新会话而非驱逐；关闭即释放（`terminate` 先关 listen socket 再关每条 peer）。九张运行期表里，随 peer 存活而存在的那**六张**（`peers`/`socks`/`idents`/`principal_sessions`/`observes`/`pending`）在关闭后归零（`dtls_close_cleans_up` 断言），其余三张（`dedup`/`endpoints`/`block1`）由 1 s tick 清扫。
- **未知身份不发 TLS alert，回诱饵密钥**：实测未知 identity 的 alert 在 20–200 ms 返回、「用户存在+口令错」走 Finished 校验失败 → 客户端 3 s 超时，二者可区分 ⇒ 用户名枚举 oracle。故未知 / 错口令统一回诱饵密钥 `SHA-256("unifiedmq-coaps-psk-decoy" ‖0‖ 每 listener 随机 32 字节 ‖0‖ Identity)`，让两条错误路径**不可区分**。**诱饵是缓解不是证明**（`docs/security.md` §12.6）。
- **明文 UDP 端点无身份**：明文 listener 上 `principal` 恒 `undefined`，ACL 只在 `acl => allow` 下放行；要真正的身份/ACL 就走 coaps。`max_requests_per_second`（默认 100）对明文与 coaps 都按端点 `{IP,Port}` 计——**注意先抬高它再压测**，否则失败会恰好从第 100 个请求开始、每 4 个失败 1 个，极易误判。

**防火墙**：只开 UDP。明文 5683 与 coaps 5684 按需放行；`ss -lunp | grep 5683` / `grep 5684` 确认在听。coaps 的握手与重传走同一 UDP 端口。

**指标**：CoAP 不写专属指标（ADR-016 冻结键集），只 inc 既有 `bytes_in` / `frame_decode_errors` / `protocol_errors`；DTLS 握手超时、会话上限拒绝、**OSCORE 解密失败/重放拒绝**目前**都没有独立计数**——排查主要看进程存活与 `logger`。容量/延迟以 `docs/benchmarks/2026-11-16-s11c-dtls-capacity.md`（DTLS：握手 41/s、RTT p50 347µs / p95 447µs、稳态 ~4.4k req/s 零错误、DTLS ≈ 明文 1.8×）与 `docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`（OSCORE：RTT ≈ 明文 2.3×、单 listener ~1.9k req/s 见顶、`flush_advances=1` ≈ 390 req/s）为准。

**排查**：
- 客户端连不上先确认是 **UDP** 且端口对得上（5683 明文 / 5684 coaps）；TCP 连必然超时。coaps 握手失败先查 identity 是否在 `users` 表、realm 是否与客户端一致。
- **冷启动大批设备同时上线，只有少数握手成功**：这是串行握手 ~41/s 的硬上界 + DTLS 客户端重传退避（1/3/7/15 s）叠加的表现，**不是故障**。让客户端错峰（≥150 ms）上线即可全成功；容量报告 §3.5 有对照数据。
- `require_auth` 配了 `coap`（明文）导致 app 拒绝启动：把 `coap` 从 `require_auth` 移除，或改用只开 coaps 的方向。
- DTLS 握手后立刻断、且日志有移交相关错误：检查 `dtls_handshake_timeout_ms`（默认 2000）是否够客户端完成；`{active,N}` 只能在移交后 arm，非 owner 调用返回 `ok` 但会静默错投（内部约束，一般无需运维介入）。
- **OSCORE 请求全回 4.01**：先查两端 `master_secret`/`master_salt`/`id_context` 是否完全一致，再查 **`local_id`/`peer_id` 是否配反**（客户端两者与服务端互换）——这是最常见的原因。若只有某个用户失败，查它的窗口文件 `<data_dir>/oscore/<user>.<kid>.window` 是否损坏（损坏即 fail-closed）；删掉它等于把该用户窗口清零（旧 PIV 可能重放）。
- **OSCORE 请求回 4.02**：该 listener 的 `oscore => disabled`（默认），收到带 option 9 的报文一律 4.02——要么把该 listener 改成 `optional`/`required`，要么让客户端别发 OSCORE。若 4.02 来自「关键选项无法处理」，检查客户端是否发了 Proxy-* / Inner Block 之类 v1 不支持的选项。
- **`required` 的端口收不到通知、读不回大表示**：这是 v1 已知功能缺口（OSCORE + Observe/Block-wise 不叠加），不是故障。需要推送或大表示请改用带 Observe/Block2 的明文或 DTLS listener。
- 压测吞吐数字异常低：确认已把 `max_requests_per_second` 抬高（默认 100），否则请求在第 100 个处被静默拒绝。OSCORE 单 listener 约 1.9k req/s 见顶（单进程串行 + 单 store 进程），`oscore_flush_advances=1` 约 390 req/s，均属预期。

---

## 2. 管理 API

Base URL：`http://127.0.0.1:8090`。设置 token 后，除健康检查外都需要：

```
Authorization: Bearer <token>
```

（也接受 `X-Admin-Token: <token>`。）

| 方法 | 路径 | 用途 |
|---|---|---|
| GET | `/healthz` | 存活：进程在即 200，永远不鉴权，**drain 期间也是 200** |
| GET | `/readyz` | 就绪：`draining`/`down` 时 503（`status` 为 drain 状态），否则按必需 app 判 200/503 |
| GET | `/metrics` | Prometheus 文本（封闭 key 集合） |
| GET | `/api/v1/status` | 节点、版本、分区、retention、集群、指标快照 |
| GET | `/api/v1/node` | 节点视图（S12-A）：`state`、`ready`、连接数、本节点拥有分区——外部 LB 消费的契约 |
| POST | `/api/v1/drain` | 摘流：挂起本节点全部 ranch listener，**不断开在用连接**（ADR-032 D2） |
| POST | `/api/v1/undrain` | 恢复接收新连接 |
| GET | `/api/v1/config` | 脱敏配置快照 + SHA-256 |
| GET | `/api/v1/version` | release/OTP/数据格式/配置版本 |
| GET | `/api/v1/sbom` | CycloneDX 1.5 SBOM：本节点实际加载的组件名+版本（无 hashes/许可证/传递依赖） |
| GET | `/api/v1/grafana-dashboard` | Grafana dashboard JSON（可视化全部 72 个闭合指标），可 `curl > dashboard.json` 导入 |
| GET | `/api/v1/backups` | 备份清单（名称、字节、mtime） |
| POST | `/api/v1/backup` | 创建一次热备份 |
| POST | `/api/v1/tls/reload` | 清 `ssl` PEM 缓存，轮换证书 |
| POST | `/api/v1/revoke` | 吊销 principal（body `principal`、可选 `ttl_ms`），立即驱逐其全部活动连接 |
| DELETE | `/api/v1/revoke/:principal` | 解除吊销，允许该 principal 重连 |
| GET | `/api/v1/audit/pubkey` | 当前审计签名公钥（base64）；离线校验只需它 |
| GET | `/api/v1/audit/pubkeys` | 全部保留审计公钥（旧→新）；跨轮换的离线校验需全集 |
| GET | `/api/v1/audit/verify` | 逐行验哈希链 + 签名，**锚定到 `<data_dir>/*.key` 键库**（无可信键时 409 `no_trusted_key`）：完好 200，篡改/不可信 409（`tampered_at` + `reason`） |
| POST | `/api/v1/audit/rotate` | 轮换审计签名密钥（仅托管键库可轮换；配置固定键/临时键返回 409） |

`/readyz` 检查的 app：`broker_storage`、`broker_router`、`broker_queue`、`broker_subscription`、`broker_event`、`broker_security`。`broker_metrics` 与 `broker_admin` 故意不在其中：指标/管理面故障不应把 broker 摘出负载均衡。**判定口径是「已 started」而非「已 loaded」**：一个崩溃但未 unload 的 app 不会被算成就绪（S12-A 修复）。

**SBOM**：`curl -s http://127.0.0.1:8090/api/v1/sbom > sbom.cdx.json` 即得本节点的 CycloneDX 1.5 物料清单，可直接喂给依赖扫描器。它只**枚举**实际加载的组件名与版本（`broker_*` + `ranch`/`ra`/`quicer` + OTP），**不**含 hashes、许可证或传递性 C/NIF 依赖；需要这些必须由构建产物流水线另行生成（仍属缺口 #8）。

**Grafana dashboard**：`curl -s http://127.0.0.1:8090/api/v1/grafana-dashboard > dashboard.json`，在 Grafana 里 *Dashboards → New → Import* 上传即可；导入时选择指向本集群 `/metrics` 的 Prometheus 数据源（dashboard 用 `${datasource}` 变量，故可复用到多套环境）。它覆盖**全部 72 个**闭合指标（连接/吞吐/延迟/队列/背压/WAL/保留/鉴权/CloudEvents/集群/会话/共享订阅/retain/死信/路由/MQTT-SN）；**不含** OTP/VM 级指标、跨集群联邦或预置告警规则。

#### 可选：OTLP/HTTP 指标推送（`broker_metrics.otlp`，ADR-050）

`GET /metrics` 是**拉取**（采集器主动 scrape）；当采集器拨不进 broker（不同网络、NAT、容器后）时不够用。ADR-050 在 `broker_metrics` 冻结快照之上加了一个**可选、默认关闭**的 **OTLP/HTTP 推送**出口（`broker_metrics_otlp`），把同一份 `snapshot/0` 周期性 `POST` 到采集器的 `.../v1/metrics`。默认 `enabled => false` 时**导出器进程不存在**，节点零开销。

```erlang
{broker_metrics, [
  ...
  {otlp, #{enabled      => true,                                   %% 默认 false
           endpoint     => <<"https://collector.example:4318/v1/metrics">>,
           interval_ms  => 60000,                                   %% 默认 60 s
           timeout_ms   => 5000,
           service_name => <<"unified-mq">>,
           headers      => #{},                                     %% 如采集器鉴权 token
           allow_http   => false,                                   %% 明文仅环回或显式开
           tls_verify   => true}}
]}.
```

边界（照实说）：① **无外部依赖**——JSON 编码用 OTP stdlib `json`，传输用 OTP `inets`/`ssl`，不引 protobuf 库；② **不新增 `broker_metrics` 键**，只搬运既有快照，时间性 CUMULATIVE、`startTimeUnixNano` 取**指标纪元**（导出器重启不会被读成速率尖峰）；③ **安全**——`https` 恒允许，明文 `http` **只**允许环回或 `allow_http=true`（远程明文直接启动失败），`https` 默认 `verify_peer`；④ **永不失败节点**——`export/1` 全程 `try`，采集器宕机/证书错误只记 warning，不影响 `broker_metrics` 与其写路径；⑤ **只推 metrics**，不做 trace/log、不做 delta、不做本地缓冲/重试（采集器不可达即丢该帧，可靠缓冲交给采集器侧）。

#### 摘流（drain）

`POST /api/v1/drain` 把节点切到 `draining`：挂起本节点**全部 ranch listener**（停止 accept），在用连接保留到自然结束或宽限期到期。管理 API 自身不是 ranch listener，因此 drain 期间**仍可达**，`undrain` 随时可调。

```bash
# 用配置里的 drain_timeout_ms
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
     http://127.0.0.1:8090/api/v1/drain
# 或显式指定宽限期（毫秒；infinity 表示等到显式 undrain）
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' -d '{"timeout_ms":30000}' \
     http://127.0.0.1:8090/api/v1/drain
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
     http://127.0.0.1:8090/api/v1/undrain
```

- 入参严格校验（R-LB8）：未知字段、类型错误、非法 JSON 一律 **400**，且**不会**改变状态。
- 宽限期到期自动 `draining -> down`（`drain_timeout_ms`，默认 `infinity`）；到 `down` 后 `drain` 回 **409**，`undrain` 仍可恢复。
- **任何路径都不主动断开在用连接**：`down` 只是「可以停进程了」的信号。
- **覆盖范围**：drain 挂起的是 ranch listener（TCP 系协议）。QUIC（`mqtt_quic_listener`）与 CoAP（`coap_listener`）是自定义 `gen_udp`/`gen_server`，**不在挂起范围**——这两个协议目前需要靠停进程来摘流。
- drain 状态是**节点本地**的，不进 ra：失去多数派时摘流仍然可用（ADR-032 D1）。
- 排空顺序建议：`/readyz` 已 503 → 等 LB 摘除 → 观察 `/api/v1/node` 的 `connections.active` 归零 → 停进程。

示例：

```bash
curl -fsS http://127.0.0.1:8090/healthz
curl -fsS http://127.0.0.1:8090/readyz
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" \
     http://127.0.0.1:8090/api/v1/status | jq .
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" \
     -X POST http://127.0.0.1:8090/api/v1/backup
```

#### 吊销（revocation）

`POST /api/v1/revoke` 按 **principal（用户名）** 吊销身份。写入吊销后，broker 立即向该 principal 的**全部活动连接**发送 DISCONNECT 并关闭；关闭按正常断开的语义处理，**遗嘱（Will）不会发布**。吊销期内该 principal 的重连在 CONNECT 阶段被拒（rc 4 / v5 `0x86`），与「用户名或密码错误」不可区分，因此不会向客户端泄露吊销状态。

```bash
# 永久吊销，直到显式清除
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' -d '{"principal":"alice"}' \
     http://127.0.0.1:8090/api/v1/revoke
# 带 TTL 的吊销（毫秒；到期自动失效）
curl -fsS -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H 'Content-Type: application/json' -d '{"principal":"alice","ttl_ms":600000}' \
     http://127.0.0.1:8090/api/v1/revoke
# 解除吊销
curl -fsS -X DELETE -H "Authorization: Bearer $ADMIN_TOKEN" \
     http://127.0.0.1:8090/api/v1/revoke/alice
```

- `ttl_ms` 省略即**永久**吊销；给出时必须是非负整数。非法 JSON、缺 `principal`、`principal` 非字符串、`ttl_ms` 类型错误一律 **400**，且不改变吊销状态。
- 驱逐对**已建立的连接**立即生效；`DELETE` 只解除吊销、**不会**把已被驱逐的客户端接回来（重连由客户端发起）。
- **覆盖范围**：本特性是**节点本地**的，与 admission、drain 一致——集群内需在各节点分别调用；按租户/按 client_id 吊销、MQTT-SN 会话吊销不在本期范围。
 - **协议覆盖**：吊销的**拒绝重连**检查接在 MQTT 连接状态机（`mqtt_conn_fsm`）；**自 2026-11-26 起已下沉到统一认证入口 `broker_security:authenticate_conn/1`**——WS / NATS / AMQP / Kafka / Pulsar / WebRTC 六个协议走它，在凭据匹配后查 `revoked/1`，吊销中返回与错误密码**同一个** `bad_username_or_password`、审计记 `auth.failure`+`reason=revoked`；TURN 走 `turn_auth:authorize/2`，在派生键后、授权前拒绝（403）。因此**非 MQTT 连接也无法在吊销后建立**。**驱逐覆盖（2026-12-09 扩展）**：连接进程认证成功后经 `broker_revocation:register_session/2` 登记、退出时注销，`revoke/2` 向每个已登记 pid 发协议中立的 `broker_revocation_evict`，各协议用自身正常关连接语义断开——MQTT DISCONNECT（抑制 Will）/ NATS `-ERR` / AMQP `connection.close` 403 / WS close 1000 / WebRTC 信令 close 1001 / Kafka、Pulsar 直接 `stop`（ranch 关 socket）；登记后立即复查 `revoked/1` 闭合认证与登记之间的竞态。MQTT-SN 的 principal 来自 DTLS 握手而非 `authenticate_conn/1`，其活动会话不进驱逐索引（准入仍由 `turn_auth` 拒绝）。证据：`broker_security_identity_SUITE:a_revoked_principal_is_refused_with_the_same_error` + `turn_auth_SUITE:a_revoked_principal_is_a_403`，以及各协议 SUITE 的 `a_revoked_principal_live_*_session_is_evicted` 用例，源码级变异验证非退化。
- 驱逐时 v5 连接收到 reason code `0x87`（Not authorized），3.1.1/3.1 收到不带原因码的 DISCONNECT。

---

## 3. 日常巡检

### 3.1 健康与就绪

- `/healthz` 200 且 `/readyz` 200：正常。
- `/readyz` 503 且 `status` 为 `draining`/`down`：节点被显式摘流（见 §2 摘流一节），不是故障。
- `/readyz` 503 且 `status` 为 `not_ready`：响应体的 `missing` 会列出缺失 app，先查该 app 的启动日志（`data/log/s1.log`）。
- 进程在但 `/readyz` 一直 503：检查数据目录是否可写、分区是否已带外创建（见 §5）。

### 3.2 关键指标

`/metrics` 的 key 是封闭集合（ADR-016）。巡检优先级（**同一份快照**也经 §3.1 的可选 OTLP/HTTP 推送上报到采集器，键集与拉取出口完全一致）：

| 指标 | 含义 | 关注点 |
|---|---|---|
| `connections_current` / `connections_peak` | 当前/峰值连接（**节点全部协议前端**，S12-B 起） | 突增或触顶 `max_connections` |
| — | （上行的口径说明） | 计入：MQTT / MQTT-SN / MQTT over QUIC / MQTT over WS / WS / NATS / AMQP / Kafka / Pulsar / WebRTC 信令 / A2A / MCP，以及 **CoAP 的 DTLS 会话**（明文 UDP 无连接语义，不计）。S12-B 之前只有 MQTT 系在写，任何据此做的告警在旧版本上都是低估 |
| `auth_failures` / `authz_failures` | 认证失败 / 授权失败 | 前者账号问题，后者 ACL/租户问题 |
| `publish_total` / `deliver_total` / `ack_total` | 发布/投递/确认计数 | 三者比例失衡说明消费滞后 |
| `publish_latency_us` / `deliver_latency_us` / `ack_latency_us` | 直方图 | p99 抬升先看 WAL |
| `queue_depth` / `subscription_backlog` / `cursor_lag` | 积压 | 持续增长 → 慢消费者或容量不足 |
| `redelivery_total` / `dlq_size` | 重投递 / 死信 | DLQ 增长说明消费端反复失败 |
| `wal_sync_latency_us` / `wal_pending_append` | 刷盘延迟/待刷队列 | 磁盘或组提交异常 |
| `segment_bytes` / `recovery_time_us` | 段大小 / 恢复耗时 | 恢复时间随日志增长 |
| `retention_deleted_bytes` / `retention_blocked_by_slow_consumer` | 段回收 | 被慢消费者钉住说明有订阅不推进 |
| `cluster_owner_changes` / `cluster_fencing_rejected` / `cluster_no_quorum` | 集群 | 频繁切换或失去多数派 |
| `cluster_replication_failed` / `cluster_replication_latency_us` | 复制失败计数 / 复制往返延迟 | 失败上升或 p99 逼近 `replicate_timeout_ms` 说明副本跟不上 |
| `backpressure_pauses` / `backpressure_disconnects` | 背压 | 与 `conn_mailbox_len` 一起看 |

### 3.3 版本与配置审计

```bash
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" \
     http://127.0.0.1:8090/api/v1/version | jq .
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" \
     http://127.0.0.1:8090/api/v1/config | jq -r .hash
```

`data/config-audit.log` 每次 boot 追加一行（脱敏快照 + hash）。升级前后对比 hash，可确认节点实际加载的配置没有漂移。

---

## 4. 备份与恢复

### 4.1 备份

备份是 `<data_dir>` **整棵树**（递归）的 gzip tar，热备份（读取时 broker 仍在运行）。当前包含：

- `wal/`：各分区的追加日志、索引与 meta；
- `sessions/`：`.subs` / `.cursors` / `.inflight`；
- `retain/retain.v1`：保留消息快照；
- `mnesia/`、`ra/`：S4 控制面（Mnesia 表 + Metadata Raft）；
- `config-audit.log`：脱敏配置审计；
- `audit.log`：安全事件防篡改审计（哈希链 + Ed25519 签名，见 `docs/security.md` §11.2）；
- `audit.key`：审计签名密钥库（base64 的 32B Ed25519 seed，**每行一把、旧→新，末行为当前签名键**，权限 0600）。**未配置 `broker_audit.private_key`/`private_key_file` 时，首次 boot 自动生成并持久化到此处**（`broker_audit.key_file` 可改路径），重启复用同一把、链跨重启可验；执行 `POST /api/v1/audit/rotate` 会**追加**一行新 seed 并切换签名键，旧行保留供验历史。**必须整体与 `audit.log` 一起备份**——丢失它会让该节点既有链无法再用本机当前公钥验签（只能改用历史公钥或重新固定密钥）；`GET /api/v1/audit/pubkey`（当前键）、`GET /api/v1/audit/pubkeys`（全集）、`GET /api/v1/audit/verify` 是配套的**锚定**验证入口（以本机 `<data_dir>/*.key` 为可信根，不凭进程内键的「无键即放行」）。

热备份对 WAL 是安全的：正在追加的段按原样复制，恢复时走 `wal_recovery` 的撕裂尾规则；会话与 retain 文件用 temp+rename，读者只会看到完整旧文件或完整新文件。**`mnesia/` 与 `ra/` 是活的控制面状态，没有撕裂尾规则**；要求控制面逐字节一致时，先静止写入或停节点再备份。需要逐字节一致的业务数据同样应先静止写入。

```bash
# 通过 API
curl -fsS -H "Authorization: Bearer $ADMIN_TOKEN" \
     -X POST http://127.0.0.1:8090/api/v1/backup | jq .

# 直接调用（运维 shell / 远程 console）
erl -pa _build/default/lib/*/ebin -noshell -eval \
  'io:format("~p~n", [broker_backup:create()]), halt().'
```

- 输出目录由 `broker_admin.backup_dir` 决定，必须是 release 树外的绝对路径（容器 harness 渲染配置时会把它映射到数据卷的 `backups/`）。
- 备份期间正在追加的 WAL 段按原样复制；恢复时按 `wal_recovery` 的撕裂尾规则处理，因此**业务数据的热备份是安全的**。`mnesia/` 与 `ra/` 为控制面，热备份不保证逐字节一致；需要一致时先静止写入或停节点。
- `GET /api/v1/backups` 返回清单，用于核对备份是否落在预期位置。

### 4.2 恢复

恢复是显式的：`broker_backup:restore(Archive, TargetDir)` 只解压到调用者指定的**空目录或不存在目录**，从不覆盖已有数据。

```bash
erl -pa _build/default/lib/*/ebin -noshell -eval \
  'io:format("~p~n", [broker_backup:restore("backups/unified-mq-20261109-120000.tar.gz", "/srv/unified-mq-restore")]), halt().'
```

步骤：

1. 停目标节点（滚动升级窗口内一次只动一个）。
2. 解压到 release 树外的新目录（上例 `/srv/unified-mq-restore`）。
3. 把**五个**数据目录配置指向恢复树：`broker_storage.data_dir` / `broker_subscription.data_dir` / `broker_retain.data_dir` 指向恢复根；`broker_meta.data_dir` 指向 `<恢复根>/mnesia`，`broker_cluster.data_dir` 指向 `<恢复根>/ra`。
4. 启动节点，确认 `/readyz` 200 且 `/api/v1/status` 的分区与预期一致。
5. 校验：发布一条 QoS1 并确认订阅端收到，再检查 `recovery_time_us`。

**禁止**直接解压覆盖在线数据目录——`restore` 本身也会拒绝非空目标。

---

## 5. 分区与数据目录

- 分区创建是**带外**动作：干净的 `data_dir` 启动会失败（ADR-011 §11.2），必须先 `broker_queue:create_partition/1`。
- 数据目录必须在 release 树外、ext4（tmpfs/ramfs 被存储层拒绝）。
- 目录布局与恢复算法见 `docs/storage-and-recovery.md`。

**控制面持久性（必须显式配置）**：`broker_meta` 的 12 张控制面表（用户、ACL、schema 版本、outbox、Agent Card）默认建为 **`ram_copies`**——`sys.config.src` 没有覆盖 `table_storage`，代码默认即 `ram_copies`，此时节点重启**全部丢失**（`maybe_set_dir` 也只在 `disc_copies` 时设置 `mnesia.dir`）。ADR-021 §D1 要求生产配置：

```erlang
{broker_meta, [{data_dir, "<abs>/data/mnesia"}, {table_storage, disc_copies}]}
```

未设置时请按「重启后用户/ACL/Agent Card 需重新建立」理解现状。若代理卡来自 `broker_proto_a2a.agent_cards` 种子，则重启后会被重新写回（但 `version` 会从 1 重新开始，客户端缓存的 ETag 因此失效一次）；管理面写入的卡在 `ram_copies` 下会丢失——这正是 `disc_copies` 要解决的问题。

---

## 5.1 A2A Task 数据的量与保留（S9-B）

**每个 Task 写 4 条事件**（`task` 创建快照 / `status_update` WORKING / 一条 `message` / `status_update` 终态）。`task_auto_complete=false` 时创建只有 1 条（`task`），取消再加 1 条（`status_update` CANCELED）。事件是**普通消息**，落在 `$a2a/task/<TaskId>`，因此：

| 关注点 | 事实 |
|---|---|
| 存储位置 | 与 MQTT 消息同一批分区、同一套 WAL 段；没有单独的 A2A 数据目录 |
| retention | 完全由 `broker_storage.retention`（`max_bytes` / `max_age_ms`）决定，**没有 A2A 专用保留策略**。按 §9 的同一公式估算 |
| 容量估算 | `每任务字节 ≈ 4 × (payload + ~200 B 消息头)`；一个 1 KiB 回包的任务约 5 KiB。100 万任务 ≈ 5 GB，需按 `max_bytes` 预留 |
| 投影 | 在 shard 的 ETS 里（Task 数 × 约 1–2 KiB，含 history）。随 retention 一起被约束——创建事件被 GC 后，下次 boot replay 会把该 Task 判为 `history_lost` 并补 `FAILED` |
| 重启成本 | boot 全量重放扫全部分区（从 S9-B 起的正确性基线，S9-F 定稿继续沿用）。节点上有 N GB 日志时启动时间是分钟级，**不是秒级**；不存在 checkpoint 环境变量——S9-B 声明但从未被读的两个 env 已在 S9-F 作为死配置删除。该路径由 `a2a_task_recovery_SUITE`（4 例）覆盖：offset 0 重建、非法迁移只记日志、`history_lost` 一条终态修复、重复 boot 幂等 |
| 删除 | 没有单独的"删任务"接口：靠 retention 覆盖。删除 `$a2a/` 前缀数据只能走运维侧的 retention 配置 |

### 5.2 A2A 出站 Push 的运维面（S9-C）

**这是唯一由 Broker 主动发起的出站连接。** 数据面/控制面其余部分都是被动接受连接；Push 是例外，因此它的边界要单独看：

| 关注点 | 事实 / 处置 |
|---|---|
| 默认状态 | `push_enabled => false`：worker 不在监督树，Push 四方法回 `400` + `-32003`。**不配不生效**，也不会偷偷往外发 |
| 两层白名单 | `egress_allowlist`（全局）× `push_tenant_allowlist[Tenant]`，host 后缀匹配；任一为空则全拒。私网/loopback 目标必须在该条目上显式 `allow_private => true` |
| 出站目标 | 只连**已解析并校验过的 IP**（pin），带 `Host` 头；`https` 为默认，明文要 `push_allow_http => true` |
| 重定向 | 3xx 一律当失败（不跟随），杜绝"白名单 host 把我们 302 到内网" |
| 响应处理 | 只读状态行判成败，不解析响应体；响应体上限 `push_max_response_bytes`（64 KiB） |
| 重试语义 | `push_max_attempts` 次指数退避（`push_base_backoff_ms × 2^attempt`，封顶 `push_max_backoff_ms`）；超过 `push_ttl_ms` 放弃。端点的幂等性由它自己按 `X-A2A-Task-Id`/`X-A2A-Config-Id`/`X-A2A-Nonce` 保证。**退避属于一条投递，不属于 worker 队列**（2026-11-28）：每条在途行带自己的到期时间、按到期排序、单一定时器永远为上膛最早的那一条。旧行为（单一 FIFO + 取队头）会让一条在退避等待的旧投递把**新任务的首次投递**堵在后面，并让队头那条被新投递的唤醒**早于自身退避**重试 |
| 签名 | 客户端声明 `authentication.scheme`，服务端用 `push_auth_secrets[scheme]` 的密钥签 `X-A2A-Signature: sha256=HMAC(timestamp "." nonce "." body)`；声明了未配置的 scheme → **跳过投递**（不降级明文） |
| DLQ | 耗尽/过期写 `$a2a/push/dlq/<tenant>`（一条普通消息，`message_id` = taskId）。**没有自动重投**：谁订阅谁负责。它的 retention 与 §5.1 同一套 |
| 容量 | DLQ 每条约几百字节；失败率高的部署要盯它，别让它悄悄占满分区 |
| 阻塞性 | 投递**从不阻塞任务终态**：分片只 `cast` 一次。worker 崩溃丢的是在途通知，不是任务状态 |
| 告警占位（S9-F 定稿：仍不加计数器） | 失败路径计数器（`a2a_push_dlq` / `a2a_stream_*` / MCP / ACP 失败事件）**不实现**，`broker_metrics` 键集保持 S9-A 之前的冻结集合；当前盯日志 `a2a push skipped` / `a2a push dlq`。见 `docs/security.md` §12.1 第 17 条 |

**告警占位（S9-F 定稿：计数器明确不加）**：S9-B/C/D/E 都没有新增 `broker_metrics` 键——`a2a_state_violation` / `a2a_task_history_lost` / `a2a_checkpoint_corrupt`（S9-B）、Push/Stream 失败计数器（S9-C）、MCP / ACP 的握手/权限/退出失败事件（S9-D/E）全部只进日志；S9-F 复核后**决定不为它们动冻结键集**，列为 `docs/security.md` §12.1 第 17 条。运维侧按下面的日志特征盯：

| 现象 | 日志特征 | 含义 / 处置 |
|---|---|---|
| Task 被补成 `FAILED` | `history_lost`（`a2a_task_projection` / `a2a_task_recovery`） | 创建事件被 retention GC 掉了。要么调大 `max_bytes`/`max_age_ms`，要么接受"客户端应尽早读终态" |
| 投影与日志不一致的嫌疑 | `a2a_task_recovery` 的重放耗时异常增长 | 日志变大而 checkpoint 未做（S9-F）；短期靠增加 `task_shards` 分摊，长期等 checkpoint |
| 状态机拒绝 | `a2a_state_violation` 语义的日志行（`illegal_transition`） | 客户端在终态上重发/重取消；属客户端错误，`-32002`/`-32004` 是正常答复，不是故障 |

## 5.3 分区再平衡（`broker_rebalance`，S12-C / ADR-032 D4）

**默认关闭，没有后台进程。**再平衡器是一个**模块**，不是 `gen_server`：`broker_cluster` 的监督树没有多出任何子项，也没有任何 tick 或定时器会调用它。节点加入/退出**不会自动触发**迁移——这正是 ADR-021「S4 不做自动再平衡」的延续，也是 ADR-032 D4 的裁决。要不要动，是运维按下回车的那一刻决定的。

```erlang
%% 打开（默认 enabled => false，即 evaluate/0 与 step/0 恒回 {disabled}）
{broker_cluster, [{rebalance, #{enabled => true,
                               hysteresis => 1,        %% 分区数极差容许值
                               cooldown_ms => 300000}}]}  %% 两次迁移的最小间隔
```

**它搬什么**：只搬**分区归属元数据** `(owner, epoch)`，走 ADR-021 D3 的两阶段 `migrate` → `finish_migration`。**不搬任何活进程、不搬队列内容、不搬连接**。消费者重连后重建（ADR-019）——这是 ADR-032 D5 写明的限制，不是缺陷。

**它怎么决定**：目标函数是 `count(partitions where owner = Node)`（**按 owner 计数**，含 `migrating` 阶段，因为 `migrate` 一提交目标就是 owner 了）。双门限同时成立才动手：

1. 各节点分区数极差 > `hysteresis`（默认 1）；
2. 距上次迁移 ≥ `cooldown_ms`（默认 300000）。

一次 `step/0` 只发**一条**命令（一轮一移），因此把集群搬到均衡是「重复 step 直到 `{stable, _}`」。极差不超过阈值时答 `{stable, _}` 而非 `{cooldown, _}`——先判阈值再判冷却，稳定的视图不该报冷却。

```erlang
broker_rebalance:status().
%% #{enabled => true, hysteresis => 1, cooldown_ms => 300000,
%%   members => ['a@h','b@h','c@h'],
%%   counts => #{'a@h' => 3, 'b@h' => 2, 'c@h' => 2},
%%   spread => 1, orphaned => [], last_migration_ms => 1732...}

broker_rebalance:evaluate().
%% {stable, Summary} | {cooldown, Summary} | {rebalance, Plan} | {disabled}
%% Plan 里带着 action / partition / from / to / epoch / command，可先看后做

broker_rebalance:step().
%% {migrated, P, From, To} | {reassigned, P, To} | {stable, _}
%% | {cooldown, _} | {disabled} | {error, no_quorum}
```

**循环搬到均衡**：

```erlang
%% 控制台里手推，直到 stable。有 cooldown 时靠 sleep 跨过冷却窗口。
lists:foldl(fun(_, _) ->
                case broker_rebalance:step() of
                    {migrated, _, _, _} -> timer:sleep(300000), again;
                    {reassigned, _, _} -> again;
                    {stable, _} = S -> S;
                    Other -> Other
                end
            end, again, lists:seq(1, 64)).
```

**两阶段：`step` 只做前半段。**`migrate` 之后分区处于 `migrating`，源仍可读、`authorize_append` 已把旧 epoch 挡成 `{fenced, _}`。数据追上后调：

```erlang
broker_rebalance:finish_pending().
%% {finished, [0, 3]}   -- 把当前所有 migrating 分区推回 active（epoch+1）
```

不调也不丢数据，但视图会一直停在 `migrating`；`/status` 的 `cluster` 段能看出还有几个。**建议每次搬完就 `finish_pending/0`**，或者至少在把节点交还业务前跑一次。

**孤儿分区**：owner 已不在成员集里的分区（节点没 drain 就消失）优先回收，走 `assign` 落到最轻负载的成员，**不受 `cooldown` 约束**——那是恢复，不是调优。`status/0` 的 `orphaned` 列出它们。

**失去多数派时**：`step/0` 返回 `{error, no_quorum}`，视图不变。这是诚实的答复（ADR-021 D4），不存在「本地搬了但集群没提交」这种状态。

**推荐的节点下线流程**（顺序很重要）：

1. `POST /api/v1/drain` 摘流，等 `/api/v1/node` 的 `connections.active` 归零；
2. 确认 `broker_rebalance:status()` 的 `orphaned` 为空——若不为空，说明还有分区挂在这个节点上；
3. 若要以「优雅退出」而非「故障」语义交接，先在**还活着的节点**上把它的分区 `step` 走（owner 换到别人），再停进程；
4. 停进程。

反过来（先停进程再 step）也能收敛，但中间会有一段时间分区 owner 指向一个不存在的节点，写入被 fence、消费者没人可连——这是故障恢复路径，不是推荐路径。

**边界（别指望它）**：

- 不迁移**活连接**。drain 只停 accept，在用连接留在原节点直到客户端重连或宽限期结束。
- 不跨 group 均衡。单 group 内最小搬迁单位是 1 个分区；跨 group 的均衡要改配置（ADR-008 :15-19）。
- 不按连接数/内存/CPU 加权。连接数只覆盖 MQTT 系（ADR-032 D7），内存 CPU 不在冻结指标集里——按假数据加权比不加权更糟。
- 不自动运行。没有 watchdog、没有 cron、没有节点事件订阅。要自动化请在外层调度器里调 `step/0`。
**搬迁有多快**：一次完整搬迁（`migrate` + `finish_migration`）在同主机 3 peer 下 p50 约 **2 ms**、p99 约 **4 ms**，决策 `evaluate/0` 约 0.2 ms——成本几乎全在 raft 多数派提交，不在搬迁逻辑。迁移期间源仍可读、旧 epoch 被 fence、不搬数据不搬连接，**对业务延迟贡献为零**。数字与方法见 [`docs/benchmarks/2026-11-19-s12c-rebalance.md`](benchmarks/2026-11-19-s12c-rebalance.md)（同主机下界，跨机需另测）。
- 不感知**动态成员变更**。成员集取自节点启动时的 `broker_cluster.members`（本仓今天没有 `ra:add_member` 的调用路径）。改成员配置后请**重启该节点**，否则触发者仍在按旧成员集判断，会把新节点的分区当孤儿、把分区搬给已移除的节点（后者只会反复返回错误，不会损坏数据）。临时绕过：用 `broker_rebalance:evaluate/1` / `step/1` 显式传入成员列表。

## 5.4 跨节点投递（`cross_node_delivery`，S12-D / ADR-034）

**默认关闭，没有新进程、新端口、新应用。**关着的时候路由钩子根本不安装（`{broker_queue, router}` / `{broker_subscription, owner}` / `{broker_subscription, qos0_fanout}` 都不存在），`broker_queue` / `broker_subscription` 的每条路径与 S1~S4 **逐字节相同**——非 owner 的 append 仍被 fencing guard 拒成 `{error, {fenced, _}}`。这是 ADR-034 D8 的裁决，也是它敢默认关的前提。

```erlang
%% 打开（默认两者分别是 false / 2000）
{broker_cluster, [{cross_node_delivery, true},
                  {cross_node_timeout_ms, 2000}]}  %% 一次转发的 rpc 预算
```

钩子在 `broker_cluster` 应用启动时装（`install_hooks/0`），**改配置要重启该节点**。运行期临时切换可用 `broker_cluster:reinstall_hooks(true | false)`（它会先卸干净再装，避免残留旧 router）——这是运维/测试辅助函数，不是热配置。

**它做什么**：一个分区**只有 owner 的一份权威日志**。非 owner 节点上的 publish 被转发到 owner 写，非 owner 节点上的订阅从 owner 拉——所以**全仓仍然只有一份日志，没有本地双写**（ADR-034 D2）。转发到的调用走 `forwarded/3`，owner 上的 guard 照样执行，因此「路由视图滞后」不会写出一个 fencing 层本来会拒绝的记录。QoS0 例外：它不进日志，改为 `rpc:cast` 广播给成员、每个成员按**自己的**索引重路由（D4），是 L1 尽力而为——不可达的成员静默丢弃、不重试、不落盘、发布方不阻塞。

**开之前必须满足的前提**（ADR-034 D7，代码会拒）：

1. `replicated_commit` 已启用（`broker_cluster_rep` 的复制路径在）；
2. 每个**可能成为 owner** 的节点都已持有该分区的副本。

不满足时 `assign` / `migrate` 在进日志前就被拒：`{error, {cross_node_delivery_requires_replica, Partition, Target}}`。原因是 S12-D 不做字节 handoff（ADR-032 D5 不迁移活进程/队列内容），owner 换到一个没有副本的节点就等于丢历史。

**报错速查**（都应当**不 ACK**，让客户端重试或换节点）：

| 返回 | 含义 / 处置 |
|---|---|
| `{error, {cross_node_unreachable, Node, Reason}}` | 转发时 owner 不可达（`Reason` 是 `badrpc` 的原因）。发布方**没有**在本地写任何记录，可以安全重试。先查 owner 是否活着、`epmd`/分布端口是否通 |
| `{error, {not_owner, Owner}}` | 你的路由视图和对方不一致：调用被转发到的节点已不是 owner。会累加 `cluster_fencing_rejected`。等 `broker_cluster_cache` 追上元数据后重试；持续出现说明成员/元数据视图滞后，查 `GET /api/v1/node` 与 `broker_cluster:partition_view/0` |
| `{error, {fenced, #{...}}}` | 写入携带的 epoch 或本节点归属已过期（`expected_epoch` / `actual_epoch` / `owner` 都在里面）。同属正常拒绝，不丢数据 |
| `{error, {cross_node_shared_unsupported, Partition}}` | 跨节点 **shared** 订阅被拒（ADR-034 D5）：`claim/4` 在每节点独立分发 offset，跨节点会**静默重复投递**。把该 shared 组消费者放到 owner 所在节点，或改用 exclusive/failover（这两类跨节点是正确的）。**（2026-11-25 批注：MQ-15 已交付跨节点 shared 分配串行化——`broker_subscription:cluster_shared_rebalance = true` 时该拒绝消失、claim/ack/release 改走 ra 元数据组；flag 默认 `false`，故默认部署下本条仍照旧生效。详见 §5.4.1。）** |
| `{error, {shared_rebalance_unavailable, no_meta}}` | 仅 `cluster_shared_rebalance = true` 时出现：跨节点 shared 已放行，但 ra 元数据组进程在本节点不存在（未启动 / 已被清退），`ra_metadata_available/0` 为 false。**不要**降级为本地 claim——那会重复投递。先确认 `broker_cluster_meta` 在跑（`whereis(broker_cluster_meta)`）、`GET /api/v1/node` 与 `broker_cluster:partition_view/0` 正常，或临时关 flag 把消费者放回 owner 节点。组在跑但提交失败另见 `shared_rebalance_no_quorum` 指标 |

`committed` 在这种模式下是**各节点候选游标的最小值**（D6）：只要还有任一节点的消费者没读过去，owner 就不会 GC 那段。**只有显式离开的节点会退出聚合**——对它调 `broker_cluster:leave/1`（ADR-033 的成员变更路径）会清掉它在这个节点上的候选条目；**仅仅是不可达的节点会保留最后一次上报的值**，它只能把 floor 压住（保守：绝不抬高，因此绝不会提前删数据），但不能自行释放。所以硬故障节点想释放 GC 必须补一次 `leave`，否则那个分区的 committed 会停在它最后的位置——**这是「不丢数据」换来的空间占用，不是缺陷**；需要空间时按本文件 §5.3 的节点下线流程显式摘除。

**有多快**：同主机 2 peer 下，跨节点 append p50 ≈ **3.0 ms**（本地 append 的 2.0 ms 落盘 + 约 1 ms 转发），跨节点 read p50 ≈ **1.4 ms**，QoS0 dispatch 发布方侧 ≈ **0.3 ms**。转发的 1 ms 是常数级路径开销，**写放大量不变**（只写 owner 一份）。数字与方法见 [`docs/benchmarks/2026-11-19-s12d-cross-node-delivery.md`](benchmarks/2026-11-19-s12d-cross-node-delivery.md)（同主机下界，跨机需另测）。

**边界（别指望它）**：

- **不保证跨节点 exactly-once**。QoS0 广播是尽力而为；跨节点重试语义仍由各协议的 QoS 决定，本仓不新增去重层。
- **~~不交付跨节点 shared 组~~**（**2026-11-25 批注**：MQ-15 已放开——见下节 §5.4.1。flag 默认关时本条仍照旧生效）。
- **owner 是读热点**。所有读汇聚到 owner，单次读便宜（~1.4 ms）但会随订阅者数量线性叠加——容量规划按 owner 侧 QPS 算，不要按「分摊到 N 节点」算。
- **不搬活进程、不搬队列内容、不搬连接**。与 §5.3 同一限制（ADR-032 D5）。
- **只有同主机证据**。跨机 / 跨 AZ 时转发 RPC 的 RTT 会成为主导项，本仓无跨机集群实测，不要把上面的毫秒数外推。
- **关闭时不追求「灰度混跑」**。开关是节点级的，同一分区在「开」和「关」的节点之间会发生视图不一致的拒绝（`{not_owner, _}` / `{fenced, _}`），不会损坏数据，但会在滚动切换期间产生可见错误率。要开请**全组一起开**（滚动重启的窗口里如实计入错误率），不要长期半开半关。

### 5.4.1 跨节点 shared 组（MQ-15，`cluster_shared_rebalance`）

**默认关闭。**这是 §5.4 那条「跨节点 shared 显式拒绝」的解药，但**与 `cross_node_delivery` 是两个独立开关**：

| 开关 | 位置 | 控制什么 |
|---|---|---|
| `broker_cluster.cross_node_delivery` | §5.4 | **消息体**能否跨节点 forward（非 owner 读转发到 owner） |
| `broker_subscription.cluster_shared_rebalance` | 本节 | **分配决策**能否跨节点（claim/ack/release 经 ra 元数据组串行化） |

完整跨节点 shared 投递需要**两个都开**。只开本节开关时分配已集群化，但非 owner 消费者取不到 body（会 stall）——是可观测、可接受的中间态（设计 §5.1）。

```erlang
%% 打开（默认 false）
{broker_subscription, [{cluster_shared_rebalance, true},
                       {shared_rebalance_hysteresis, 2},      %% 组内每消费者 in-flight 的极差阈值
                       {shared_rebalance_cooldown_ms, 5000}]} %% 两次改派的最小间隔
```

**它做什么**：

- **分配串行化**——claim/ack/release 从 `broker_subscription_worker` 的本地 ETS 改为经 ra 元数据组（`shared_assignments` + `shared_consumers` 两表）。ra 的单线程 apply 保证任一 offset 任一时刻只被一个 ClientId 持有，于是「两节点各投一次」这个静默重复被结构性根除。worker 的 `?CURSORS` 行降级为 ra 表的**本地只读镜像**（写一律经 ra 回来再覆盖），用来算 blocked 与本地快读。
- **崩溃回池**——`broker_cluster_nodedown` 在分区迁移之后调 `broker_cluster:shared_release_node/1`，原子地把崩溃节点上全部 shared consumer 的 offset（跨所有 sub/partition）回池并清其 consumer 条目。复用既有去抖 handler，**不新增进程**。
- **阈值再均衡**——某消费者 claim 撞到自己的 per-consumer 配额（MQ-11 的 `quota_hit`）时，复用 poll tick 读镜像算每消费者 in-flight；当 `max - min > hysteresis` 且距上次改派超过 cooldown，把过载者超出均值的 offset 经 `shared_reclaim` 改派给最空闲者，计 `shared_reclaim`。**没有独立的再均衡进程。**

**开启前提**：本节点必须能访问 ra 元数据组——具体实现判据是 `broker_cluster_meta` 进程存在（`ra_metadata_available/0`）。不满足时跨节点 shared SUBSCRIBE 被拒成 `{error, {shared_rebalance_unavailable, no_meta}}`——**不要**因此降级回本地 claim，那正是要消除的重复投递。组存在但提交不上去（失多数派）时，分配命令失败并计 `shared_rebalance_no_quorum`。

**新增指标**（ADR-016 闭集，无标签）：`shared_reclaim`（一次改派）、`shared_rebalance_no_quorum`（分配命令提交失败）。

**边界（别指望它）**：

- **不追求跨节点 exactly-once**。与 §5.4 同一姿态：交付的是「分配不重复」，不是端到端去重窗口。
- **owner 仍是读热点**。body 仍从 owner 读（§5.4），本节只解决分配，没有解决读集中。
- **ra 热路径开销**：每条 claim/ack/release 过一次 ra（已接受的代价），靠 `pull_page_limit` 批量摊薄。
- **本地 retries/backoff 会随节点崩溃丢失**：offset 可被立即重新 claim，可能比退避更早重投——QoS1 语义允许，QoS0 无所谓。
- **`low` 永不因再均衡回退**：改派只动 `assigned` 里的高 offset，已 ack 前缀不动。
- **开关是节点级的**：要开请全组一起开（同 §5.4 最后一条）。

## 5.5 跨节点通道 TLS（`dist_tls`，ADR-035）

**默认关闭，没有新端口、新进程、新依赖。**关着的时候 `broker_cluster.dist_tls.enabled` 是 `false`，`validate/0` 立即返回 `ok`、不读任何文件，分布仍是明文 `inet_tcp` + cookie，与 S12 收口时**逐字节相同**。

**它能做什么**：把节点间**全部**流量（ra 元数据复制 + 跨节点 RPC，含 S12-D 的 QoS0 广播与转发读写）放进 TLS，并要求每个节点出示受信 CA 签发的证书。**不能**只加密 ra——ra 就走节点分布，没有单独通道。

**为什么不能像 `broker_security.tls` 那样热切**：Erlang 用 `-proto_dist` 在 **boot 期**选定分布协议，早于任何应用加载。所以这是**部署期**决策，不是运行时开关；证书轮换 = 换 PEM + 重启节点（见下）。

### 开启步骤

1. **准备证书**。每个节点一张证书 + 私钥，全部由**同一个** CA 签发。CA 信任是双向准入闸门——不同 CA 的节点根本建立不了分布会话。**证书的 `subjectAltName` 必须包含其它节点拨它时用的地址**（`@IP` → `IP:` SAN，`@hostname` → `DNS:` SAN），因为拨出方向会校验对端 SAN，写错就是握手失败。

2. **生成 optfile**（不要手抄）。在**目标节点的同版本代码**上跑：

```erlang
%% erl -noshell -eval '...'
{ok, _} = application:ensure_all_started(broker_cluster),
application:set_env(broker_cluster, dist_tls,
    #{enabled    => true,
      certfile   => "/etc/unified-mq/node.crt",
      keyfile    => "/etc/unified-mq/node.key",
      cacertfile => "/etc/unified-mq/ca.crt",
      optfile    => "/etc/unified-mq/dist_tls.optfile"}),
ok = broker_cluster_dist_tls:validate(),          %% 先自检
io:format("~ts", [broker_cluster_dist_tls:render_optfile()]).
```

把输出写到 `optfile` 指向的路径（上面例子里是 `/etc/unified-mq/dist_tls.optfile`）。`render_optfile/0` 输出的是**绝对路径**——相对的会被 `ssl_dist_sup` 按各节点 CWD 解析，shell 与 release 不一样。

3. **在 vm.args 追加两行**（由 `vm_args_lines/0` 生成，同样不必手抄）：

```
-proto_dist inet_tls
-ssl_dist_optfile /etc/unified-mq/dist_tls.optfile
```

4. **在 sys.config 把声明打开**（与第 2 步一致）：

```erlang
{broker_cluster, [{dist_tls, #{enabled    => true,
                               certfile   => "/etc/unified-mq/node.crt",
                               keyfile    => "/etc/unified-mq/node.key",
                               cacertfile => "/etc/unified-mq/ca.crt",
                               optfile    => "/etc/unified-mq/dist_tls.optfile"}}]}
```

5. **全组重启**。不能灰度：TLS 节点与明文节点**无法**建立分布会话，所以要么全组都开、要么全组都不开。滚动窗口内跨节点调用会失败——按你的可用性预算安排。

### 它一定会在启动时拒你的四种情况

`broker_cluster` 在起监督树**之前**校验，任一条不满足就 `{error, {dist_tls_invalid, Reason}}`，节点不起：

| Reason | 意思 / 处置 |
|---|---|
| `{dist_tls_enabled_but_booted_plain, _}` | 你开了 env 但忘了 vm.args 的两行。补上并重启 |
| `{dist_tls_booted_with_tls_but_disabled, _}` | 反过来：vm.args 开了但 env 还是默认关闭。管理面/审计会说假话，所以也拒 |
| `{dist_tls_requires_optfile, see_renderer}` | 你用了内联 `-ssl_dist_opt`。那个写法即使拼对也**无法回读选项**，所以不接受；改用 optfile（第 2~3 步） |
| `{missing_file, Which, Path}` / `{bad_pem, Which, Path}` | 路径不存在，或文件不是合法 PEM。检查权限与内容 |
| `{dist_tls_optfile_drift, Field, Declared, Actual}` | env 与 optfile 说的不一致（最常见：换了证书路径但只改了其中一处）。用 `render_optfile/0` 重新生成 |

**注意一个反直觉的失败模式**：`-ssl_dist_optfile` 指向的文件**不存在时节点根本起不来**（`{bad_ssl_dist_optfile, Path}`，在 `net_sup` 启动阶段）。这是好事——没有「配了 TLS 却静默明文」这条路——但排错时要知道它发生在应用启动之前，日志里看到的是 supervisor 报告而不是 `broker_cluster` 的错误。

### 主机名校验：一个方向有、一个方向没有

这是最容易误解的一点，实测结论（ADR-035 §D2）：

- **拨出方向（本节点去连别人）默认校验对端证书的 SAN。**`inet_tls_dist` 恒注入 `{server_name_indication, Host}`，`ssl` 据此做标准 hostname 校验。所以**每张节点证书的 `subjectAltName` 必须匹配其它节点拨它时用的地址**：节点名是 `name@10.0.0.7` 就要 `IP:10.0.0.7`；是 `name@mq-1.internal` 就要 `DNS:mq-1.internal`。写错的表现是握手失败：`{bad_cert,{hostname_check_failed,{requested,"10.0.0.7"},...}}`，节点连不上。
- **拨入方向（别人来连本节点）默认不校验对方 SAN。**一个持有受信 CA 签发证书、但 SAN 写错的节点，仍可拨进来。

也就是说：**CA 信任是双向准入闸门，SAN 绑定只在拨出方向生效**。若合规要求拨入方向也绑定客户端身份，需要额外的 `verify_fun` marker 加上运行期 `net_kernel:allow/1` 白名单，本期**没有**实现。

### 证书轮换

换掉 PEM 文件后**重启节点**。TLS 分布在 boot 期读一次选项，没有热加载路径（这与 `broker_security.tls` 的 `POST /api/v1/tls/reload` 不同——那个只影响面向客户端的 listener）。轮换顺序建议：先换 CA 信任链（各节点 cacertfile 都指向包含新旧两张 CA 的 bundle），再逐节点换证书与私钥并重启。

### 怎么确认它真的开着

```bash
curl -s localhost:8090/api/v1/node | jq .dist_tls
```

`enabled` 为 `true` 且 `verify` 为 `verify_peer` 才算是真开了。也可以在节点上直接查：

```erlang
init:get_argument(proto_dist).        %% {ok,[["inet_tls"]]}
whereis(ssl_dist_sup).                %% 是个 pid
```

两个都符合才说明这条节点的分布**真的**走了 TLS——只看 sys.config 不算。

### 边界（别指望它）

- **不能灰度混跑**：见上，TLS 与明文节点之间没有会话。
- **拨入方向不校验客户端 SAN**：见上。拨出方向会校验，所以证书 SAN 必须写对。
- **不做证书热加载 / ACME / 轮转编排**：换 PEM + 重启。
- **不改变任何协议语义**：分布在所有协议之下，线上帧格式、QoS、ACK 全不变。
- **不加指标键**：`broker_metrics` 冻结集不变；要知道开没开，看节点视图或 `init:get_argument/1`。

---

## 6. 滚动升级与版本兼容

`/api/v1/version` 返回：

- `release`：`broker_core` 的 vsn（当前 `0.1.0`）。
- `otp`：OTP 的 major 版本号（`erlang:system_info(otp_release)` 原样返回，**不是** ERTS 版本号）。本项目当前固定 **OTP 29.1.2 / ERTS 17.1.1**（`.tool-versions` 为准）——所以该字段现在是 `"29"`；OTP 28.3.1 时代它是 `"28"`。
- `apps`：所有 `broker_*` app 的 vsn。
- `data_version`：新写入的 WAL 记录格式版本。
- `compatible_data_versions`：本节点能读取的版本窗口（当前 `[1]`）。
- `config_version`：`broker_meta` 的控制面版本（Mnesia/ra 可用时）。

升级流程：

1. 记录每台旧节点的 `data_version` 与 `/api/v1/config` 的 hash。
2. 确认新版本的 `compatible_data_versions` 覆盖旧 `data_version`；不覆盖则**不能**直接滚动升级，需先做数据迁移。
3. 一次升级一个节点，等 `/readyz` 200 且 `cluster_no_quorum = 0` 再动下一个。
4. 升级后对比 hash 与 `data_version`。

**本版本边界**：WAL 记录格式只有 v1，没有跨版本迁移工具；真正的「WAL v1→v2 迁移」是 S6 之后的待办。这里交付的是可查询的兼容窗口与升级顺序，不是迁移器。（会话文件的 `.subs`/`.cursors` v1→v2 是另一回事：boot 时由 `broker_subscription_files:migrate_v1/0` 自动完成，见 ADR-012 §12.5 / ADR-019。）

---

## 7. 故障演练（GameDay）

驱动：`tools/bench/s6_gameday.py`（`crash` / `slow_consumer` / `disk_readonly` / `partition`）。报告见 `docs/benchmarks/2026-11-09-s6-gameday.md`。

| 场景 | 注入 | 期望 | 观测 |
|---|---|---|---|
| crash | `docker kill -s KILL` | 已 ACK 的 QoS1 重启后必达；订阅集合不丢 | 到首个 CONNACK 的时间 = 恢复时间 |
| slow_consumer | 订阅端永不 ack，2 万条 QoS1 | 内存有界、broker 仍接新发布 | cgroup `memory.current` 增长 |
| disk_readonly | 数据卷 `:ro`（真 EROFS） | 拒绝启动或对不可持久写不 ACK；恢复可写后重新服务且旧数据在 | 恢复时间、旧消息是否仍在 |
| partition | 3 节点 Raft 杀 Leader / 失去多数派 | 多数派继续提交；少数派 `{error, no_quorum}` | CT 套件结果 |

演练前先备份；演练后核对 `/api/v1/status` 与 `data/config-audit.log`。

---

## 8. 告警规则

[`config/alerts.yml`](../config/alerts.yml) 是 Prometheus 规则（告警 + 记录），直接读取 `/metrics`。规则只使用封闭 key 集合里的指标，不含用户可控标签。部署时把它挂到 Prometheus 的 `rule_files`。

若启用了 §3.1 的 OTLP/HTTP 推送（ADR-050），采集器收到的是**同一条封闭键集**的 OTLP 表示（counter→`sum`、gauge→`gauge`、histogram→`histogram`），告警语义不变；`alerts.yml` 仍以 Prometheus 拉取为默认路径，OTLP 推送是采集器拨不进 broker 时的替代传输，不改变指标定义。

规则覆盖：就绪失败、认证/授权失败激增、积压与 cursor 滞后、DLQ 增长、WAL 刷盘延迟、恢复时间、慢消费者钉住回收、背压、失去多数派、磁盘（由 node_exporter 的 `node_filesystem_avail_bytes` 提供，可选）。

---

## 9. 容量规划与压测

- 容量基准：`docs/benchmarks/2026-11-09-s6-capacity.md`（四维矩阵 + 恢复时间）。
- 复跑：`python3 tools/bench/s2_bench.py --skip-build`。
- 快速结论（本机 16 逻辑核 / ext4 / OTP 28）：1 KiB 8 连接约 900 msg/s（fsync 档），吞吐随消息大小下降，1 MiB 约 11 msg/s；`kill -9` 恢复到首个 CONNACK 约 3.4–3.6 s。
- 容量估算以「持久化 msg/s × 消息大小 ÷ 副本因子 × 安全系数」为起点，必须用目标硬件复测，不要直接外推本机数字。
- **WebRTC 信令与 ICE 的容量基准**（不落盘路径，与上面持久化口径不可直接比较）：`docs/benchmarks/2026-11-14-s10-capacity.md`，复跑 `test/protocol-compatibility/s10/bench/run_bench.sh`（自带内存守卫与断点续跑，只绑回环临时端口）。快速结论：信令 32 连接并发 1498.7/s（p50 1.6 ms）、ICE allocation 顺序 p50 893 µs、relay 中继约 5.2k datagrams/s。**信令与 ICE 都不写 WAL**，它们的容量不受磁盘 fsync 约束，受 CPU/调度与 socket 缓冲约束；relay 在无上层流控的突发下会丢包（实测送达率 0.77），容量规划必须留余量。
- **CoAP / coaps（DTLS-PSK）的容量基准**：`docs/benchmarks/2026-11-16-s11c-dtls-capacity.md`，复跑 `test/protocol-compatibility/s11c/bench/run_bench.sh`（只绑回环临时端口，会覆写 `results/dtls_capacity.json`，跑完 `git checkout --` 还原）。快速结论：**握手串行约 41/s**（p50 ~22 ms，冷启动大批设备须错峰 ≥150 ms）、**DTLS 单次往返 ≈ 明文 1.8×**、稳态单 listener **约 4.4k req/s 零错误**（单进程瓶颈）、冷启动风暴 32 并发仅 5 成功 vs 错峰 32/32。吞吐须「先顺序建会话、再并发打请求」，与持久化口径不可直接比较。
- **OSCORE 的容量基准**：`docs/benchmarks/2026-12-02-s11e-oscore-capacity.md`，复跑 `test/protocol-compatibility/s11e/bench/run_bench.sh`（同样只绑回环、会覆写 `results/`）。快速结论：**RTT ≈ 明文 2.3×**（p50 430 vs 188 µs）、**单 listener 约 1.9k req/s 见顶**（conc 8→32 不升反降，单进程 + 单 store 进程串行）、**DTLS+OSCORE 叠加 ≈ 2.4k req/s**（代价相加不是相乘）、**`flush_advances=1` 高耐久档 ≈ 390 req/s**（ext4/NVMe 上约 1.9 ms/次 fsync，是默认档的约 23%）。成分：解保护 + 两次 store 同步调用 + 回包保护。

### 9.1 节点级连接上限（`max_connections`，S12-B / ADR-032 D7）

**语义**：`broker_security.limits.max_connections` 是**整节点**同时在线的连接数上限，跨全部协议前端，不是每 listener 的。各 listener spec 里那个同名的 `max_connections`（默认 1024）依旧只管自己，且 ranch 到限时**不拒绝连接**——它让 acceptor 睡下，对端 TCP 连上却永远收不到协议应答。节点级闸门就是为这个缺口加的。

**默认 `infinity`（闸门关闭）**。升级不改变既有部署行为；要开启必须显式配置：

```erlang
{broker_security, [{limits, #{max_connections => 10000}}]}
```

**它数什么**：一个「名额」= 一条被准入的连接，从 `try_acquire` 成功到持有它的进程结束或显式释放。以下都算：MQTT / MQTT-over-WS / WS / WebRTC / NATS / AMQP / Kafka / Pulsar / A2A / MCP 的连接，**MQTT-SN 的 sleeping 会话**（timer、订阅、堆仍是本节点的资源，故意不释放），QUIC 连接，以及 **CoAP 只算 DTLS 会话**（明文 UDP 逐包无状态，不计）。

**超限时对端看到什么**（各协议按自己的语法显式拒绝，不是静默挂起）：

| 协议 | 拒绝帧 |
|---|---|
| MQTT 3.1.1 | CONNACK `rc=3`（Server unavailable） |
| MQTT 5 | CONNACK `0x89`（Server busy） |
| MQTT-SN | CONNACK `return_code=3`（congestion） |
| WS / WebRTC / A2A / MCP | HTTP `503` + `Retry-After: 5`（在 101 之前） |
| NATS | `-ERR 'Server is full'` |
| Kafka | ApiVersions 响应 `error_code=56` + 说明文本 |
| AMQP | `connection.close` reply-code `541` + 说明文本 |
| Pulsar | `ERROR` 命令 `request_id=0`、`ERROR_UNKNOWN` + 说明文本 |
| CoAP (DTLS) | 握手后直接关闭 socket（`{refuse, node_cap}`） |
| QUIC | `{error, too_many_connections}`，连接关闭 |

NATS / AMQP / Kafka / Pulsar 的拒绝帧只能在**收到首帧、协议版本确定后**发出，因此**可观测性弱于 MQTT**：连接已建立、只是首帧后立刻被拒。

**被拒的连接只进 warning 日志**（`<proto>: connection refused by admission gate: over_capacity`）。`broker_metrics` 的键集封闭，没有「被拒连接数」计数（R-LB9 扩展项标「S12 不交付」）。要观察余量，读闸门自己的快照：

```erlang
broker_admission:snapshot().
%% #{limit => 10000, in_use => 4213, state => up}
```

**`state`** 是 `up | draining | down`：drain 中的节点即使还有空位也拒绝新连接（否则它接纳的连接对正在进行的 drain 不可见）。`in_use` 是当前占用；若怀疑泄漏，注意实现会在**下一次拒绝时**清扫已死持有者的名额（例如被 `brutal_kill` 杀掉的连接，`terminate/2` 不会运行），因此一个刚被杀死的连接可能短时间仍计入，直到有人触发一次准入判定。

**规划建议**：取值要低于「文件描述符上限 / 单连接内存 × 安全系数」，并与 MQTT-SN 的 sleeping 会话规模一起考虑——它们占名额但不占 fd。

---

## 10. 故障排查速查

| 现象 | 先看 | 常见原因 |
|---|---|---|
| 启动即退出，日志 `partition_not_found` | data_dir 是否为空 | 未带外建分区 |
| 启动失败 `tmpfs`/`ramfs` | `mount` | 数据目录在内存文件系统 |
| `/readyz` 503 | 缺失 app | 某 app 启动失败，查 `data/log/s1.log` |
| 发布无 PUBACK | `wal_sync_latency_us`、磁盘 | 写盘失败/只读/满 |
| 积压不降 | `cursor_lag`、`retention_blocked_by_slow_consumer` | 慢消费者不 ack |
| `authz_failures` 激增 | `config` 的 `acl` | ACL 规则过严或租户不符 |
| 集群写失败 `no_quorum` | `cluster_*` | 存活节点不足多数派 |
| 管理 API 401 | `broker_admin.token` | 未带 Bearer 或 token 不符 |
| CoAP 连不上 | `ss -lunp \| grep 5683` / `5684` | 用 TCP 连、或 `enabled => false` / `listeners => []` 未开 |
| coaps 握手失败 | `users` 表、`broker_security.coaps.realm` | identity 不在表、口令错、realm 与客户端不一致 |
| OSCORE 全回 4.01 | 两端 `master_secret`/`master_salt`/`id_context`、**`local_id`/`peer_id` 是否配反**（客户端互换）、窗口文件是否损坏 | 密钥不一致、sender id 配反（最常见）、窗口文件损坏导致 fail-closed |
| OSCORE 回 4.02 | 该 listener 的 `oscore => disabled`（默认），或客户端发了 v1 不支持的选项（Proxy-* / Inner Block） | 把 listener 改 `optional`/`required`，或让客户端别发 OSCORE/该选项 |
| OSCORE 端口无通知 / 读不回大表示 | `oscore => required` 的 listener | v1 不叠加 OSCORE+Observe/Block-wise，属已知缺口；改用明文/DTLS listener |
| CoAP 压测吞吐异常低 | `max_requests_per_second`、`oscore_flush_advances` | 默认 100/端点未抬高；OSCORE 单 listener ~1.9k req/s 见顶、`flush=1` ~390 req/s 属预期 |
| 冷启动大批 DTLS 设备仅少数连上 | 容量报告 §3.5 | 串行握手 ~41/s 上界 + 客户端重传退避；错峰 ≥150 ms |
