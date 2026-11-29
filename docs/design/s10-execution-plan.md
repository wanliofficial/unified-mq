# S10 执行计划 — WebRTC 信令面 + ICE 面（媒体面不做）

- **对应设计**：[`docs/design/s10-webrtc-signaling.md`](s10-webrtc-signaling.md) §3（候选需求 R-T/R-S/R-M/R-I/R-X/R-C/R-O/R-E）、§4.2（子阶段）、§4.3（Gate S10）、§4.4（OQ-1~OQ-10）；[`docs/design/s10-0-convergence-report.md`](s10-0-convergence-report.md)（OQ 收敛结论与 ADR-028/029 底稿）；[`docs/roadmap.md`](../roadmap.md) §12.1 / §12.2。
- **基线（开工前）**：`rebar3 ct` **1063/1063、68 套件**；`dialyzer` 0 warning；`rebar3 release` 装配成功（S9-F 收尾，`fcbf83e`）。
- **性质**：**计划稿 + S10-A/S10-B/S10-C/S10-D 交付记录**。S10-A 的实现事实（含 45 例实测与 13 条落地偏差）已回填 §1/§2.1/§4/§5/§7/§8，S10-B 的实现事实（含 61 例实测与 12 条落地偏差）已回填 §1/§2.2/§4.2/§5/§7/§8，S10-C 的实现事实（含 72 例实测与 13 条落地偏差）已回填 §1/§2.3/§4/§5/§7/§8；**S10-D 的 D.1–D.8 全部已交付并回填 §1/§2.4/§3/§5/§7/§8（含 16 条落地偏差）**，零回归全量复跑 **1251/1251、79 套件**、`dialyzer` 0 warning、`xref` 只剩 unused-export、`rebar3 release` 装配成功。本文件不在 S10-A/B/C/D 之外开任何端口、不新增任何依赖。
- **范围**：一个不碰消息日志的 **信令接入前端** + 一个与内核解耦的 **ICE 辅助服务**。**媒体面（RTP/RTCP/DataChannel/SFU/录制/转码）明确不做**。
- **执行约束**（仓库既定规则，全程适用）：编译/测试前 `export PATH="/home/wanli/Development/otp-28.3.1/bin:$PATH"`；`rebar3 ct` 前 `rm -rf _build/test/extras`；Python 一律 `/usr/bin/python3`（3.12）；用例数由各套件 `all/0`（含 `groups/0`）展开后逐个数出；CT 一律 `port => 0`，不动既有 8080/8083/1883/8081/8082；不杀用户进程；ADR 冻结文本不动、偏差处加批注；设计稿原文不改。

## 0. 三条硬边界（先写死，避免实现期回头改架构）

1. **信令不进消息内核**：不产生 `#broker_message{}`、不调 `broker_queue:append/3`、不调 `broker_router`、无 offset / cursor / retention / SubRef / `.cursors`。依据：`broker_queue:append/3 → append_checked → do_append → Backend:append` 无 transient 旁路，`wal_codec` 原样编码 `persistence` 字段，**ACP 式 `transient + os_buffer` 照样落盘**。详见收敛报告 §1.2 / OQ-1。若 S10-A 的 spike 证伪，则退回「新增内核无日志发布能力」并**先改 ADR、再改内核**，不允许偷偷走 ACP 式 transient。
2. **净新增运行时依赖 = 0**：只用 `ranch 2.3.0`（已有）+ `broker_ws`（`ws_handshake` / `ws_frame`）+ OTP 28 内置 `json` + `crypto`。不引入 `cowboy`（2.0.0 的 hex 元数据要求 `ranch ~> 1.4.0`，与 2.3.0 冲突且版本线在 2026 年两条公告的受影响区间）、`syn`（不需要全局进程组）、`jsx`（OTP 28 自带 `json`）、`stun`（拖 `fast_tls` + `p1_utils`，而 5349 是首期非目标）。
3. **默认全关**：`broker_proto_webrtc.listeners => []`、`broker_ice.enabled => false`。与 S9-A/S9-D 同姿态——app 随节点装配但不占端口。两个新 app 在 `rebar.config` 的**两份** relx 清单里都要加（默认清单与 `quic` profile 清单；profile 的 `relx` 是**替换**而非继承，ADR-024 §D5 已踩过这个坑）。

## 1. 任务拆分

### S10-0 不确定性收敛（无实现代码；先决条件）

| # | 任务 | 产出 | 验收 |
|---|---|---|---|
| 0.1 | **ADR-028 落盘**：信令面与消息内核的边界（不进内核 / 进程直投 / `room` 不是 destination / 不构成第二套消息内核的论证 / 边界口径写准） | `docs/adr/028-webrtc-signaling-kernel-boundary.md` | 收敛报告 §3 ADR-028 的 8 条逐条成文 + 反证点写成「触发信号 → 应对」 |
| 0.2 | **ADR-029 落盘**：ICE 组件归属、端口矩阵、部署边界、TURN 凭据接身份表 | `docs/adr/029-ice-component-and-port-matrix.md` | 同上 |
| 0.3 | **spike `spikes/s10_0_ws_signal/`**（独立 rebar3 项目，**不进 umbrella**，照 `spikes/s0_*` 惯例：自带 `rebar.config` + `rebar.lock` + `REPORT.md`） | **已交付（2026-11-13）**。`{deps, [{ranch,"2.3.0"}, {broker_ws, {path, "../../apps/broker_ws"}}]}`——**用 path dep 而不是 `_checkouts` 符号链接**（后者在 `_build/test` 下不生效，eunit 会 `undef`；path dep 在 default/test 两个 profile 都稳）。`ws` 与 `wss` 两份脚本都在 `port => 0` 起 listener，Python `websockets 17.4` 跑完：握手 → `authenticate` → 文本 `ping`/`pong` → 原生 opcode 9/10 → 一条 `to` 直投 → binary 1003 | **[`spikes/s10_0_ws_signal/REPORT.md`](../../spikes/s10_0_ws_signal/REPORT.md) + 10 条 eunit 断言全绿**。实测：101 响应 **164 字节**（ws 与 wss 相同）；子协议 `webrtc.v1` 协商成功，无共同子协议 → **400**；会话拿到 **TLSv1.3**（`ranch_ssl` 与 `ranch_tcp` **同一份连接模块**，一行没改）；文本 `ping`→文本 `pong` 与 opcode 9→10 并存；binary → **close 1003**；`to` 直投对端收到 `from`+`to`+原 `data`（SDP 不动）；`peer_id` 服务端 `base64(strong_rand_bytes(9))` 铸造、客户端不可指定 |
| 0.4 | **OQ-2 证据脚本化**：把「不落盘」的断言写成可复跑脚本 | 记录 `retention_status/0` 各分区 `committed` offset、数据目录字节数、`.cursors` mtime/内容的前后对比 | 脚本退出码 0；S10-D 直接复用。**批注（2026-11-14）**：这一项**在 S10-0 里没有交付**——`spikes/s10_0_ws_signal/` 中没有该脚本（`REPORT.md` 只覆盖握手/帧/`to` 直投）。D.2 因此是**新写**，不是复用，见 §8「S10-D」第 1 条 |
| 0.5 | 评审签认 + roadmap §12.1 的 S10-0 行改状态；`progress.md` 下一步指向 S10-A | 文档 | 两份 ADR 已被签认（否则 S10-A 不得开工） |

**S10-0 不做**：任何 app 骨架、任何端口、任何 `rebar.config` 改动。

### S10-A 信令前端底座（`broker_proto_webrtc` 首个代码）— **已交付（2026-11-13）**

新 app `apps/broker_proto_webrtc/`（5 个 src 文件 + 3 个测试套件）：

| 模块 | 实际职责 | 关键点 |
|---|---|---|
| `broker_proto_webrtc.app.src` | 依赖 `kernel, stdlib, sasl, ssl, ranch, crypto, broker_ws, broker_security, broker_metrics`；**不含 `broker_core`** | **契约不是「依赖闭包里没有 `broker_queue`/`broker_router`」，而是「没有对它们的调用、不产生 `#broker_message{}`」**：`broker_event`（S7 trace 所在 app）本身就依赖这两个，一旦用 `broker_event_trace` 就会进闭包。守这条的是源码级守卫 `webrtc_boundary_SUITE`（剥离注释后扫描 `src/*.erl`，断言无 `broker_queue:` / `broker_router:` / `#broker_message{`）；`rebar3 xref` 在本仓只查 undefined/deprecated/recursive + unused-export，证明不了「没有这条边」。`broker_core` 只经 `broker_security` 传递进来，本 app 不列、不 include（ADR-028 §D8）。S10-A 不做 trace，S10-D 再定 |
| `broker_proto_webrtc_app` | `validate/0` boot 校验：`insecure_listener`（非回环 + `require_auth => false`）、`invalid_require_auth`、`invalid_subprotocols`（空/非 binary）、`invalid_auth_timeout_ms`、`invalid_idle_timeout_ms`、`invalid_max_frame_bytes` | 不静默降级。`require_auth` 是**本 app 自己的 env 键**（ADR-028 §D5，照 A2A/MCP），**不读 `broker_security.require_auth`**——那个键是「必须认证的协议名列表」（出厂 `[]`），当布尔读会让出厂 release 启动失败（落地时实测到并已修，见 §8 第 1 条） |
| `broker_proto_webrtc_sup` | `one_for_one`，只有 listener；无 registry 子进程（S10-B 才加） | listener 走 `ranch:child_spec/5` + `restart => transient` |
| `webrtc_listener` | `ranch_protocol` 适配器，`start_link/3` **直接**返回 `webrtc_conn:start_link/3` 的 gen_server pid | 不能 `spawn_link` 包一层：ranch 拿到立刻退出的 pid 会撕掉 listener（见 §8 第 2 条） |
| `webrtc_conn` | 每连接一个 `gen_server`：sock 归属 → `RanchTransport:handshake/2` → RFC 6455 握手 → 认证窗口 → 已认证态 → 帧循环 → 清理 | 复用 `ws_handshake:accept/2`（16 KiB 上限）与 `ws_frame:decode/2, encode/2,3`；**不写第二份 RFC 6455** |
| 认证 | 在 `webrtc_conn:try_authenticate/2` 内（未单开 `webrtc_auth` 模块，见 §8 第 6 条）：JSON `{"event":"authenticate","data":{username,password}}` → `broker_security:authenticate_conn/1` | 口令只在该函数栈上出现，不进日志/指标 |

要点（全部已实现并有用例）：

- **子协议** `webrtc.v1`（R-T6）：缺失或未知 → 握手 400（与 `broker_proto_mqtt_ws` 同一姿态，不静默降级）；客户端把 `webrtc.v1` 排在第二位时仍选中它（服务端优先）。
- **帧策略**（R-T3）：text 帧承载 JSON；binary → **close 1003**（不是上游那种只 warning 忽略），`binary_frames => ignore` 为显式退出口。
- **保活**（R-T4）：客户端发纯文本帧 `ping` → 回纯文本帧 `pong`（非 JSON）；原生 opcode 9 → 10 同时可用。两者并存，用例钉死。
- **认证窗口**（R-C1）：`auth_timeout_ms` 默认 **5000**（上游 `ws_auth_delay` 300 ms 太短、README 未记载）；超时 → **close 1008**。
- **空闲超时**：`idle_timeout_ms` 默认 60000，`infinity` 可关（两个方向都有用例）。
- **门控**：默认 `listeners => []`（出厂零端口，`webrtc_validate_SUITE` 断言）。
- **S10-A 不做**：房间成员、`to` 转发、`joined`/`left`、ACL。已认证消息带 `to` 时回 `invalid_message`（没有房间注册表就诚实说不能路由，不静默丢弃）。

### S10-B 房间与信令内核 — **已交付（2026-11-13）**

新增 5 个 src 模块 + 改造 `webrtc_conn` / `_sup` / `_app`（现有 11 个 src 文件），新增 4 个测试套件：

| 模块 | 实际职责 | 关键点 |
|---|---|---|
| `webrtc_room_registry` | 分片 supervisor（`one_for_all`）+ 公共 API：`join/4`、`leave/2`、`lookup/2`、`member/2`、`peers/1`、`rooms/0`、`shard_for/1`、`table_name/1`、`shard_count/0`、`shard_names/0` | 与 `a2a_task_registry` 同构：`erlang:phash2(Room, N) + 1`（**分片编号从 1 起**），`room_shards` 未设时取 `schedulers_online`；每分片一张 `protected` named table `webrtc_room_shard_<N>_members`，行 `{{Room, PeerId}, Pid, Username}`，读者免 call；**单节点**、无 Mnesia、**无 boot replay**（成员是连接态，重启后连接必然已断） |
| `webrtc_room_shard` | 每个分片一个 `gen_server`：`do_join/6`、`do_leave/3`、`remove/3`、30 s `sweep`、`erlang:monitor/2` | 「数成员 → 判容量 → 插入 → 告诉其他人」在同一把锁里完成；**广播在分片内扇出**（ADR-028 §D3）：`joined` 发给加入前已有成员、`left` 发给剩余成员；`maps:take` + `demonitor(Ref, [flush])` 保证恰一次 |
| `webrtc_signal` | 五类服务器事件的构造：`authenticated/1`、`unauthorized/0`、`invalid_message/0`、`joined/2`、`left/2` | 线格式严格按设计 §2.3；`unauthorized`/`invalid_message` **无 `data`**；私有 `text_event/1,2`；`json:encode/1` 在 OTP 28 返回 iodata，统一 `iolist_to_binary` |
| `webrtc_dispatch` | `deliver/3`（校验 `to`/`event` → `relay/3`）、`relay/3`（`lookup/2` + `Pid ! {text, Bin}`）、私有 `with_from/2` | 原报文 + **覆盖式** `from`（客户端自带的 `from` 被丢弃，R-S7）、**保留 `to`**；未知 / 跨房间 `to` 都是 `{error, unknown_peer}`，连接层翻成 `invalid_message`，**handler 不崩溃**（上游 F-1 的正确处置） |
| `webrtc_server` | 服务端 API：`peers/1`、`publish/2,3`、`send/3,4` | 未知 peer 返回 `{error, unknown_peer}`，**不抛 `badarg`**（上游 F-2）；`publish` 返回写入条数 |
| ACL（无独立模块） | 加入房间、向 `to` 发信令、服务端 API 三条路径都过 `broker_security:authorize/2`（`webrtc_conn:acl/2,3` 与 `webrtc_server`） | `authorize/2` 只读三个键：`action`（atom）、`tenant_id`、`destination`（ACL pattern 的匹配主体）。resource 形状 `#{action => signal, tenant_id => T, destination => <<"$webrtc/room/", Room/binary>>}`——**这个 `destination` 只当 ACL 模式主体用，不是路由目的地**（不进 `broker_router`）。`credential_capable/0` **不改**；`authorize(undefined, _)` 返回 `allow`，所以 `require_auth => true` 由适配器自己兜住 |

要点（全部已实现并有用例）：

- **房间键**由 WSS 路径绑定（R-T1）：只接受 `GET /websocket/<room>` 两段，其它形状 → 400。
- **`peer_id`** 由服务端 `crypto:strong_rand_bytes(10)` + base64 铸造（16 字符），**不可由客户端指定**（R-S7）。
- **广播集合**（R-S3，`webrtc_signal_SUITE` + `webrtc_room_SUITE` 钉死）：`joined` 只发**加入前已有**成员；`left` 发**剩余全体**（已离开的连接不再收）；`authenticated`/`unauthorized`/`invalid_message` 只回请求者。
- **房间隔离**（R-X4）：`to` 只能指向同房间 peer；跨房间 / 未知 / 空 `to` / 缺 `event` 一律回同一条 `invalid_message`（两种失败在线上不可区分，避免变成 peer_id 存在性预言机），连接保持可用。
- **人数上限**：`max_peers_per_room` 默认 **2**（首期 1:1）；超额 → `invalid_message` + close 1008；`peer_id` 冲突同路径（`peer_id_taken`）。
- **ACL 的两条拒绝姿态**：join 被拒 → `unauthorized` + close 1008（客户端拿不到用不了的 `peer_id`）；relay 被拒 → `invalid_message`（冻结集合里没有第六类事件，R-S1）。**join 与 relay 共用同一主体**（同一房间 = 同一 `$webrtc/room/<room>`），所以 ACL 无法「允许 join 但拒绝 relay」——这是计划 §1 的有意简化。
- **断线清理**（R-C2）：`terminate/2` → `leave/2` → `left` 扇出；被 `exit(Pid, kill)` 杀掉的连接靠分片的 `monitor` 兜底（恰一次 `left`，无幽灵成员）；分片崩溃重启后由 30 s `sweep` 清残留。
- **多人房间（>2）与成员快照推送** = P2，能力矩阵留行（R-S4）。`max_peers_per_room` 调到 3 时有「三人房间逐个寻址」用例，但出厂仍按 1:1 配置。

### S10-C ICE / STUN / TURN（`broker_ice`，与信令互不依赖）

新 app `apps/broker_ice/`：

| 模块 | 职责 |
|---|---|
| `broker_ice.app.src` | 依赖 `kernel, stdlib, sasl, crypto, broker_security, broker_metrics`；**不依赖** `ranch` / `broker_queue` / `broker_proto_webrtc` |
| `broker_ice_app` / `_sup` | `one_for_all`；`enabled => false` 时干净启动零 socket；`turn_ip` 缺失 / relay 段非法 / realm 缺失 → **启动期显式失败** |
| `broker_ice_udp` | socket owner + recv loop；`inet_udp`，`recbuf`/`active` 口径写明 |
| `stun_codec` | 手写 STUN 编解码：20 字节头（type/length/magic cookie/transaction id）、`XOR-MAPPED-ADDRESS`、`MESSAGE-INTEGRITY`（SHA-1，长期凭据）、`ERROR-CODE`、`FINGERPRINT` |
| `turn_allocation` | 每 allocation 一个进程（`temporary`）：`Allocate` / `Refresh` / `CreatePermission` / `ChannelBind` / `ChannelData` / `Send` / `Data`（**仅 UDP**） |
| `turn_auth` | TURN 长期凭据 → `broker_security:authenticate_conn/1` + `authorize/2`；输出 `key = MD5(user:realm:password)`，**口令不进日志** |

要点：

- **端口**：`3478/UDP`（STUN + TURN）、`49152-65535/UDP`（relay，可配窄区间如 `49200-49300`）。**不做** 5349、TURN over TCP、DTLS、ICE-lite、IPv6 候选（R-I6，能力矩阵留行）。
- **凭据**（R-I3）：与信令凭据**同账号**（同一张 `users` 表），但 TURN 用 `realm` 参与密钥派生；轮换靠改用户记录 + `Refresh` 重认证，**不引入 KMS**。
- **上限**（R-X5）：`max_allocations`（默认 1024）、`allocation_lifetime_s`（默认 600）、`max_permission_per_allocation`。
- 与 S10-B **并行**：S10-A 完成后 C 即可开工，不阻塞 B。

### S10-D 安全与一致性收口

| # | 任务 | 产出 |
|---|---|---|
| D.1 | 真实第三方客户端证据 | ✅ **已交付（2026-11-14）**：`test/protocol-compatibility/s10/`（见 §3、§2.4）。aiortc 1.13.0 三段证据全 PASS |
| D.2 | 「不落盘」证明 | ✅ **已交付（2026-11-14）**：`run_no_persist.sh` + `src/s10_no_persist{,_run}.erl`。跑完整 1:1 通话后 offset / 字节 / `.cursors` 三不变，并带两条负控（见 §2.4、§8） |
| D.3 | 安全专项 | ✅ **已交付（2026-11-14）**：8 个冻结用例钉住行为探测结论（route +3、conn +3、turn_allocation +2），`docs/security.md` §12.2/§12.3 留痕 |
| D.4 | 可观测 | ✅ **已交付（2026-11-14）**：`webrtc_conn` 结构化脱敏日志（`room`/`peer_id`/`bytes`，**永不记 `data`**）+ `turn_allocation` 生命周期日志；`broker_metrics` 冻结键集**不扩容**；`webrtc_route_SUITE:the_log_carries_room_peer_and_bytes_but_never_the_payload` 钉住「data/口令不进日志」。③ 房间/成员只读视图：**仍按「未排期」处理**（不在本阶段承诺） |
| D.5 | 能力矩阵 + 限制清单 | ✅ **已交付（2026-11-14）**：`docs/protocol-compatibility.md` §2 两行口径已更新 + 追加 §4.23 S10 能力/限制清单 + ADR-028/029 一致性；`docs/security.md` §12.2/§12.3；`docs/operations.md` §1.6/§1.7 端口表 + 防火墙表 + 日志说明；roadmap §12.2 Gate。D.8 的 §4.23.5 非目标逐行留痕（13 行）同批落地。③ 房间/成员只读视图：**仍按「未排期」处理**（不在本阶段承诺） |
| D.6 | 压测 / 容量 | ✅ **已交付（2026-11-14）**：`docs/benchmarks/2026-11-14-s10-capacity.md` + `test/protocol-compatibility/s10/bench/results/*.json`（14 信令 + 1 ICE）。信令：1–32 房（2–64 连接）顺序/并发 × 速率扫描 10–500/s + 不限速，走生产 `broker_proto_webrtc` 全路径（Python `SignalingClient`）。ICE：allocation 顺序 50/50（p50 893 µs）+ 并发 12/12（p50 3.2 ms，`max_allocations=16` 内）；relay ChannelData 突发 5000 帧 0.77 送达（~5.2k datagrams/s、1.28 MB/s）。**过程中发现并修复真实缺陷**：`turn_allocation:forward_to_peer/4` 返回 `ok` 污染 gen_server state，导致 relay 每次分配只中继一帧就 `badrecord` 崩溃（CT 只发一帧未暴露）；已修（返回 `St`）+ 回归用例 `consecutive_channel_data_frames_all_relay`（`turn_allocation_SUITE` 25/25） |
| D.7 | 文档同步 + ADR 定稿说明 | ✅ **已交付（2026-11-14）**：`docs/roadmap.md` §12 标题 + §12.1 各行 + §12.2 Gate S10 勾选 + 状态口径；`README.md` 状态行；`progress.md`；`docs/architecture.md`（版本行 v1.4、§1 目录树、§3.1 app 表两行、§5 env 表、§9 延期表新增 TURN 流控一行、§10 证据口径 1251/79）；`docs/operations.md`（§9 追加 WebRTC/ICE 容量基准段）；`docs/design/s10-execution-plan.md`（§2.4 D.6 段 + §7 门禁表 + 勾选清单）。ADR-028/029 各加「S10-D 定稿说明」批注（**冻结文本 D1~D8 / D1~D6 一字未改**）。**零回归全量复跑**：`rm -rf _build/test/extras && rebar3 ct` → **1251/1251、79 套件、零 FAILED、零 Skipped**（S10-C 基线 1241/79 + S10-D 在既有套件内的 10 例：`webrtc_route_SUITE` 14→18〔D.3 三例 + D.4 日志脱敏一例〕、`webrtc_conn_SUITE` 31→34、`turn_allocation_SUITE` 22→25〔D.3 两例 + D.6 relay 多帧回归一例〕= 1251，套件数不变）；`dialyzer` **0 warning**；`xref` 只剩 unused-export（285 条，其中 `broker_ice` 20 / `broker_proto_webrtc` 14，无 undefined/deprecated）；`rebar3 release` 装配成功，`lib/` 含 `broker_ice-0.1.0` 与 `broker_proto_webrtc-0.1.0`。**复跑留痕**：本机带外部负载（load average 一度 45–58 / 16 核），前两次全量跑各出现 1 例与本阶段无关的偶发失败（`broker_cluster_dist_SUITE` 的 epmd 未就绪、`mqtt_ws_conn_SUITE` / `broker_subscription_SUITE` 的 socket/定时抖动），三者单独复跑均全绿，第四次全量跑取得 1251/1251 干净结果 |
| D.8 | 非目标逐行留痕 | ✅ **已交付（2026-11-14）**：`docs/protocol-compatibility.md` §4.23.5 新增「非目标与裁剪项逐行留痕」表——§1.3 全部 9 项非目标 + R-I6 点名 5 项（5349/TLS、TURN over TCP、ICE-lite、Trickle ICE、IPv6）共 **13 行**，每行标「首期不做」口径与落点，与 §2 能力矩阵两行限制列交叉引用 |

## 2. 测试矩阵

### 2.1 已交付（S10-A 实测 45 例，全部 `port => 0`；S10-B 的扩展见 §2.2）

| 套件 | 覆盖 | 实测例数 |
|---|---|---|
| `webrtc_conn_SUITE` | 5 个 group：**handshake** 4（子协议协商 / 缺失 → 400 / 未知 → 400 / 服务端优先）；**auth** 8（`authenticated` + 16 字符 `peer_id` / 两条连接 `peer_id` 不同 / 错口令 / 未知用户 / 缺字段 / 未认证发信令 / 未认证非 JSON / `require_auth => false` 握手即放行）；**frames** 10（文本 `ping`→`pong` / 原生 9→10 / 两者并存 / binary→1003 / `binary_frames => ignore` / 缺 `to`→`invalid_message` / 带 `to`→S10-A 仍 `invalid_message` / 客户端 close / 超限→1009 / RSV→1002）；**timeouts** 4（认证窗口→1008 / 空闲→1001 / 文本 `ping` 续命 / `infinity` 不关）；**tls** 1（`wss` 走同一份连接模块） | **27** |
| `webrtc_boundary_SUITE` | ADR-028 §D7 源码级守卫：无 `broker_queue:` / `broker_router:` / `#broker_message{` / `broker_core` include / `broker_subscription:` / `.cursors`（**扫描前剥离注释**，否则 ADR 引文会误报）；`.app` 的 `applications` 不含 `broker_queue`/`broker_router`/`broker_subscription`/`broker_event`，且含 `broker_security`/`broker_ws`/`ranch` | **6** |
| `webrtc_validate_SUITE` | 启动门控：默认值合法 / 出厂 `broker_security.require_auth = []` 不阻塞启动 / 回环 + 无认证放行 / 非回环 + 无认证 → `insecure_listener` / 非布尔 `require_auth` → `invalid_require_auth` / 负 `auth_timeout_ms` / 零 `idle_timeout_ms` / `infinity` 合法 / 零 `max_frame_bytes` / 空子协议 / 非 binary 子协议 / 默认零 listener | **12** |

### 2.2 已交付（S10-B 实测 54 例 + `webrtc_conn_SUITE` 扩 4 例 + 边界套件扩 3 例，全部 `port => 0`）

| 套件 | 覆盖 | 实测例数 |
|---|---|---|
| `webrtc_signal_SUITE` | **constructors** 6（`authenticated` 只带 `peer_id` / `unauthorized` 无 `data` / `invalid_message` 无 `data` / `joined` 带 `username`+`peer_id` / `left` 带 `username`+`peer_id` / 五类都是 text 帧）；**broadcast** 7（`joined` 只发已有成员、加入者自己不收、`left` 只发剩余成员、离开者不收、`authenticated`/`unauthorized`/`invalid_message` 只回请求者） | **13** |
| `webrtc_room_SUITE` | **registry** 4（`join`+`lookup` / `phash2` 分片归属与表名 / `rooms/0` 只列非空房间 / `peers/1` 全员）；**membership** 4（同 pid 重复 `join` 幂等 / `peer_id` 冲突被拒 / `leave` 幂等 / 空房间 `leave` 不抛）；**capacity** 3（默认 2 拒第三人且拒者不在房间 / 显式 `max_peers` 生效 / 未知房间空列表）；**lifecycle** 3（正常断开 → 剩余成员收 `left` / `exit(Pid,kill)` 后**恰一次** `left` 且无后续 / 无幽灵成员，房间从 `rooms/0` 消失） | **14** |
| `webrtc_route_SUITE` | **delivery** 3（`to` 直投 + `from` 追加 / 转发的帧保留 `to` / 三人房间逐个寻址且他人收不到）；**transparency** 3（SDP 逐字节透传 / ICE candidate 原文透传 / 未知 `event` 名原样透传）；**refusals** 5（缺 `to` / 未知 `to` / 空 `to` / 缺 `event` 各回 `invalid_message`，以及拒绝后连接仍可用）；**isolation** 3（跨房间不泄漏 / 跨房间与未知响应**完全相同** / 客户端伪造的 `from` 被服务端覆盖） | **14** |
| `webrtc_acl_SUITE` | **join** 4（允许的房间可加入 / 拒绝发生在 `authenticated` 之前且不进注册表 / 尾部 `/` 前缀规则覆盖所有房间 / 拒绝后 close 1008）；**relay** 3（允许则正常转发 / 被拒房间整个不可达 / 逐房间规则互不影响）；**server_api** 3（`send/4` 送达 / 未知 peer → `{error, unknown_peer}` / `peers/1`）；**not_bypassable** 3（`data` 属性不放大 ACL / `event` 名不放大 ACL / 消息体里的 `tenant_id` 无效） | **13** |
| `webrtc_conn_SUITE`（扩展） | 原 27 例 + **4 例**：分片 `authenticate`（opcode 1 FIN=0 + opcode 0 FIN=1 重组）成功、无起始帧的续帧 → close 1002、客户端 close 帧回显同 code、保留码（1005）→ 回 1000；并把旧名 `a_message_with_to_is_invalid_message_in_s10a` 改为 `a_message_with_an_unknown_to_is_invalid_message` | **31** |
| `webrtc_boundary_SUITE`（扩展） | 原 6 例 + **3 例**：无 `mnesia:`/`broker_meta:`（成员不是控制面元数据）、无 `syn:`（peer 查找是分片内 ETS，不是全局进程组）、**S10-B 六个模块都在扫描集合里**（守卫的覆盖率本身被断言） | **9** |

### 2.3 已交付（S10-C 实测 72 例，全部 `port => 0`）

> 计划值与实测的差异：本表四套件的**计划合计 42 例**（12/8/14/8），实测 **72 例**（21/16/13/22）。差异全部是「按 RFC 逐条钉线格式」带来的用例粒度细化，不是范围扩张——见 §8「S10-C」第 11 条。

| 套件 | 覆盖 | 实测例数 |
|---|---|---|
| `stun_codec_SUITE` | 首部 20 字节与 length 字段（不含首部自身）、14 位 type 拆 method/class、属性 4 字节填充、截断/长度不匹配/坏 magic cookie 三类拒收、`XOR-MAPPED-ADDRESS` 往返 + 绑定 transaction（换 `tid` 即解不出原地址）、IPv6 明确拒绝、`MESSAGE-INTEGRITY` 往返 + 篡改检出 + 缺失属性、`FINGERPRINT` 往返 + 篡改检出 + **必须是最后一个属性**、`ERROR-CODE` 往返、`CHANNEL-NUMBER` 往返、七个 method 名往返（未知 method 保留整数）、`UNKNOWN-ATTRIBUTES` 列出未理解项、`SOFTWARE` 属 comprehension-optional | **21** |
| `turn_auth_SUITE` | `key = MD5(user ":" realm ":" password)` 与 RFC 5769 向量一致、`broker_security:long_term_key/2` 同向量、未知用户取 key 报错、挑战/响应往返、错口令 → 401、未知用户与错口令**不可区分**、无 `MESSAGE-INTEGRITY` → 401 带 `REALM`/`NONCE`、realm 不符 → 441、nonce 过期 → 438、伪造 nonce → 438、带 integrity 但缺 nonce → 400、未来 60 s 内 nonce 仍接受、ACL deny → 403、ACL 看到的主体是 turn action、**口令与 key 都不进日志**（带 probe 断言防空洞）、`enabled => false` 时不要求 realm | **16** |
| `stun_server_SUITE` | 裸 UDP Binding 回 `XOR-MAPPED-ADDRESS`（字节级校验）、同一响应与 `transaction_id` 无关、每个响应都带合法 `FINGERPRINT`、重放同一事务只应答一次、未知 comprehension-required 属性 → 420 + `UNKNOWN-ATTRIBUTES`、comprehension-optional 属性被忽略、未知 method → 400、`REQUESTED-TRANSPORT ≠ 17` → 442（在质询之前）、畸形报文静默丢弃、坏 cookie 静默丢弃、无 allocation 的 ChannelData 丢弃、`enabled => false` 一个 socket 都不开、监听端口可配 | **13** |
| `turn_allocation_SUITE` | `Allocate` 回落在池内的 relay 地址、回显 lifetime 且响应带 integrity、未认证 Allocate → 401 带 realm/nonce、同 5-tuple 二次 Allocate → 437、错口令 → 401、错 realm → 441、伪造 nonce → 438、`Refresh` 续命、`Refresh(0)` 拆除且端口归还、无 allocation 的 `Refresh` → 437、过期 allocation 被回收、端口池耗尽 → 508、`max_allocations` → 486、`CreatePermission` 后 `Send` 可达、无 permission 的 `Send` 被丢、`ChannelBind` 无 permission → 403、ChannelData 送达到 peer、peer 数据以 ChannelData 帧回来、无绑定则回落 Data indication、无 permission 的 peer 数据被丢、channel number 越界 → 400、`allocations/0` 快照同时给出 client 与 relay 端口 | **22** |

**约束**：全部 `port => 0`；不依赖外部网络；不新增 Umbrella 外进程（真实客户端证据另立 `test/protocol-compatibility/s10/`）。

### 2.4 已交付（S10-D D.1 + D.2 + D.3 + D.4 + D.6：真实客户端证据、不落盘证明、安全专项、可观测、压测/容量）

这两项**不是 CT 套件**：CT 覆盖协议状态机与门控顺序，这一层覆盖「真实独立实现能不能
跑通」与「跑通的同时内核有没有写」。放在 `test/protocol-compatibility/s10/`（照
`amqp/`、`mqtt/`、`nats/` 的兼容性证据目录惯例），由 `run_all.sh` 一键复跑。

| 段 | 脚本 | 断言 | 实测 |
|---|---|---|---|
| D.1-1 裸 STUN Binding | `stun_evidence.py`（无库） | 响应 `0x0101`、`tid` 原样、`XOR-MAPPED-ADDRESS` 解码等于服务器看到的源、`FINGERPRINT` 在场 | **PASS**（请求/响应逐字节 hex + 手工解码） |
| D.1-2 aiortc 信令 + srflx | `webrtc_evidence.py`（aiortc 1.13.0） | 两 peer `connected`、DataChannel 往返一致、SDP 含 `typ srflx` 且由我们的 STUN 签发 | **PASS**（18 个 srflx） |
| D.1-3 aiortc TURN Allocate | `turn_evidence.py`（aioice，`transport_policy=RELAY`） | 正确凭据 → `typ relay` 落在 `49500-49519`；错凭据 → 0 个 relay 候选 | **PASS**（`49500`；错凭据 0 个） |
| D.2 不落盘 | `run_no_persist.sh` → `src/s10_no_persist_run.erl` | seed 一条 → 完整 1:1 通话 → `diff` 为 `unchanged`（offsets / wal_bytes / `.cursors`）**且**两条负控都通过 | **PASS**（117 → 117 字节、`moved: []`；负控 A 117→228、负控 B 出现 `.cursors`） |

原始输出：`stun_evidence.jsonl`、`webrtc_signaling.jsonl`、`turn_evidence.jsonl`、
`no_persistence.jsonl`（最后一次干净跑的原文）。

**D.2 的两个设计点（都不是装饰）**：

1. **必须把 `broker_subscription` 起起来**。它的 100 ms cursor tick 是唯一会写
   `.cursors` 的东西；不起它，「没有 cursor 文件」就是「没人会写」的同义反复。
   `s10_node:boot/0` 因此把 subscription kernel 与 WAL 存储一起拉起。
2. **必须带负控**。一个永远返回 `unchanged` 的快照也能让「不落盘」通过。负控 A（一
   次 append 必须让 offsets + wal_bytes 都动）证明水位/字节检测器看得见写；负控 B
   （真订阅 + ack 必须让 `.cursors` 出现）证明 cursor 检测器看得见文件。
3. **baseline 先 seed 一条消息**。空 WAL 的 `0 == 0` 不构成证据：seed 之后 baseline
   是 `high=2 / 117 字节`，`unchanged` 才是关于一个活着的写者的观察。

**D.6 压测 / 容量（2026-11-14 交付）**：

报告 [`docs/benchmarks/2026-11-14-s10-capacity.md`](../benchmarks/2026-11-14-s10-capacity.md)，
原始 JSON 在 `test/protocol-compatibility/s10/bench/results/`（14 个 `webrtc_*.json` +
`ice_bench.json`），一键复跑 `bench/run_bench.sh`。它同样**不是 CT 套件**：`run_bench.sh`
自己起证据节点、跑矩阵、拆节点，只绑回环临时端口。

| 段 | 脚本 | 断言 | 实测 |
|---|---|---|---|
| D.6-1 信令矩阵 | `bench/webrtc_bench.py`（Python `SignalingClient`，生产 `broker_proto_webrtc` 全路径） | 连接数 × 房间数 × 速率（顺序 + 并发）下的吞吐 / p50 / p99，`signals_relayed == signals_sent`、`errors == 0` | **PASS**：32 连接并发 1498.7/s（p50 1.6 ms）；顺序稳定 ~46/s（p50 1.4 ms）；速率扫描 10–500/s + 不限速（6346.8/s，但 p50 冲到 276 ms，如实标出） |
| D.6-2 ICE allocation 速率 | `bench/ice_bench.erl` → `ice_test_client` | 顺序 50 次 + 并发 12 路（`max_allocations=16` 内）全成功，逐次 `Refresh(0)` 释放 | **PASS**：50/50（p50 893 µs）、12/12（p50 3.2 ms） |
| D.6-3 relay 吞吐 | `bench/ice_bench.erl`（ChannelData 经绑定信道，256 B 载荷） | 5000 帧突发的送达率与 datagrams/s | **PASS（如实标丢包）**：3836/5000 送达（0.77）、5238 datagrams/s、1.28 MB/s |

**D.6 的三个设计点（都不是装饰）**：

1. **allocation 必须显式 `Refresh(0)` 释放**。关客户端 socket **不**释放 broker 端的
   allocation（它活到 `allocation_lifetime_s = 600`），顺序测若不释放会撞满
   `max_allocations` 并让后面全部失败。这与 RFC 5766 §7.2 以及 ADR-029 D4 一致。
2. **relay 送达率如实给出，不抹平**。客户端不节流地连续发，回环 UDP 接收缓冲（1 MiB）
   装不下就丢。报表用「首包 → 末包」时间跨度算速率，`delivered_ratio` 直接写 0.77——
   这既证明 relay 路径能 sustain ~5k datagrams/s，也证明它**没有**上层流控（属非目标）。
3. **harness 带内存守卫与断点续跑**。机器在外部负载下可用内存会掉到几百 MB 并把压测
   进程 OOM-kill；`run_sig` 在每例前等可用内存 ≥ 800 MB（`LC_ALL=C free` 解析，本机
   locale 是 zh_CN），并按「`webrtc_<tag>.json` 已存在即跳过」续跑。

**D.6 顺带修复的真实缺陷**（详见 §8 与 ADR-029「S10-D 定稿说明」）：
`turn_allocation:forward_to_peer/4` 曾把 `gen_udp:send` 的 `ok` 当 gen_server 新 state
返回，使 relay 每次 allocation **只中继一帧**就 `badrecord` 崩溃。CT 只发一帧、cast 又
是异步的，从未暴露；只有多帧中继的压测能戳穿。修复后 `turn_allocation_SUITE` 25/25。

## 3. 证据计划（真实第三方客户端）

> **状态：D.1 + D.2 已交付（2026-11-14）**，实际落地与下面计划稿的差异见 §8「S10-D」
> 与 §2.4。计划稿原文保留，偏差处在下文就地加批注。

- **主选：Python `aiortc`**（pip 安装到 `/tmp/opencode/s10-libs`，方式同 S9-F 的官方 SDK；`PYTHONPATH` 注入，**不进提交**）。
  - **信令**：两个 `RTCPeerConnection` 都连 Broker 的 `wss://127.0.0.1:<port>/websocket/<room>`，走完 `offer → answer → candidate`（含 trickle），断言媒体协商完成（不需要真正收发音视频帧，`aiortc` 的 `connectionState` 到位即可）。
    - **批注（D.1）**：aiortc 1.13.0 走**全 ICE**（候选内联 SDP，**无 trickle**），故「交换 SDP 即驱动 ICE」。证据因此比计划更强一点：不只是 `connectionState` 到位，还开了一条 `RTCDataChannel` 并断言载荷往返一致。
  - **STUN**：`stun:127.0.0.1:3478` 得到 `srflx` candidate；并加一份**裸 UDP Binding 请求/响应原文**（十六进制 + 解码），不依赖任何库。
    - **批注（D.1）**：`3478` 换成临时端口（`port => 0`）；`strflx` 地址由主机非回环 IPv4 通告（沙箱禁止「非回环源 → 回环目的」UDP，见 §2.4 与 README「诚实偏差」）。
  - **TURN**：`iceTransportPolicy="relay"` + `turn:` 凭据，断言选中的 candidate pair 类型为 `relay`，且 relay 端口落在配置段内。
    - **批注（D.1）**：aiortc 1.13.0 的公开 `RTCConfiguration` **没有** `iceTransportPolicy`，故越过公开 API 设底层 `aioice.Connection.transport_policy = RELAY`（RFC 9429 §3.5.3 等价）。断言的是 **relay 候选的类型与端口**；relay-to-relay **媒体**未由 aioice 完成（它从不发 `CreatePermission`，被 `broker_ice` 按 RFC 5766 §9 回 403），见 §8。
- **备选**：环境里有 headless Chromium 时，加一份浏览器侧同样时序（更强的证据）；没有就**如实标注**「以 aiortc 为第三方实现，非浏览器」。
  - **批注（D.1）**：环境无 headless Chromium，已按计划如实标注「非浏览器」。
- **落盘**：`test/protocol-compatibility/s10/README.md`（复跑命令 + 前置约束）+ 脚本 + `*.out` / `*.jsonl` 原文；`.gitignore` 加 s10 scratch 段（`__pycache__/`、`data*/`、`node.out`/`node.err`、`*.beam`）。
- **诚实边界**（写进报告）：证据节点是 `127.0.0.1` 回环，**不声称**公网 NAT 穿透、真实运营商网络、TLS 证书链、浏览器兼容矩阵。
  - **批注（D.1）**：WSS 信令确实走 `127.0.0.1` 回环 TCP；但 **ICE/STUN/TURN 的 UDP 方向**必须用主机非回环 IPv4（沙箱限制），故「全回环」这句在上行证据里不成立，已在 README 写明。

## 4. 端口 / 配置 / 依赖表

`broker_proto_webrtc` 与 `broker_ice` 两部分**均已实现**（S10-A + S10-B；S10-C）。

### 4.1 端口

| 端口 | 传输 | 默认 | 状态 |
|---|---|---|---|
| 8084 | TCP（wss；明文仅回环） | **关**（`listeners => []`） | **S10-A 已实现**：app 随 release 装配，出厂不占端口。与既有 8080/8083/1883/8081/8082 零冲突 |
| 3478 | UDP | **关**（`enabled => false`） | **S10-C 已实现**：STUN Binding + TURN。出厂不 bind，`gen_udp:open(3478)` 可成功 |
| 49152-65535 | UDP | 关（随 3478 一起开） | **S10-C 已实现**：TURN relay，可配窄区间（用例用 `{49210, 49212}` 验证池耗尽） |
| ~~5349~~ | — | **不做** | TURN over TLS，首期非目标（R-I6，能力矩阵留行） |
| ~~3478/TCP~~ | — | **不做** | TURN over TCP，首期非目标；`REQUESTED-TRANSPORT = 6` 回 442 |

**端口占用复核（2026-11-12，写计划时实跑 `ss -ltnup`）**：`8080`、`8083` 正在监听（用户进程，勿动）；`8084`、`3478`、`49152` 段当时无占用。S10-A 交付时全量 CT 与两个 release 装配均在 `port => 0` 下跑完，未占用任何固定端口。

### 4.2 配置（`broker_proto_webrtc` / `broker_ice`）

**S10-A 已实现（`broker_proto_webrtc`）**：

| env | 默认 | 说明 |
|---|---|---|
| `listeners` | `[]` | 出厂零监听；示例配置给 `#{port => 8084}` |
| `require_auth` | `true` | **本 app 自己的键**（ADR-028 §D5，照 `broker_proto_a2a`/`broker_proto_mcp`）。`false` **只在所有 listener 都绑回环时**才被接受；非回环 + `false` → 启动失败 `{insecure_listener, Port, Ip}`。**不读 `broker_security.require_auth`**——那是「必须认证的协议名列表」 |
| `subprotocols` | `[<<"webrtc.v1">>]` | 缺失/未知 → 400；空或非 binary → 启动失败 |
| `auth_timeout_ms` | 5000 | 上游 `ws_auth_delay` 是 300 ms 且未记载；这里显式化。超时 → close 1008 |
| `idle_timeout_ms` | 60000 | `infinity` 可关（启动校验接受该值） |
| `max_frame_bytes` | 262144 | 单帧上限，直接交给 `ws_frame:decode/2`；超限 close 1009 |
| `binary_frames` | `reject` | `reject` → close 1003；`ignore` → 丢帧保持连接（上游行为，显式退出；不写日志） |
| `max_connections` | 1024 | 每个 listener 的连接上限（**代码兜底，`.app.src` 未声明**；listener spec 的 `max_connections` 逐条覆盖） |

**S10-B 新增（`broker_proto_webrtc`）**：

| env | 默认 | 说明 |
|---|---|---|
| `max_peers_per_room` | 2 | 首期 1:1。超额 → `invalid_message` + close 1008。`join/4` 的 `Opts` 可带 `max_peers` 逐次覆盖（用例用它构造三人房间）；非正整数 → 启动失败 `{invalid_max_peers_per_room, V}`。**代码兜底，`.app.src` 未声明** |
| `room_shards` | `undefined` → `schedulers_online` | 分片数（`phash2(Room, N) + 1`）。**改值必须重启**：分片进程不重建。非正整数 → 启动失败 `{invalid_room_shards, V}`。**代码兜底，`.app.src` 未声明** |

**后续修补（`broker_proto_webrtc`，pre-Upgrade 读超时）**：

| env | 默认 | 说明 |
|---|---|---|
| `handshake_read_timeout_ms` | 5000 | TCP/TLS 握手及 `set_active` 成功后启动的一次总窗口；部分字节不续期，完整 `\r\n\r\n` 撤销。超时直接关 socket，无 WebSocket close 帧，并正常退出释放 Ranch 槽。只接受正整数，否则 `{error, {invalid_handshake_read_timeout_ms, V}}` |

**S10-C 已实现（`broker_ice`）**：

| env | 默认 | 说明 |
|---|---|---|
| `enabled` | `false` | 出厂零 socket。`false` 时 `config/0` 直接返回 `#{enabled => false}`，**不要求** `realm`/`turn_ip`（少一个必填项就少一次启动失败） |
| `port` | 3478 | UDP 监听端口。**代码与 `.app.src` 均声明** |
| `turn_ip` | `undefined` | 必填（`enabled => true` 时）；必须是 IPv4 四元组。缺失时回落到 `hostname` 的**首条 A 记录**，仍无 → `{error, {missing_config, turn_ip}}` / `{error, {turn_ip_unresolved, H}}`；非 IPv4 → `{error, {invalid_turn_ip, V}}` |
| `hostname` | `undefined` | 只用于解析 `turn_ip`，没有第二个用途 |
| `realm` | `undefined` | 必填；参与长期凭据密钥派生。缺失 → `{missing_config, realm}`；非 binary 或空 → `{invalid_realm, V}` |
| `nonce_secret` | `undefined` | 非白名单 nonce 的 HMAC 密钥。`undefined` → 每 boot `crypto:strong_rand_bytes(32)`（重启即失效所有 nonce，正确：allocation 也一起没了）；显式配置但 < 16 字节 → `{invalid_nonce_secret, V}` |
| `relay_port_range` | `{49152, 65535}` | relay 端口池。越出 49152-65535 或 `Min > Max` → `{invalid_relay_port_range, {Min, Max}}` |
| `max_allocations` | 1024 | 超出 → `486 Allocation Quota Reached` |
| `allocation_lifetime_s` | 600 | 客户端请求的 lifetime 被 clamp 到此值；`Refresh` 续命 |
| `max_permissions_per_allocation` | 16 | `CreatePermission` 超限 → 508 |
| `max_channels_per_allocation` | 16 | `ChannelBind` 超限 → 508 |
| `recbuf_bytes` | 262144 | socket 收发缓冲。TURN 转发的是媒体形状的流量，默认高于内核 128 KB |

### 4.3 依赖账本

| 项 | 变更 | 依据 |
|---|---|---|
| `ranch 2.3.0` | 复用（已有） | `ranch_protocol` + `ranch_embedded_sup` + ssl transport |
| `broker_ws` | 复用（已有） | `ws_handshake` / `ws_frame`，不再写第二份 RFC 6455 |
| OTP `json` / `crypto` | 复用（已有） | S9 全线已在用 |
| `cowboy` | **不引入** | hex 元数据 2.0.0 要求 `ranch ~> 1.4.0`，与本仓 2.3.0 冲突；且该版本线在两条 2026 年公告的受影响区间 |
| `syn` | **不引入** | 房间注册表用分片 ETS，不需要全局进程组 |
| `jsx` | **不引入** | OTP 28 自带 `json` |
| `stun` | **不引入** | 拖 `fast_tls 1.0.20` + `p1_utils 1.0.10`，只为 5349（首期不做）；S10-C 手写 `stun_codec` 取代它 |

**净新增运行时依赖：0（S10-A / S10-C 实测确认）。** `broker_proto_webrtc` 的 `applications` 只有 `kernel, stdlib, sasl, ssl, ranch, crypto, broker_ws, broker_security, broker_metrics`；`broker_ice` 的 `applications` 只有 `kernel, stdlib, sasl, crypto, broker_security, broker_metrics`（无 `ranch` / `broker_ws` / `broker_core`）；`rebar.config` 的 `deps` 一行未改，只在两份 relx 清单各加一行 app 名。`broker_ice` **不写** `broker_metrics`——ADR-016 冻结键集，`connection` 指标不加新键（ADR-029 §D1）。

## 5. DoD（对照 Gate S10）

**S10-A 已勾选**：

- [x] 子协议强制、binary → 1003、双 ping/pong、认证窗口 → 1008、空闲超时 → 1001、`infinity` 可关、默认零 listener，全部有真实 socket 用例（45 例 / 3 套件）
- [x] 认证接 `broker_security:authenticate_conn/1`；`peer_id` 服务端铸造（16 字符）；口令不进日志
- [x] ADR-028 边界由源码级守卫守护（无 `broker_queue:` / `broker_router:` / `#broker_message{` / `broker_core` include）
- [x] 既有 `rebar3 ct` 零回归：**1108/1108、71 套件**（基线 1063/68；设计稿 §4.3 写的 823/823 是 2026-11-11 写稿时的快照，冻结原文不改）；`dialyzer` 0 warning；`xref` 新 app 只剩 1 条**预期**告警（`broker_proto_webrtc_app:validate/0` 仅供 `webrtc_validate_SUITE` 调用，与 `broker_proto_acp_app:validate_agents/1` 同性质）；`rebar3 release` 与 `rebar3 as quic release` 均装配成功

**S10-B 已勾选**：

- [x] 五类服务器事件（`authenticated`/`unauthorized`/`invalid_message`/`joined`/`left`）的**广播集合与线格式**由 `webrtc_signal_SUITE`（13 例）+ `webrtc_room_SUITE`（14 例）钉死，`unauthorized`/`invalid_message` 确认**无 `data` 字段**
- [x] ACL 越权 / 跨房间 `to` / 未知 `peer_id` / 伪造 `peer_id` 专项用例通过且 **handler 不崩溃**（`webrtc_acl_SUITE` 13 + `webrtc_route_SUITE` 14）
- [x] 断线清理两条路径：`terminate/2` 与 `exit(Pid, kill)`（后者由分片 `monitor` 兜底，`left` 恰一次、无幽灵成员）
- [x] ADR-028 §D3 的「广播在分片内」由实现位置保证（`webrtc_room_shard` 持锁期间扇出），边界套件扩到 **9 例**（新增无 `mnesia`/`broker_meta`/`syn`，以及「六个新模块都在扫描集合里」）
- [x] 既有 `rebar3 ct` 零回归：**1169/1169、75 套件**（74 个 `apps/*/test/` 套件 + `test/integration/s1_e2e_SUITE`）（S10-A 基线 1108/71 + S10-B 54 例 / 4 套件 + `webrtc_conn_SUITE` 扩 4 例 + 边界 3 例）；`dialyzer` 0 warning（过程中删掉 3 处不可达的 `{binary, _}` 分支）；`xref` 全仓 265 条全部是 unused-export；两份 release 均装配成功

**S10-C 已勾选**：

- [x] 手写 `stun_codec`（20 字节头 / `XOR-MAPPED-ADDRESS` / `MESSAGE-INTEGRITY` SHA-1 长期凭据 / `ERROR-CODE` / `FINGERPRINT` / `UNKNOWN-ATTRIBUTES`）逐条线格式由 `stun_codec_SUITE` **21 例**钉死，**未引入 `stun` hex 包**（净新增依赖保持 0）
- [x] 裸 UDP Binding 请求/响应真实 socket 用例 **13 例**（`stun_server_SUITE`），含未知 method → 400、坏 cookie 静默丢弃、`REQUESTED-TRANSPORT ≠ 17` → 442
- [x] TURN `Allocate`/`Refresh`/`CreatePermission`/`ChannelBind`/`ChannelData`/`Send`/`Data` 走真实 UDP **22 例**（`turn_allocation_SUITE`），含过期回收、端口池耗尽 → 508、`max_allocations` → 486、无 permission 的 `ChannelBind` → 403
- [x] 长期凭据接 `broker_security` 同一张 `users` 表，ACL 走 `authorize/2`（新 action `turn_allocate`/`turn_refresh`/`turn_permission`/`turn_channel`/`turn_send`，`destination => <<"$ice/turn">>`），口令与派生 key **不进日志**（`turn_auth_SUITE` 16 例，含 probe 防空洞断言）
- [x] 出厂姿态：`enabled => false` → `config/0 = {ok, #{enabled => false}}`、监督树空、`broker_ice_udp`/`turn_allocation_sup` 未注册、3478 仍可被 `gen_udp:open/2` 拿到
- [x] 既有 `rebar3 ct` 零回归：**1241/1241、79 套件**（S10-B 基线 1169/75 + 本阶段 72 例 / 4 套件）；`dialyzer` **0 warning**；`xref` 只剩 unused-export（本 app 20 条，全部是只被测试或运维调用的导出）；`rebar3 release` 装配成功，`lib/broker_ice-0.1.0` 存在

**Gate S10 剩余项（S10-D 已全部收口）**：

- [x] 一份**真实第三方客户端**证据落盘 `test/protocol-compatibility/s10/`：`RTCPeerConnection` 完成 offer/answer/candidate 全时序 + STUN/TURN 连通性；一行能力矩阵 + 逐项限制清单 — **D.1 + D.5 已交付**
- [x] 信令「瞬时转发、不落盘」由 ADR-028 冻结并有测试证明（分区 `committed` offset 不变、数据目录无增长、`.cursors` 不写）— **D.2 已交付**
- [x] STUN/TURN 认证接身份表、凭据轮换、日志脱敏有专项用例；端口矩阵与防火墙要求写入 `docs/operations.md` — **D.3 + D.4 + D.5 已交付**
- [x] 压测 / 容量报告落盘，数字全部来自实测（`docs/benchmarks/2026-11-14-s10-capacity.md` + 15 个原始 JSON〔14 信令 + 1 ICE〕）— **D.6 已交付**
- [x] ADR-028/029 定稿说明；roadmap / architecture / operations / security / README / progress / protocol-compatibility 同步 — **D.7 已交付**
- [x] §1.3 非目标与 §3.9 裁剪项在能力矩阵中逐行留痕 — **D.8 已交付**
- [x] 既有 `rebar3 ct` 零回归（**1251/1251、79 套件**，2026-11-14 S10-D 收尾复跑；S10-C 基线 1241/79）；`dialyzer` 0 warning；`xref` 只剩 unused-export；`rebar3 release` 装配成功 — **D.7 已交付**

## 6. 风险与回退

| 风险 | 触发信号 | 应对 |
|---|---|---|
| 纯内存扇出撑不住连接数 | S10-D 压测下万级连接 / 千级房间调度饱和、`left` 抖动 | 上调 `room_shards`；控制面批量扇出；**不**回退到内核写路径 |
| 运维可见性不足（信令不进内核） | 运维无法订阅「谁加入/离开」 | 日志特征表先兜；房间/成员只读视图**当前按「未排期」**（D.4 ③），需要时在 `broker_admin` 既有只读范式上单独立项，不夹带 |
| `aiortc` 不能代表浏览器行为 | TURN 路径 aiortc 通过、浏览器失败 | 加 Chromium 证据；否则把「浏览器兼容性」写成限制 |
| in-tree STUN/TURN 工作量低估 | S10-C 首个 spike 超预算 | 拆 C1（STUN Binding）→ C2（TURN Allocate/Refresh）→ C3（Permission/Channel/relay），各自单独 gate；**不**为此引入 `stun` 包 |
| 集群需求提前 | 需要跨节点房间 | 单独立项（涉及 ADR-021 归属/epoch），S10 不做 |
| 防火墙不放行 49152-65535/UDP | 部署环境拒绝大段 UDP | 提供窄区间配置 + `docs/operations.md` 防火墙表 |
| **OQ-1 判断错**（控制面也不该留在内存） | S10-D 审计要求「可回放加入/离开」 | 回到 ADR-028 的「无日志发布」备选并**先改内核、先改 ADR**；不在实现里偷偷混用 |

**回退姿势**：S10-A/B 全在 `broker_proto_webrtc` 内且默认关闭——删 app + 两行 relx 清单即完全回退。S10-C 是独立 app，单独回退。都不触碰既有六协议代码路径。

## 7. 门禁实测表（逐阶段交付后回填）

**S10-D 部分实测（2026-11-14，D.1 + D.2 + D.3 + D.4）**：

| 门禁 | 命令 | 结果 |
|---|---|---|
| 真实第三方客户端证据（D.1） | `./run_evidence.sh`（aiortc 1.13.0，三段） | **三段全 PASS**：裸 STUN Binding（`0x0101` + XOR-MAPPED-ADDRESS 手工解码 + FINGERPRINT）；两 aiortc peer `connected` + DataChannel 载荷往返一致 + 18 个 `typ srflx`；TURN 正确凭据落在 `49500-49519`、错误凭据 0 候选 |
| 不落盘运行时证明（D.2） | `./run_no_persist.sh` | **PASS**：seed 后 baseline `offsets=[{P1,0,1},{P0,0,2}]`、`wal_bytes=117`、`cursors=[]`；完整 1:1 通话后三者**逐字段不变**（`moved: []`）；负控 A append → `{P0,0,3}` + 228 字节；负控 B 真订阅 + ack → `.cursors` 出现 |
| 安全专项冻结用例（D.3） | `rebar3 ct`（affected suites） | **全绿**：`webrtc_route_SUITE` 17、`webrtc_conn_SUITE` 34、`webrtc_acl_SUITE` 13、`webrtc_signal_SUITE` 13、`turn_allocation_SUITE` 24（D.6 后为 25，见下行）；新增 8 例覆盖类型混淆 / 持续滥用退化 / 回环自投 / 深嵌套+非法 UTF-8 健壮性 / 超大 `to` 帧界 / channel 闭区间 / 畸形 LIFETIME 健壮性 |
| 可观测（D.4） | `rebar3 ct`（route + conn + turn_allocation + turn_auth） | **全绿**：`webrtc_route_SUITE` 18（+1 日志脱敏例）、`webrtc_conn_SUITE` 34、`turn_allocation_SUITE` 24（D.6 后为 25）、`turn_auth_SUITE` 16（`no_password_or_key_reaches_the_log` 仍过）；`webrtc_conn` 加结构化脱敏日志、`turn_allocation` 加生命周期日志；`broker_metrics` 键集未动 |
| 全量 CT / dialyzer / xref / release | 同 S10-C 命令 | **已复跑（2026-11-14）**：`rebar3 ct` → **1251/1251、79 套件、零 FAILED、零 Skipped**（S10-C 基线 1241/79 + S10-D 在既有套件内的 10 例：`webrtc_route_SUITE` 14→18、`webrtc_conn_SUITE` 31→34、`turn_allocation_SUITE` 22→25；套件数不变）；`dialyzer` **0 warning**；`xref` 285 条全部 unused-export（无 undefined/deprecated），`broker_ice` 20 / `broker_proto_webrtc` 14；`rebar3 release` 装配成功且 `lib/` 含 `broker_ice-0.1.0` 与 `broker_proto_webrtc-0.1.0` |
| 压测 | 见 `docs/benchmarks/2026-11-14-s10-capacity.md` §1 | **已由 S10-D D.6 完成**：信令 32 连接并发 1498.7/s（p50 1.6 ms）；ICE allocation 顺序 p50 893 µs / 并发 12 路 p50 3.2 ms；relay ~5.2k datagrams/s（0.77 送达，如实标出）。报告 + 14 信令 JSON + 1 ICE JSON 落盘 |

**S10-C 实测（2026-11-14）**：

| 门禁 | 命令 | 结果 |
|---|---|---|
| 全量 CT | `rm -rf _build/test/extras && rebar3 ct` | **1241/1241 全绿、79 套件**（S10-B 基线 1169/75 + `stun_codec_SUITE` 21 + `turn_auth_SUITE` 16 + `stun_server_SUITE` 13 + `turn_allocation_SUITE` 22 = 72 例 / 4 套件），零 FAILED、零 Skipped |
| 静态分析 | `rebar3 dialyzer` | **0 warning**（初版 6 条：`message()` 把解码器输出字段 `type` 声明为必填，调用方编码时无从提供 → 改为可选；`respond/5` 对 `undefined` key 走 `add_integrity/2` 触发 `function_clause`，连带 4 条 no-local-return） |
| xref | `rebar3 xref` | 全仓**只剩 unused-export**，本 app **20 条**（`stun_codec` 的编解码/属性访问器多数只被测试调用、`broker_ice_udp:port/0`/`allocations/0` 是运维与测试入口、`broker_ice_app:validate/0`/`config/0` 同姿态），与既有 app 的测试入口同性质，零非预期告警 |
| Release（默认） | `rebar3 release` | 装配成功，`_build/default/rel/unified_mq/lib/broker_ice-0.1.0` 存在 |
| 出厂 release 启动 | 装配出的 `sys.config`（无 `broker_ice` 段）+ `-pa` 加载后 | `validate/0 → ok`；`config/0 → {ok, #{enabled => false}}`；`ensure_all_started(broker_ice)` 后 `supervisor:which_children(broker_ice_sup) → []`，`whereis(broker_ice_udp) → undefined`、`whereis(turn_allocation_sup) → undefined`；**3478/UDP 仍可被 `gen_udp:open/2` 拿到**（零 socket） |
| STUN/TURN 证据 | `turn_allocation.py` + 裸 UDP `stun_raw.py` | **已由 S10-D D.1 完成**（aiortc 1.13.0，见 §2.4 与 §7 的 S10-D 段）：裸 UDP Binding + aiortc TURN Allocate 均 PASS |
| 压测 | 见 `docs/benchmarks/2026-11-14-s10-capacity.md` §1 | **已由 S10-D D.6 完成**：信令 32 连接并发 1498.7/s（p50 1.6 ms）；ICE allocation 顺序 p50 893 µs / 并发 12 路 p50 3.2 ms；relay ~5.2k datagrams/s（0.77 送达，如实标出）。报告 + 14 信令 JSON + 1 ICE JSON 落盘 |

**S10-B 实测（2026-11-13）**：

| 门禁 | 命令 | 结果 |
|---|---|---|
| 全量 CT | `rm -rf _build/test/extras && rebar3 ct` | **1169/1169 全绿、75 套件**（74 个 `apps/*/test/` 套件 + `test/integration/s1_e2e_SUITE`）（S10-A 基线 1108/71 + `webrtc_signal_SUITE` 13 + `webrtc_room_SUITE` 14 + `webrtc_route_SUITE` 14 + `webrtc_acl_SUITE` 13 + `webrtc_conn_SUITE` 27→31 + `webrtc_boundary_SUITE` 6→9），零 FAILED、零 Skipped |
| 静态分析 | `rebar3 dialyzer` | **0 warning**（初版 2 条：`send_event/2` 与 `webrtc_room_shard:send_frame/2` 的 `{binary, _}` 分支不可达——五类事件全是 text 帧，已删；同源的 `handle_info({binary, _})` 一并删） |
| xref | `rebar3 xref` | 全仓 **265 条**，全部 unused-export（S10-A 时 252 条；新增 13 条均为 `webrtc_room_registry`/`webrtc_room_shard`/`webrtc_server` 的对外 API 与 `start_link/0,1`，与既有 app 的测试入口同性质），零非预期告警 |
| Release（默认） | `rebar3 release` | 装配成功，`_build/default/rel/unified_mq/lib/` 含 `broker_proto_webrtc-0.1.0` |
| Release（quic profile） | `rebar3 as quic release` | 装配成功，`_build/quic/rel/unified_mq/lib/` 含 `broker_proto_webrtc-0.1.0` |
| 出厂 release 启动 | 装配出的 `sys.config`（无 `broker_proto_webrtc` 段）+ `-pa` 加载后 | `validate/0 → ok`；`ensure_all_started` 后监督树子进程只有 `webrtc_room_registry`，**零 listener**；`webrtc_room_registry:rooms() → []`；`shard_count() → 16`（= `schedulers_online`） |
| 信令证据 | `webrtc_peer.py`（aiortc） | **已由 S10-D D.1 完成**（`webrtc_evidence.py`，见 §2.4）：两 aiortc peer `connected` + DataChannel 往返 |
| 「不落盘」证明 | S10-0 的 `assert_no_persistence` 脚本 | **已由 S10-D D.2 完成**（S10-0 的 spike 里并没有这个脚本，见 §8「S10-D」第 1 条）：`run_no_persist.sh` + 两条负控 |
| 压测 | 见 `docs/benchmarks/2026-11-14-s10-capacity.md` §1 | **已由 S10-D D.6 完成**：信令 32 连接并发 1498.7/s（p50 1.6 ms）；ICE allocation 顺序 p50 893 µs / 并发 12 路 p50 3.2 ms；relay ~5.2k datagrams/s（0.77 送达，如实标出）。报告 + 14 信令 JSON + 1 ICE JSON 落盘 |

**S10-A 实测（2026-11-13）**：

| 门禁 | 命令 | 结果 |
|---|---|---|
| 全量 CT | `rm -rf _build/test/extras && rebar3 ct` | **1108/1108 全绿、71 套件**（基线 1063/68 + 本阶段 45 例 / 3 套件），零 FAILED、零 Skipped |
| 静态分析 | `rebar3 dialyzer` | **0 warning**（过程中修掉 2 条：`auth_timer` 收到 `cancel_timer/1` 的返回值而非 `undefined`；`close_code/1` 的兜底分支被判不可达 → 收成 `payload_too_large → 1009` + catch-all `1002`） |
| xref | `rebar3 xref` | 新 app 只剩 **1 条**预期告警：`broker_proto_webrtc_app:validate/0`（导出只服务 `webrtc_validate_SUITE`，与 `broker_proto_acp_app:validate_agents/1` 同一姿态）。初版另有 6 条已删（`webrtc_conn` 4 个测试导出 + `broker_proto_webrtc_sup` 2 个）。全仓 **252 条**，全部是 unused-export，其中 251 条属既有 app |
| Release（默认） | `rebar3 release` | 装配成功，`_build/default/rel/unified_mq/lib/` 含 `broker_proto_webrtc-0.1.0` |
| Release（quic profile） | `rebar3 as quic release` | 装配成功，`_build/quic/rel/unified_mq/lib/` 含 `broker_proto_webrtc-0.1.0` |
| 出厂 release 启动 | 以装配出的 `sys.config` 加载后 `broker_proto_webrtc_app:validate/0` | `ok`；`listeners => []`；`ensure_all_started(broker_proto_webrtc)` → `{ok, [...broker_proto_webrtc]}`，监督树子进程为空（零端口） |
| 信令证据 | `PYTHONPATH=/tmp/opencode/s10-libs /usr/bin/python3 test/protocol-compatibility/s10/webrtc_peer.py` | **已由 S10-D D.1 完成**（S10-A 当时无 `to` 转发，1:1 信令走不通；S10-B 补齐后由 D.1 跑通） |
| STUN/TURN 证据 | 同上（`turn_allocation.py` + 裸 UDP `stun_raw.py`） | **已由 S10-D D.1 完成** |
| 「不落盘」证明 | S10-0 的 `assert_no_persistence` 脚本 | **已由 S10-D D.2 完成** |
| 压测 | 见 `docs/benchmarks/2026-11-14-s10-capacity.md` §1 | **已由 S10-D D.6 完成**：信令 32 连接并发 1498.7/s（p50 1.6 ms）；ICE allocation 顺序 p50 893 µs / 并发 12 路 p50 3.2 ms；relay ~5.2k datagrams/s（0.77 送达，如实标出）。报告 + 14 信令 JSON + 1 ICE JSON 落盘 |

## 8. 落地偏差记录

> 格式照 `docs/design/s9-f-execution-plan.md` §落地偏差记录：每条写「计划 → 实际 → 为什么 → 留痕位置」。设计稿原文不改，偏差只在这里与 ADR 批注里记。

### S10-D（2026-11-14，D.1 + D.2 + D.3 + D.4 + D.6 + D.7）

1. **D.2 说的「复用 S10-0 的 `assert_no_persistence` 脚本」并不存在**
   - 计划：§1 D.2 与 §7 的 S10-A/B/C 三张表都写「S10-0 的 `assert_no_persistence` 脚本」，§3 说「脚本退出码 0；S10-D 直接复用」。
   - 实际：`spikes/s10_0_ws_signal/` 里**没有**这个脚本，也没有 offset/字节/`.cursors` 的前后对比实现（该 spike 只证明握手、帧、`to` 直投）。S10-0 的 §0.4 这项在 spike 的 `REPORT.md` 里从未交付。D.2 因此是**新写**，不是复用。
   - 为什么：计划把 §0.4 的计划项当成了既有产出。审计时若按「复用」去找会找不到，所以这里明写。
   - 留痕：`test/protocol-compatibility/s10/src/s10_no_persist{,_run}.erl` + `run_no_persist.sh`；本节第 2 条说明实现口径。

2. **D.2 必须自己起 `broker_subscription`，否则断言没有意义**
   - 计划：只写「跑完整 1:1 信令后断言 offset / 字节 / `.cursors` 三不变」。
   - 实际：`s10_node:boot/0` 把 `broker_subscription`（含其 100 ms cursor tick）和 WAL 存储一起拉起。原 D.1 证据节点只起存储与信令，不起 subscription。
   - 为什么：不起 subscription，「没有 `.cursors`」就是「没有人会写」的同义反复，不能作为「信令没落盘」的证据。同时**新增两条负控**（一次 append 必须动 offsets+wal_bytes；一次真订阅+ack 必须让 `.cursors` 出现）——一个永远返回 `unchanged` 的快照也能让「不落盘」通过，负控把守卫钉成可证伪的。
   - 留痕：`s10_node:boot/0`、`s10_no_persist_run:main/0`；README §4「负控为什么必须有」。

3. **D.2 的 baseline 先 seed 一条普通消息**
   - 计划：直接取 baseline。
   - 实际：先 `append` 一条 seed（`offsets` 变成 `{P0,0,2}`、`wal_bytes` 117），再取 baseline。
   - 为什么：空 WAL 上 `0 == 0` 不构成证据。seed 之后 `unchanged` 才是关于一个**活着的写者**的观察。
   - 留痕：同上；`no_persistence.jsonl` 的 `seed` 行。

4. **D.1 的 aiortc 走全 ICE，没有 trickle**
   - 计划：§3 写「走完 `offer → answer → candidate`（含 trickle）」。
   - 实际：aiortc 1.13.0 把候选内联进 SDP，**无 trickle**；证据靠交换 SDP 驱动 ICE。
   - 为什么：第三方实现的既成行为，不是我们的取舍。证据反而更强一点：除了 `connectionState`，还开 DataChannel 并断言载荷往返。
   - 留痕：§3 就地批注；`webrtc_signaling.py` 模块 doc。

5. **D.1 的 relay-only 越过 aiortc 公开 API**
   - 计划：`iceTransportPolicy="relay"`。
   - 实际：aiortc 1.13.0 的 `RTCConfiguration` **没有** `iceTransportPolicy`；`force_relay_policy` 直接设底层 `aioice.Connection.transport_policy = RELAY`（RFC 9429 §3.5.3 等价）。
   - 为什么：公开 API 表达不了这个策略；不这么做就只能放弃 TURN 证据。伸手进私有属性这件事写在代码 doc 与 README 里，不隐藏。
   - 留痕：`webrtc_signaling.py:force_relay_policy/1`；README「诚实偏差」第 1 条；§3 就地批注。

6. **TURN 媒体面（relay-to-relay）未由 aioice 完成——记为发现，不为让它通过而放宽服务器**
   - 计划：断言「选中的 candidate pair 类型为 `relay`」并暗示 relay 媒体可用。
   - 实际：aioice 的 TURN 客户端**只用 `ChannelBind`、从不发 `CreatePermission`**；`broker_ice` 按 RFC 5766 §9 对无 permission 的 ChannelBind 回 **403**（CT 冻结用例 `turn_allocation_SUITE:channel_bind_without_a_permission_is_a_403` 钉死）。故 D.1 只证明 Allocate / 凭据 / relay 地址面；permission → channel → ChannelData → peer 的完整路径由 CT 侧的 `ice_test_client` 证明。
   - 为什么：**刻意没有**为了让 aioice 通过而放宽 403——那会破坏冻结契约并削弱这条 403 本要保护的安全属性。这是 aioice 客户端局限，不是 `broker_ice` 缺陷（真实浏览器会先发 CreatePermission）。
   - 留痕：README「诚实偏差」第 2 条；`turn_evidence.jsonl` 的 `media_plane_boundary` 行；§3 就地批注。

7. **D.3 安全专项：探测真实行为后冻结用例，含一处时点缺口（后续已补）**
   - 计划（§1 D.3 行）：列了「`unauthorized` / ACL 越权 / 跨房间 `to` / 未知 `peer_id` / 伪造 `peer_id` / 超大帧 / 认证窗口超时，逐条用例且不崩溃」。
   - 实际：上述计划项**大部分在 D.1/S10-B/S10-C 已冻结**（`webrtc_acl_SUITE` 13、`webrtc_route_SUITE` 已含未知/伪造 `to`、`webrtc_conn_SUITE` 已含超大帧 1009 与 `auth_timeout`）。D.3 因此是**行为探测 + 补缺口 + 补健壮性边界**，新增 8 个冻结用例，逐条先探测真实行为再钉死，不改动实现：
     - 信令面（route +3 / conn +3）：`to` 为非二进制（JSON 数字）→ `invalid_message`（类型混淆穿不过寻址层）；单连接连拒 50 条后合法信令仍路由（持续滥用退化探针，证明拒绝是纯状态转移）；把自己的 `peer_id` 当 `to` → 回环投递一次（良性，无循环无放大）；深嵌套 JSON 数组（2000 层，帧未超限）→ `invalid_message`（`json:decode` 不栈溢出，**无 JSON 深度专项防御也不需要**）；非法 UTF-8 文本帧 → `invalid_json` → `invalid_message`（连接存活）；超大 `to` 字段撑爆帧 → 1009（帧层大小界，非字段数界）。
     - ICE 面（turn_allocation +2）：channel number 闭区间 `16#4000..16#7FFF` 两边界值（各用独立 peer，因一 peer 只绑一 channel）钉成 `{ok}`、区间外已钉 400；畸形 LIFETIME（非 4 字节）→ 400 且 allocation 存活（健壮性探针）。
   - **一处真实缺口（S10-D 时点如实留痕，后续已补）**：S10-D 时 `webrtc_conn` 握手阶段无总读超时，连上后不发 / 半截静置不关；`auth_timeout_ms` 只在 101 之后生效，故当时按「不改既有语义、偏差须记」纪律只留痕（`docs/security.md` §12.2 第 13 条），未为「握手前静置」加 CT 用例。**后续修补**：`handshake_read_timeout_ms`（默认 5000，正整数门控）在 TCP/TLS 握手及 `set_active` 成功后启动一次总窗口，部分字节不续期，完整请求头到达即撤销；超时无 WebSocket close 帧地关 socket 并正常退出，释放 Ranch 槽。`webrtc_conn_SUITE` 新增 7 例覆盖静默 TCP、部分头、字节慢发、Upgrade 后存活、陈旧定时器、WSS 静默与 Ranch 单槽回收；`webrtc_validate_SUITE` 覆盖非法配置。
   - **三处探测后判定「不可达、不设用例」的边界（如实留痕）**：超大单 UDP 报文（单数据报 ≤ ~65507 字节，`recbuf_bytes=262144` 撑不爆，UDP 协议边界）；permission 过期重放（`PERMISSION_LIFETIME_S=300 s`，CT 等 5 分钟不现实，改有效期会动既有语义）；负数 / 非整数 Refresh lifetime（`stun_codec:lifetime/1` 解 32 位无符号，wire 不可达，畸形长度走「畸形 LIFETIME」分支）。
   - 留痕：`docs/security.md` §12.2 第 13 条（D.3 探测总览）、§12.3 第 9 条（TURN 侧）、§12.2 第 2/7 条补充；8 个新 CT 用例的 doc 内联了探测口径。

8. **D.4 只加脱敏日志，不加指标，房间只读视图仍未排期**
   - 计划（§1 D.4 行）：① 日志字段（`room`/`peer_id`/`bytes`/traceparent，永不记 `data`）；② 失败事件只 `logger`，`broker_metrics` 冻结键集不扩容；③ 房间/成员只读视图「先按未排期」。
   - 实际：① 在 `webrtc_conn` 加 5 类结构化 `?LOG_INFO`（`authenticated`/`auth_refused`/`relay`/`signal_refused`/`disconnect`），`room`/`peer_id`/`bytes` 齐备、**`data` 永不出现**（relay 只记 `byte_size`），口令/SDP/candidate 不落日志；`turn_allocation` 加两条生命周期日志（`allocated`/`released`，带 client 5-tuple + relay_port + username，永不带 key）。② `broker_metrics` **一行未增**——D.4 只走日志、不走指标，ADR-016 §16.2 冻结键集原样。③ 房间/成员只读视图**没有实现**，按计划保持「未排期」。**traceparent**：没有在连接日志里重新发射——它由 `broker_ws` 在握手门口按 opt-in（默认 off）接收并进消息头（W3C 上下文随消息走，不随连接日志走）；在本阶段连接日志不承担 trace 传播。
   - 为什么：`data` 是客户端不透明载荷，可能内嵌 SDP/ICE 内网地址或口令，记它就违反了 R-X6 / `docs/security.md` §9 的日志最小化；指标扩容要单独立 ADR，不夹在 S10-D 里静默加。
   - 留痕：`webrtc_conn` 的 `%% Observability (R-O2 / D.4)` 段与 `log_*` 辅助；`turn_allocation:init/1`/`terminate/2` 的 `?LOG_INFO`；`webrtc_route_SUITE:the_log_carries_room_peer_and_bytes_but_never_the_payload`（logger handler 捕获断言 sentinel/口令缺席）；`turn_auth_SUITE:no_password_or_key_reaches_the_log` 仍覆盖 ICE 侧。

9. **证据机网络/沙箱迫使 ICE 通告地址用主机非回环 IPv4**
   - 计划：`stun:127.0.0.1:3478`（纯回环）。
   - 实际：aiortc 把 UDP socket 绑到真实网卡 IP 再发包，沙箱禁止「非回环源 → 回环目的」（`EPERM`）。证据节点因此通告主机主非回环 IPv4（`S10_ICE_IP` 可覆盖），WSS 信令仍走 `127.0.0.1` 回环 TCP。STUN/TURN 端口也是 `port => 0` 而非 3478。
   - 为什么：纯回环跑不通是环境事实，不是选择。§3 里「证据节点是 `127.0.0.1` 回环」这句对上行的 UDP 证据因此不成立，已在 README 写明。
   - 留痕：`s10_node:ice_ip/0`；§3 就地批注；README「前置条件」第 3 条。

10. **`broker_subscription.data_dir` 是独立 env 键，证据节点必须显式指同一目录**
   - 计划：未提。
   - 实际：`broker_subscription_files:data_dir/0` 读 `broker_subscription.data_dir`（默认 `"data"`，相对 CWD），与 `broker_storage.data_dir` 是两个键。证据节点把两者都指向 `S10_DATA`。
   - 为什么：不显式设，D.2 的 cursor 快照会去看 `./data` 而永远看到空——一个假阳性陷阱。
   - 留痕：`s10_node:boot/0` 的 `broker_subscription, data_dir` 那行与注释。

11. **D.2 的 `session_files`（`.subs`/`.inflight`）只记录、不参与判定**
   - 计划：只列三条不变项，未说 `.subs`/`.inflight`。
   - 实际：快照记录 `session_files` 供人看，但 `diff/2` 只比 `offsets`/`wal_bytes`/`cursors`。
   - 为什么：D.2 的契约是那三条；守卫一旦偏离自己的契约就会被关掉。`.subs`/`.inflight` 同属订阅数据面，本次实测也确为空，但不把它塞进判定条件。
   - 留痕：`s10_no_persist:diff/2` 与模块 doc；`no_persistence.jsonl` 的 snapshot 行。

12. **D.6 压测戳穿一个真实的 relay 缺陷：每次 allocation 只中继一帧就崩**
   - 计划：D.6 只要求「ICE allocation 速率 + relay 吞吐」两组数字，未预期发现实现缺陷。
   - 实际：`turn_allocation:handle_cast({forward_to_peer, ...})` 把 `forward_to_peer/4` 的返回值直接当新 state，而该函数原本 `return gen_udp:send(...)` 的 `ok`——`#st{}` 记录被原子 `ok` 顶替，**第二个 ChannelData 到达即 `badrecord` 崩溃**，relay 每次 allocation 只工作一帧。CT（`channel_data_*`）只发一帧、cast 又是异步的，所以从未暴露；只有连续多帧的压测能戳穿。修复：`forward_to_peer/4` 返回 `St`；回归用例 `consecutive_channel_data_frames_all_relay`（5 帧顺序中继后 `broker_ice_udp:allocations()` 仍为 1），`turn_allocation_SUITE` 24→25。
   - 为什么：这是数据面正确性缺陷，不是测量口径问题。修在实现里（一行），不改 ADR-029 D4 的决策文本（「每 allocation 一进程 + ChannelData 中继」未变，修的是让它在多帧下真正成立的 state 传递）。
   - 留痕：`apps/broker_ice/src/turn_allocation.erl:forward_to_peer/4`、`turn_allocation_SUITE:consecutive_channel_data_frames_all_relay/1`、ADR-029「S10-D 定稿说明」第 1 条、`docs/benchmarks/2026-11-14-s10-capacity.md` §4。

13. **D.6 的 relay 送达率如实是 0.77，不是 1.0**
   - 计划：只说「relay 吞吐」。
   - 实际：客户端不节流连续发 5000 帧（256 B），回环 UDP 接收缓冲（1 MiB）装不下就丢，实收 3836 帧（0.77）。报表用「首包 → 末包」时间跨度算速率（5238 datagrams/s、1.28 MB/s），`delivered_ratio` 直接写 0.77。
   - 为什么：抹平成「平均吞吐」会把「无流控会丢」这个事实藏起来。relay 是 RFC 5766 §14 应用数据中继，丢包交给上层（DTLS/SCTP/RTP）；给 TURN 加窗口/ACK 属明确非目标。数字按实际写，容量规划才能留够余量。
   - 留痕：容量报告 §2/§5；`ice_bench:relay_throughput/5` 的 `delivered_ratio`。

14. **D.6 的 allocation 计时必须显式 `Refresh(0)`，否则顺序测会撞满配额**
   - 计划：只说「allocation 建立速率」。
   - 实际：关客户端 socket **不**释放 broker 端 allocation（`allocation_lifetime_s = 600`），顺序测 50 次若不释放会先撞 `max_allocations`。harness 对每个 allocation 建立后立即 `Refresh(0)`。
   - 为什么：这是 RFC 5766 §7.2 的语义（allocation 要显式释放），也是 ADR-029 D4 冻结的生命周期边界；harness 必须顺着它实现，不能靠「关 socket 应该会释放」的错觉。
   - 留痕：`bench/ice_bench.erl:time_alloc/1`；容量报告 §2 前置说明；`ice_test_client:refresh/3`。

15. **D.6 的 harness 需要内存守卫与断点续跑（机器带外部负载）**
   - 计划：未提。
   - 实际：机器在外部负载下可用内存会掉到几百 MB，第一次全量矩阵把 python 信令进程 OOM-kill。`run_bench.sh` 因此加两件事：① 每个信令用例前等可用内存 ≥ 800 MB（`LC_ALL=C free -m` 解析——本机 locale 是 zh_CN，`/^Mem:/` 在本地化输出下匹配不上）；② 按「`webrtc_<tag>.json` 已存在即跳过」断点续跑。
   - 为什么：压测的负载不该包括「把压测进程自己 OOM 掉」。这是对测量环境的诚实处理，不是放宽测项。
   - 留痕：`bench/run_bench.sh` 的 `run_sig()` 与 `.gitignore` 注释（scratch 排除、harness 与 results 提交）。

16. **D.7 的零回归复跑有两次环境性偶发失败（如实记录，不是回归）**
   - 计划：一次跑出「全绿 + 零 Skipped」。
   - 实际：本机在该时段带外部负载（16 核上 load average 一度 45–58，另一项目的 C++ 编译 + 多个 JVM/Gradle 守护进程），前两次全量跑各出现 1 例与本阶段无关的失败：第一次是 `broker_cluster_dist_SUITE` 的 `init_per_suite`（epmd 尚未启动，`net_kernel:start` 失败 → 全 4 例 auto-skip；epmd 起来后单跑 4/4 通过），第二次是 `mqtt_ws_conn_SUITE:subprotocol_mqtt_is_negotiated`（`raw_handshake_on` 读超时）与第三次 `broker_subscription_SUITE:retry_progress_survives_a_restart`（`{badmatch,{ok,1}}`，cursor tick 与 `timer:sleep(150)` 在负载下竞态）。三者都是既有套件、`git diff` 确认未被 S10-D 触碰，单跑全部通过。第四次全量跑取得 **1251/1251、79 套件、零 FAILED、零 Skipped**。
   - 为什么：把环境性抖动写成「回归」会误导；把失败悄悄抹掉更糟。三者都单跑复验，并在此记录负载条件与失败点。
   - 留痕：本条；`docs/roadmap.md` §12.1 S10-D 行；`progress.md` 的 S10-D 交付段。

### S10-C（2026-11-14）

1. **不给 `broker_ice` 加 `broker_metrics` 依赖的实质用法**
   - 计划：§1 表格写「依赖 `…, broker_security, broker_metrics`」，ADR-029 §D1 也列了它，并写「复用既有键」。
   - 实际：`.app.src` 里保留了 `broker_metrics`（与 ADR 冻结文本一致），但**代码一行都不调**。ADR-016 冻结了 `connection` 指标的键集（ADR-029 §D1 自己引了这条），`broker_ice` 能复用的既有键（`connections_current` 之类）语义是「客户端连接数」，把 TURN allocation 塞进去会让运维读错；新键又要单独立 ADR。于是这里的选择是「零指标」而不是「借一个语义不符的键」。
   - 留痕：`broker_ice.app.src` 的 `applications` 注释、本节 §4.3。

2. **无 `MESSAGE-INTEGRITY` 的请求一律 401，即使没带 `USERNAME`**
   - 计划：§1 只说「长期凭据接身份表」，未细究「没带凭据」与「凭据错」的区别。
   - 实际：初版把「无 `MESSAGE-INTEGRITY` 且无 `USERNAME`」判成 400，结果**所有 TURN 客户端的第一包都失败**——RFC 5766 的客户端第一包本来就不带凭据，它在等 401 里的 `REALM`/`NONCE` 挑战。改为无 `MESSAGE-INTEGRITY` → 401 + 挑战；带 `MESSAGE-INTEGRITY` 但缺 `USERNAME`/`REALM`/`NONCE` 才是 400（那种请求是残缺的，再挑战也拼不起来）。
   - 留痕：`turn_auth.erl` 的 `authenticate/3`、`turn_auth_SUITE:a_missing_message_integrity_asks_for_a_challenge/1` 与 `a_missing_nonce_with_integrity_is_a_400/1`。

3. **错误响应回显请求的 method，且不带 `MESSAGE-INTEGRITY`**
   - 计划：未写（只写「错误码」）。
   - 实际：两处都必须按 RFC 8489 §7.3.3 来。①错误响应的 type 用**请求**的 method + `error` class——初版 `broker_ice_udp:reply_error/5` 硬用 `binding`，客户端按 transaction 匹配不上；②错误响应不带 `MESSAGE-INTEGRITY`——我们拒掉的正是那个凭据，客户端算不出验证用的摘要，带上只会让它把响应丢掉。初版 `turn_allocation:respond/5` 无条件 `add_integrity(Key, ...)`，`Key = undefined` 时直接 `function_clause` 崩掉 allocation 进程（`ChannelBind` 无 permission 的两个用例就是这么红的）。
   - 留痕：`turn_allocation:respond/5` 的两个子句、`broker_ice_udp:reply_error/5`、`reply_error/3` 的注释、`turn_allocation_SUITE:channel_bind_without_a_permission_is_a_403/1`。

4. **新增 `broker_security:long_term_key/2`（只加函数，不改语义）**
   - 计划：`turn_auth` 自行算 `MD5(user:realm:password)`。
   - 实际：口令只能从 `broker_security` 的用户表拿（`user_record/1`），在 ICE app 里再解一遍表结构等于在 app 边界上开第二个口子；改为 `broker_security` 导出一个纯函数 `long_term_key(User, Realm)`，仍从 `user_record/1` 取 `password`。**只新增导出**，`authenticate_conn/1` / `authorize/2` 的行为一字未改；ACL 主体新增五个 turn action 也只是 `request()` 类型的并集扩展。
   - 留痕：`broker_security.erl` 的 `long_term_key/2` 与其 `-spec`、`turn_auth_SUITE:long_term_key_matches_the_same_vector/1`。

5. **ACL 主体只判 `#{action, destination}`，不带 `tenant_id`**
   - 计划：照 S10-B 的 `#{action => signal, tenant_id, destination}`。
   - 实际：TURN 请求里没有租户字段；若拿 `broker_security:default_tenant()` 填上，默认租户为 `<<"default">>` 的部署里 `authorize/2` 会因租户不匹配把**全部** TURN 请求拒掉（与 S10-B 第 6 条同源的坑）。改为主体只有 `#{action => turn_*, destination => <<"$ice/turn">>}`，`tenant_of/1` 把 `<<"default">>` 归一成 `undefined`。`destination` 是单一常量而不是 `$ice/turn/<ip>`：TURN 的每个 action 都在同一台服务器上，按目标 IP 细分要新增一类资源匹配规则，而首期没有按目标 IP 授权的需求。
   - 留痕：`turn_auth:authorize/3` 构造的 `Request`（只有 `action` 与 `destination`）、`turn_auth:tenant_of/1`、`turn_auth_SUITE:the_turn_action_is_what_acl_sees/1`。

6. **nonce 是无状态的，不是进程内的 nonce 表**
   - 计划：只说「挑战/响应」。
   - 实际：`nonce = base64(<<Ts:64, HMAC-SHA256(Secret, Ts) 前 16 字节>>)`，`?NONCE_MAX_AGE_S = 3600`、`?NONCE_SKEW_S = 60`（容忍未来 60 s 内的时钟漂移）。这样 `broker_ice_udp` 不必为每个客户端存 nonce，也无「nonce 表无限增长」的运维问题；代价是服务重启即失效全部 nonce——但重启时 allocation 也全没了，客户端本来就要重新 Allocate。`nonce_secret` 未配置时每 boot 随机 32 字节，正是这个语义。
   - 留痕：`turn_auth.erl` 的模块注释、`a_nonce_from_the_future_within_the_skew_is_accepted/1`、`broker_ice.app.src` 的 `nonce_secret` 注释。

7. **`turn_allocation_sup` 用 `one_for_one` + 每 allocation 一条 child spec**
   - 计划：只说「每 allocation 一个进程」。
   - 实际：`simple_one_for_one` 在 OTP 27 起废弃（本仓 OTP 28.3.1 会报 deprecation），改为在 `start_allocation/1` 里用 `supervisor:start_child(Sup, ChildSpec)` 逐条挂 `temporary` 子进程，id 取 `erlang:unique_integer([positive])`。`broker_ice_sup` 则是 `one_for_all`：socket owner 与 allocation 容器同时生灭，半死状态没有意义。
   - 留痕：`turn_allocation_sup.erl` 模块注释、`broker_ice_sup.erl`。

8. **relay 端口按环绕分配，单次 Allocate 最多试 8 个候选**
   - 计划：「端口池耗尽 → 508」。
   - 实际：`next_port` 单调递增后环绕回 `Min`，跳过 `broker_ice_udp` 索引里已占用的端口；`?PORT_ATTEMPTS = 8` 次里若全部 `gen_udp:open` 失败（被别的进程占着）→ 508；`max_allocations` 先于端口尝试判定 → 486。两个错误码分开是因为运维处置不同：486 是配置上限，508 是端口段被抢。
   - 留痕：`broker_ice_udp:candidate_ports/1` + `wrap_ports/3` + `next_port/2` + `try_ports/7`、`turn_allocation_SUITE:a_full_relay_pool_is_a_508/1` 与 `max_allocations_is_a_486/1`。

9. **`Refresh(0)` 走 `reply/1` 透传 `{stop, normal, St}`**
   - 计划：只说「`Refresh` 可续 / 可拆」。
   - 实际：初版 `handle_cast` 收 `{stop, ...}` 后包成 `{noreply, {stop, normal, St}}`——gen_server 把它当新状态存下，进程活着但状态畸形，端口被一条僵尸 allocation 永久占着（后续用例表现为「池耗尽」）。改为 `reply/1` 把 `{stop, ...}` 原样透传给 `handle_cast`。这条同时修了「`Refresh(0)` 之后端口必须归还」的用例。
   - 留痕：`turn_allocation:reply/1`、`refresh_zero_tears_the_allocation_down/1`。

10. **`stun_codec:requested_transport/1` / `method_atom/1` 由生产代码与测试复用，不删**
    - 计划：未写（`broker_ice_udp` 初版把两处逻辑内联）。
    - 实际：`broker_ice_udp:requested_transport/1` 改为调 `stun_codec:requested_transport/1`（同一份「取第一个字节，短包回 `undefined`」）；`method_atom/1` 补一个 `method_names_round_trip/1` 用例覆盖七个已实现 method + 未知 method 保留整数。这样两个导出都有真实调用点，而不是留成死代码或删掉一个 RFC 语义明确的函数。
    - 留痕：`broker_ice_udp:requested_transport/1`、`stun_codec_SUITE:method_names_round_trip/1`。

11. **四套件的实测例数是计划值的 1.7 倍（42 → 72）**
    - 计划：§2.3 原表给 `stun_codec` ~12、`stun_server` ~8、`turn_allocation` ~14、`turn_auth` ~8。
    - 实际：21 / 13 / 22 / 16。多出来的是「一条 RFC 规则一条用例」的结果：`FINGERPRINT` 拆成往返/篡改/必须是最后一项三条，`XOR-MAPPED-ADDRESS` 拆成往返/绑 transaction/IPv6 拒绝三条，TURN 的每个错误码（400/401/403/437/438/441/442/486/508）各一条。**没有扩张范围**——§1 的模块表与 ADR-029 的裁剪项逐条未变。
    - 留痕：本节 §2.3 表头说明。

12. **`stun_codec:decode/1` 解出的是 12 字节 `transaction_id`，不是整数**
    - 计划：未写形状。
    - 实际：初版写 `Tid:96`（96 位整数），编码侧却按 12 字节 binary 用，两者在 `xor_address/3` 里相遇时才算错地址。改为 `Tid:12/binary`。同源的三处偏移计算也一并修正：`integrity_offset/fingerprint_offset` 的属性推进量是 `Offset + 4 + Len + pad4(Len)`（漏了长度不算首部自身），`verify_integrity/2` 的补丁长度用 `+ Len` 而不是 `+ Len + 20`。
    - 留痕：`stun_codec:decode/1`、`integrity_offset/1`、`xor_address_is_bound_to_its_transaction/1`。

13. **`attribute_type/1` 与 `comprehended/1` 必须认识 `xor_mapped_address`**
    - 计划：属性表里列了 `XOR-MAPPED-ADDRESS`。
    - 实际：初版只把 `mapped_address` 加进映射，`XOR-MAPPED-ADDRESS`（0x0020）漏了。`comprehended/1` 认不出它 → Binding 请求被判成「含未知 comprehension-required 属性」；`attribute/2` 也取不到它，`binding_answers_xor_mapped_address/1` 在构造响应时直接崩。两处映射补齐后才绿。
    - 留痕：`stun_codec:attribute_type/1`、`comprehended/1`。

### S10-B（2026-11-13）

1. **`webrtc_server` 的实际接口是 `send/3,4`，不是 `send/2,3`**
   - 计划：§1 S10-B 表格写 `peers/1`、`publish/2,3`、`send/2,3`。
   - 实际：`send(Room, PeerId, Event)` + `send(Room, PeerId, Event, Data)`——地址是 `(Room, PeerId)` 两段（与 `to` 一样，peer id 只在房间内有意义），再往后才是事件与数据。`send/2` 会是一个只有 `(Room, Event)` 的畸形签名。
   - 留痕：`webrtc_server.erl` 的模块注释与 `-export`。

2. **`webrtc_dispatch` 的切分是 `deliver/3` + `relay/3`**
   - 计划：只描述职责（「校验 `to` → 房间归属 → `Pid ! {text, Frame}`」），未定签名。
   - 实际：`deliver/3`（客户端消息，含 `to` 校验与 `event` 校验）与 `relay/3`（已寻址帧，`webrtc_server` 与测试复用寻址那一半）分开，避免服务端 API 被迫伪造一个客户端消息。
   - 留痕：§1 表格该行、`webrtc_acl_SUITE:server_api` 组。

3. **`max_peers_per_room` / `room_shards` 只做代码兜底，`.app.src` 不声明**
   - 计划：§4.2 只列键与默认值。
   - 实际：两个键都不在 `.app.src` 的 `env` 里，默认值写在 `broker_proto_webrtc_app:max_peers_per_room/0`、`room_shards/0`，`validate/0` 只校验「若设置则必须是正整数」（`{invalid_max_peers_per_room, V}` / `{invalid_room_shards, V}`）。理由与 `max_connections` 一致：出厂不需要它们，声明反而让 `sys.config` 看起来必须配。
   - 留痕：§4.2 表格的「代码兜底，`.app.src` 未声明」标注、`broker_proto_webrtc_app:check_rooms/0`。

4. **ACL 的两条拒绝姿态不同（join 用 `unauthorized` + 1008，relay 用 `invalid_message`）**
   - 计划：只说「三条路径都过 `authorize/2`」。
   - 实际：join 被拒 → `unauthorized`（无 `data`）+ close 1008，且**先判 ACL 再 `join`**，客户端永远拿不到一个用不了的 `peer_id`；relay 被拒 → `invalid_message`（无 `data`），连接保持可用。冻结集合只有五类事件（R-S1），拒绝信令没有第六类可用，`invalid_message` 是唯一诚实的选择。
   - 留痕：`webrtc_conn:go_active/2`、`webrtc_conn:relay/3` 的注释、`webrtc_acl_SUITE` 的 join/relay 两组。

5. **join 与 relay 共用同一个 ACL 主体，因此 ACL 无法「允许加入、拒绝转发」**
   - 计划：resource 形状冻结为 `#{action => signal, tenant_id, destination => "$webrtc/room/<room>"}`（§1），同一房间的 join 与 relay 自然同址。
   - 实际：照此实现，并把这个后果写进用例：逐房间规则只能「整个房间允许/拒绝」，不能拆 join 与 relay。若将来需要拆分，要新增一个 `action`（例如 `join_room`）并改 ADR-028 §D5 的冻结文本——不在实现里偷偷加第二个主体。
   - 留痕：`webrtc_acl_SUITE:a_denied_room_cannot_be_reached_at_all/1` 的注释。

6. **匿名身份必须是 `principal => <<"anonymous">>, tenant_id => undefined`**
   - 计划：未写（S10-A 的 `require_auth => false` 分支没有 ACL）。
   - 实际：S10-B 引入 ACL 后，匿名连接若填 `broker_security:default_tenant()`，`authorize/2` 会因为租户不匹配把**所有**信令拒掉（包括默认 `acl => allow` 的场景之外的一切）。改为 `tenant_id => undefined`——「没有凭据就没有租户可隔离」，与 `mcp_dispatch` 的匿名姿态一致。
   - 留痕：`webrtc_conn:anonymous/0` 的注释。

7. **`{error, unknown_peer}` 不区分「不在这个房间」与「不存在」**
   - 计划：R-X4 只说跨房间要拒。
   - 实际：两种失败在线上完全同形（都是 `invalid_message`），用例直接断言两次响应**相等**。留一个可区分的错误码会让 `to` 变成 peer id 存在性预言机。
   - 留痕：`webrtc_dispatch.erl` 模块注释、`webrtc_route_SUITE:a_peer_id_from_another_room_is_indistinguishable_from_unknown/1`。

8. **`peer_id_taken` 与 `room_full` 走同一条拒绝路径**
   - 计划：只写 `max_peers_per_room`。
   - 实际：`join/4` 的两个错误（容量满、peer id 已被活着的成员占用）在连接层都翻成 `invalid_message` + close 1008。`peer_id` 由服务端 `strong_rand_bytes(10)` 铸造，冲突在概率上不可达，但它必须有确定行为而不是覆盖掉一个活着的 peer。
   - 留痕：`webrtc_room_registry:join/4` 的 `-spec`、`webrtc_room_SUITE:a_taken_peer_id_is_refused/1`。

9. **补上 S10-A 记的两处传输层缺口（§S10-A 第 13 条）**
   - 计划：S10-A 如实记录「未做分片重组、close 帧不回显」，并写明「应与 S10-B 的转发一起做并一起测」。
   - 实际：`webrtc_conn` 增加 `frag = {Op, Acc, Size}` 状态，续帧（`opcode 0`）按首帧 opcode 分发；非法分片序列 → close 1002。收到客户端 close 帧时**回显**其 code（1005/1006/1015 与越界值统一回 1000），再关 socket。`webrtc_conn_SUITE` 相应补 4 例：分片 `authenticate` 重组成功、无起始帧的续帧 → 1002、close 帧回显、保留码 → 1000（`ws_frame:encode/3` 的第三参是 mask 位、且恒置 FIN=1，所以分片帧由测试侧手写 `frag_frame/3`）。
   - 留痕：`webrtc_conn:on_frame/2`、`webrtc_conn_SUITE` 的 frames 组（27→31）、`docs/security.md` §12.2 第 11 条已划掉。

10. **`room_shards` 的用例用运行时实际分片数断言，不热改 env**
    - 计划：「`phash2` 分片归属」有用例。
    - 实际：初版在用例里 `set_env(room_shards, 4)` 再断言 4 个分片——但分片进程在 app 启动时就建好了，改 env 不会重建；那样断言会在「实现正确、断言错」和「实现错、断言也过」之间摇摆。改为读 `shard_count/0` 与 `shard_names/0`，断言 `table_name(Room)` 与 `webrtc_room_shard:name(phash2(Room, N) + 1)` 一致（**编号从 1 起**，偏移是初版写错的地方）。
    - 留痕：`webrtc_room_SUITE:placement_is_phash2_sharded/1` 的注释。

11. **`webrtc_conn_SUITE` 要显式抬高 `max_peers_per_room`，握手响应必须逐字节读**
    - 计划：未写（S10-A 时没有房间概念）。
    - 实际：两处连带修改。①该套件所有用例共用 `/websocket/room1`，`a_second_connection_gets_a_different_peer_id` 累计开 4 条连接，S10-B 的默认容量 2 会让第 3 条收到 `invalid_message`——容量是 `webrtc_room_SUITE` 的主题，这里把上限抬到 32。②`raw_handshake_on/3` 原来用 `recv(S, 0)` 循环直到 `\r\n\r\n`，`require_auth => false` 时服务端会在 101 之后立刻推 `authenticated` 帧，两个写合并到同一个 segment 时该帧会被当成「握手响应的一部分」吞掉（`string:lowercase/1` 在 0x81 上报 `badarg`）。改为逐字节读到终止符，不再越过响应边界。
    - 留痕：`webrtc_conn_SUITE:init_per_testcase/2` 与 `recv_header/3` 的注释。

12. **删掉三处不可达的 `{binary, _}` 分支**
    - 计划：无（S10-A 留下的形状）。
    - 实际：`webrtc_conn:send_event/2`、`webrtc_room_shard:send_frame/2` 各有一个 binary 分支，`webrtc_conn:handle_info({binary, _})` 有一个入站分支。五类事件全是 text 帧（设计 §2.3），转发路径也只发 `{text, Frame}`，dialyzer 报前两处「永不匹配」。三处全删——留着会让人以为信令支持二进制帧。
    - 留痕：本节 §7 dialyzer 行。

### S10-A（2026-11-13）

1. **`require_auth` 的读取位置**
   - 计划：`broker_proto_webrtc.require_auth`，照 `broker_proto_a2a_app:check_auth/0`。
   - 实际：初始实现从 `broker_security.require_auth` 读（当成布尔）。**这是启动缺陷**：该键是「必须认证的协议名列表」，出厂值为 `[]`，于是装配成功的出厂 release 一启动就 `{error, {invalid_require_auth, []}}`；运维写 `[<<"ws">>]` 同样启动失败。已改为读本 app 自己的 `broker_proto_webrtc.require_auth`，并把「出厂 `broker_security` 配置不阻塞启动」与「非布尔值被具名拒绝」写成两条用例。
   - 为什么：ADR-028 §D5 明写「适配器自有 `require_auth`，不改 `broker_security` 语义」；我把「适配器自有」读成了「从 `broker_security` 取」，方向正好相反。
   - 留痕：`broker_proto_webrtc_app.erl` 的 `auth_env/0` 注释、`webrtc_validate_SUITE:the_shipped_security_config_does_not_block_boot/1`、ADR-028「落地偏差记录」§S10-A 第 1 条。

2. **`webrtc_listener:start_link/3` 不能包一层进程**
   - 计划：「照 `mqtt_ws_listener` 形态」（`a2a_listener` 用 `spawn_link` 包 `a2a_conn:start/3`）。
   - 实际：照 A2A 写 `spawn_link(fun() -> webrtc_conn:start(...) end)`，ranch 拿到一个立刻退出的 pid，把 listener 直接撕掉——所有握手用例 `{error, closed}`。改为直接返回 `webrtc_conn:start_link/3` 的 gen_server pid。
   - 为什么：`a2a_conn:start/3` 是**长期驻留**的入口（自己进 receive 循环），`webrtc_conn` 是 gen_server（`start_link` 返回即已驻留）；包一层后外层函数立刻返回，内层 pid 与 ranch 的关系就断了。
   - 留痕：`webrtc_listener.erl` 模块注释。

3. **计时器必须用 `erlang:send_after/3`**
   - 计划：「认证窗口 / 空闲窗口用计时器」。
   - 实际：先写 `erlang:start_timer/3`，它投递的是 `{timeout, Ref, Msg}`，而 `handle_info` 匹配的是裸 `auth_timeout` / `idle_timeout`，两个窗口**静默不生效**（用例表现为「等 2 s 也没关连接」）。改 `send_after/3`。同时 `idle_timeout_ms => infinity` 走「不起计时器」而不是「起一个永不触发的计时器」。
   - 为什么：`start_timer/3` 与 `send_after/3` 的投递形状不同，看名字容易混。
   - 留痕：`webrtc_conn:start/2` 的注释、`an_infinite_idle_timeout_never_closes_the_connection/1`。

4. **`{active, once}` 必须每次重新 arm**
   - 计划：未单列（模板细节）。
   - 实际：只 arm 一次时连接只收第一个 chunk；改为每次 `{tcp|ssl, _, Data}` 处理完重新 `setopts`。
   - 留痕：`webrtc_conn:handle_info({T, _S, Data}, ...)` 注释。

5. **认证窗口超时与空闲超时改为「发关帧再关」**
   - 计划：R-C1 写「超时未认证 → close 1008」；空闲超时未写码。
   - 实际：初版直接 `{stop, ...}`（裸 TCP 关闭，客户端区分不出「太慢」与「网络断」）。改为先发 `close 1008`（认证窗口）/ `close 1001`（空闲），再关 socket；两条各有用例断言关闭码。
   - 留痕：`webrtc_conn` 的两个 `handle_info`、`timeouts` group。

6. **未单开 `webrtc_auth` 模块**
   - 计划：独立模块 `webrtc_auth` 负责认证。
   - 实际：认证逻辑只有 `try_authenticate/2` 一个函数（读 JSON 两个字段 → 调 `broker_security:authenticate_conn/1` → 回事件），放在 `webrtc_conn` 内；模块化会为一个 15 行的函数增加一层间接。
   - 为什么：不为形式拆模块；口令仍然只在该函数栈上出现，不进日志/指标（有边界用例扫源码）。
   - 留痕：§1 S10-A 表格的「认证」行。

7. **`require_auth => false` 时服务端主动下发 `authenticated`**
   - 计划：设计稿 §2.3 把 `authenticated` 定义为 `authenticate` 的**回复**。
   - 实际：关闭认证时没有请求可回复，但客户端仍需要 `peer_id`（R-S7 规定只能服务端铸造），所以握手完成即主动推一条 `authenticated`，随后连接直接进 `active`。
   - 为什么：不给客户端 `peer_id` 会让它在 S10-B 里无法被 `to` 寻址；这是关闭认证时才出现的分支，默认路径不受影响。
   - 留痕：`auth_disabled_goes_free_at_handshake_time/1` 的断言与注释。

8. **`binary_frames` 取代 `binary_frame_policy`**
   - 计划：§4.2 写 `binary_frame_policy => close_1003`。
   - 实际：实现为 `binary_frames => reject | ignore`（`reject` 即 1003）。原计划名暗示可配多种关闭码，但设计稿只要求 1003 一种，多留一个枚举值是无用配置。
   - 留痕：§4.2 已改为实际键名。

9. **`broker_core` 不进 `.app` 的 `applications`**
   - 计划：§1 S10-A 表格原列 `broker_core`。
   - 实际：不列。本 app 不调用、不 include，`broker_core` 只经 `broker_security` 传递进来；列上会让依赖账本看起来像「需要内核」，与 ADR-028 §D8 相悖。守卫用例断言 `broker_queue`/`broker_router`/`broker_subscription`/`broker_event` 都不在列表里。
   - 留痕：`broker_proto_webrtc.app.src` 注释、`webrtc_boundary_SUITE:app_dependency_ledger_is_clean/1`。

10. **守卫测试必须剥离注释**
    - 计划：「grep `src/*.erl`」。
    - 实际：直接 grep 会把注释里引用的 `broker_queue:append/3`（ADR 原文引用）当成调用，用例自己先红。改为扫描前剥离 `%` 到行尾（跳过字符串字面量）。
    - 为什么：守卫测试若因文档措辞而失败，一周内就会被关掉。
    - 留痕：`webrtc_boundary_SUITE:strip_comments/1`。

11. **`webrtc_boundary_SUITE` 的源码定位**
    - 计划：未写。
    - 实际：`_build/test/lib/<app>/src` 是符号链接，`filelib:wildcard/1` **不跟随符号链接目录**，会数出 0 个文件。改为先 `file:read_link_all/1` 解析真实路径。
    - 留痕：`webrtc_boundary_SUITE:real_path/1`。

12. **`webrtc_conn` 删掉未使用的测试导出**
    - 计划：未写。
    - 实际：初版导出了 `event_json/1,2`、`close_code/1`、`mint_peer_id/0` 供测试使用，但测试最终都走真实 socket 断言，无一处调用——xref 报 4 条 unused export。已删。
    - 留痕：本节 §7 xref 行。

13. **未做 WebSocket 分片重组，客户端 close 帧不回关帧（两处如实记录的传输层缺口）**
    - 计划：R-T2 只要求「复用 `broker_ws`，不写第二份 RFC 6455」；R-T3 只规定帧类型策略。
    - 实际：①`ws_frame:decode/2` 把 `fin` 如实返回（分片由连接进程处理），但 `webrtc_conn:on_frame/2` 不看 `fin`——首片直接进 `handle_text/2`，`opcode 0` 续帧落兜底子句被忽略。对比 `ws_conn` 与 `mqtt_transport_ws` 都做了 `frag = {Op, Acc}` 重组。②收到客户端 close 帧时 `stop_now/1` 直接关 socket，**不回 close 帧**（RFC 6455 §5.5.1 是 SHOULD，不是 MUST）。
    - 为什么如实记录而不在本阶段修：本阶段没有 `to` 转发，分片导致的后果只是「分片 `authenticate` 被判 `unauthorized`」——不误路由、不崩溃；浏览器信令客户端默认不分片。补重组属于「半条消息当完整消息路由」的风险面，应与 S10-B 的转发一起做并一起测。
    - 留痕：`docs/security.md` §12.2 第 11 条、`docs/protocol-compatibility.md` §4.20.3 表与 §4.20.5。
