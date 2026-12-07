# S13 第三方互操作证据脚手架（第三方客户端 conformance）

本目录是 S13 六个非串口行业协议前端（SL651 / HJ 212 / DL/T 376 / DL/T 645 / JT/T 808 / JT/T 1078）**以及后续 P6–P9 四个新前端（JT/T 809 / JT/T 905 / GB/T 32960 / 主动安全附件 JTActiveSafety）**的互操作证据脚手架。

## 先说清楚边界（别误读）

S13 收官时**没有**第三方客户端证据 —— 没有任何真实 Java/Go 参考终端、SDK 或厂家模拟器跑打过这六个前端。这个缺口在 ADR-039~044 与各报告里**如实声明**。

P6–P9 的四个新前端同样**只入不回**（无平台应答）。它们的 golden 向量把各自 `codec_SUITE`/C# 参考向量的线上契约钉住，并进 freshness 与真实监听器回放护栏；2026-12-08 起四族各自补了一份**C# 参考实现的交叉核对**（`../thirdparty/jt809-csharp/`、`jt905-csharp/`、`jt32960-csharp/`、`jtactive-csharp/`），四帧都能被我们前端逐字节接受并落库。**但这些 C# 库正是我们这四个 codec 的建模参考**，所以它们是「对参考实现的逐字节交叉核对」，**不是**独立实现的互认——详见下文「P6–P9 四族第三方实现参与」。

> **更新（第三方实现参与，六族全覆盖）**：`../thirdparty/` 现有六份**真实公开第三方实现（Go + Python + Java）**：`jt808-go/`（`github.com/flash520/jtt808` v0.0.1，终端侧编码器产出真实 `0x0200` 位置汇报帧）、`hj212-go/`（`github.com/flash520/hj212` v0.0.6，**双向**：编码真实 `CN=2011` 上行 + 用它自己的解码器/`CRCCheckout` 校验我们的 `CN=9014` 应答）、`jt1078-go/`（`github.com/cuteLittleDevil/go-jt808/protocol/jt1078` v1.18.2，**作者与 808 那份不同、独立**，编码真实 JT/T 1078 G.711A 音频帧）、`dlt645-py/`（Python `dlt645` v3.2.0，Apache-2.0，站在**电表从站侧**编码真实 `0x91` 读数据响应帧——主从族里方向正确的取证）与 `sl651-go/`（Go `github.com/comger/sl651` 钉死提交 `a20a6ae8`，**双向**：用它自己的 `Parse` 解我们的 golden `timing_etx` 上行帧 + 用它自己的 `BuildMessage` 造真实 `0x31` 定时报帧被我们接受），以及 `dlt376-java/`（Java `github.com/turtlerrrrr/protocol376.1` 钉死提交 `fab6207f`，**双向独立**（独立于 `go3761`）：用它自己的 `encode` 造真实终端→主站多 AFN 帧（Confirm/Deny/login/logout/terminalTime）被我们 codec+真实监听器逐字节接受、又用它自己的 `decode` 把简单帧解回来、command/地址与我们一致）。六帧/帧集都被我们 codec 与**真实监听器**逐字节接受，并进了回归门禁（`jt808_thirdparty_go` / `hj212_thirdparty_go` / `jt1078_thirdparty_go` / `dlt645_thirdparty_py` / `sl651_thirdparty_go` / `dlt376_thirdparty_java`）。**HJ 212 这条还抓到一个真实、会阻断互操作的 CRC bug**：`hj212_codec:crc16/1` 原用标准 Modbus（`crc^=byte`）、导致真实帧乃至标准自带示例帧被拒（`bad_crc`），已修正为附录 A 的 `(crc>>8)^byte` 并重算全部样例 CRC。这把「**完全没有**第三方实现参与」收窄成「**JT/T 808 上行 + HJ 212 双向 + JT/T 1078 上行 + DL/T 645 电表响应上行 + SL651 双向 + DL/T 376.1 双向已有第三方编解码器产出被逐字节接受**」——六个非串口族**全部**已有真实第三方实现参与；但六者都是**编解码器/编码器**而非完整终端 SDK 会话。所以本目录**仍不关闭**「需要一台真正的外部终端 SDK 做完整会话」这一项。
>
> **追加（2026-12-08，P6–P9 四族）**：上段只覆盖原六族。`../thirdparty/` 现又补四份 **C# 参考实现** harness（`jt809-csharp/`、`jt905-csharp/`、`jt32960-csharp/`、`jtactive-csharp/`），四族各自的终端帧都被我们 codec + 真实监听器逐字节接受、并进了 `s13_e2e_conformance_SUITE`。**但这四份库正是我们这四个 codec 的建模参考**，所以它们是「对参考实现的交叉核对」，**不是**独立实现——证据强度低于原六族，仍不关闭「完整外部 SDK 会话」。

本目录做的是两件事。第一件是把「一个合规客户端**必须**对上的契约」用**出厂代码本身**钉死成 golden vectors。也就是说：

- 这些字节**不是编造**的 —— 每一条都由对应 app 的 `*_codec`（listener 跑的就是这份代码）从一个真实样例帧解析而来；样例帧逐字取自该协议的 `*_codec_SUITE`。
- 一个 Java/Go 客户端「合规」当且仅当：它能**产出**这些 inbound 字节，并且**理解**这些 outbound 字节（对两族应答而言）与本契合同一致。终端在 socket 上只看得到 inbound→outbound；至于服务端把帧**发布到哪个 topic、body 是什么**，那是订阅端（服务端内）的契约面，记录在 `destination` / `expected_payload_hex`。

第二件（较新）：用一个**第一方跨语言参考客户端**（我们自己的 Python，非 Erlang）对真实监听器验一遍应答路径 —— 见下节「换个运行时来验」。这仍是**第一方**证据，不关闭上面的第三方缺口。

`results/golden_vectors.json` 是交给实现者的东西；下面的清单是真实客户端到位后**填**的东西（**没填 = 没证据**，不要预先勾选）。

## 生成了什么

`run_conformance.sh` 为每个协议记录**一组**代表性向量（都逐字取自该协议 `codec_SUITE`）；`results/golden_vectors.json` 的 `vectors` 是 `协议 → 变体 → 记录` 的两层结构。每条记录（全部来自出厂 codec）：

| 字段 | 含义 |
|---|---|
| `inbound_hex` | 前端接受的**确切上行字节**（该协议 `codec_SUITE` 的真实样例） |
| `decoded` | 前端从这些字节解析出的 **parse map**（「我们理解成了什么」） |
| `round_trip_ok` / `reencoded_hex` | 把 parse map 重新编码，能否**逐字节**复现样例（codec 是否可逆） |
| `outbound_reply_hex` | codec 级自动应答的**确切回包字节**；无则为 `null` |
| `reply_note` | 当「有应答但不在 codec 层」或「按协议不该应答」时的说明 |
| `destination` | 前端把解出的帧路由到的 topic |
| `expected_payload_hex` | **订阅端在这条 topic 上收到的确切 body**——即 `*_publish` 模块写进 `#broker_message.payload` 的那个字段（SL651 `body`、HJ 212 `segment`、DL/T 376 `user_data`、DL/T 645 `data`、JT/T 808/1078/809/905/32960/jtactive `body`）从 `decoded` 投影而来。这是**订阅端（服务端内）契约**，不是终端在 socket 上能看到的东西（终端只看 `inbound_hex`→`outbound_reply_hex`）；单独不发布的向量（M3 单分片、JT/T 808 未配对分包）为 `null` |

本轮生成（2026-12-07，OTP 29，共 **26** 条向量）：

| 协议 | 变体（`variant`） | 覆盖点 |
|---|---|---|
| SL651-2014 | `timing_etx` / `m3_packet_reassembly` / `ascii_etx` | HEX 完整 ETX 上行（回 `EOT`）、M3 分包重装帧（应答在 conn 层）、ASCII 编码 ETX 上行（ASCII 回 `EOT`） |
| HJ 212-2017 | `upload_cn2011_flag5` / `noack_cn2011_flag4` / `multi_cn2051_flag6` | A 位置位→回 `CN=9014`；A 位清→不应答；多包 `PNUM/PNO` 分段（Flag 清→不应答） |
| DL/T 376.1 | `synth_l8` / `synth_l16` | 8 位长度 / L16 长度两种帧长模式 |
| DL/T 645-2007 | `read_data` / `read_addr` / `read_response` | 读数据（ctrl 0x11）/ 读地址空数据（0x13）/ 读数据响应（0x91） |
| JT/T 808 | `loc_2013` / `loc_2019` / `split_a` / `split_b` | 2013 位置 / 2019 版本化位置 / 分包 1-of-2、2-of-2 |
| JT/T 1078 | `video_p` / `audio` / `transparent` | 视频 P 帧 / 音频 / 透传（媒体体不透明，均无 1:1 重编码） |
| JT/T 809 | `login_2011` / `time_header_2019` | C# 参考 0x1001 登录（72 字节）/ 2019 头 8 字节时间字段（`version2019` 配置显式，线上不自报版本） |
| JT/T 905 | `location_0200` / `escaping_0700` | C# 参考 0x0200 位置汇报（43 字节）/ 0x0700 含 `7E`/`7D` 的转义帧 |
| GB/T 32960 | `heartbeat_07` / `login_01` | 零体心跳（25 字节）/ 登录（67 字节、42 字节数据单元） |
| 主动安全附件 | `attachment_alarm_xlsx` / `attachment_empty_bin` | C# 参考附件块（67 字节）/ 零长度块（62 字节、仅头） |

本轮全部 `decode_ok=true`；round-trip 除 JT/T 1078 三条（媒体体不透明）外均为 `true`（含 P6–P9 八条）。`outbound_reply_hex` 非 `null` 的只有 SL651 的 `timing_etx`/`ascii_etx` 与 HJ 212 的 `upload_cn2011_flag5`——其余见各自 `reply_note`（例如 SL651 M3 的 EOT/NAK、JT/T 808 的 0x8100 平台应答都在 conn 层，不在 codec 层；P6–P9 四族本身只入不回）。`expected_payload_hex` 除两条单独不发布的向量（SL651 `m3_packet_reassembly`、JT/T 808 `split_a`/`split_b`）外均非 `null`——即这些帧在各自 `destination` 上确有该 body（P6–P9 八条全部非 `null`，`jtactive` 零长度块的 body 为空二进制 `<<>>`）。

> 二进制字段（CRC 字节、BCD 地址、媒体体）在 JSON 里以 `\u00NN` 转义逐字节记录（合法 JSON 且无损）；可读文本字段（如 `station=01234`、`cn=2011`）是原样文本。

## 怎么跑

```bash
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
bash test/protocol-compatibility/s13/conformance/run_conformance.sh
# 产物：test/protocol-compatibility/s13/conformance/results/golden_vectors.json
```

纯 codec 级：不起 broker、不绑端口、不进 `rebar3 ct`。

两个 CT 套件把契约接上（见下节）：

```bash
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
export TMPDIR=/home/wanli/.cache/rebar3-tmp
# codec 级漂移护栏 + 真实监听器回放（server 侧 e2e）
rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_conformance_golden_SUITE
rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_e2e_conformance_SUITE
# 十前端同框 + 并发回复隔离
rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_multi_front_end_SUITE
# 跨运行时：拉起 Python 参考客户端对真实监听器验应答（第一方，非第三方）
rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_reference_client_SUITE
# 全量门禁
rebar3 ct
```

跨语言参考客户端也可**独立跑**（不经 `rebar3 ct`，先自己起一个监听器、再用脚本指向它）：

```bash
# 在一个 rebar3 shell 里起监听器（关键：listeners 环境在唯一一次 start 之前设好；
# 不要用 stop/改 env/restart 那套，会和 ranch 抢端口绑定失败）：
#   > application:set_env(broker_proto_sl651, enabled, true).
#   > application:set_env(broker_proto_sl651, confirm_uplink, true).
#   > application:set_env(broker_proto_sl651, listeners, [#{port => 55555, ref => demo}]).
#   > application:start(broker_proto_sl651).
# 然后用脚本指向它（可用 port=>0 + ranch:get_port({demo,ct}) 取临时端口）：
bash test/protocol-compatibility/s13/conformance/client/run_reference_client.sh \
     55555 sl651 timing_etx
#   -> [client] PASS: reply matches outbound_reply_hex (17 bytes) byte-for-byte
# 持久连接多帧（真实终端形态：一条连接连续上送、每帧各得回包）：
bash test/protocol-compatibility/s13/conformance/client/run_reference_client.sh \
     55555 --session sl651:timing_etx,ascii_etx
#   -> [client] PASS session: 2 frames over ONE persistent connection, each answered correctly in order
# 坏校验帧（错误路径：坏帧静默、连接存活、随后合法帧仍回包）：
bash test/protocol-compatibility/s13/conformance/client/run_reference_client.sh \
     55555 --malformed sl651:timing_etx
#   -> [client] PASS malformed: bad frame ignored silently, connection survived, valid reply 17 bytes byte-for-byte
```

> 这条独立路径已端到端真跑验证（SL651 / HJ 212 两应答族都对**非 CT 起、脚本另起 CWD** 的监听器拿到逐字节命中的回包）。验证过程中它抓出并修掉了一个真实缺陷：脚本原本把自己所在目录又拼了一层 `client/`，导致找不到 Python。CT 套件因为直接调 `.py` 不走这个壳，此前没暴露它。

## 把契约跑在真实监听器上（server 侧 e2e）

`golden_vectors.json` 里的字节是契约，但光有字节不等于「服务器真会这么收、这么发」。三个 CT 套件把它接上：

- **`s13_conformance_golden_SUITE`**（codec 级漂移护栏）：用出厂 codec 重算这些向量，逐字节 diff 已提交的 `golden_vectors.json`。任一 codec 改了行为、和契约对不上，CI 立刻红。
- **`s13_e2e_conformance_SUITE`**（单前端真实监听器回放）：对每个向量，起真实内核 + 该协议前端（`port => 0` 临时端口），订阅其 `destination` topic，把该向量的 `inbound_hex` 原样 `gen_tcp:send` 进真实监听器，然后断言——**有帧落到该精确 `destination`、且订阅端收到的 body 逐字节 == `expected_payload_hex`**（此前只断言「是任意二进制」——服务器在正确 topic 上发个空/错 body 也能过；现在 body 错就红），且对两应答族（SL651 / HJ 212）**回包字节 == `outbound_reply_hex`**、对只入族**无回包**。多帧向量按协议语义回放：SL651 M3 单分片不发布（但连接仍存活、回 conn 层 ACK/NAK）、JT/T 808 分包两半到齐才合成一帧发布（其 body 由两半按 `pkg_seq` 拼接）、JT/T 1078 媒体帧 `send` 后关连接触发冲刷。**另有一条第三方实现的 case**（`jt808_thirdparty_go`，见下「第三方实现参与」）：把真实公开 Go 库 `flash520/jtt808` 编码的 `0x0200` 帧原样回放，断言订阅端 body 逐字节 == 该库产出的 28 字节体——这不只是「契约自我守」，而是**第三方实现产出被我们 codec+监听器逐字节接受**，且进了 `rebar3 ct` 回归门禁。**变异自检**（照每 codec 的惯例，但这次打在**真发布路径**上）：把 `sl651_publish:message/1` 的 `payload = Body` 改成 `payload = <<0>>`（并 `_ = Body` 保住编译），`s13_e2e_conformance_SUITE:sl651` 立刻红——`?assertEqual` 报 `expected {sl651,<<"timing_etx">>,payload,<<1,2,3>>}` vs `got {sl651,<<"timing_etx">>,payload,<<0>>}`；这比此前「塞一个错的期望值」更强，证明这条断言抓的是**发布模块真的写错 body**，而不只是常量对不上。随后还原。第三方 case 另有自己的非空证明：把期望体改成 `<<0>>` → 该 case 立刻红（实际收到 28 字节体）。**另一条第三方 case**（`hj212_thirdparty_go`，见下「第三方实现参与」）：真实 Go 库 `flash520/hj212` 编码的真实 `CN=2011` 上行帧原样回放，断言发布 body + `CN=9014` 回包逐字节命中（非空证明：期望体改 `<<1>>` 即红）；**正是这条证据抓到并促成修复了我们的 `hj212_codec:crc16/1` CRC bug**。**第三条第三方 case**（`jt1078_thirdparty_go`）：真实 Go 库 `cuteLittleDevil/go-jt808`（作者独立于 808 那份）编码的真实 JT/T 1078 G.711A 音频帧原样回放（ingest-only，send 后关连接冲刷），断言发布 8 字节媒体体逐字节命中（非空证明：期望体改 `<<1>>` 即红）。**第四条第三方 case**（`dlt645_thirdparty_py`，见下「第三方实现参与」）：真实 Python 库 `dlt645` v3.2.0 站在**电表从站侧**编码的真实 `0x91` 读数据响应帧原样回放，断言发布解码数据 `34120000` 逐字节命中、且前端不回包（非空证明：期望体改 `<<1>>` 即红）。**第五条第三方 case**（`sl651_thirdparty_go`，见下「第三方实现参与」）：真实 Go 库 `comger/sl651` 用它的 `BuildMessage` 造的一条真实 `0x31` 定时报帧（51 字节线上、34 字节体）原样回放，断言发布到 `sl651/3031323334/31` 的 body 逐字节命中（非空证明：期望体改等长全零即红）；该库的 `Parse` 另解我们的 golden `timing_etx` 与 `sl651_codec` 一致，双向互认。**第六条第三方 case**（`dlt376_thirdparty_java`）：真实 Java 库 `turtlerrrrr/protocol376.1` 用它的 `encode` 造的一条真实终端→主站 Confirm 帧（20 字节、AFN=0、body `006100000100`）原样回放，断言发布到 `dlt376/341278562C` 的 body 逐字节命中、且前端不回包（ingest-only，非空证明：期望体改等长全零即红）；该库的 `decode` 另把 Confirm/Deny/login/logout 简单帧解回来、command/地址与我们一致，双向互认（见下「第三方实现参与」）。**第七至第十条第三方 case**（`jt809_thirdparty_csharp` / `jt905_thirdparty_csharp` / `jt32960_thirdparty_csharp` / `jtactive_thirdparty_csharp`）：四份 C# 参考实现各自编码的终端帧原样回放，断言发布 body 逐字节命中、且前端不回包；其中 JT/T 809 的帧带四种转义对、JT/T 905 的流水号 126 触发 `7D/7E` 转义、GB/T 32960 覆盖 golden 没有的 `0x04` 登出、主动安全附件覆盖非零 `offset=5` 分块。**这四条是对我们建模参考实现的交叉核对，非独立实现**。
- **`s13_multi_front_end_SUITE`**（十前端同框 + 并发回复隔离）：把**十个**前端（原六族 + P6–P9 四族）一起起在**同一个**内核上（此前每个监听器套件只起一个），断言十族各自把帧落到互不相同的 `destination` 命名空间、不串扰；再对两应答族各开**三个并发客户端**、每个带**不同标识**（HJ 212 QN / SL651 站号，重编码保持 CRC 有效），断言**每个客户端收到的回包都回显自己的标识**——这是单连接测试抓不到的「回复串到别的 socket」类 bug 的护栏。

> 边界：这四个里前三个都是 **server 侧**证据——证明「我们发布的契约，服务器真的照做」，不是「第三方客户端照做」。

## 换个运行时来验（第一方跨语言参考客户端）

上面四套证据都在 Erlang 里跑：起一个 Erlang 订阅进程，断言内核内部投递。它们证明不了**非 Erlang** 进程说这套字节会怎样。为此本目录收了一个**第一方跨语言参考客户端**：

- **`client/s13_reference_client.py`**（纯 Python 3 标准库，无 pip 依赖）：连一个真实监听器，把某向量的 `inbound_hex` 原样 `send` 进真实 socket，然后**只断言 socket 上能观测到的东西**——
  - 对两应答族（SL651 / HJ 212）：**收到的回包逐字节 == `outbound_reply_hex`**；
  - 对只入族：**服务器在此 socket 上不回任何包**（客户端唯一能诚实观测的负向事实）；
  - 读回包时**不允许单次 `recv` 就下结论**：TCP 不保证一条回包一次到达（跨段分片），单次 `recv` 可能只读到前缀、误报 mismatch。应答路径用 `recv_exact(sock, len(expected))` 累积到预期长度（或对端关闭/静默）为止；并发路径回包长度未知，用 `recv_until_quiet` 读到 socket 静默（gap）为止再比对标识。该重装逻辑另有一个**强制分片自测**（假服务器把回包拆两段、中间留 gap 发出）证明：`recv_exact`/`recv_until_quiet` 都能拼回全量，且**负向对照**显示旧的单次 `recv` 只会读到前 100/256 字节——即这处真实缺陷；
  - **`--concurrent-specs FILE`**：并发模式——读一份每行 `frame_hex[,expect]` 的清单，每行各开一条连接**并发**发出，断言**每条连接收到的回包都回显它自己的 `expect` 标识**。帧字节由调用方（CT 套件）用出厂 codec 生成以保证 CRC 有效，客户端本身**不碰 codec**、只当并发见证者。
  - **`--session PROTO:V1,V2,...`**：**持久连接多帧**模式——在**同一条** TCP 连接上按序发多帧、每帧发完先读回包再发下一帧，断言每帧的回包都逐字节命中。这是**真实终端**的形态（水情站等长连接连续上送，而不是每帧开新连接）；单帧模式每次新开连接，可能掩盖「连接复用才暴露」的状态 bug。两帧回包长度不同（如 SL651 timing 17B / ascii 31B），一旦回包串位/取到旧包就字节不符，而非仅「有回包」。仅应答族（回包非空）能进 session；只入族会被客户端显式拒绝。
  - **`--malformed PROTO:VARIANT`**：**坏校验帧**模式——真实终端一个有 CRC bug 时，会发出「结构完整但校验错」的帧。客户端把这个向量的合法帧**翻坏一个校验字节**（SL651 翻最后一个 CRC 字节；HJ 212 翻第 -3 个 CRC 十六进制字符、保留 `\r\n` 终结符；客户端仍**不解码**，只按各应答族校验位置翻字节），先发出去、断言服务器**一个字节都不回**（避免客户端读到伪应答而反同步），再在**同一条连接**上发合法帧、断言其正常回包——证明连接**挺过了**坏帧。仅应答族能进（回包静默在 socket 上才可观测）；只入族会被显式拒绝。单帧 / session 模式只发合法帧，测不到这条错误路径。
- **`s13_reference_client_SUITE`**（CT 套件）：用与 e2e 套件相同的 boot 配方起真实内核 + 前端，再 `os:cmd` 拉起这个 Python 客户端跑**十四个场景、覆盖全部六个族**，断言输出里有 `PASS`、无 `FAIL`/`Traceback`：
  - **应答族逐向量复验**：HJ 212 `upload_cn2011_flag5`（CN=9014 回包逐字节命中）+ HJ 212 `noack_cn2011_flag4`（应答族但 A-bit 清零、此帧**不回包**，客户端须观测到 socket 静默）+ SL651 `timing_etx` 与 `ascii_etx`（两帧都回 EOT confirm，逐字节命中）；
  - **每族一条只入向量**：DL/T 376、DL/T 645、JT/T 808、JT/T 1078 各一条 golden 帧，断言服务器在此 socket 上**不回任何包**——把客户端的「静默」负向分支在四个族上都跑一遍；
  - **并发回复隔离**（跨运行时版）：SL651 开**三个并发客户端**、各带**不同站号**（用出厂 codec 重编码保持 CRC 有效），断言**每个客户端收到的回包都回显自己的站号**；HJ 212 开三个并发客户端发**同一** golden 上传帧，断言**每个连接都恰好收到一条回包**（回复隔离是「按连接」而非「按内容」）。这是 `s13_multi_front_end_SUITE` 的并发回复隔离结论，换成**非 Erlang 进程**再验一遍——单连接测试抓不到的「回复串到别的 socket」类 bug，从外部运行时也设了护栏。
  - **持久连接多帧**（真实终端形态，跨运行时版）：SL651 在**一条**连接上发 `timing_etx`→`ascii_etx`（先读 17B 回包再发下一帧、再读 31B），两帧回包长度不同、按序逐字节命中；HJ 212 在**一条**连接上连发两次 `upload_cn2011_flag5`，断言**两帧各得一条 CN=9014 回包**（服务端既不首帧后关连接、也不让连接状态串到第二帧）。这补的是单帧模式「每向量新开连接」测不到的**连接复用**路径。
  - **坏校验帧处理**（错误路径，跨运行时版）：SL651 / HJ 212 各发一条**翻坏校验字节**的合法帧，断言服务器**不回任何字节**（无伪应答/乱码 ack），再在**同一条连接**上发合法帧、断言正常回包——证明坏帧被静默丢弃且**连接存活**。这是真实终端最可能的互操作失败（CRC bug / 线路噪声），而所有合法帧测试都到不了：各 app 的 `*_listener_SUITE` 证明了「坏帧后好帧仍通」的**存活**半边，但没有断言「坏帧本身**不回字节**」这半边，更没有从**外部运行时**验过。
- **`client/run_reference_client.sh`**：CT 之外的独立跑法——先自己起一个监听器（`listeners` 环境在唯一一次 start 前设好，别 stop/restart），再用本脚本指向它。位置参数形式 `<port> <proto> <variant>` 之外，`--session`/`--concurrent-specs`/`--malformed` 也透传。已端到端真跑验证两应答族的单帧 + 持久连接多帧 + 坏校验帧（见上「怎么跑」）。

> 边界（务必看清）：这是**第一方**证据——「我们的 Python、我们的契约、跨运行时验服务器确实照做」。它**不是**第三方客户端证据：不是厂家 SDK、不是真实终端、没有跨厂商互操作。它把「无客户端证据」从「完全缺」收窄到「缺真正的外部客户端」，但**不关闭**下面的清单。客户端**故意不解码协议**（解码是 codec 侧的活、由 freshness 套件守），只当个薄见证者。

## 第三方客户端证据清单（**真实客户端到位后逐条填**）

对每个协议，把外部客户端（真实 Java/Go 参考终端 / 厂家模拟器）指向一个 `enabled => true` 的本前端实例（端口见各 `config/sys.config.src`），然后记录：

- [ ] **客户端 → 前端（inbound）**：客户端发出的上行字节 == `inbound_hex`（或其同构等价帧，语义一致）；前端 `decoded` 与该客户端自报的字段逐一吻合。
- [ ] **前端 → 客户端（outbound）**：前端回包字节 == `outbound_reply_hex`（仅 SL651 / HJ 212 有应答）；客户端能解析并认可该应答。
- [ ] **发布落地**：前端把帧路由到 `destination` 所示 topic（订阅端可收到、`proto_meta` 正确、body 逐字节 == `expected_payload_hex`）；单独不发布的向量（M3 分片、未配对分包）确认**无**发布。
- [ ] **异常帧**：客户端发一个坏 CRC / 坏分帧的帧，前端按该协议 `codec_SUITE` 记录的 `{error, bad_crc|bad_end|...}` 行为拒绝（连接不崩）。
- [ ] **客户端实现信息**：记下客户端名称 + 版本 + 运行命令 + 原始抓包（pcap/日志），附在本目录 `results/` 下。

只有当以上每格都是**真跑过一次**并留下抓包/日志，S13 的第三方互操作才算有证据。**不跑不填，不要用「理论上兼容」冒充证据。**

## 与既有证据的关系

- 前端**容量**（两族 socket 实测）：`docs/benchmarks/2026-12-07-s13-hj212-capacity.md`、`docs/benchmarks/2026-12-07-s13-sl651-capacity.md`。
- 十族 **codec 逐帧成本**：`docs/benchmarks/2026-12-07-s13-codec-cost.md`（六族读数在 §1–§7，P6–P9 四族并入后的十族读数在该文 §8）。
- 各 app 的 `*_listener_SUITE`：十族各自的真实监听器 socket 级 e2e，但用各自**硬编码**的样例帧。
- 本目录补的是**互操作契约**（不是容量、不是 codec 成本）。四套 CT 套件让这份契约自我守：`s13_conformance_golden_SUITE`（codec 级 diff 已提交契约，防漂移）+ `s13_e2e_conformance_SUITE`（把契约字节在**真实监听器**上回放，断言发布**落地到精确 topic + body 逐字节**、应答字节；并含**十条**第三方实现 case（原六族六条 + P6–P9 四族四条 C# 交叉核对）：真实 Go 库 `flash520/jtt808` 编码的 `0x0200` 帧被逐字节接受（`../thirdparty/jt808-go/`）、真实 Go 库 `flash520/hj212` 编码的 `CN=2011` 帧被逐字节接受且其 `CN=9014` 应答能被该库解码/校验 CRC（`../thirdparty/hj212-go/`，双向）、真实 Go 库 `cuteLittleDevil/go-jt808` 编码的 `JT/T 1078` 音频帧被逐字节接受（`../thirdparty/jt1078-go/`，不同作者，独立）、真实 Python 库 `dlt645` v3.2.0 编码的 `0x91` 电表响应帧被逐字节接受（`../thirdparty/dlt645-py/`，主从族里方向正确的从站侧编码 + 独立解码）、真实 Go 库 `comger/sl651` 编码的 `0x31` 定时报帧被逐字节接受且其 `Parse` 解我们的 golden 帧一致（`../thirdparty/sl651-go/`，双向）、真实 Java 库 `turtlerrrrr/protocol376.1` 编码的终端→主站 Confirm 帧被逐字节接受、发布 body 命中且前端不回包（`../thirdparty/dlt376-java/`，双向）、真实 C# 库 `SmallChi/JT809` 编码的 `0x1200/0x1201` 帧（含四种转义对）被逐字节接受（`../thirdparty/jt809-csharp/`）、`SmallChi/JT905` 编码的 `0x0200` 帧（流水号 126 触发 `7D/7E` 转义）被逐字节接受（`../thirdparty/jt905-csharp/`）、`SmallChi/JTNewEnergy` 编码的 GB/T 32960 `0x04` 登出帧被逐字节接受（`../thirdparty/jt32960-csharp/`）、`SmallChi/JTActiveSafety` 编码的附件第二块（`offset=5`）被逐字节接受（`../thirdparty/jtactive-csharp/`）——后四条是对我们建模参考实现的交叉核对，非独立实现）+ `s13_multi_front_end_SUITE`（十前端同框、并发回复隔离）+ `s13_reference_client_SUITE`（拉起**非 Erlang** 的 Python 参考客户端对真实监听器验应答，跨运行时——含单帧 / 并发 / 持久连接多帧 / 坏校验帧四条路径）。

## 第三方实现参与（JT/T 808 上行 + HJ 212 双向 + JT/T 1078 上行 + DL/T 645 电表响应上行 + SL651 双向 + DL/T 376.1 双向 + P6–P9 四族 C# 交叉核对）

`../thirdparty/` 是**真实第三方实现**参与处，覆盖**十个非串口族**；另有 `jt808-cld/`（JT/T 808）与 `jt1078-assettrack/`（JT/T 1078）作**解码侧交叉校验**（不新增 server 级 case，见下）：

- `jt808-go/`：公开 Go 库 `github.com/flash520/jtt808` v0.0.1 用其终端侧编码器产出真实 `0x0200` 位置汇报帧（`main.go`），`run.sh` 重新生成并与提交的 `frame.json` 逐字节 diff。该帧被 `s13_e2e_conformance_SUITE:jt808_thirdparty_go` 原样回放进真实监听器、断言 body 逐字节命中。**只上行、编码器**。
- `jt808-cld/`：公开 Go 库 `github.com/cuteLittleDevil/go-jt808/protocol` v1.18.2（**与上面 `jt808-go` 的 flash520 不同作者、独立**；与 `jt1078-go/` 同作者但不同协议子包）对**我们 server 已接受的同一批字节**做**解码**——解 `../jt808-go/frame.json` 那条 28 字节 `0x0200` 帧的头 + 全位置字段（lat/lon/alt/speed/dir/time），并解两条 golden 帧的头（`JT2013` / `JT2019`），`run.sh` 重新 `go run` 并 diff `decoded.json`。**这是解码侧、第三方 ↔ 第三方的交叉校验，不新增 server 级 CT case**：它证明我们前端处理的线格式不是某一家库的私有约定（两份独立公开实现对同一帧字段一致），但字段级解码是第三方库对线格式的理解、**不是**我们在解析位置体（前端仍把 `0x0200` 体当不透明字节发布）。
- `hj212-go/`：公开 Go 库 `github.com/flash520/hj212` v0.0.6，**双向**——编码真实 `CN=2011/ST=32/Flag=5` 上行帧（被我们 codec+监听器逐字节接受、发布 body 命中），又用**它自己的 `Header.Decode` + `CRCCheckout`** 解码并校验我们回的 `CN=9014` 应答（`crc_ok=true`，其 CRC 实现独立于我们）。`run.sh` 同时验「重生成 `frame.json` 一致」+「第三方解码我们的应答 CRC 通过」。**另加 `run_session.sh`（持久连接多帧会话）**：起一个只开 HJ212 前端的临时真实节点（启动配方同 `s13_e2e_conformance_SUITE`），让该库在**同一条** TCP 连接上发 3 条上行（QN 递增）、逐条用其自己的解码器解我们的 `CN=9014` 并断言 `qn/st/mn` 回显该请求、`crc_ok=true`，转录逐字节 diff 已提交的 `session.json`。这补的是单帧测不到的**连接复用 + 逐帧 ack 关联**；**socket 循环是薄驱动、不是打包终端 SDK**（无断线重连/登录状态机）。运行中又发现该库一个真实缺陷：其 `CRCCheckout` 的 `[]byte` 分支写成 `for bb := range msg.([]byte)`（range 得到下标而非字节值），故传 `[]byte` 算错 CRC、传 `string` 才对；本 harness 统一传 `string`，如实记录、不改第三方代码。
- `jt1078-go/`：公开 Go 库 `github.com/cuteLittleDevil/go-jt808/protocol/jt1078` v1.18.2（**作者与上面 808 那份不同，独立**）编码一条真实 JT/T 1078-2016 G.711A 实时音频帧（`main.go`）。该 34 字节包被 `jt1078_codec` + 真实监听器逐字节接受，发布 8 字节媒体体到 `jt1078/013912345678/01`（`s13_e2e_conformance_SUITE:jt1078_thirdparty_go`，ingest-only，send 后关连接冲刷）。**只上行、编码器**。
- `jt1078-assettrack/`：公开 Go 库 `github.com/assettrackhq/jt808` 的 `stream` 子包 v0.3.0（**Apache-2.0、零依赖、与 cuteLittleDevil 不同作者**；其自带 `conformance/` 正是拿它和 cuteLittleDevil 互相编解码比对）对**我们 server 已接受的同一批字节**做**解码**——解 `../jt1078-go/frame.json` 那条 34 字节音频帧，并解 `golden_vectors.json` 的 `audio`/`video_p`/`transparent` 三帧以覆盖**音频/视频/透传三种头型**，逐字段还原 SIM/信道/PT/marker/SN/类型/分包/时间戳/载荷，`run.sh` 复现 `decoded.json`。**解码侧、第三方 ↔ 第三方交叉校验，不新增 server 级 CT case**：我们前端把媒体载荷当不透明字节但确实解析头部来路由，独立解码器还原相同头部字段可佐证这处解析；如实标出该库**不暴露** V/P/X/CC 与视频帧间隔、且 SIM 以「BCD 数字串」而非「原始字节 hex」呈现（同一 6 字节、两种表示）。
- `dlt645-py/`：公开 Python 库 `dlt645` v3.2.0（Apache-2.0，PyPI + gitee）站在**电表（从站）侧**产出真实 `0x91`「读数据」响应帧（`main.py`）——正是本前端**收数侧**收到的方向。该库 (a) 逐字节复现我们已提交的 golden `read_response`、(b) 产出一条真实表响应 `68060504030201689104674533338c16`（表 `010203040506` → 数据 `34120000`）被 `dlt645_codec` + 真实监听器逐字节接受、发布到 `dlt645/010203040506`（`s13_e2e_conformance_SUITE:dlt645_thirdparty_py`），且 (c) 用它自己的 `DLT645Protocol.deserialize` 独立解我们的 golden 帧（control/addr/data 与我们一致）。**主从族里方向正确**：从站侧编码，不是主站侧发请求；编码 + 解码双向互认。
- `sl651-go/`：公开 Go 库 `github.com/comger/sl651`（钉死提交 `a20a6ae8`，编解码在其 `internal/sl651` 包，README 声明 MIT 但**无 LICENSE 文件**，故按提交号 clone、把 `driver/main.go` 注入模块内部驱动真实 codec，不 vendor/不重分发）。**双向**——(a) 用它自己的 `Parse` 解我们已提交的 golden `timing_etx` 上行帧，station/function/body 与我们 `sl651_codec` 完全一致；(b) 用它自己的 `BuildMessage` 造一条真实终端→中心 `0x31` 定时报帧（51 字节线上、34 字节体），被 `sl651_codec` + 真实监听器逐字节接受、发布到 `sl651/3031323334/31`（`s13_e2e_conformance_SUITE:sl651_thirdparty_go`）。因库把真实时刻 + 随机流水号写进不透明 body，`run.sh` 只 diff 确定性字段 + 固定 golden 解码，CT 钉一份抓取样本。**编码 + 解码双向互认**。
- `dlt376-java/`：公开 Java 库 `github.com/turtlerrrrr/protocol376.1`（钉死提交 `fab6207f`，Maven 工程但**无 LICENSE 文件**，故同样按提交号 clone 编译驱动、不 vendor/不重分发；其**父 POM 未发布**，故 `run.sh` 用 `javac` + 从 Maven Central 取它声明的 8 个依赖 + 代码里实际用到但 pom 漏列的 `spring-expression`/`spring-core` 编译**未改源码**）。**双向独立**（独立于我们 codec 建模参考的 Go `go3761`，另一语言/另一作者）——(a) 用它自己的 `IProtocal.encode` 造出真实终端→主站多 AFN 帧（Confirm/Deny〔AFN 0〕、login/logout〔AFN 2〕、terminalTime〔AFN 12〕），五帧全部被 `dlt376_codec` + 真实监听器逐字节接受、`encode/1` 逐字节回环、发布到 `dlt376/341278562C`（`s13_e2e_conformance_SUITE:dlt376_thirdparty_java` 回放 Confirm 帧）；(b) 用它自己的 `IProtocal.decode` 把其中较简单的帧解回来，`command`/`terminalAddress`（`12345678`）与我们对同一线上字节的解码一致。库按**低字节在前**渲染 A1/A2（逻辑 `12345678` → 线上 `34 12 78 56` + A3 `2C`），我们的前端发布**原始地址字节**（`dlt376/341278562C`），两边在线上字节层一致；`terminalTime` 的库内解码不完整（`BufferUnderflowException`）如实记录，不拿它充数。**编码 + 解码双向互认**。

### P6–P9 四族第三方实现参与（C# 参考实现交叉核对，2026-12-08）

这四个 harness 用同一套模板：把钉死提交的 C# 库 clone 到仓树之外、以 `ProjectReference` 编译一份**仓内驱动**（不 vendor/不重分发上游源码），驱动既用库**编码**一条真实终端帧、又用库**解码**我们已提交的 golden 帧；`run.sh` 把产物 `frame.json` 逐字节 diff。**边界必须说清**：我们的 `jt809_codec` / `jt905_codec` / `jt32960_codec` / `jtactive_codec` 正是以这些 C# 库为**建模参考**写的，所以它们是**对参考实现的交叉核对，不是独立实现**，价值在于「第一次有非 Erlang 实现产出的帧被我们前端逐字节接受并入回归门禁」，不关闭「需要真正外部 SDK 做完整会话」。四帧全部进了 `s13_e2e_conformance_SUITE`（`jt809_thirdparty_csharp` / `jt905_thirdparty_csharp` / `jt32960_thirdparty_csharp` / `jtactive_thirdparty_csharp`）：

- `jt32960-csharp/`：`github.com/SmallChi/JTNewEnergy`（MIT，`16c058c`）编码登出 `0x04`（golden 未覆盖的消息）→ `jt32960/123456789/04`；又解我们的 golden `login_01`/`heartbeat_07`。如实记录该库两个限制：`JTNE_0x07_Device` 未挂 formatter 故心跳**不能编码**；零长度数据单元解出 `Bodies=null`。
- `jt905-csharp/`：`github.com/SmallChi/JT905`（MIT，`8fe20a5`）编码 `0x0200` 位置汇报，**流水号 126 = `0x007E` 强制触发 `7D/7E` 转义** → `jt905/103456789012/0200`；又解我们的 golden `location_0200`。
- `jt809-csharp/`：`github.com/SmallChi/JT809`（MIT，`4e3d2ce`）编码 `0x1200`（UP_EXG_MSG）承载 `0x1201`（车辆注册上传），`EncryptKey=0x5B5A5D5E` 让库自己的转义把**四种转义对全部写上线上**（`5A01/5A02/5E01/5E02`）→ `jt809/0133EFB8/1200`；又解我们的 golden `login_2011`（`0x1001`）。
- `jtactive-csharp/`：`github.com/SmallChi/JTActiveSafety`（MIT，`c75e065`）编码 `alarm.xlsx` 的**第二块**（`offset=5`，golden 未覆盖非零偏移）→ `jtactive/alarm.xlsx`；又解我们的 golden `attachment_alarm_xlsx`/`attachment_empty_bin`。如实记录该库写的是 `Bodies.Length` 而非调用方设的 `Length`。

### 可复现性审计

`../thirdparty/run_all.sh` 一次跑完全部十二个 harness（六族主证据 + 四族 C# 交叉核对 + `jt808-cld/`、`jt1078-assettrack/` 两个解码侧交叉校验），逐个 `run.sh` 重生成/解码并与已提交产物（`frame.json` / `decoded.json`）逐字节 diff，最后打印 `PASS/FAIL/SKIP`，任一 `FAIL` 即非零退出：

```bash
bash test/protocol-compatibility/s13/thirdparty/run_all.sh
# ---- reproducibility audit ----
# PASS=12  FAIL=0  SKIP=0
```

本轮在本仓当前环境（Go 1.26.10 + 缓存 Go 1.27.4、Python 3.12、JDK 17、.NET SDK 8.0.401、OTP 29.1.2，`goproxy.cn`/Maven Central 可达）实测四份新 C# harness **PASS=4 FAIL=0 SKIP=0**；六族主证据与两解码侧此前实测 **PASS=8 FAIL=0 SKIP=0**，合计 12。如实说明：`run.sh` 首次需要网络或已填充的模块/NuGet 缓存；四份 C# harness 的上游除 `jt32960` 外都面向 `net10.0`，`run.sh` 只在**私有副本**里把构建改配为 `net8.0`（不改源码），离线时可用 `JT809_UPSTREAM` / `JT905_UPSTREAM` / `JT32960_UPSTREAM` / `JTACTIVE_UPSTREAM` 指向已存在且 HEAD 命中钉死提交的 clone；`jt1078-assettrack` 因库的 `go.mod` 下限需要 Go ≥ 1.27（脚本会自动发现缓存工具链，并清掉可能冲突的 `GOROOT`），前置缺失时记 **SKIP 而非 PASS**——`SKIP` 不算通过。`run_all.sh` 只跑**离线** `run.sh`（重生成/解码已提交产物）；HJ 212 的**持久连接多帧会话**另有 `../thirdparty/hj212-go/run_session.sh`（需 OTP + `_build/default` + Go，自己起临时节点再驱动第三方库），不在 `run_all.sh` 内，需单独跑。

**HJ 212 这条证据的价值不止「多一票」**：它暴露了我们 `hj212_codec:crc16/1` 的一个真实 CRC bug——我们用的是标准 Modbus（`crc ^= byte`），而 HJ 212-2017 附录 A 规定 `crc_reg = (crc_reg>>8) ^ byte`（异或进高字节）。结果是标准自带的示例帧、以及任何真实设备帧都会被我们 `bad_crc` 拒绝。此前所有 golden/样例 CRC 都由这个错误 codec 生成，形成自洽闭环，四套 CT 一直绿；**第三方实现是第一条外部校验**，才把它揪出来。已修正并重算全部样例 CRC（标准示例 `1C80` 现被正确复现）。

**边界**：十二处第三方库都只当**编解码器/编码器**用（服务端框架 / 终端编码器 / 电表从站侧帧编解码器 / 水文终端双向帧编解码器 / 电力 376.1 终端侧双向帧编解码器 / 四族 C# 参考实现），不是完整终端 SDK 会话；只覆盖各自的 JT/T 808 上行 / HJ 212 上行+应答 / JT/T 1078 音频上行 / DL/T 645 电表响应上行 / SL651 上行报+应答 / DL/T 376.1 终端→主站多 AFN 编码+简单帧解码 / JT/T 809 与 JT/T 905 与 GB/T 32960 与主动安全附件 的终端帧一条链路。**十个非串口族现已全部有真实第三方实现参与**，这把「完全没有第三方实现参与」收窄为「十族各有一条第三方编解码器产出被逐字节接受、并进了回归门禁」，**不关闭**「需要一台真正外部终端 SDK 做完整会话」这一项。其中 P6–P9 四族尤其要看清楚：那四份 C# 库**就是我们 codec 的建模参考**，属交叉核对而非独立实现，证据强度低于原六族的独立库。

**DL/T 376.1 现已取证（2026-12-07 #6，如实）**：该族确有多份公开实现——`jonenine/go3761`（Go，**只解码、GOPATH 风格无 go.mod、无 LICENSE**，且是我们 `dlt376_codec` 的建模参考，用它作证据近乎自证）+ `turtlerrrrr/protocol376.1`（Java，Maven 工程、**无 LICENSE**，但与我们建模参考的 Go 实现**无关、另一作者另一语言**，**双向**）。我们选用后者：它虽是 Maven 工程、无干净许可，但按提交号 clone 编译驱动（不 vendor/不重分发）在性质上等同 `go get`/`mvn dependency` 拉库；其父 POM 未发布，故 `run.sh` 用 `javac` + Maven Central 依赖编译未改源码。产出真实终端→主站多 AFN 帧、且能被自身 `decode` 解回——**真正双向**，方向正是我们收数侧要面对的终端侧帧。故 DL/T 376.1 不再「未取证」；其无 LICENSE / 父 POM 未发布的构建细节，与 `terminalTime` 库内解码不完整的边界，都写在 `../thirdparty/dlt376-java/README.md`，不粉饰。至此六个非串口族全部有真实第三方实现参与，但都仍是编解码器而非完整终端 SDK 会话。