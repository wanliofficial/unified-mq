# JT/T 1078 第三方实现互操作证据（`cuteLittleDevil/go-jt808`）

本目录是 S13 直播流前端的**第三方实现**证据：一份真实公开的 Go 库编码一条真实的
JT/T 1078-2016 实时音频 RTP 包，喂给我们的 server，被我们 codec + 真实监听器逐字节接受。

## 第三方实现

- 库：`github.com/cuteLittleDevil/go-jt808/protocol/jt1078` v1.18.2（MIT）。注意作者是
  `cuteLittleDevil`，与我们 JT/T 808 那份证据用的 `flash520/jtt808` **不是同一个作者**，
  因此这份 1078 证据对 808 那份是独立的。
- 用途：`jt1078.NewCustomPacket(sim, channel)` 建包 → 设 `DataType`/`Timestamp`/`Seq`/`Body`
  → `Packet.Encode()` 产出线上字节。这是**终端侧编码器**（摄像头/车载终端上送媒体流的那种）。

`main.go`：编码一条单包原子帧（G.711A 音频，data type `0011`），SIM `013912345678`、逻辑通道 1、
8 字节媒体体 `00 01 02 03 04 05 06 07`，输出 `frame.json`。

## 实测（`./run.sh` 全绿）

```
$ ./run.sh
PASS: cuteLittleDevil/go-jt808 jt1078 reproduces frame.json byte-for-byte
```

`frame.json` 的 34 字节包喂给 `jt1078_codec:decode/1` → 我们 codec 逐字节接受，解出：

```
magic=01cd  v=2 p=0 x=0 cc=1  pt=6(G711A)  sn=7  channel=1  data_type=3(audio)
timestamp=1717152000000  body_len=8  body=<<0,1,2,3,4,5,6,7>>  sim=<<01,39,12,34,56,78>>
```

各字段与第三方库编码的完全一致（magic、标志位、序列号、SIM、通道、帧类型、时间戳、媒体体）。
前端把媒体体 `0001020304050607` 原样发布到 `jt1078/013912345678/01`。

CT 回归门禁：`s13_e2e_conformance_SUITE:jt1078_thirdparty_go` 把这条第三方包原样送进**真实
监听器**（媒体 ingest-only，send 后关连接触发冲刷），断言发布 body 逐字节 == 库产出的 8 字节体。
第三方库或我们 codec/发布路径任一漂移，`rebar3 ct` 变红。

## 边界（如实）

- 这是**第三方库编码器**参与的证据，**不是**一台完整第三方终端 SDK 跑的「注册→推流→断线重连」
  全流程会话；该库这里是当编码器用。
- 覆盖 **JT/T 1078 音频帧上行（ingest-only，无应答）** 这一条链路；视频 I/P/B 帧用的是同一套
  头部编码（本次只钉音频一例，视频帧的头部多 4 字节间隔字段，已在 golden vectors 覆盖）。
- 它**不关闭**「需要一台真正外部终端 SDK 做完整会话」这一项，但把「JT/T 1078 无第三方实现参与」
  收窄为「JT/T 1078 音频帧已有第三方编码器产出被逐字节接受、并进了回归门禁」。
