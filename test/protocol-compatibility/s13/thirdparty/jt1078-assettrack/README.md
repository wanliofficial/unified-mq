# JT/T 1078 第二份独立第三方实现（解码侧交叉校验，`assettrackhq/jt808`）

本目录让 **JT/T 1078** 这一「单库 + 单方向」的族多出**第二份、独立作者、公开**的第三方
实现参与：用另一个库对**我们前端已接受的同一批字节**做**解码**，逐字段还原头部，并与
我们 codec 的解码结果一致。

## 为什么补这一族

同族的 `../jt1078-go/` 是第三方**编码器**（`github.com/cuteLittleDevil/go-jt808/protocol/jt1078`）
产出帧、我们的 server 接受——但只有**一个**库、且只有**编码**这一个方向。这是六族里
当时**唯一**的「单库 + 单方向」（其余五族要么已双库，要么单库但双向）。

本目录补的是另一条轴：参考实现 `github.com/assettrackhq/jt808`（**Apache-2.0、零依赖**、
与 cuteLittleDevil **不同作者**；其自带 `conformance/` 模块正是拿它和 cuteLittleDevil
互相编解码比对）**解码**同一批字节。两份不同作者、各自独立的公开实现，对同一帧的头部
字段给出一致结果——且被解码的 34 字节帧，正是 `../jt1078-go/frame.json` 里我们 server
逐字节接受的那条（`inbound_hex` 完全相同）。

## 第三方实现

- 库：`github.com/assettrackhq/jt808` 的 `stream` 子包（JT/T 1078 媒体通道编解码）。
- 版本：`v0.3.0`（`go.mod` 精确 pin；许可证 **Apache-2.0**，可再分发）。
- 依赖：**零第三方依赖**（库作者刻意保持无依赖）。
- 用途：`stream.Parse([]byte) (Packet, int, error)` 从字节流解出一帧，给出 SIM、逻辑
  信道、载荷类型 `PT`、RTP marker、序列号、数据类型、分包标志、时间戳与媒体载荷。

## 解码对象（四帧）与断言

`main.go` 解码四帧、输出规范化 JSON（`decoded.json` 为已提交产物）。四帧覆盖标准规定、
该库也自称支持的**三种头部布局**（音频 / 视频 / 透传），任一头长错一位，其后所有字段都会
错位，从而被抓住：

| 帧 | 来源 | 头型 | 断言（与我们 codec/ golden 逐字段一致） |
|----|------|------|------|
| `thirdparty_audio` | `../jt1078-go/frame.json`（cuteLittleDevil 编码器产出，我们 server 接受） | 音频 | seq 7、sim 原始字节 `013912345678`、信道 1、类型 3、分包 0、PT 6、mark=false、载荷 `0001020304050607` |
| `golden_audio` | `../../conformance/results/golden_vectors.json` `jt1078.audio` | 音频 | seq 5、sim `011234567810`、信道 1、类型 3、分包 0、PT 6、mark=true、时间戳 3000、载荷 `01020304` |
| `golden_video_p` | 同上 `jt1078.video_p` | 视频 | seq 1、类型 1、PT 98、mark=true、时间戳 1000、载荷 `000001AABB` |
| `golden_transparent` | 同上 `jt1078.transparent` | 透传 | seq 6、类型 4、PT 0、mark=true、无时钟、载荷 `090909` |

对 `thirdparty_audio`，我们 `jt1078_codec` 解出的 `sn=7 / sim=01 39 12 34 56 78 /
channel=1 / data_type=3 / subpackage=0 / pt=6 / m=false / body=0001020304050607` 与该库
完全一致；时间戳也一样（`1717152000000`，正是编码器 `main.go` 写入的值）。

## 实测

```
$ ./run.sh
PASS: assettrackhq/jt808 reproduces decoded.json byte-for-byte
```

`run.sh` 重新 `go run` 并与 `decoded.json` 逐字节 diff：pin 住的产物一旦与第三方库实际
解码结果漂移就变红。

## 两处如实差异（不是 bug，是表示/覆盖差异）

1. **SIM 表示不同**：该库 `Packet.Camera()` 把 BCD 解成数字串并去掉前导零
   （`01 39 12 34 56 78` → `13912345678`）；我们前端把**原始 BCD 字节的十六进制**当
   destination key（`013912345678`）。两边落在**同一 6 字节**上，只是在「数字串 /
   原始字节 hex」两种表示上不同。`decoded.json` 同时给出 `sim_raw_hex` 与 `camera_digits`，
   与本前端 destination 对齐的是前者。
2. **未覆盖字段**：该库的 `Packet` **不暴露** V/P/X/CC 字节和视频的 `LastIFrame/LastFrame`
   两个帧间隔。这些字段本方案无法交叉校验，`decoded.json` 的 `note` 已写明；其余头部字段
   （SN/SIM/PT/M/信道/类型/分包/时间戳）与载荷长度全部覆盖。如实标出上限，不假装全字段一致。

## 边界（如实）

- 这是**解码侧、第三方 ↔ 第三方**交叉校验。我们的 JT/T 1078 前端把**媒体载荷当不透明
  字节**发布，但**确实解析头部**（SIM/信道/数据类型）来推导 destination topic；一个独立
  解码器还原出相同的头部字段，佐证了这处解析。它**不新增 server 级 CT case**——服务端
  证据仍是 `jt1078_thirdparty_go`（cuteLittleDevil 编码 → 真实监听器发布 8 字节媒体体）。
- 它**不**关闭「需要一台真正的外部终端 SDK 做完整会话（注册→推流→断线重连）」这一项；
  也不覆盖 `0x9101` 等请求视频的指令通道，只覆盖媒体上行帧的头部语义。
- 需要 **Go >= 1.27**（`assettrackhq/jt808` 的 `go.mod` 下限；本机用缓存里的 1.27.4
  工具链跑通，`run.sh` 会自动发现它并清掉可能冲突的 `GOROOT`）。
