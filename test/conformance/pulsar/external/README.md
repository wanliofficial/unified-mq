# 外部 conformance：Apache `pulsar-client-go` 驱动 Pulsar 前端

S5 的第三方客户端证据是 **官方 Java 客户端**（`test/protocol-compatibility/pulsar/PulsarCompat.java`，8 例，手工驱动）。
本目录加入**第二个独立客户端家族**——同一个 Apache Pulsar 项目维护的 **Go 客户端 `pulsar-client-go` v0.17.0**——并把它接进
`rebar3 ct`：每个 case 启一次真实内核 + 真实 ranch listener，再起一个 Go 驱动进程跑对应契约。

## 文件

| 文件 | 作用 |
|---|---|
| `pulsar_conformance.go` | 11 个契约 case 的驱动，只用公开 API（`Client` / `Producer` / `Consumer`），不手写线协议 |
| `pulsar_go_conformance_SUITE.erl` | CT 套件：每 case 独立 broker（`port => 0`）+ 独立数据目录；工具链缺失整包 `{skip,_}` |
| `go.mod` / `go.sum` | 钉死依赖图，离线可复现（`GOPROXY=off` 也能构建） |
| `run.sh` | 对**已运行** broker 手工复跑全部 case |

## 跑法

```sh
# 自动（推荐）：rebar3 会编译并运行套件
rebar3 ct --suite=test/conformance/pulsar/external/pulsar_go_conformance_SUITE

# 手工：先起一个只带 Pulsar listener 的节点（打印 PORT），再
test/conformance/pulsar/external/run.sh 127.0.0.1 <port> [case]
```

`go` 缺失、或离线模块缓存满足不了 `go.mod` 的依赖图时，套件/脚本都以 **skip（退出码 2）** 收场，不会把门禁打红。

## 11 个 case（逐条对账 `docs/protocol-compatibility.md` §4.9）

`produce_consume`（payload 往返）、`properties`（属性表）、`key_roundtrip`（partition key）、`batch_ten`（10 条 batch 顺序与 key）、
`single_message_batch_framing`（单条消息也被批封装的回归守卫，见下）、`delivery_order`（5 条顺序）、`ack_then_no_redelivery`（ack 后新消费者收不到）、
`redelivery_after_close`（未 ack 关连接后重投且 `RedeliveryCount>0`）、`two_subscriptions_each_receive`（两个订阅各自收到）、
`explicit_producer_name`（客户端指定 producer 名往返）、`compression_is_refused`（压缩消息不被接收）

## 这套件发现并已修复的真实缺陷

`pulsar-client-go` **默认就会批量发送**，即使只发一条：它把 `num_messages_in_batch` 置 1，并把 payload 包成
`[metadata_size][SingleMessageMetadata][payload]`。旧实现在 `split_records/3` 里对 `NumMessages = 1` 直接原样存储，
于是**封装用的元数据字节变成了消息值**——任何消费者（包括 Java 客户端）读到的 payload 都是
`\x00\x00\x00\x16…` 而不是真正的业务字节。

修复：`pulsar_conn:split_records/3` 在 `num_messages_in_batch = 1` 时尝试按单条批封装解析，**只有整段严格解析成功才拆包**；
设置了计数却没使用封装的客户端（既有 `pulsar_metadata_round_trips` 用例）payload 保持原样。回归守卫两处：
`pulsar_conn_SUITE:single_message_batch_payload_is_unwrapped`（存储 + 投递）与本目录的 `single_message_batch_framing`（客户端视角）。

## 边界如实

- 这**不是** Apache Pulsar 的官方 conformance 工具，**不是**标准符合性认证，也**不替代** `apps/broker_proto_pulsar/test/` 的帧级/负向语义与 Java 客户端 8 例。
- **seek 未纳入**：`pulsar-client-go` 的派发器在 seek 后要求 broker 走「关闭 consumer → 客户端重连重订阅」的握手才会恢复派发
  （`reconnectToBroker` 里才清 `isSeeking`）；本适配器是**原地重投**，Java 客户端接受、Go 客户端会一直跳过。这是真实差异，已记入
  `docs/todo.md`「当前真缺口」，不在本套件里伪装成通过。
- 压缩：适配器无解压器，压缩 SEND 必须被拒；Go 客户端对 broker 的 `SEND_ERROR` 走重试而不是把错误抛给调用方，
  因此该 case 只断言「压缩发送在窗口内从未成功」，不假装客户端拿到了结构化错误。
- 单分区模型：本前端固定单分区（`partitions = 1`），多分区/分区 topic 不在范围内。
