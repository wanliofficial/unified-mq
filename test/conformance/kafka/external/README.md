# 外部 conformance：IBM `sarama` 驱动 Kafka 前端

S5 的第三方客户端证据是 **官方 Java 客户端**（`test/protocol-compatibility/kafka/KafkaCompat.java`，12 例，手工驱动）。
本目录加入**第二个独立客户端家族**——Go 生态里最常用的 Kafka 客户端 **`github.com/IBM/sarama` v1.50.3**——并把它接进
`rebar3 ct`：每个 case 启一次真实内核 + 真实 ranch listener，再起一个 Go 驱动进程跑对应契约。

## 文件

| 文件 | 作用 |
|---|---|
| `kafka_conformance.go` | 13 个契约 case 的驱动，只用公开 API（`Client` / `SyncProducer` / `Consumer` / `ConsumerGroup`），不手写线协议 |
| `kafka_sarama_conformance_SUITE.erl` | CT 套件：每 case 独立 broker（`port => 0`）+ 独立数据目录；工具链缺失整包 `{skip,_}` |
| `go.mod` / `go.sum` | 钉死依赖图，离线可复现（`GOPROXY=off` 也能构建） |
| `run.sh` | 对**已运行** broker 手工复跑全部 case |

## 跑法

```sh
# 自动（推荐）：rebar3 会编译并运行套件
rebar3 ct --suite=test/conformance/kafka/external/kafka_sarama_conformance_SUITE

# 手工：先起一个只带 Kafka listener 的节点（打印 PORT），再
test/conformance/kafka/external/run.sh 127.0.0.1 <port> [case]
```

`go` 缺失、或离线模块缓存满足不了 `go.mod` 的依赖图时，套件/脚本都以 **skip（退出码 2）** 收场，不会把门禁打红。

## 13 个 case（逐条对账 `docs/protocol-compatibility.md` §4.8）

`metadata_and_partitions`（Metadata 报 1 个 broker / 2 个分区 / leader 地址）、`produce_consume`（payload 往返与 offset）、
`key_roundtrip`（record key）、`headers_roundtrip`（record headers，CloudEvents 场景）、`offsets_are_sequential`（10 条 0..9 连续，
newest = 10）、`consume_from_newest`（tail consumer 只看到 offset 3）、`consumer_group_delivers`（一个成员收全 6 条、无重复）、
`consumer_group_commits_and_resumes`（提交后新会话 0 重投）、`consumer_group_two_members`（两个成员各拿一个分区、3/3 不重复）、
`leave_group_frees_membership`（LeaveGroup 后新成员拿到两个分区）、`sasl_plain_auth`（正确口令通过 / 错误口令被拒）、
`compression_gzip_accepted_snappy_refused`（gzip 批必须解码/存储/回放一致；未实现的 snappy 必须被拒，而不是静默写坏数据）、
`idempotent_producer`（`Producer.Idempotent = true` + `Net.MaxOpenRequests = 1`：5 条消息 offset 恰为 0..4、读回无重复，钉住服务端按 `base_sequence` 去重）

## 这套件逼出来的适配器改动

### 1. ApiVersions 必须报**诚实的最小版本**

旧实现把所有 API 都报成 `min = 0`，等于承诺「0 到 max 之间的每个版本都支持」。sarama 在
`config.Version = V2_3_0_0` 时按这个区间挑选：Metadata **v7**、Produce **v7**、LeaveGroup **v2**，
而适配器当时只 dispatch 最高版本（Metadata v8 / Produce v8 / LeaveGroup v3），于是**第一条请求就被
`{unsupported_api, _}` 关连接**。

修复（`kafka_conn:?SUPPORTED`）：广告 `{ApiKey, MinVersion, MaxVersion}` 三元组，只包含**真的实现**的版本：

| API | 版本 |
|---|---|
| Metadata | 7–8 |
| Produce | 7–8 |
| Fetch | 11 |
| ListOffsets | 5 |
| OffsetCommit | 7 |
| OffsetFetch | 5 |
| FindCoordinator | 2 |
| JoinGroup | 5 |
| SyncGroup | 3 |
| Heartbeat | 3 |
| LeaveGroup | 2–3 |
| ApiVersions / SaslHandshake / SaslAuthenticate / InitProducerID | 各 0/1 |

v7 与 v8 的差异是**尾部字段**，不是同一份编码：Metadata v7 没有 `*_authorized_operations`，
Produce v7 没有 `record_errors` / `error_message`，LeaveGroup v2 的响应是 `throttle_time + error_code`
（v3 才有 per-member 结果）。照 v8 编码会多出字段，客户端读到的就是错位的下一个分区。

### 2. 一个成员被挂起的 JoinGroup 必须留在**它自己的连接**上

rebalance 期间 `JoinGroup` 要等到所有成员重新加入（或被 `rebalance_timeout` 强制收尾）。Kafka 的响应
是**按连接先进先出**的（Java `NetworkClient` 用 `inFlightRequests.completeNext` 取最老的在途请求，
再比对 correlation id），所以服务端一旦把后到的请求先答复，客户端立刻抛
`CorrelationIdMismatchException`：把 `JoinGroup` 改成「先返回、结果后送」（本增量试过并回滚）会让
同连接上随后的 `LeaveGroup`/心跳抢在挂起的 join 前面发出，实测 Java 客户端在 `close()` 时直接失败。
适配器因此保持**同步**等待：连接上该 join 之后的请求按序排队，这与真实 Kafka 的可观察行为一致。

`consumer_group_two_members` 因此按正常部署形态、**每个成员一个 client（两条连接）**：
sarama 的 `Broker.sendAndReceive` 在整条请求/响应期间持有该连接的锁，同一条连接上另一个成员的心跳
根本发不出去——这是客户端库的连接级串行化，不是 broker 能修的，也不是服务端缺陷。

## 边界如实

- 这**不是** `kafkatest`，**不是**标准符合性认证，也**不替代** `apps/broker_proto_kafka/test/` 的帧级/负向语义与 Java 客户端 12 例。
- **两个成员用两个 client**：sarama 的 `Broker.sendAndReceive` 在整条请求/响应期间持有该连接的锁，
  所以「一个 client 里放两个 consumer group 成员」时，一个成员被挂起的 `JoinGroup` 会让另一个成员的
  **心跳根本发不出去**——这是客户端库的连接级串行化。服务端这一侧保持响应按连接先进先出（见上节），
  不试图用「异步答复」绕开它。`consumer_group_two_members` 因此按正常部署形态、每个成员一个 client
  （两条连接），证明的仍然是「两个独立成员各拿一个分区、无重复投递」。
- **压缩**：适配器没有解压器，压缩 Produce 必须失败；sarama 将其呈现为 `Message contents does not match its CRC`，
  该 case 只断言「压缩发送从未成功」，不假装客户端拿到了结构化错误。
- **group 协调仍是单节点、内存态**：没有 `__consumer_offsets`，提交的 offset 重启即丢（`docs/protocol-compatibility.md` §4.8）。
  `sasl_plain_auth` 只在 `require_auth` 打开时证明「未认证的请求被拒」，不代表 SASL/Kerberos 全家族。
- 客户端版本钉在 `v1.50.3`；更高版本会协商更灵活的版本（flexible encodings），不在本增量范围内。
