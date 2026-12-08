# AMQP 外部 conformance（真实 RabbitMQ Java 客户端驱动）

本目录是 `docs/protocol-conformance-validation.md` §5「AMQP 客户端交叉」的
落地版本：用 RabbitMQ 官方维护的 **Java 客户端 `com.rabbitmq:amqp-client`**
（真实第三方、厂商中立的 AMQP 0-9-1 客户端）通过 TCP 驱动本 Broker，逐条
断言我们在 `docs/protocol-compatibility.md` §4.7 对外承诺的 AMQP 契约。

它与 `test/protocol-compatibility/amqp/` 的 Go `amqp091-go` 证据是**并列**
关系：两个独立客户端家族对同一份契约各自举证，任一方发现偏差都能被另一
方交叉确认。

## 先说清楚这是什么、不是什么

**是**：

- 外部视角的 L3 证据——驱动方是 RabbitMQ 官方 Java 客户端，不是仓库自带
  的 Erlang 客户端，也不是 Go 客户端；
- 一条 `rebar3 ct` 套件：`amqp_java_conformance_SUITE.erl` 每个用例启动一次
  真实内核 + 真实 ranch AMQP listener（临时端口），再起一个 `java` 进程
  （JDK 单文件源码模式）跑 `AmqpJavaConformance.java` 的对应 case；
- 覆盖连接与多 channel、direct/fanout/topic 路由、queue 生命周期与 404、
  手动 ack 不重投、`basic.nack(requeue)` 重投、publisher confirm、错误凭据
  被拒绝、basic properties 全字段（含 headers 表）往返。

**不是**：

- **不是** OASIS AMQP 官方 conformance suite，不能对外表述为「通过 AMQP
  认证」；
- **不是**帧级/畸形包专项——那是 `apps/broker_proto_amqp/test/amqp_conn_SUITE.erl`
  的职责；
- **不替代** Go `amqp091-go` 的 23 个 case（`test/protocol-compatibility/amqp/`）与
  仓内 CT，它们是不同层、不同客户端的并列证据。

## 前置条件

- `java`（JDK 11+；单文件源码模式需要 11 及以上，实测 OpenJDK 11.0.23 与
  OpenJDK 17.0.9 均可）
- `com.rabbitmq:amqp-client`（实测 5.38.0）
- `org.slf4j:slf4j-api`（实测 2.0.17；客户端用来打 NOP 日志）

默认从 `~/.m2/repository` 找最新的 `amqp-client-*.jar` 与 `slf4j-api-*.jar`；
也可用 `AMQP_JAVA_CLIENT_JAR` / `SLF4J_API_JAR` 显式指定。缺 `java` 或任一
jar 时套件在 `init_per_suite/1` 返回 `{skip, Reason}`，不会把门禁弄红。

## 运行

作为门禁的一部分（自动发现，无需额外命令）：

```bash
rebar3 ct --suite=test/conformance/amqp/external/amqp_java_conformance_SUITE
```

对已在运行的本 Broker 手工跑全部 case：

```bash
./run.sh 127.0.0.1 5672
```

或者只跑一条：

```bash
java -cp "$AMQP_JAVA_CLIENT_JAR:$SLF4J_API_JAR" AmqpJavaConformance.java \
     --host 127.0.0.1 --port 5672 --case publisher_confirm
```

## case 与对账口径

| case | 断言 | 对应契约（`protocol-compatibility.md` §4.7） |
|---|---|---|
| `connect_and_channel` | Connection.Start 暴露 `product=UnifiedMQ`；同连接多个 channel 编号递增且互不影响 | 连接/通道 |
| `direct_pubsub` | direct 只投递 routing key 命中的消息，按发布顺序，envelope 带 exchange 与 routing key | direct exchange |
| `fanout_to_three_queues` | 一次 fanout 发布命中三个绑定队列各一次 | fanout exchange |
| `topic_routing` | `stock.*` 只命中一个词、`stock.#` 命中其余；不同首词都不命中 | topic exchange |
| `queue_lifecycle` | declare/passive/purge 计数/delete；删除后 passive 以 **404** 关 channel 而非连接；随后可重新 declare | queue 生命周期、404 |
| `consume_ack_no_redelivery` | 手动 ack（`multiple=true`）后第二个消费者收不到任何消息；delivery tag 严格递增 | consume / ack |
| `nack_requeue_redelivers` | `basic.nack(requeue=true)` 重投同一条 body，并带 `redelivered=true`；再 ack 后清空 | nack / requeue |
| `publisher_confirm` | `confirm.select` 后 3 条发布被 broker ack，序号 1→4，confirms 后消息可读 | publisher confirm |
| `bad_credentials_refused` | 错误密码收到 `ACCESS_REFUSED`（403）；随后正确凭据仍可连接并收发 | PLAIN 认证失败可见 |
| `properties_roundtrip` | content-type/encoding、delivery-mode、priority、correlation-id、reply-to、expiration、message-id、timestamp、type、user-id、app-id 与 3 项 headers 表全部原样往返 | basic properties |

## 这套件发现并已修复的真实缺陷

`queueDeclare()`（服务端生成名）在首轮实测中**随机失败**：旧实现用
`base64:encode/1` 生成 `amq.gen-*`，而标准 Base64 会输出 `+` 与 `/`，router
的 filter 语法拒绝层级内的 `+`/`#`，于是 broker 拒绝自己刚生成的队列名，以
`406 {router_register, {invalid_filter, ...}}` 关掉 channel。约 31% 的生成名
会命中（12 个字符、每字符 2/64 概率）。修复是把生成名改为共享的
`broker_core_encoding:base64url/1`（RFC 4648 §5，`+`→`-`、`/`→`_`、去 `=`），
并在 `amqp_topo_SUITE:declare_queue_auto_generates_name` 增加字符集断言。
这正是外部真实客户端证据的价值：仓内 CT 一直用显式队列名，从未走过空名
声明路径。

## 已知边界

- 明文 TCP、`guest/guest`、默认 vhost `/`；TLS、跨 vhost 隔离、ACL 由
  `amqp_conn_SUITE` 等覆盖，不在本套件范围。
- `queue.delete` **不删除底层 WAL 记录（RQ-12，已记录于 §4.7）**：删除后同名
  重新声明可能读回旧消息。本套件只断言“可重新声明”，不把该偏差伪装成
  RabbitMQ 的“删除即清空”语义。
- 只覆盖本 Broker 已声明的 AMQP 0-9-1 子集：无 AMQP 1.0、无跨队列原子事务、
  无崩溃可恢复事务日志（见 §4.7）。
