# MQTT 外部 conformance（真实 Eclipse Paho 客户端驱动）

本目录是 `docs/protocol-conformance-validation.md` §4.3.1「Paho 互操作接入」
在本环境的**可落地版本**：用公开的 `paho-mqtt` 客户端库（真实第三方、厂商
中立的 MQTT 客户端）通过 TCP 驱动本 Broker，逐条断言我们在
`docs/protocol-compatibility.md` §4 对外承诺的 MQTT 契约。

## 先说清楚这是什么、不是什么

**是**：

- 外部视角的 L3 证据——驱动方是 Paho，不是仓库自带的 Erlang 客户端；
- 一条 `rebar3 ct` 套件：`mqtt_paho_conformance_SUITE.erl` 每个用例启动一次
  真实内核 + 真实 ranch MQTT listener（临时端口），再起一个 `python3` 进程跑
  `paho_conformance.py` 的对应 case；
- 覆盖连接（3.1.1 / 5.0）、QoS 0/1/2、retain 置位/清除、持久会话离线追赶
  （3.1.1 与 v5 session expiry）、`+`/`#` 通配、异常断链触发 Will、64 KiB 大
  包、v5 User Property 往返、`$share` 共享订阅。

**不是**：

- **不是** Eclipse Paho 官方的 `paho.mqtt.testing` 互操作套件。该仓库在本离
  线环境不可达，所以这里用公开的 Paho **客户端库**，而不是那套官方脚本；
- **不是**标准符合性认证，不能对外表述为「通过 MQTT 认证」；
- **不是**畸形包专项——那是 `../wire/mqtt_wire_conformance_SUITE.erl` 的职责；
  本套件只从外部验证正常互操作路径；
- **不替代** `apps/broker_proto_mqtt/test/` 的 codec / FSM 套件与
  `test/protocol-compatibility/mqtt/` 的 L2 证据，三者是不同层。

## 前置条件

- `python3`
- `paho-mqtt`（实测 2.1.0；驱动同时兼容 1.x 回调 API）

缺任一项时套件在 `init_per_suite/1` 返回 `{skip, Reason}`，不会把门禁弄红。

## 运行

作为门禁的一部分（自动发现，无需额外命令）：

```bash
rebar3 ct --suite=test/conformance/mqtt/external/mqtt_paho_conformance_SUITE
```

对已在运行的本 Broker 手工跑全部 case：

```bash
./run.sh 127.0.0.1 1883
```

或者只跑一条：

```bash
python3 paho_conformance.py --host 127.0.0.1 --port 1883 --case pubsub_qos2
```

## case 与对账口径

| case | 断言 | 对应契约（`protocol-compatibility.md` §4） |
|---|---|---|
| `connect_v311` | 3.1.1 CONNACK rc=0、新会话 `session_present=0` | §4.1 连接与版本协商 |
| `connect_v5` | v5 CONNACK rc=0、新会话 `session_present=0` | §4.2 / ADR-017 |
| `pubsub_qos0/1/2` | 逐 QoS 往返，交付 QoS 不被升级/降级，QoS2 无重复 | §4.4 QoS 语义 |
| `retain_roundtrip` | 实时投递 + 新订阅收到 `retain=1` 的保留消息；空载荷清除后不再投递 | §4.4 Retain |
| `persistent_session_catch_up` | 3.1.1 `clean_session=false` 断链后按序补 3 条 QoS1 | §4.4 会话与离线追赶 |
| `v5_persistent_session` | v5 `clean_start=false` + `SessionExpiryInterval` 重连 `session_present=1` 并补消息 | §4.2 v5 会话过期 |
| `wildcards` | `+` 与 `#` 过滤各自收到匹配消息 | §4.7 主题与通配符 |
| `will_on_ungraceful_disconnect` | 不发 DISCONNECT 直接断 TCP 后，Will 被投递给观察者 | §4.4 Will |
| `large_payload` | 64 KiB 二进制逐字节往返 | §4.6 报文大小 |
| `v5_user_properties` | PUBLISH 的 `UserProperty` 列表原样到达订阅端 | §4.2 / ADR-017 §17.2 |
| `shared_subscription` | 两个 `$share/g1/<topic>` 成员合计恰好收到 4 条、各一次 | §4.7 共享订阅 |

## 已知边界

- 明文 TCP、匿名连接（`users=[]` / `acl=allow`）；TLS、mTLS、认证不在本套件
  覆盖范围，分别由 `mqtt_tls_SUITE`、`broker_security_identity_SUITE` 等覆盖。
- 只覆盖本 Broker 已声明的 MQTT 5 子集（ADR-017），不测 v5 全量特性；未实现
  的项（如 AUTH 扩展认证）不会出现在 case 表里，也不会被伪装成 PASS。
- 官方 Paho 互操作脚本缺位是**环境限制**，不是本套件的能力声明；一旦该仓库
  可达，应把它作为并列证据补进来。
