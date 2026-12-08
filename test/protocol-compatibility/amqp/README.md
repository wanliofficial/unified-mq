# S5 AMQP — real-client compatibility

Evidence for the Gate S5 item "通过真实第三方客户端集成测试，无自编客户端互测"
(`docs/roadmap.md` §7 Gate S5, `docs/protocol-compatibility.md` §4.7).

The suite drives a **real `erl -noshell -s amqp_broker_boot run` broker node**
(ranch ephemeral port `port => 0`, WAL backend, ext4 data dir) and connects the
official **`github.com/rabbitmq/amqp091-go` v1.10.0** client to it — the AMQP
0-9-1 client named in the S0.4 client matrix. The wire protocol is AMQP 0-9-1,
implemented independently by `amqp091-go`. The Go program never speaks the wire
protocol by hand: it uses `amqp.Dial`, `Channel`, `ExchangeDeclare`,
`QueueDeclare`, `QueueBind`, `QueuePurge`, `Consume`, `Publish`, `Ack`, `Nack`
and `Qos`.

| Client | Version | Where it runs |
|---|---|---|
| amqp091-go (Go) | v1.10.0 | host, Go 1.26.10 |

A **second, independent client family** (RabbitMQ's own Java client) drives the
same contracts from `test/conformance/amqp/external/` under `rebar3 ct`; see
that directory's README. Neither suite is an official AMQP conformance suite.

The boot path (`amqp_broker_boot.erl`) mirrors `amqp_conn_SUITE
init_per_testcase` exactly: same env, same ephemeral binding, same
`ranch:get_port` readback.

## Run

```sh
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
export PATH="/home/wanli/Development/go1.26.10/bin:$PATH"

# whole suite (starts one broker, runs all 23 cases)
python3 test/protocol-compatibility/amqp/amqp_compat.py --all

# one case
python3 test/protocol-compatibility/amqp/amqp_compat.py --case amqp-topic

# reuse the already-built Go binary
python3 test/protocol-compatibility/amqp/amqp_compat.py --all --skip-build
```

Offline build notes: `go.mod` pins `amqp091-go v1.10.0`; the driver sets
`GOPROXY=off`. Reports land in `_build/t15/amqp/run/report.json`; the broker log
in `_build/t15/amqp/run/broker.log` (`run/`, `data/` and `_build/` are
gitignored). The suite starts from a clean data dir so a previous run cannot
leak into a case.

## Cases → contract

| Case | What it proves |
|---|---|
| `amqp-connect` | protocol header → start/start-ok/tune/tune-ok/open/open-ok, then `channel.open` |
| `amqp-pubsub` | direct exchange + queue + bind → publish → `basic.deliver` body exact → `basic.ack` |
| `amqp-direct` | routing-key match delivers; a non-matching binding receives nothing |
| `amqp-fanout` | three bound queues all receive the same message |
| `amqp-topic` | `stock.*` matches one word; `stock.#` matches the rest; `*` never matches two words |
| `amqp-headers` | `x-match=all/any` and binding arguments route only matching message headers |
| `amqp-publish-missing-exchange` | publishing to a missing exchange closes the channel with 404 |
| `amqp-competing-consumers` | two consumers on one queue receive 10 messages **exactly once each** |
| `amqp-manual-ack` | an acked message is not redelivered |
| `amqp-nack-requeue` | `nack(requeue=true)` puts the message back and it is redelivered |
| `amqp-unbind` | delivery stops after `queue.unbind` |
| `amqp-queue-delete` | `queue.delete` removes the queue; a later passive declare fails |
| `amqp-backlog-before-consume` | 100 messages published before any consumer joins are delivered in order |
| `amqp-purge-counts` | purge returns the ready count, preserves held delivery tags, supports no-wait/empty purge, and exposes fresh post-purge messages |
| `amqp-passive-missing` | passive declare of a missing exchange/queue closes the channel with 404 |
| `amqp-prefetch-qos` | `basic.qos(1)` allows one unacked delivery at a time |
| `amqp-multi-channel` | two channels on one connection stay isolated |
| `amqp-topology-flags` | global consumer counts, flag equivalence, exchange/queue `if-unused`, internal-exchange publish rejection, and queue auto-delete |
| `amqp-exclusive-topology` | exclusive queue ownership, exclusive consume, and connection-close cleanup |
| `amqp-delete-cancels-consumer` | queue deletion sends `basic.cancel` without closing the consumer channel |
| `amqp-exchange-auto-delete` | an auto-delete exchange is removed after its final successful unbind |
| `amqp-no-local` | no-local suppresses same-connection delivery while another connection still receives the messages |
| `amqp-transactions` | `Tx`/`TxCommit`/`TxRollback` keep publishes invisible before commit, discard rolled-back publishes, and retain transaction mode after rollback |

## Scope / known limits (AMQP v1)

* **AMQP 0-9-1 subset** — channel transactions buffer publishes and delivery
  acknowledgements until commit; rollback discards them. Commit is ordered but
  not atomic across queues, and the transaction buffer is not recovered after a
  crash. The Go cases cover routing, queue and exchange flags, consume, purge,
  delete, exchange auto-delete, no-local, and transaction paths.
* **transient topology** — exchanges/queues/bindings live in ETS and are lost on
  broker restart; message bodies are still fsynced in `broker_queue`, while
  queue-owned cursor files preserve logical purge state.
* **tenant scope** — compatibility cases use `t0`; tenant-private queue identity
  and compound destination/tenant filtering are covered by Common Test.
