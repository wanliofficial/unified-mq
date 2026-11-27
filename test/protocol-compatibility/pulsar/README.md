# S5 Pulsar — real-client compatibility

Evidence for the Gate S5 item "通过真实第三方客户端集成测试，无自编客户端互测"
(`docs/roadmap.md` §7 Gate S5, `docs/protocol-compatibility.md` §4.9).

Two independent client families drive the same published Pulsar contracts:

| Client | Version | Driver | Where it runs |
|---|---|---|---|
| Apache `pulsar-client` (Java) | 3.3.1 | `PulsarCompat.java` + `pulsar_compat.py` (8 cases) | host, JDK 17, offline `~/.m2` |
| Apache `pulsar-client-go` (Go) | v0.17.0 | `test/conformance/pulsar/external/` (11 cases) | host, Go 1.26.10, offline module cache |

The Java suite drives a **real `erl -noshell -s pulsar_broker_boot run` broker
node** (ranch ephemeral port `port => 0`, WAL backend, ext4 data dir). It never
speaks the wire protocol by hand: every case goes through `PulsarClient` /
`Producer` / `Consumer`.

The Go suite is wired into `rebar3 ct` as
`pulsar_go_conformance_SUITE`: one broker boot and one fresh data directory per
CT case, then one driver process per case. It builds the pinned module graph
offline (`GOPROXY=off`) and reports `{skip, _}` when `go` or the cached modules
are missing. See `test/conformance/pulsar/external/README.md`.

Neither suite is an official Apache Pulsar conformance tool, and neither is a
standards-certification claim. They do not replace the frame-level and negative
semantics owned by `apps/broker_proto_pulsar/test/`.

## Run

```sh
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"

# Java suite: starts its own broker per boot, runs all 8 cases
python3 test/protocol-compatibility/pulsar/pulsar_compat.py --all

# one case
python3 test/protocol-compatibility/pulsar/pulsar_compat.py --case pulsar-produce-consume

# Go suite through CT (one broker per case)
rebar3 ct --suite=test/conformance/pulsar/external/pulsar_go_conformance_SUITE
```

For the Go suite against an already-running broker:

```sh
test/conformance/pulsar/external/run.sh 127.0.0.1 <port> [case]
```

Exit code 2 means skip (toolchain or offline module cache absent).

## SEEK semantics (shared with the Go suite)

`pulsar-client-go` sets `isSeeking` on `Seek` and only clears it in
`reconnectToBroker`, i.e. it requires the "close consumer → client
reconnect/resubscribe" handshake. The adapter now implements exactly that: a
successful SEEK resets the subscription cursor, detaches the requesting consumer
(the subscription and its cursor survive), replies `SUCCESS` and then sends
`CommandCloseConsumer`; the client resubscribes with the same consumer id and
delivery resumes at the seeked position. The Java `pulsar-seek` case and the Go
`seek_replays_from_latest_acked` case both exercise this path. See
`docs/protocol-compatibility.md` §4.9.
