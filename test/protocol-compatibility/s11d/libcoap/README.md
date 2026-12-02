# S11-D CoAP over DTLS — real-client certificate / mTLS compatibility

Evidence for the S11-D delivery of `coaps` in **certificate / mTLS** mode. The
PSK half was already covered by [`../../s11c/libcoap/`](../../s11c/libcoap/); this
directory covers the half S11-D added, with the same standard: a **real
third-party client**, never our own codec as the client.

The suite drives a **real `erl -noshell -s coap_dtls_cert_broker_boot run` broker
node** (ephemeral UDP port `port => 0`, DTLS listener in cert mode, WAL backend)
and puts **libcoap `coap-client` v4.3.5** on the other end — a standalone C
implementation of CoAP (`obgm/libcoap`) that this repository does not control.

| Client | Version | Where it runs |
|---|---|---|
| libcoap `coap-client` | v4.3.5, upstream tag `v4.3.5` | host, DTLS + PKI to `127.0.0.1` |

The node starts **only** `broker_proto_coap` with `transport => dtls`: no plain
UDP listener, no MQTT TCP listener, no broker HTTP API, so a passing case cannot
have accidentally gone over another protocol. `coap_dtls_cert_broker_boot.erl`
mirrors `coap_dtls_cert_SUITE init_per_testcase` — same env, same `port => 0`
ephemeral binding, same `coap_listener:port/1` readback.

## It is the shared TLS block, not a CoAP-only setting

The boot writes the certificate material into `broker_security.tls` — the same
`certfile` / `keyfile` / `cacertfile` / `verify` / `fail_if_no_peer_cert` block
MQTT and WSS read — and sets `verify => verify_peer` +
`fail_if_no_peer_cert => true`. `broker_security.coaps.credential_mode` stays at
its default `auto`, so the listener takes the **cert** branch because certificate
material is present. That is the property under test: one certificate story for
every TLS-speaking front end, with the client certificate's **subject CN** as the
username in the same `users` table PSK uses.

## It is a real handshake in both directions

The harness generates a throwaway CA plus:

| Certificate | CN | Purpose |
|---|---|---|
| server | `localhost` (SAN `DNS:localhost`, `IP:127.0.0.1`, `serverAuth`) | the node's identity |
| `client-lc-dev` | `lc-dev` | the one user in `users`; positive cases |
| `client-nobody` | `nobody` | CA-signed but not a user; admission must refuse |
| `client-rogue` | `lc-dev` | same CN, signed by an **untrusted** CA; handshake must fail |

`openssl x509 -req` does **not** copy CSR extensions, so every leaf carries an
explicit `-extfile` with SAN/EKU. Without it the client's hostname verification
fails and it looks like a broker bug — the same trap the CT suite documents.

The `coap-client` side verifies the server (`-C ca.crt`) and presents its own
certificate (`-c cert -j key`), so this is mutual TLS, not one-way with a
decorative client cert.

## Cases

| Case | What it pins |
|---|---|
| `mtls-well-known` | mTLS handshake + `GET /.well-known/core` → 2.05 link-format |
| `mtls-put-get` | PUT then GET a 25-byte body, byte-exact round-trip |
| `mtls-block2-large-read` | 3000-byte body written block-wise and read back byte-exact (`-b 512`), so Block2 works over mTLS too |
| `mtls-unknown-cn` | CA-signed cert with `CN=nobody`: handshake completes, node logs `coap dtls session refused (unknown_principal)`, no CoAP response |
| `mtls-no-client-cert` | `fail_if_no_peer_cert=true`: no certificate means no handshake, and no admission refusal is logged (the session never got that far) |
| `mtls-wrong-ca` | untrusted CA: handshake fails before admission |
| `mtls-plaintext-rejected` | plain `coap://` to the DTLS port is dropped |

The two negative certificate cases assert **server-side** evidence (the
`unknown_principal` refusal is logged at `notice`) rather than only "the client
failed", because from the client alone a TLS failure and an admission refusal
look the same.

Two mutations confirm the harness is not vacuous:

* boot with `verify => verify_none` / `fail_if_no_peer_cert => false` →
  `mtls-no-client-cert` fails (the certificate-less client gets served);
* add `nobody` to the `users` table → `mtls-unknown-cn` fails (the CN is
  admitted, so the case really is about the CN lookup).

## What this client cannot cover

Stated here rather than glossed over in the doc:

| Not covered | Why / where it is covered |
|---|---|
| `verify_none` encryption-only | a different server posture (no client certificate requested), so it cannot run against this mTLS node — `coap_dtls_cert_SUITE:verify_none_is_encryption_only` |
| ACL allow/deny, tenant isolation over certs | needs a node whose policy differs per case; `coap_dtls_cert_SUITE` (`acl_denies_on_cert`, `tenant_isolation_on_cert`) |
| Observe notifications | `coap_observe_SUITE` with a byte-level client |
| OSCORE | not covered here (a DTLS-only node); delivered separately in `test/protocol-compatibility/s11e/libcoap/` (S11-E) |
| DTLS session resumption | not a goal of S11-D; every connection handshakes from scratch |

This is evidence, not a CI gate: it needs a built libcoap and a free UDP port,
so it is run by hand when the certificate path changes.

## Run

```sh
export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
cd /home/wanli/workspace/unified-mq
rebar3 compile                     # the harness reuses _build/default/lib

# build libcoap's coap-client once from a checkout at the pinned tag.
# GnuTLS headers are optional: OpenSSL works as the DTLS backend.
git clone --depth 1 --branch v4.3.5 https://github.com/obgm/libcoap
cmake -S libcoap -B libcoap/build -DENABLE_DTLS=ON -DDTLS_BACKEND=openssl \
      -DENABLE_TCP=OFF -DENABLE_DOCS=OFF -DENABLE_EXAMPLES=ON \
      -DENABLE_TESTS=OFF -DBUILD_SHARED_LIBS=OFF -DCMAKE_BUILD_TYPE=Release
cmake --build libcoap/build --target coap-client -j"$(nproc)"

python3 test/protocol-compatibility/s11d/libcoap/libcoap_cert_compat.py \
  --build-tools ./libcoap --all
```

| Flag | Meaning |
|---|---|
| `--all` | every case (the default when `--case` is absent) |
| `--case <name>` | one case, repeatable |
| `--build-tools <src>` | configure + build `coap-client` from a libcoap source tree into `_build/libcoap/bin` |
| `--keep-going` | continue after a failure instead of stopping at the first |
| `--keep-data` | reuse the WAL data dir from a previous run |
| `--keep-certs` | reuse the generated certificates from a previous run |

Without `--build-tools`, `coap-client` is looked up in this order:
`$COAP_CLIENT`, `_build/libcoap/bin`, `PATH`. `OTP_ROOT` may be either an OTP install root or
its `bin` directory; if it points somewhere without `erl`, the script falls back
to `erl` on `PATH` — and a different OTP cannot load this project's beams, which
surfaces as a confusing `beam_load.c: corrupt atom table`.

Each run generates fresh certificates under `certs/`, starts **one** broker node,
writes `run/broker.log` and `run/report.json`, and tears the node down. `run/`,
`data/`, `certs/` and `_build/` are gitignored.
