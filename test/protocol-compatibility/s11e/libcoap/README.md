# S11-E CoAP over OSCORE — real-client compatibility

Evidence for the S11-E delivery of **OSCORE (RFC 8613)** on the plain-UDP CoAP
front-end. The DTLS halves were already covered by
[`../../s11c/libcoap/`](../../s11c/libcoap/) (PSK) and
[`../../s11d/libcoap/`](../../s11d/libcoap/) (certificate / mTLS); this directory
covers the half S11-E added, with the same standard: a **real third-party
client**, never our own codec as the client.

The suite drives an **`oscore => required` UDP listener** with **libcoop's
`coap-client` v4.3.5** (obgm/libcoap), a standalone C implementation of CoAP that
this repository does not control, built here with `-DENABLE_OSCORE=ON`. Our own
`coap_oscore` codec is never used as a client.

| Client | Version | Where it runs |
|---|---|---|
| libcoap `coap-client` | v4.3.5, upstream tag `v4.3.5`, `-DENABLE_OSCORE=ON` | host, OSCORE over plain UDP |

## The shared context

The client and the broker share one OSCORE context taken verbatim from the
**RFC 8613 Appendix C.2 test vectors**: `master_secret 0102…0f10`,
`master_salt 9e7ca92223786340`, the client sends as sender id `02`, the broker is
recipient id `01`, replay window 32.

- `coap_oscore_broker_boot.erl` holds the broker side (its `users` entry).
- `oscore.conf` (written by the harness) holds the client side.

The two are literal mirrors. If they ever disagree the client cannot
authenticate and every protected case fails `4.01` — a loud signal rather than a
silent mismatch. There is no secret to print at boot, unlike S11-C where the PSK
is derived from a password: OSCORE's key is configured explicitly on both ends.

## How replay is made observable

The knob is libcoap's **sequence file**. With `-E conf,seq_file`, `coap-client`
reads the Partial IV to use from `seq_file`, uses it, then writes back the next
value. So rewriting the file to a PIV the broker has already accepted makes the
real client re-present that exact sequence number — the definition of a replay —
and the broker must answer `4.01` even though the AEAD tag is valid.

`oscore-replay` does exactly this, and it is the case that would have caught the
bitmap-clear regression the unit suite now pins: PUT at PIV *N*, GET at *N+1*
(so the window's high mark advances past *N*), then rewind to *N* and GET again.
With a correct shift the broker remembers *N* and returns `4.01`; if advancing
the window cleared the bitmap it would forget *N*, accept the replay, and return
the body.

## Cases

| Case | Contract |
|---|---|
| `oscore-well-known` | OSCORE-protected `GET /.well-known/core` → `2.05` link-format (discovery is **not** exempt from the posture) |
| `oscore-put-get` | protected PUT then GET, byte-exact round-trip |
| `oscore-post` | protected POST → `2.01` (created, not retained) |
| `oscore-delete` | protected DELETE clears the resource; the next protected GET is `4.04` |
| `oscore-wrong-key` | a wrong `master_secret` cannot authenticate → `4.01` (plaintext error, so the client reads it; "wrong key" and "unknown context" are indistinguishable) |
| `oscore-plaintext` | a plain `coap://` datagram to a `required` listener → `4.01` (no discovery loophole) |
| `oscore-replay` | after the window advances, re-presenting an already-accepted PIV via the seq file → `4.01`, though the same request succeeded before the advance |
| `oscore-block2` | an inner Block2 option (a v1 non-goal) → `4.02`, refused not silently honoured |

## What this client cannot cover

Stated here and in `docs/protocol-compatibility.md` §4.24.11 rather than hidden:

- **CON-retransmission dedup** — returning the byte-identical cached reply for a
  re-sent CON (RFC 7252 §4.8.2) is proven by `coap_oscore_listener_SUITE`
  (`duplicate_con_gets_identical_protected_reply`) with a byte-level client.
  libcoop picks a fresh Message ID per run and exposes neither the MID nor the
  source port, so a same-MID retransmission cannot be driven deterministically
  through it. This harness proves the OSCORE-specific half: the replay window.
- **Observe** — inner Observe is a v1 non-goal (ignored); covered by
  `coap_oscore_listener_SUITE`.

## Running

```bash
# Build libcoap (OSCORE) once, then run every case:
python3 test/protocol-compatibility/s11e/libcoap/libcoap_oscore_compat.py --all \
    --build-tools /path/to/libcoap

# Or a single case:
python3 test/protocol-compatibility/s11e/libcoap/libcoap_oscore_compat.py \
    --case oscore-replay
```

`coap-client` is looked up, in order, at `$COAP_CLIENT`, in `_build/libcoap/bin`,
and on `PATH`. The harness builds it from a libcoap source checkout into
`_build/libcoap/bin` when `--build-tools SRC` is given (the same OTP/CC toolchain
as the rest of the repo; `-DDTLS_BACKEND=openssl`).

The script starts one broker node on an ephemeral UDP port
(`coap_oscore_broker_boot.erl`, the same boot path as `coap_oscore_listener_SUITE`),
runs the cases, and writes `run/report.json` (same shape as the S11-C/S11-D
reports). `run/`, `data/` and `_build/` are gitignored. Nothing binds a fixed
port.

## Notes learned building this

- libcoop's conf parser rejects the encoding keyword `int`; the number keyword is
  `integer`. An empty `id_context` line warns and is skipped, so it is omitted.
- `coap-client` writes error codes (`4.01`/`4.02`/`4.04`) to **stderr** and
  payloads to **stdout** — the harness scans the combined output for codes.
- Error replies are sent **unencrypted** (spec §6), which is why the client can
  read a `4.01` back at all: a failed request must not depend on a context the
  caller may not have.
