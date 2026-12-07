#!/usr/bin/env python3
"""First-party cross-language reference client for the S13 front ends.

WHY THIS EXISTS
---------------
Every other piece of S13 conformance evidence is Erlang-side: the freshness guard,
the per-vector e2e replay, and the multi-front-end suite all boot an Erlang
subscriber and assert on kernel-internal deliveries. None of that proves anything
about a process that ISN'T Erlang speaking these bytes.

This script closes that specific gap. It is a plain Python (stdlib-only, no pip
deps) TCP client that:

  1. loads the SAME golden_vectors.json the Erlang suites use,
  2. connects to a REAL running listener for a protocol,
  3. sends a vector's exact inbound_hex bytes over a real socket, and
  4. asserts on what the server sends BACK over that socket.

It is deliberately honest about what a socket client can and cannot observe:

  * It CAN see the reply path. For the two replying families (SL651, HJ 212) the
    server writes the confirm/answer frame back onto the client's own connection,
    so the client asserts the exact outbound_reply_hex came back. This is the
    server-side wire contract verified FROM OUTSIDE the Erlang VM -- the first
    non-Erlang client evidence for S13.
  * It CANNOT see kernel-internal deliveries. For publish-only families the
    published frame is delivered to kernel subscribers, never back onto the
    client socket, so the only thing a client can honestly assert is the NEGATIVE
    one: the server sends nothing back on this connection (no unsolicited reply).
    This script asserts exactly that -- and nothing more.

It does NOT decode the protocols. Decoding is proven codec-side and guarded by
the freshness suite; this client trusts the golden inbound bytes and checks only
the observable socket behaviour. That keeps it a thin, language-agnostic witness
rather than a re-implementation of the codecs.

USAGE
-----
  # 1. bring up a listener (any harness that boots the real app), e.g.:
  #      rebar3 shell  ->  set broker_proto_hj212 listeners env, start app.
  # 2. point the client at it and run a vector:
  python3 s13_reference_client.py --port 54321 --proto hj212 \
      --variant upload_cn2011_flag5

The golden vectors are resolved relative to this file (../../results/golden_vectors.json).

This is NOT a third-party client (no vendor SDK / real terminal). It is a
first-party cross-language witness. It does not close the "real external Java/Go
client" gap declared in conformance/README.md -- it narrows it from inside a
different runtime.
"""

import argparse
import json
import os
import socket
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def find_golden():
    """Locate results/golden_vectors.json.

    Under `rebar3 ct` this script runs from the copied tree under
    _build/test/extras/.../client/, which has no sibling results/ dir; the repo
    checkout does. Walk upward from HERE (and honor GOLDEN_VECTORS) so the same
    script works from a source checkout, the build copy, or an explicit override.
    """
    override = os.environ.get("GOLDEN_VECTORS")
    candidates = []
    if override:
        candidates.append(override)
    d = HERE
    for _ in range(8):
        candidates.append(os.path.join(d, "results", "golden_vectors.json"))
        d = os.path.dirname(d)
    for c in candidates:
        if os.path.isfile(c):
            return c
    sys.exit("[client] cannot locate results/golden_vectors.json "
             "(set GOLDEN_VECTORS to override); searched:\n  "
             + "\n  ".join(candidates))

# How long to wait for a reply before concluding the server sent nothing.
REPLY_TIMEOUT_S = 3.0
# Quiet-gap for the length-unknown concurrency path: how long the socket must stay
# silent before we consider a fragmented reply complete (must be << REPLY_TIMEOUT_S).
REPLY_GAP_S = 0.2
# Settle window after sending a malformed frame: how long to wait for ANY spurious
# reply before concluding the server stayed silent. A full second (not the tiny gap)
# so a deliberately slow/queued reply is still caught, not mistaken for silence.
MALFORMED_SETTLE_S = 1.0
# The two replying families -- the only vectors whose reply reaches a client socket.
REPLYING = {"sl651", "hj212"}


def load_vectors():
    with open(find_golden(), "r") as fh:
        return json.load(fh)["vectors"]


def hexstr(s):
    """Golden hex may be stored as a hex string; decode to bytes."""
    if s is None:
        return None
    return bytes.fromhex(s)


def recv_until_quiet(sock, timeout, gap):
    """Accumulate a reply of UNKNOWN length by reading until the socket is quiet.

    Same fragmentation hazard as recv_exact/2, but here the client only knows a
    discriminator substring (the concurrency path), not the full reply length.
    So we keep reading while bytes keep arriving and stop once the socket stays
    silent for `gap` seconds (or it closes / the overall `timeout` elapses).

    Returns:
      bytes  -- accumulated bytes (possibly fragmented across segments).
      None   -- the socket went quiet with ZERO bytes read (no reply).
    """
    sock.settimeout(gap)
    buf = b""
    deadline = time.monotonic() + timeout
    while True:
        if time.monotonic() >= deadline:
            break
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            break  # quiet for `gap` -- assume the reply is complete
        if not chunk:
            break  # peer closed
        buf += chunk
    return buf if buf else None


def recv_or_none(sock, timeout):
    """Return the FIRST bytes available (or None on a quiet gap / b"" on close).

    Used only for the 'server should be silent' check: any byte is unsolicited.
    For the reply path use recv_exact/2, which reassembles a reply that TCP may
    split across segments.
    """
    sock.settimeout(timeout)
    try:
        data = sock.recv(4096)
        return data if data else b""  # b"" == peer closed cleanly
    except socket.timeout:
        return None  # no reply within the window


def recv_exact(sock, want_len, timeout):
    """Accumulate bytes until `want_len` are read, the peer closes, or the socket
    goes quiet for `timeout`.

    A reply is NOT guaranteed to arrive in one recv() -- TCP splits a stream into
    whatever segments the network/MSS dictate. A single recv() can therefore read a
    PREFIX of a multi-segment reply and falsely report a mismatch. This loops until
    the full expected length is in hand (or the connection ends / goes quiet), so a
    fragmented reply is reassembled before comparison.

    Returns:
      bytes  -- `want_len` bytes (or more) accumulated, or peer closed after
                some bytes; caller decides whether it matches.
      None   -- the socket went quiet with ZERO bytes read (no reply).
    """
    sock.settimeout(timeout)
    buf = b""
    while len(buf) < want_len:
        try:
            chunk = sock.recv(4096)
        except socket.timeout:
            break
        if not chunk:
            break  # peer closed
        buf += chunk
    return buf if buf else None


def run_variant(port, proto, variant, host="127.0.0.1"):
    vectors = load_vectors()
    if proto not in vectors:
        sys.exit(f"[client] no vectors for proto {proto!r}")
    if variant not in vectors[proto]:
        sys.exit(f"[client] no variant {variant!r} under {proto!r}")

    v = vectors[proto][variant]
    inbound = hexstr(v["inbound_hex"])
    reply_hex = v.get("outbound_reply_hex")
    expected = hexstr(reply_hex) if reply_hex not in (None, "null") else None
    dest = v.get("destination")

    print(f"[client] {proto}/{variant} -> {host}:{port}")
    print(f"[client]   destination topic : {dest}")
    print(f"[client]   sending {len(inbound)} inbound bytes")

    s = socket.create_connection((host, port), timeout=REPLY_TIMEOUT_S)
    try:
        s.sendall(inbound)
        if proto in REPLYING and expected is not None:
            got = recv_exact(s, len(expected), REPLY_TIMEOUT_S)
            if got is None:
                sys.exit(f"[client] FAIL: no reply within {REPLY_TIMEOUT_S}s "
                         f"(expected {expected.hex()})")
            if got == expected:
                print(f"[client] PASS: reply matches outbound_reply_hex "
                      f"({len(got)} bytes) byte-for-byte")
                return 0
            sys.exit(f"[client] FAIL: reply mismatch\n"
                     f"  expected: {expected.hex()}\n"
                     f"  received: {got.hex()}")
        else:
            # Publish-only: a client can only assert the server stays silent on
            # the socket. Anything back would be an unsolicited reply.
            got = recv_or_none(s, REPLY_TIMEOUT_S)
            if got is None:
                print("[client] PASS: server sent no reply on the socket "
                      "(publish-only; frame routed to kernel subscribers, "
                      "not observable to a socket client)")
                return 0
            if got == b"":
                print("[client] PASS: connection closed by server, no reply bytes")
                return 0
            sys.exit(f"[client] FAIL: unexpected unsolicited reply on socket: "
                     f"{got.hex()}")
    finally:
        s.close()


def run_concurrent(port, spec_file, host="127.0.0.1"):
    """Drive N concurrent connections from a spec file, each asserting its own reply.

    Each line of `spec_file` is `frame_hex[,expect_substr]`:
      * frame_hex    -- exact bytes to send on that connection (the SUITE builds
                        these via the shipped codec so CRCs stay valid; the client
                        stays codec-free and just sends what it is told);
      * expect_substr-- optional ASCII substring that must appear in THAT
                        connection's reply (its discriminator). When present, the
                        client fails if the reply lacks it -- catching a reply
                        bled in from another client. When absent, the client only
                        asserts a non-empty reply came back.

    All connections are driven concurrently (one thread each). This is the
    cross-runtime counterpart to s13_multi_front_end_SUITE's reply-isolation
    check: it proves that when several clients hit one listener at once, each
    gets the reply to ITS OWN frame, not a neighbour's.
    """
    specs = []
    with open(spec_file, "r") as fh:
        for line in fh:
            line = line.strip()
            if not line or line.startswith("#"):
                continue
            parts = [x for x in line.split(",") if x != ""]
            frame_hex = parts[0]
            expect = parts[1].encode() if len(parts) > 1 else None
            specs.append((bytes.fromhex(frame_hex), expect))

    if not specs:
        sys.exit(f"[client] no specs in {spec_file}")

    results = []
    threads = []
    for i, (frame, _expect) in enumerate(specs):
        t = threading.Thread(
            target=_one_client,
            args=(host, port, i, frame, _expect, results))
        threads.append(t)
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for r in sorted(results, key=lambda x: x[0]):
        print(f"[client] conn#{r[0]}: {r[2]}")
    bad = [r for r in results if r[1] != "ok"]
    if bad:
        for r in bad:
            print(f"[client] conn#{r[0]}: {r[1].upper()}: {r[3]}", file=sys.stderr)
        sys.exit(f"[client] FAIL: {len(bad)}/{len(specs)} concurrent clients "
                 "misrouted or got no/foreign reply")
    print(f"[client] PASS: {len(specs)} concurrent clients each received the "
          "reply to its OWN frame (reply isolation under concurrency)")
    return 0


def run_session(port, proto, variants_csv, host="127.0.0.1"):
    """Replay several frames over ONE persistent connection, asserting the reply
    to each before sending the next.

    This is the realistic terminal pattern: a station keeps a long-lived TCP
    connection and uploads frame after frame -- it does NOT open a fresh socket
    per upload. The single-variant path (run_variant) opens a new connection each
    time, which can mask a connection-state bug that only shows up on reuse. Here
    every frame goes down the SAME socket, in order, and each must be answered
    correctly before the next is sent.

    Only replying vectors (outbound_reply_hex present) make sense here: a
    publish-only frame has nothing to read back, so its ordering can't be asserted
    from the socket. The frames' reply lengths differ (e.g. SL651 timing vs ASCII),
    so a swapped/stale reply would show up as a byte mismatch.
    """
    vectors = load_vectors()
    if proto not in vectors:
        sys.exit(f"[client] no vectors for proto {proto!r}")
    vnames = [v for v in variants_csv.split(",") if v != ""]
    if not vnames:
        sys.exit("[client] session mode needs at least one variant")
    for vn in vnames:
        if vn not in vectors[proto]:
            sys.exit(f"[client] no variant {vn!r} under {proto!r}")
        reply = vectors[proto][vn].get("outbound_reply_hex")
        if reply in (None, "null"):
            sys.exit(f"[client] session variant {vn!r} is publish-only (no reply) "
                     f"-- session mode needs replying vectors")

    print(f"[client] session {proto} -> {host}:{port}  frames={vnames} (ONE connection)")
    s = socket.create_connection((host, port), timeout=REPLY_TIMEOUT_S)
    try:
        for vn in vnames:
            v = vectors[proto][vn]
            inbound = hexstr(v["inbound_hex"])
            expected = hexstr(v["outbound_reply_hex"])
            print(f"[client]   frame {vn}: sending {len(inbound)} bytes")
            s.sendall(inbound)
            got = recv_exact(s, len(expected), REPLY_TIMEOUT_S)
            if got is None:
                sys.exit(f"[client] FAIL: no reply to frame {vn!r} on the reused "
                         f"connection (expected {expected.hex()})")
            if got != expected:
                sys.exit(f"[client] FAIL: frame {vn!r} reply mismatch on the reused "
                         f"connection\n  expected: {expected.hex()}\n"
                         f"  received: {got.hex()}")
            print(f"[client]   frame {vn}: PASS reply {len(got)} bytes byte-for-byte")
        print(f"[client] PASS session: {len(vnames)} frames over ONE persistent "
              f"connection, each answered correctly in order")
        return 0
    finally:
        s.close()


def corrupt_checksum(frame, proto):
    """Flip one byte in the frame's checksum region -- a buggy-terminal simulation.

    The client stays codec-free: it never decodes the frame, it only knows WHERE
    each replying protocol puts its checksum, so it can build the realistic
    "structurally complete frame with a bad checksum" that a real terminal emits
    on a CRC/checksum bug. SL651 ends with 2 raw CRC bytes (flip the last); HJ 212
    ends with 4 CRC hex chars then CRLF (flip one CRC char at -3, leaving CRLF
    intact so the frame still completes and the CHECKSUM is what gets rejected,
    not the terminator).
    """
    ba = bytearray(frame)
    if proto == "sl651":
        ba[-1] ^= 0xFF
    elif proto == "hj212":
        ba[-3] ^= 0x01
    else:
        sys.exit(f"[client] malformed mode supports the replying families only "
                 f"(sl651, hj212); got {proto!r}")
    return bytes(ba)


def run_malformed(port, proto, variant, host="127.0.0.1"):
    """Send a checksum-corrupted frame, assert the server replies with NOTHING,
    then send the valid frame on the SAME connection and assert its normal reply.

    This is the realistic buggy-terminal failure that no valid-frame test reaches:
    a foreign terminal emits a complete frame whose checksum is wrong. The two
    interop guarantees a client depends on are (a) the server sends no spurious
    reply/ack for a frame it rejected -- a client that mis-reads one would
    desynchronise -- and (b) the connection survives, so the next valid upload
    still works. Neither is observable from a codec unit test, and the per-app
    listener suites prove the *survival* half (bad frame then good frame) but not
    that the bad frame drew no bytes. Only the replying families make reply-silence
    observable on the socket, so only they are valid here.
    """
    vectors = load_vectors()
    if proto not in vectors:
        sys.exit(f"[client] no vectors for proto {proto!r}")
    if variant not in vectors[proto]:
        sys.exit(f"[client] no variant {variant!r} under {proto!r}")
    v = vectors[proto][variant]
    reply_hex = v.get("outbound_reply_hex")
    if reply_hex in (None, "null"):
        sys.exit(f"[client] malformed variant {variant!r} is publish-only (no "
                 f"reply) -- need a replying vector to prove the connection survives")
    inbound = hexstr(v["inbound_hex"])
    expected = hexstr(reply_hex)
    bad = corrupt_checksum(inbound, proto)

    print(f"[client] malformed {proto}/{variant} -> {host}:{port}")
    s = socket.create_connection((host, port), timeout=REPLY_TIMEOUT_S)
    try:
        print(f"[client]   sending {len(bad)} bytes with a corrupted checksum")
        s.sendall(bad)
        spurious = recv_or_none(s, MALFORMED_SETTLE_S)
        if spurious not in (None, b""):
            sys.exit(f"[client] FAIL: server replied to a bad-checksum frame "
                     f"({len(spurious)} unsolicited bytes: {spurious.hex()})")
        print("[client]   bad frame drew no reply (silent, as required)")
        print("[client]   sending the valid frame on the SAME connection")
        s.sendall(inbound)
        got = recv_exact(s, len(expected), REPLY_TIMEOUT_S)
        if got is None:
            sys.exit("[client] FAIL: connection did not survive the bad frame -- "
                     "no reply to the subsequent valid frame")
        if got != expected:
            sys.exit(f"[client] FAIL: post-malformed reply mismatch\n"
                     f"  expected: {expected.hex()}\n  received: {got.hex()}")
        print(f"[client] PASS malformed: bad frame ignored silently, connection "
              f"survived, valid reply {len(got)} bytes byte-for-byte")
        return 0
    finally:
        s.close()


def _one_client(host, port, idx, frame, expect, results):
    """One connection: send `frame`, read the reply, check its discriminator."""
    try:
        s = socket.create_connection((host, port), timeout=REPLY_TIMEOUT_S)
        try:
            s.sendall(frame)
            got = recv_until_quiet(s, REPLY_TIMEOUT_S, REPLY_GAP_S)
            if got is None or got == b"":
                results.append((idx, "no-reply", "no reply bytes", got))
                return
            if expect is not None and expect not in got:
                results.append((idx, "foreign", f"reply lacks {expect!r}",
                                got.hex()))
                return
            results.append((idx, "ok", f"{len(got)} reply bytes", got))
        finally:
            s.close()
    except Exception as exc:  # noqa: BLE001 -- any failure is a bad client
        results.append((idx, "error", repr(exc), None))


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--port", type=int, required=True,
                    help="port the live listener is bound to")
    ap.add_argument("--proto",
                    choices=["sl651", "hj212", "dlt376", "dlt645", "jt808", "jt1078"],
                    help="protocol front end under test (single mode)")
    ap.add_argument("--variant",
                    help="golden vector name to replay (single mode)")
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--concurrent-specs", metavar="FILE",
                    help="drive N concurrent connections from FILE (one 'frame_hex[,expect]' "
                         "per line), each on its own socket, asserting each reply echoes "
                         "its own discriminator; used for reply-isolation under load")
    ap.add_argument("--session", metavar="PROTO:V1,V2,...",
                    help="replay several frames over ONE persistent connection "
                         "(realistic terminal pattern), asserting the reply to each "
                         "before sending the next; replying vectors only")
    ap.add_argument("--malformed", metavar="PROTO:VARIANT",
                    help="send a checksum-corrupted frame, assert the server replies "
                         "with nothing, then send the valid frame on the SAME "
                         "connection and assert its reply (connection survives); "
                         "replying families only")
    args = ap.parse_args()

    if args.concurrent_specs:
        sys.exit(run_concurrent(args.port, args.concurrent_specs, host=args.host))
    if args.session:
        proto, _, csv = args.session.partition(":")
        if not proto or not csv:
            ap.error("--session must be PROTO:V1,V2,...")
        sys.exit(run_session(args.port, proto, csv, host=args.host))
    if args.malformed:
        proto, _, variant = args.malformed.partition(":")
        if not proto or not variant:
            ap.error("--malformed must be PROTO:VARIANT")
        sys.exit(run_malformed(args.port, proto, variant, host=args.host))
    if not args.proto or not args.variant:
        ap.error("single mode requires --proto and --variant")
    sys.exit(run_variant(args.port, args.proto, args.variant, host=args.host))


if __name__ == "__main__":
    main()
