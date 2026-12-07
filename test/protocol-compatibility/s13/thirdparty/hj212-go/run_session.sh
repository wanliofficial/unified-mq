#!/usr/bin/env bash
# Prove a PERSISTENT third-party HJ 212 session: boot a real broker node with
# only the HJ 212 front end on an ephemeral port, then let the REAL third-party
# library github.com/flash520/hj212 open ONE TCP connection, send N uploads with
# distinct QN, and decode each CN=9014 ack with its OWN decoder + CRCCheckout,
# asserting the ack echoes that request's QN/ST/MN. The transcript is diffed
# against the committed session.json.
#
# This is the session axis the single-frame frame.json cannot show: connection
# reuse plus per-frame acknowledgement correlation, all observed by independent
# third-party code (the socket loop is a thin driver; the protocol work is the
# library's).
#
#   usage: ./run_session.sh [N]      # N defaults to 3
#   exit 0 = PASS, 1 = FAIL (drift / ack mismatch), 2 = SKIP (missing prereq)
#
# Prerequisites: `rebar3 compile` has populated _build/default/lib, and both
# erl/erlc (OTP) and go (>=1.21) are on PATH. First go run needs network or a
# populated module cache to fetch github.com/flash520/hj212@v0.0.6.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
N="${1:-3}"

ROOT="$(git rev-parse --show-toplevel 2>/dev/null || (cd ../../../../.. && pwd))"
LIBDIR="$ROOT/_build/default/lib"

if ! command -v erl >/dev/null 2>&1 || ! command -v erlc >/dev/null 2>&1; then
  echo "SKIP: erl/erlc not on PATH; cannot boot the evidence node" >&2
  exit 2
fi
if ! command -v go >/dev/null 2>&1; then
  echo "SKIP: go not on PATH; cannot drive the third-party session" >&2
  exit 2
fi
if [ ! -d "$LIBDIR" ]; then
  echo "SKIP: $LIBDIR missing; run 'rebar3 compile' first" >&2
  exit 2
fi

WORK="$(mktemp -d)"
EBIN="$WORK/ebin"
DATA="$WORK/data"
LOG="$WORK/node.log"
OUT="$WORK/session.json"
mkdir -p "$EBIN"

LIBS=$(for d in "$LIBDIR"/*/ebin; do printf -- "-pa %s " "$d"; done)

cleanup() {
  [ -n "${NODE_PID:-}" ] && kill "$NODE_PID" 2>/dev/null || true
  wait "${NODE_PID:-}" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

# shellcheck disable=SC2086
erlc -o "$EBIN" $LIBS hj212_session_node.erl

# shellcheck disable=SC2086
env HJ212_SESSION_DATA="$DATA" erl -noshell $LIBS -pa "$EBIN" \
    -s hj212_session_node main >"$LOG" 2>&1 &
NODE_PID=$!

READY=""
for _ in $(seq 1 200); do
  if READY=$(grep -o 'S13-HJ212-READY.*' "$LOG" 2>/dev/null | head -1) && [ -n "$READY" ]; then
    break
  fi
  if ! kill -0 "$NODE_PID" 2>/dev/null; then
    echo "FAIL: evidence node exited before becoming ready; log:" >&2
    cat "$LOG" >&2
    exit 1
  fi
  sleep 0.1
done
if [ -z "$READY" ]; then
  echo "FAIL: evidence node never became ready; log:" >&2
  cat "$LOG" >&2
  exit 1
fi
PORT=$(printf '%s' "$READY" | sed -n 's/.*port=\([0-9]*\).*/\1/p')
echo "[session] $READY"

GOFLAGS="${GOFLAGS:--mod=mod}" go run . --session "127.0.0.1:$PORT" "$N" >"$OUT" 2>"$WORK/go.err"
if [ -s "$WORK/go.err" ]; then
  cat "$WORK/go.err" >&2
fi

if diff -q "$OUT" session.json >/dev/null 2>&1; then
  echo "PASS: flash520/hj212 drove a $N-frame session and reproduced session.json byte-for-byte"
else
  echo "FAIL: session.json drifted from the real third-party session:" >&2
  diff -u session.json "$OUT" >&2 || true
  exit 1
fi
