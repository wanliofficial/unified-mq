#!/usr/bin/env bash
# Run the Apache pulsar-client-go conformance cases against an ALREADY RUNNING
# broker. This is the manual counterpart of pulsar_go_conformance_SUITE (which
# boots its own listener per case under rebar3 ct).
#
#   usage: ./run.sh [host] [port] [case]
#   exit 0 = all cases PASS, 1 = at least one FAIL, 2 = go/deps missing
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST="${1:-127.0.0.1}"
PORT="${2:-6650}"
ONLY="${3:-}"

if ! command -v go >/dev/null 2>&1; then
  echo "SKIP: go not installed" >&2
  exit 2
fi

CASES=(
  produce_consume
  properties
  key_roundtrip
  batch_ten
  single_message_batch_framing
  delivery_order
  ack_then_no_redelivery
  redelivery_after_close
  two_subscriptions_each_receive
  explicit_producer_name
  seek_replays_from_latest_acked
  compression_is_refused
)
if [ -n "$ONLY" ]; then
  CASES=("$ONLY")
fi

# The module graph is pinned in go.mod/go.sum; keep the run hermetic (no
# network) exactly like the CT suite builds it.
cd "$HERE"
export GOFLAGS="${GOFLAGS:--mod=mod}"
export GOPROXY="${GOPROXY:-off}"
export GOWORK=off

BIN="$(mktemp -d)/pulsar_conformance"
if ! go build -o "$BIN" . ; then
  echo "SKIP: could not build the driver (offline module cache?)" >&2
  exit 2
fi

status=0
for c in "${CASES[@]}"; do
  if ! "$BIN" --service-url "pulsar://$HOST:$PORT" --case "$c"; then
    status=1
  fi
done
exit "$status"
