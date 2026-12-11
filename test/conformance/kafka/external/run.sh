#!/usr/bin/env bash
# Run the IBM/sarama conformance cases against an ALREADY RUNNING broker. This
# is the manual counterpart of kafka_sarama_conformance_SUITE (which boots its
# own listener per case under rebar3 ct).
#
#   usage: ./run.sh [host] [port] [case]
#   exit 0 = all cases PASS, 1 = at least one FAIL, 2 = go/deps missing
#
# The `sasl_plain_auth` case needs credentials for a broker that runs with
# `broker_security.require_auth = [<<"kafka">>]`; supply them in the
# KAFKA_SASL_USER / KAFKA_SASL_PASSWORD environment variables (default
# alice/pw, the pair the CT suite installs).
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST="${1:-127.0.0.1}"
PORT="${2:-9092}"
ONLY="${3:-}"

if ! command -v go >/dev/null 2>&1; then
  echo "SKIP: go not installed" >&2
  exit 2
fi

CASES=(
  metadata_and_partitions
  produce_consume
  key_roundtrip
  headers_roundtrip
  offsets_are_sequential
  consume_from_newest
  consumer_group_delivers
  consumer_group_commits_and_resumes
  consumer_group_two_members
  leave_group_frees_membership
  sasl_plain_auth
  compression_gzip_accepted_snappy_refused
  idempotent_producer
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

BIN="$(mktemp -d)/kafka_conformance"
if ! go build -o "$BIN" . ; then
  echo "SKIP: could not build the driver (offline module cache?)" >&2
  exit 2
fi

status=0
for c in "${CASES[@]}"; do
  args=(--broker "$HOST:$PORT" --case "$c")
  if [ "$c" = "sasl_plain_auth" ]; then
    args+=(--sasl-user "${KAFKA_SASL_USER:-alice}"
           --sasl-password "${KAFKA_SASL_PASSWORD:-pw}")
  fi
  if ! "$BIN" "${args[@]}"; then
    status=1
  fi
done
exit "$status"
