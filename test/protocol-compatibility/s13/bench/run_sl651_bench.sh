#!/usr/bin/env bash
# S13 capacity bench (SL651): boot a real broker node in-process, drive the real
# SL651 TCP listener with real TCP clients, and drop the raw JSON matrix under
# bench/results/.
#
# RAM-backed vs durable is selected by where BENCH_DATA points:
#   * RAM ceiling : BENCH_DATA on tmpfs (e.g. /dev/shm/...) -- fsync is a no-op
#   * production  : BENCH_DATA on a real ext4/NVMe disk -- real fsync cost
# `/tmp` is tmpfs on many hosts (and full on this one), so for the RAM ceiling
# point BENCH_DATA at /dev/shm explicitly.
#
# NOT part of `rebar3 ct'. Nothing binds a fixed port -- the listener uses
# `port => 0' and everything stays on loopback.
set -euo pipefail

OTP_BIN="${OTP_BIN:-/home/wanli/Development/otp-29.1.2/bin}"
export PATH="$OTP_BIN:$PATH"
export TMPDIR="${TMPDIR:-/home/wanli/.cache/rebar3-tmp}"
mkdir -p "$TMPDIR"

LABEL="${BENCH_LABEL:-disk}"                 # ram | disk
RUNS="${BENCH_RUNS:-3}"
export BENCH_DATA="${BENCH_DATA:-$HOME/.cache/unified-mq-bench/s13-sl651}"
mkdir -p "$BENCH_DATA"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
RESULTS="$HERE/results"
mkdir -p "$RESULTS"

echo "[bench] building the project..."
( cd "$REPO" && rebar3 compile >/dev/null )

echo "[bench] compiling sl651_bench module..."
erlc -o "$HERE" "$HERE/sl651_bench.erl"

echo "[bench] label=$LABEL runs=$RUNS data=$BENCH_DATA"
cd "$REPO"
# shellcheck disable=SC2046
ERLPA="$(for d in _build/default/lib/*/ebin; do printf -- '-pa %s ' "$d"; done)"

for n in $(seq 1 "$RUNS"); do
  echo "[bench] run $n/$RUNS..."
  # shellcheck disable=SC2086
  erl -noshell -pa "$HERE" $ERLPA \
      -eval 'sl651_bench:main()' \
      2>&1 | tee "$RESULTS/sl651_${LABEL}_run${n}.log"
  cp "$RESULTS/sl651_capacity.json" "$RESULTS/sl651_${LABEL}_run${n}.json"
done

echo "[bench] results: $RESULTS (sl651_capacity.json is the last run's copy)"