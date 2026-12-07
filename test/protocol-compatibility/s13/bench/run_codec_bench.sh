#!/usr/bin/env bash
# S13 cross-family codec-cost bench: measure decode/encode us/frame for all ten
# S13 protocol codecs in one harness, so the per-frame numbers are directly
# comparable. Pure CPU -- boots no listener, binds no port, touches no disk.
#
# This is NOT part of `rebar3 ct'.
set -euo pipefail

OTP_BIN="${OTP_BIN:-/home/wanli/Development/otp-29.1.2/bin}"
export PATH="$OTP_BIN:$PATH"
export TMPDIR="${TMPDIR:-/home/wanli/.cache/rebar3-tmp}"
mkdir -p "$TMPDIR"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
RESULTS="${BENCH_RESULTS:-$HERE/results}"
mkdir -p "$RESULTS"

echo "[bench] building the project..."
( cd "$REPO" && rebar3 compile >/dev/null )

echo "[bench] compiling codec_bench module..."
erlc -o "$HERE" "$HERE/codec_bench.erl"

cd "$REPO"
# shellcheck disable=SC2046
ERLPA="$(for d in _build/default/lib/*/ebin; do printf -- '-pa %s ' "$d"; done)"

for n in 1 2 3; do
  echo "[bench] run $n..."
  # shellcheck disable=SC2086
  erl -noshell -pa "$HERE" $ERLPA \
      -eval 'codec_bench:main(), init:stop().' \
      2>&1 | tee "$RESULTS/codec_cost_run$n.log"
done

echo "[bench] results: $RESULTS (codec_cost.json is the last run's machine-readable copy)"
