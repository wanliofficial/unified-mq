#!/usr/bin/env bash
# S13 capacity bench (HJ 212): boot a real broker node in-process, drive the
# real TCP listener with real TCP clients, and drop the raw JSON matrix under
# bench/results/.
#
# NOT part of `rebar3 ct'. Nothing binds a fixed port -- the listener uses
# `port => 0' and everything stays on loopback.
set -euo pipefail

OTP_BIN="${OTP_BIN:-/home/wanli/Development/otp-29.1.2/bin}"
export PATH="$OTP_BIN:$PATH"
export TMPDIR="${TMPDIR:-/home/wanli/.cache/rebar3-tmp}"
mkdir -p "$TMPDIR"

# The hj212 publish path is fsync-bound; the WAL must sit on a real, durable
# filesystem. `/tmp` is tmpfs on this host, where fsync is a no-op and the
# measured capacity would be RAM, not disk. Default to a path under $HOME.
export BENCH_DATA="${BENCH_DATA:-$HOME/.cache/unified-mq-bench/s13-hj212}"
mkdir -p "$BENCH_DATA"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
RESULTS="$HERE/results"
mkdir -p "$RESULTS"

echo "[bench] building the project..."
( cd "$REPO" && rebar3 compile >/dev/null )

echo "[bench] compiling bench module..."
erlc -o "$HERE" "$HERE/hj212_bench.erl"

echo "[bench] running hj212_bench..."
cd "$REPO"
# shellcheck disable=SC2046
erl -noshell -pa "$HERE" $(for d in _build/default/lib/*/ebin; do printf -- "-pa %s " "$d"; done) \
    -eval 'hj212_bench:main()' \
    2>&1 | tee "$RESULTS/run.log"

echo "[bench] results: $RESULTS"