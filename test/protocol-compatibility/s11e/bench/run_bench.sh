#!/usr/bin/env bash
# S11-E capacity bench: boot real broker nodes in-process, drive the real
# CoAP-over-OSCORE listener (and the plaintext / DTLS-PSK / DTLS+OSCORE
# comparisons) with a real Erlang client, and drop the raw JSON matrix under
# bench/results/.
#
# NOT part of `rebar3 ct'. Listeners get pre-allocated free ports (the supervisor
# names each child `{coap_listener, Port}', so `port => 0' would collide four
# ways), and the OSCORE replay windows stay per-context (one kid per concurrency
# worker) so the window never self-throttles the throughput sweep.
#
# Bench state defaults to $HOME/.cache/unifiedmq-s11e-bench (a real disk), not
# /tmp: the `oscore_flush_advances => 1' variant measures fsync-per-request, and
# tmpfs would make that number meaningless. Override with BENCH_DATA.
set -euo pipefail

export PATH="/home/wanli/Development/otp-29.1.2/bin:$PATH"
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
RESULTS="$HERE/results"
mkdir -p "$RESULTS"

echo "[bench] building the project..."
( cd "$REPO" && rebar3 compile >/dev/null )

echo "[bench] compiling bench module..."
erlc -o "$HERE" -I "$REPO/apps/broker_core/include" \
    "$HERE/oscore_bench.erl"

echo "[bench] running oscore_bench..."
cd "$REPO"
# shellcheck disable=SC2046
erl -noshell -pa "$HERE" $(for d in _build/default/lib/*/ebin; do printf -- "-pa %s " "$d"; done) \
    -eval 'oscore_bench:main()' \
    2>&1 | tee "$RESULTS/run.log"

echo "[bench] results: $RESULTS"
