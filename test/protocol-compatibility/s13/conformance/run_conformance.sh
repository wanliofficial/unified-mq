#!/usr/bin/env bash
# S13 third-party conformance scaffold: regenerate the server-side golden
# vectors for the industry-protocol front-ends (the six S13 families plus the
# four P6-P9 additions: JT/T 809, JT/T 905, GB/T 32960, JTActiveSafety
# attachment).
#
# Produces results/golden_vectors.json: for each protocol, the canonical inbound
# wire sample (verbatim from that protocol's codec_SUITE), the parse map the
# front-end extracts, the round-trip re-encode, the publish destination, the
# published body a subscriber receives (expected_payload_hex), and -- for the
# two replying families -- the exact outbound reply bytes.
#
# This is the SERVER-side contract. It does NOT run any third-party client; it
# pins what a conformant Java/Go client must interoperate with. See README.md
# for the checklist to fill in once a real client is available.
#
# NOT part of `rebar3 ct': pure codec-level, boots nothing, binds nothing.
set -euo pipefail

OTP_BIN="${OTP_BIN:-/home/wanli/Development/otp-29.1.2/bin}"
export PATH="$OTP_BIN:$PATH"
export TMPDIR="${TMPDIR:-/home/wanli/.cache/rebar3-tmp}"
mkdir -p "$TMPDIR"

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../../../.." && pwd)"
export CONF_RESULTS="${CONF_RESULTS:-$HERE/results}"
mkdir -p "$CONF_RESULTS"

echo "[conf] building the project..."
( cd "$REPO" && rebar3 compile >/dev/null )

echo "[conf] compiling conformance_golden..."
erlc -o "$HERE" "$HERE/conformance_golden.erl"

echo "[conf] generating golden vectors -> $CONF_RESULTS/golden_vectors.json"
cd "$REPO"
# shellcheck disable=SC2046
ERLPA="$(for d in _build/default/lib/*/ebin; do printf -- '-pa %s ' "$d"; done)"
# shellcheck disable=SC2086
erl -noshell -pa "$HERE" $ERLPA -eval 'conformance_golden:main()'

echo "[conf] done: $CONF_RESULTS/golden_vectors.json"
echo "[conf]"
echo "[conf] next: the golden vectors are codec-level. To replay them through REAL listeners,"
echo "[conf] run the four conformance CT suites (see README.md '怎么跑'):"
echo "[conf]   rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_conformance_golden_SUITE"
echo "[conf]   rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_e2e_conformance_SUITE"
echo "[conf]   rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_multi_front_end_SUITE"
echo "[conf]   rebar3 ct --suite test/protocol-compatibility/s13/conformance/s13_reference_client_SUITE"
echo "[conf] (the last one drives the non-Erlang Python reference client; it is first-party"
echo "[conf]  evidence, NOT a third-party client -- see README.md for what remains open.)"