#!/usr/bin/env bash
# Drive the cross-language reference client against a live S13 listener.
#
# This is the standalone counterpart to s13_reference_client_SUITE (which runs the
# same client under rebar3 ct). It assumes a listener is already running and bound
# to a known port -- bring one up first, e.g. in a rebar3 shell:
#
#   rebar3 shell
#   > application:set_env(broker_proto_sl651, enabled, true).
#   > application:set_env(broker_proto_sl651, confirm_uplink, true).
#   > application:set_env(broker_proto_sl651, listeners, [#{port => 55555, ref => demo}]).
#   > application:start(broker_proto_sl651).   %% env set BEFORE the single start
#
# (Set `listeners` before the one start; the stop/set_env/restart dance races ranch
# and fails to bind. Use a fixed port so you know it, or `port => 0` and read the
# bound port back with `ranch:get_port({demo, ct})`.)
#
# Then in another shell, from the repo:
#   bash test/protocol-compatibility/s13/conformance/client/run_reference_client.sh \
#        55555 sl651 timing_etx
#
# It is a FIRST-PARTY witness (our Python, our vectors), not a third-party client;
# see conformance/README.md for what still remains open.
set -euo pipefail

PORT="${1:?usage: run_reference_client.sh <port> <proto> <variant>}"
PROTO="${2:?proto required: sl651|hj212|dlt376|dlt645|jt808|jt1078}"
VARIANT="${3:?variant required}"

# This script lives inside the client/ dir alongside the Python it drives.
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$HERE/s13_reference_client.py" \
     --port "$PORT" --proto "$PROTO" --variant "$VARIANT" "${@:4}"
