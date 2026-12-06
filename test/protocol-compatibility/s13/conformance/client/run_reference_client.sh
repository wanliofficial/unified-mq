#!/usr/bin/env bash
# Drive the cross-language reference client against a live S13 listener.
#
# This is the standalone counterpart to s13_reference_client_SUITE (which runs the
# same client under rebar3 ct). It assumes a listener is already running and bound
# to a known port -- bring one up first, e.g.:
#
#   # in one shell, boot a listener with the e2e suite's boot recipe or rebar3 shell:
#   rebar3 shell
#   > application:set_env(broker_proto_hj212, enabled, true).
#   > application:set_env(broker_proto_hj212, respond_uplink, true).
#   > application:set_env(broker_proto_hj212, listeners, [#{port => 55555, ref => demo}]).
#   > application:start(broker_proto_hj212).
#
# Then in another shell:
#   ./run_reference_client.sh 55555 hj212 upload_cn2011_flag5
#
# It is a FIRST-PARTY witness (our Python, our vectors), not a third-party client;
# see conformance/README.md for what still remains open.
set -euo pipefail

PORT="${1:?usage: run_reference_client.sh <port> <proto> <variant>}"
PROTO="${2:?proto required: sl651|hj212|dlt376|dlt645|jt808|jt1078}"
VARIANT="${3:?variant required}"

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 "$HERE/client/s13_reference_client.py" \
     --port "$PORT" --proto "$PROTO" --variant "$VARIANT" "${@:4}"
