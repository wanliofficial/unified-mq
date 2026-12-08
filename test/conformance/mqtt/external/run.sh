#!/usr/bin/env bash
# Run the Paho-driven external conformance cases against an ALREADY RUNNING
# broker. This is the manual counterpart of mqtt_paho_conformance_SUITE (which
# boots its own listener per case under rebar3 ct).
#
#   usage: ./run.sh [host] [port]
#   exit 0 = all cases PASS, 1 = at least one FAIL, 2 = python/paho missing
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST="${1:-127.0.0.1}"
PORT="${2:-1883}"

if ! command -v python3 >/dev/null 2>&1; then
  echo "SKIP: python3 not installed" >&2
  exit 2
fi
if ! python3 -c 'import paho.mqtt.client' >/dev/null 2>&1; then
  echo "SKIP: paho-mqtt not installed (pip install paho-mqtt)" >&2
  exit 2
fi

exec python3 "$HERE/paho_conformance.py" --host "$HOST" --port "$PORT" --all
