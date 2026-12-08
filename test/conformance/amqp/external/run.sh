#!/usr/bin/env bash
# Run the RabbitMQ Java client conformance cases against an ALREADY RUNNING
# broker. This is the manual counterpart of amqp_java_conformance_SUITE (which
# boots its own listener per case under rebar3 ct).
#
#   usage: ./run.sh [host] [port] [case]
#   exit 0 = all cases PASS, 1 = at least one FAIL, 2 = java/jars missing
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
HOST="${1:-127.0.0.1}"
PORT="${2:-5672}"
ONLY="${3:-}"

if ! command -v java >/dev/null 2>&1; then
  echo "SKIP: java not installed" >&2
  exit 2
fi

JAR="${AMQP_JAVA_CLIENT_JAR:-$(ls -1 "$HOME"/.m2/repository/com/rabbitmq/amqp-client/*/amqp-client-*.jar 2>/dev/null \
  | grep -v -- '-sources.jar' | sort -V | tail -1)}"
SLF4J="${SLF4J_API_JAR:-$(ls -1 "$HOME"/.m2/repository/org/slf4j/slf4j-api/*/slf4j-api-*.jar 2>/dev/null \
  | grep -v -- '-sources.jar' | sort -V | tail -1)}"

if [ -z "$JAR" ] || [ ! -f "$JAR" ]; then
  echo "SKIP: amqp-client jar not found (set AMQP_JAVA_CLIENT_JAR)" >&2
  exit 2
fi
if [ -z "$SLF4J" ] || [ ! -f "$SLF4J" ]; then
  echo "SKIP: slf4j-api jar not found (set SLF4J_API_JAR)" >&2
  exit 2
fi

CASES=(
  connect_and_channel
  direct_pubsub
  fanout_to_three_queues
  topic_routing
  queue_lifecycle
  consume_ack_no_redelivery
  nack_requeue_redelivers
  publisher_confirm
  bad_credentials_refused
  properties_roundtrip
)
if [ -n "$ONLY" ]; then
  CASES=("$ONLY")
fi

status=0
for c in "${CASES[@]}"; do
  if ! java -cp "$JAR:$SLF4J" "$HERE/AmqpJavaConformance.java" \
       --host "$HOST" --port "$PORT" --case "$c"; then
    status=1
  fi
done
exit "$status"
