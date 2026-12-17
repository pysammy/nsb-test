#!/usr/bin/env bash

set -Eeuo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
VENV_PYTHON="$REPO_ROOT/.venv/bin/python"
COMPOSE_FILE="$REPO_ROOT/kafka/docker-compose.yml"
TEMP_ROOT="${TMPDIR:-/tmp}"
RESULT_FILE="${TEMP_ROOT%/}/nsb-phase1-demo-results.txt"
STACK_STARTED=0

cleanup() {
    result=$?
    if [[ "$STACK_STARTED" == "1" ]]; then
        docker compose -f "$COMPOSE_FILE" --profile redis down >/dev/null 2>&1 || true
    fi
    if [[ "$result" != "0" ]]; then
        echo
        echo "RESULT: FAIL — review the error above."
    fi
}
trap cleanup EXIT

exec > >(tee "$RESULT_FILE") 2>&1

section() {
    echo
    echo "======================================================================"
    echo "$1"
    echo "======================================================================"
}

pass() {
    printf "  %-36s PASS\n" "$1"
}

fail() {
    echo "ERROR: $1" >&2
    exit 1
}

cd "$REPO_ROOT"

section "NSB Kafka Phase 1 — complete meeting demonstration"
echo "Repository:       $REPO_ROOT"
echo "Results log:      $RESULT_FILE"
echo "Git revision:     $(git rev-parse --short HEAD 2>/dev/null || echo unknown)"

section "1. Architecture comparison"
cat <<'ARCHITECTURE'
Existing socket path
  App -> NSB daemon -> Simulator -> NSB daemon -> App
         configuration + data routing

Existing RabbitMQ path
  App -> RabbitMQ queues -> Simulator -> RabbitMQ queues -> App
         NSB daemon supplies configuration only

Kafka Phase 1 path
                         INIT / PING
  App <-> Kafka config topics <-> NSB Kafka daemon

  App -> Kafka ingress -> Simulator -> Kafka egress -> App
         partitioned and durable broker records

Optional Redis payload path
  Payload bytes -> Redis
  Routing metadata + Redis key -> Kafka
ARCHITECTURE

echo "A payload is the application data being transported."
echo "Examples include a packet, simulation event, serialized object, or file block."
echo "This demo uses deterministic bytes so size and SHA-256 can prove exact delivery."

section "2. Preflight checks"

command -v docker >/dev/null 2>&1 || fail "Docker is not installed or is not on PATH."
docker info >/dev/null 2>&1 || fail "Docker Desktop is not running."
[[ -x "$VENV_PYTHON" ]] || fail "Missing .venv. Create the repository Python 3.12 environment first."

if [[ ! -f "$REPO_ROOT/python/proto/nsb_pb2.py" ]]; then
    command -v protoc >/dev/null 2>&1 || fail "Generated Protobuf binding is missing and protoc is unavailable."
    mkdir -p "$REPO_ROOT/python/proto"
    protoc \
        --proto_path="$REPO_ROOT/proto" \
        --python_out="$REPO_ROOT/python/proto" \
        "$REPO_ROOT/proto/nsb.proto"
fi

export PYTHONPATH="$REPO_ROOT:$REPO_ROOT/python${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

PYTHON_VERSION="$("$VENV_PYTHON" --version 2>&1)"
PROTOBUF_VERSION="$("$VENV_PYTHON" -c 'import google.protobuf; print(google.protobuf.__version__)')"
PROTO_FILE="$("$VENV_PYTHON" -c 'import proto.nsb_pb2; print(proto.nsb_pb2.__file__)')"

echo "Python:           $PYTHON_VERSION"
echo "Protobuf runtime: $PROTOBUF_VERSION"
echo "Generated module: $PROTO_FILE"
pass "Python and Protobuf imports"

section "3. Start Kafka and Redis"

echo "Starting the local broker services..."
if ! docker compose -f "$COMPOSE_FILE" --profile redis up -d --wait \
    >/dev/null 2>&1; then
    docker compose -f "$COMPOSE_FILE" --profile redis ps
    docker compose -f "$COMPOSE_FILE" --profile redis logs --tail 80
    fail "Kafka and Redis did not become healthy."
fi
STACK_STARTED=1

docker compose -f "$COMPOSE_FILE" --profile redis ps
docker exec nsb-kafka \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 \
    --list >/dev/null
REDIS_PING="$(docker exec nsb-kafka-redis redis-cli ping)"
[[ "$REDIS_PING" == "PONG" ]] || fail "Redis health check did not return PONG."
pass "Kafka broker health"
pass "Redis health"

REDIS_DB=""
for candidate in 15 14 13 12 11 10; do
    key_count="$(docker exec nsb-kafka-redis redis-cli -n "$candidate" dbsize | tr -d '\r')"
    if [[ "$key_count" == "0" ]]; then
        REDIS_DB="$candidate"
        break
    fi
done
[[ -n "$REDIS_DB" ]] || fail "Redis databases 10-15 are not empty; the demo will not delete existing data."
echo "Demo Redis DB:    $REDIS_DB (verified empty)"

DEMO_ID="$(date +%s)-$$"
INLINE_PREFIX="meeting-inline-$DEMO_ID"
REDIS_PREFIX="meeting-redis-$DEMO_ID"

section "4. Demo A — payload bytes stored directly in Kafka"

"$VENV_PYTHON" -m kafka.demo \
    --topic-prefix "$INLINE_PREFIX" \
    --payload-size 262144
pass "Inline Kafka round trip"

section "5. Demo B — payload offloaded to Redis"

"$VENV_PYTHON" -m kafka.demo \
    --topic-prefix "$REDIS_PREFIX" \
    --redis \
    --redis-db "$REDIS_DB" \
    --payload-size 262144
pass "Redis-backed Kafka round trip"

REDIS_KEYS_LEFT="$(docker exec nsb-kafka-redis redis-cli -n "$REDIS_DB" dbsize | tr -d '\r')"
[[ "$REDIS_KEYS_LEFT" == "0" ]] || fail "Redis database has $REDIS_KEYS_LEFT key(s) after the demo."
pass "Redis successful-path cleanup"

echo
echo "Kafka ingress offsets for the Redis run:"
docker exec nsb-kafka \
    /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 \
    --topic "$REDIS_PREFIX.ingress"

section "6. Automated verification"

"$VENV_PYTHON" -m pytest -q kafka/tests/test_kafka_unit.py
pass "7 broker-free unit tests"

NSB_KAFKA_INTEGRATION=1 \
NSB_KAFKA_REDIS=1 \
NSB_REDIS_DB="$REDIS_DB" \
NSB_KAFKA_BOOTSTRAP_SERVERS=localhost:9092 \
"$VENV_PYTHON" -m pytest -q kafka/tests/test_kafka_integration.py
pass "7 live Kafka/Redis tests"

section "7. What these results prove"
cat <<'RESULTS'
  Control plane
    PASS  Kafka daemon answered INIT and PING for app and simulator clients.

  Inline data plane
    PASS  A 256 KiB payload completed app -> simulator -> app through Kafka.

  Redis data plane
    PASS  Kafka carried Redis references while Redis held the payload bytes.
    PASS  Both Redis keys were removed after successful checkout.

  Message integrity
    PASS  Payload byte count and SHA-256 matched after the round trip.
    PASS  Partition key and message ID stayed unchanged.

  Reliability behavior
    PASS  Per-key ordering, DLQ routing, and Kafka restart redelivery are tested.
RESULTS

echo
echo "Important boundary: the Kafka daemon is the Phase 1 control-plane service."
echo "Kafka itself routes the data records. This does not claim C++ Kafka parity"
echo "or crash-safe Redis redelivery; those remain later-phase work."

section "8. Cleanup and final result"

docker compose -f "$COMPOSE_FILE" --profile redis down >/dev/null 2>&1
STACK_STARTED=0
pass "Demo infrastructure stopped"

echo
echo "RESULT: PASS — Kafka Phase 1 and optional Redis offloading are demo-ready."
echo "Saved output: $RESULT_FILE"
