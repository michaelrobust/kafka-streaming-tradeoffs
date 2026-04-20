#!/bin/zsh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
SAFE_ROOT="${SAFE_ROOT:-$REPO_ROOT/.runtime/kafka-local}"
KAFKA_DIR="${KAFKA_DIR:-$SAFE_ROOT/kafka_2.13-3.9.2}"
LOG_DIR="$SAFE_ROOT/runtime"

mkdir -p "$LOG_DIR"

if [ ! -d "$KAFKA_DIR" ]; then
  echo "Kafka directory not found: $KAFKA_DIR"
  echo "Set KAFKA_DIR to your extracted Kafka installation before running this script."
  exit 1
fi

if [ ! -f "$LOG_DIR/cluster.id" ]; then
  "$KAFKA_DIR/bin/kafka-storage.sh" random-uuid > "$LOG_DIR/cluster.id"
fi

CLUSTER_ID="$(cat "$LOG_DIR/cluster.id")"

cat > "$LOG_DIR/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
inter.broker.listener.name=PLAINTEXT
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=$LOG_DIR/data
num.partitions=3
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
EOF

if [ ! -d "$LOG_DIR/data/meta.properties" ] && [ ! -f "$LOG_DIR/data/meta.properties" ]; then
  mkdir -p "$LOG_DIR/data"
  "$KAFKA_DIR/bin/kafka-storage.sh" format -t "$CLUSTER_ID" -c "$LOG_DIR/server.properties"
fi

exec "$KAFKA_DIR/bin/kafka-server-start.sh" "$LOG_DIR/server.properties"
