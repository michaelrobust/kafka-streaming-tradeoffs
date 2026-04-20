#!/bin/zsh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
SAFE_ROOT="${SAFE_ROOT:-$REPO_ROOT/.runtime/kafka-local}"
KAFKA_DIR="${KAFKA_DIR:-$SAFE_ROOT/kafka_2.13-3.9.2}"
TOPIC="${1:-kafka_demo}"
PARTITIONS="${2:-3}"

if [ ! -d "$KAFKA_DIR" ]; then
  echo "Kafka directory not found: $KAFKA_DIR"
  echo "Set KAFKA_DIR to your extracted Kafka installation before running this script."
  exit 1
fi

"$KAFKA_DIR/bin/kafka-topics.sh" \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic "$TOPIC" \
  --partitions "$PARTITIONS" \
  --replication-factor 1

"$KAFKA_DIR/bin/kafka-topics.sh" \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic "$TOPIC"
