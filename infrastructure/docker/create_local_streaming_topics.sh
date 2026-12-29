#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

KAFKA_CONTAINER="${KAFKA_CONTAINER:-bddst-kafka}"
KAFKA_INTERNAL_BROKER="${KAFKA_INTERNAL_BROKER:-localhost:9092}"

CONFIG_VALUES=$(uv run --locked python - <<'PY'
import tomllib

with open("config/kafka/streaming.toml", "rb") as file:
    config = tomllib.load(file)

defaults = config["topic_defaults"]

print(defaults["partitions"])
print(defaults["retention_ms"])
print(defaults["cleanup_policy"])

topics = dict.fromkeys([
    *config["topics"].values(),
    *config["processed_topics"].values()
])

for topic in topics:
    print(topic)
PY
)

mapfile -t CONFIG <<< "$CONFIG_VALUES"

PARTITIONS="${CONFIG[0]}"
RETENTION_MS="${CONFIG[1]}"
CLEANUP_POLICY="${CONFIG[2]}"
TOPICS=("${CONFIG[@]:3}")

for TOPIC in "${TOPICS[@]}"; do

    docker exec "$KAFKA_CONTAINER" \
        /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server "$KAFKA_INTERNAL_BROKER" \
        --create \
        --if-not-exists \
        --topic "$TOPIC" \
        --partitions "$PARTITIONS" \
        --replication-factor 1 \
        --config "retention.ms=$RETENTION_MS" \
        --config "cleanup.policy=$CLEANUP_POLICY"

done

echo "Local streaming topics ready."