set -euo pipefail

: "${K8S_CONTEXT:?Set K8S_CONTEXT}"
: "${K8S_NAMESPACE:?Set K8S_NAMESPACE}"
: "${KAFKA_POD:?Set KAFKA_POD}"
: "${KAFKA_BOOTSTRAP_SERVERS:?Set KAFKA_BOOTSTRAP_SERVERS}"
: "${KAFKA_REPLICATION_FACTOR:?Set KAFKA_REPLICATION_FACTOR}"

KAFKA_TOPICS_BIN="${KAFKA_TOPICS_BIN:-kafka-topics.sh}"

cd "$(dirname "$0")/../.."

CONFIG_VALUES=$(uv run --locked python - <<'PY'
import tomllib
import os

with open("config/kafka/streaming.toml", "rb") as file:
    config = tomllib.load(file)

defaults = config["topic_defaults"]

print(defaults["partitions"])
print(defaults["retention_ms"])
print(defaults["cleanup_policy"])

topics = dict.fromkeys([
    *config["topics"].values(),
    *config["processed_topics"].values(),
    os.getenv("ML_INPUT_TOPIC", config["ml_topics"]["input"]),
    os.getenv("ML_OUTPUT_TOPIC", config["ml_topics"]["output"]),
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

kafka_topics() {
    kubectl \
        --context="$K8S_CONTEXT" \
        -n "$K8S_NAMESPACE" \
        exec "$KAFKA_POD" -- \
        "$KAFKA_TOPICS_BIN" \
        --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
        "$@"
}

for TOPIC in "${TOPICS[@]}"; do

    echo "Creating topic: $TOPIC"

    kafka_topics \
        --create \
        --if-not-exists \
        --topic "$TOPIC" \
        --partitions "$PARTITIONS" \
        --replication-factor "$KAFKA_REPLICATION_FACTOR" \
        --config "retention.ms=$RETENTION_MS" \
        --config "cleanup.policy=$CLEANUP_POLICY"

    kafka_topics \
        --describe \
        --topic "$TOPIC"

done

echo "Kafka topic management completed."