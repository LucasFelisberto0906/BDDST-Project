#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="${1:?Usage: load_historical_serving.sh <namespace> [limit]}"
LIMIT="${2:-0}"

cd "$(dirname "$0")/../.."

export MSYS_NO_PATHCONV=1

POD="hbase-master-0"
SOURCE_DIR="src/serving_layer"
HDFS_BASE="/data/danish-electricity-intelligence/processed"
LOCAL_DIR="$(mktemp -d)"
REMOTE_DIR=""
SERVING_DIR=""

cleanup() {
    if [[ -n "$REMOTE_DIR" ]]; then
        kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
            rm -rf -- "$REMOTE_DIR" || true
    fi
    if [[ -n "$SERVING_DIR" ]]; then
        kubectl exec -n "$NAMESPACE" "$POD" -- \
            rm -rf -- "$SERVING_DIR" || true
    fi
    rm -rf -- "$LOCAL_DIR"
}
trap cleanup EXIT

CLIENT_JAR="/tmp/phoenix-queryserver-client-6.0.0.jar"

CLIENT_URL="https://repo.maven.apache.org/maven2/org/apache/phoenix/phoenix-queryserver-client/6.0.0/phoenix-queryserver-client-6.0.0.jar"

echo "Downloading processed Parquet from HDFS..."
REMOTE_DIR="$(kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    mktemp -d /tmp/bddst-serving.XXXXXX)"
# Refuse to load incomplete Spark writes.
for dataset in prices production weather historical; do
    kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
        hdfs dfs -test -e "$HDFS_BASE/$dataset/_SUCCESS"
done
kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    hdfs dfs -get "$HDFS_BASE/prices" "$HDFS_BASE/production" \
    "$HDFS_BASE/historical" "$REMOTE_DIR"
mkdir -p "$LOCAL_DIR/parquet" "$LOCAL_DIR/csv" "$LOCAL_DIR/classes"
for dataset in prices production historical; do
    kubectl cp -c hadoop "$NAMESPACE/hdfs-cli:$REMOTE_DIR/$dataset" \
        "$LOCAL_DIR/parquet/$dataset"
done

echo "Preparing historical CSV files from processed Parquet..."
uv run --locked python "$SOURCE_DIR/prepare_historical_data.py" \
    --input-dir "$LOCAL_DIR/parquet" --output-dir "$LOCAL_DIR/csv"

echo "Compiling Java loader..."
javac --release 11 -d "$LOCAL_DIR/classes" "$SOURCE_DIR/HistoricalDataLoader.java"

echo "Checking Phoenix JDBC driver..."
kubectl exec -n "$NAMESPACE" "$POD" -- sh -ec \
    "test -s '$CLIENT_JAR' || curl -fL --retry 3 --max-time 120 '$CLIENT_URL' -o '$CLIENT_JAR'"

echo "Transferring Java loader and historical CSV files..."
SERVING_DIR="$(kubectl exec -n "$NAMESPACE" "$POD" -- \
    mktemp -d /tmp/bddst-serving.XXXXXX)"
CLASSPATH="${SERVING_DIR}:${CLIENT_JAR}:/stackable/phoenix/lib/*"
kubectl cp "$LOCAL_DIR/classes/HistoricalDataLoader.class" \
    "$NAMESPACE/$POD:$SERVING_DIR/HistoricalDataLoader.class"

for csv in energinet_prices energinet_production energy_weather; do
    kubectl cp "$LOCAL_DIR/csv/$csv.csv" \
        "$NAMESPACE/$POD:$SERVING_DIR/$csv.csv"
done

echo "Loading historical data into Phoenix..."
kubectl exec -n "$NAMESPACE" "$POD" -- \
    java -cp "$CLASSPATH" HistoricalDataLoader \
    "$SERVING_DIR/energinet_prices.csv" \
    "$SERVING_DIR/energinet_production.csv" \
    "$SERVING_DIR/energy_weather.csv" \
    "$LIMIT"

echo "Historical serving layer loading completed."