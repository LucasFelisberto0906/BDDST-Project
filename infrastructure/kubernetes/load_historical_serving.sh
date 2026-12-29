#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="${1:?Usage: load_historical_serving.sh <namespace> [limit]}"
LIMIT="${2:-0}"

cd "$(dirname "$0")/../.."

export MSYS_NO_PATHCONV=1

POD="hbase-master-0"
SOURCE_DIR="src/serving_layer"
CSV_DIR="data/processed/serving"

CLIENT_JAR="/tmp/phoenix-queryserver-client-6.0.0.jar"

CLIENT_URL="https://repo.maven.apache.org/maven2/org/apache/phoenix/phoenix-queryserver-client/6.0.0/phoenix-queryserver-client-6.0.0.jar"

CLASSPATH="/tmp:${CLIENT_JAR}:/stackable/phoenix/lib/*"

echo "Preparing historical CSV files..."
uv run --locked python "$SOURCE_DIR/prepare_historical_data.py"

echo "Compiling Java loader..."
javac --release 11 "$SOURCE_DIR/HistoricalDataLoader.java"

echo "Checking Phoenix JDBC driver..."
kubectl exec -n "$NAMESPACE" "$POD" -- sh -ec \
    "test -s '$CLIENT_JAR' || curl -fL --retry 3 --max-time 120 '$CLIENT_URL' -o '$CLIENT_JAR'"

echo "Transferring Java loader..."
kubectl cp "$SOURCE_DIR/HistoricalDataLoader.class" \
    "$NAMESPACE/$POD:/tmp/HistoricalDataLoader.class"

echo "Preparing temporary directory..."
kubectl exec -n "$NAMESPACE" "$POD" -- mkdir -p /tmp/serving

echo "Transferring historical CSV files..."
kubectl cp "$CSV_DIR/energinet_prices.csv" \
    "$NAMESPACE/$POD:/tmp/serving/energinet_prices.csv"

kubectl cp "$CSV_DIR/energinet_production.csv" \
    "$NAMESPACE/$POD:/tmp/serving/energinet_production.csv"

echo "Loading historical data into Phoenix..."
kubectl exec -n "$NAMESPACE" "$POD" -- \
    java -cp "$CLASSPATH" HistoricalDataLoader \
    /tmp/serving/energinet_prices.csv \
    /tmp/serving/energinet_production.csv \
    "$LIMIT"

echo "Historical serving layer loading completed."