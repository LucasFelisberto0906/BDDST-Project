#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="${1:-${K8S_NAMESPACE:-}}"

: "${NAMESPACE:?Provide a namespace or set K8S_NAMESPACE}"

LOCAL_DIR="${RAW_DIR:-data/raw/historical}"
HDFS_BASE="/data/danish-electricity-intelligence"
HDFS_RAW="$HDFS_BASE/raw/historical"

export MSYS_NO_PATHCONV=1

if [[ ! -d "$LOCAL_DIR" ]]; then
    echo "Error: Historical data directory not found."
    exit 1
fi

echo "Creating HDFS directories..."

kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    hdfs dfs -mkdir -p "$HDFS_RAW" "$HDFS_BASE/processed"

kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    hdfs dfs -chown spark "$HDFS_BASE/processed"

TEMP_DIR=$(kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    mktemp -d /tmp/historical-upload.XXXXXX)

echo "Uploading raw JSON files..."

for FILE in "$LOCAL_DIR"/*.json
do
    FILENAME=$(basename "$FILE")

    kubectl cp "$FILE" \
        "$NAMESPACE/hdfs-cli:$TEMP_DIR/$FILENAME" \
        -c hadoop

    kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
        hdfs dfs -put -f "$TEMP_DIR/$FILENAME" \
        "$HDFS_RAW/$FILENAME"
done

echo "Removing temporary files..."

kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    rm -rf "$TEMP_DIR"

echo "Verifying uploaded files..."

kubectl exec -n "$NAMESPACE" hdfs-cli -c hadoop -- \
    hdfs dfs -ls -h "$HDFS_RAW"

echo "Historical data upload completed successfully."