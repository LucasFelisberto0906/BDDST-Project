#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="${1:-${K8S_NAMESPACE:-}}"

: "${NAMESPACE:?Provide a namespace or set K8S_NAMESPACE}"

# Navigate to the project root
cd "$(dirname "$0")/../.."

echo "=========================================="
echo "Danish Electricity Intelligence"
echo "Historical Batch Pipeline"
echo "=========================================="

echo ""
echo "[1/5] Ingesting historical API data..."

uv run --locked python -m src.batch_layer.historical_ingestion

echo ""
echo "[2/5] Uploading raw data to HDFS..."

bash infrastructure/kubernetes/upload_historical.sh "$NAMESPACE"

echo ""
echo "[3/5] Processing historical data with Spark..."

bash infrastructure/kubernetes/submit_spark.sh \
    src/batch_layer/historical_processing.py \
    "$NAMESPACE"

echo ""
echo "[4/5] Validating processed dataset..."

bash infrastructure/kubernetes/submit_spark.sh \
    src/batch_layer/validate_historical.py \
    "$NAMESPACE"

echo ""
echo "[5/5] Loading validated historical data into Phoenix..."

bash infrastructure/kubernetes/load_historical_serving.sh "$NAMESPACE"

echo ""
echo "=========================================="
echo "Historical batch pipeline completed."
echo "=========================================="