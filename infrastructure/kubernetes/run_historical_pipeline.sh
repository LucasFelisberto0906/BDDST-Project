#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="${1:-nuram26-personal}"

# Navigate to the project root
cd "$(dirname "$0")/../.."

echo "=========================================="
echo "Danish Electricity Intelligence"
echo "Historical Batch Pipeline"
echo "=========================================="

echo ""
echo "[1/4] Ingesting historical API data..."

uv run --locked python src/batch_layer/historical_ingestion.py

echo ""
echo "[2/4] Uploading raw data to HDFS..."

bash infrastructure/kubernetes/upload_historical.sh "$NAMESPACE"

echo ""
echo "[3/4] Processing historical data with Spark..."

bash infrastructure/kubernetes/submit_spark.sh \
    src/batch_layer/historical_processing.py \
    "$NAMESPACE"

echo ""
echo "[4/4] Validating processed dataset..."

bash infrastructure/kubernetes/submit_spark.sh \
    src/batch_layer/validate_historical.py \
    "$NAMESPACE"

echo ""
echo "=========================================="
echo "Historical batch pipeline completed."
echo "=========================================="