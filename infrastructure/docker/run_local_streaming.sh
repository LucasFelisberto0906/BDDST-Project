#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")/../.."

export KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$PWD/.venv/bin/python}"

export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---master local[2] --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 pyspark-shell}"

: "${STREAM_CHECKPOINT_ROOT:?Set STREAM_CHECKPOINT_ROOT}"
: "${STREAM_ARCHIVE_ROOT:?Set STREAM_ARCHIVE_ROOT}"

echo "=========================================="
echo "Danish Electricity Intelligence"
echo "Local Streaming Pipeline"
echo "=========================================="

echo "[1/3] Producing API events..."

uv run --locked python -m src.stream_layer.producers.dmi \
    --once

uv run --locked python -m src.stream_layer.producers.energinet \
    --dataset prices --once

uv run --locked python -m src.stream_layer.producers.energinet \
    --dataset realtime --once

echo "[2/3] Processing Kafka streams..."

for dataset in weather prices realtime; do

    uv run --locked python -m src.stream_layer.stream_job \
        --dataset "$dataset" \
        --mode process \
        --once

done

echo "[3/3] Archiving processed events..."

for dataset in weather prices realtime; do

    uv run --locked python -m src.stream_layer.stream_job \
        --dataset "$dataset" \
        --mode archive \
        --once

done

echo "Local streaming pipeline completed."