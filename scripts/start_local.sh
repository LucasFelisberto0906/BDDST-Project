#!/usr/bin/env bash
source "$(dirname "$0")/local_common.sh"
lock_lifecycle

mode="${1:---dashboard}"
[[ "$mode" == --dashboard || "$mode" == --full ]] ||
    fail "Usage: bash scripts/start_local.sh [--dashboard|--full]"
docker inspect -f '{{.State.Running}}' "$KAFKA_CONTAINER" 2>/dev/null | grep -qx true ||
    fail "Kafka is stopped. Run scripts/setup_local.sh."
kube get svc phoenix-queryserver >/dev/null ||
    fail "Phoenix is unavailable. Run scripts/setup_local.sh."
[[ -x "$ROOT/.venv/bin/python" ]] || fail "Run scripts/setup_local.sh."

# Refuse to start duplicates of services launched manually.
for pair in phoenix:8765 rest:8000 dashboard:8050; do
    name="${pair%:*}"; port="${pair#*:}"
    if port_listening "$port" && ! managed_pid "$name" >/dev/null; then
        fail "Port $port already occupied by an unmanaged process. Stop the existing service first."
    fi
done
for pair in inference:src.ml_layer.inference.consumer live-forecast:src.ml_layer.inference.live_producer dmi:src.stream_layer.producers.dmi weather:src.stream_layer.stream_job; do
    name="${pair%%:*}"; module="${pair#*:}"
    if ! managed_pid "$name" >/dev/null && pgrep -f "python(3([.][0-9]+)?)? -m ${module//./[.]}" >/dev/null; then
        fail "Unmanaged $module already running. Stop it first."
    fi
done
if [[ "$mode" == --full ]]; then
    for dataset in prices realtime; do
        if ! managed_pid "energinet-$dataset" >/dev/null &&
            pgrep -f "python(3([.][0-9]+)?)? -m src[.]stream_layer[.]producers[.]energinet --dataset $dataset" >/dev/null; then
            fail "Unmanaged Energinet $dataset producer already running."
        fi
    done
fi

start_service phoenix kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward --address 127.0.0.1 svc/phoenix-queryserver 8765:8765
wait_port phoenix 8765
start_service rest uv run --locked python -m src.serving_layer.rest_service.main
wait_http rest http://127.0.0.1:8000/
start_service dashboard uv run --locked python -m src.serving_layer.plotly.main
wait_http dashboard http://127.0.0.1:8050/
start_service inference uv run --locked python -m src.ml_layer.inference.consumer
start_service weather uv run --locked python -m src.stream_layer.stream_job --dataset weather --mode process
start_service dmi uv run --locked python -m src.stream_layer.producers.dmi
start_service live-forecast uv run --locked python -m src.ml_layer.inference.live_producer

if [[ "$mode" == --full ]]; then
    start_service energinet-prices uv run --locked python -m src.stream_layer.producers.energinet --dataset prices
    start_service energinet-realtime uv run --locked python -m src.stream_layer.producers.energinet --dataset realtime
    start_service streaming-extra bash scripts/streaming_extra_local.sh
fi

echo "Dashboard: http://127.0.0.1:8050"
echo "REST API:  http://127.0.0.1:8000/docs"
echo "Logs: $STATE_DIR/logs"
echo "Weather and forecasts may take time to arrive; run scripts/status_local.sh."
