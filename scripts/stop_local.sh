#!/usr/bin/env bash
source "$(dirname "$0")/local_common.sh"
lock_lifecycle
[[ $# == 0 || ( $# == 1 && "$1" == --infrastructure ) ]] ||
    fail "Usage: bash scripts/stop_local.sh [--infrastructure]"
failed=0
for name in dmi energinet-prices energinet-realtime live-forecast streaming-extra weather inference dashboard rest phoenix; do
    stop_service "$name" || failed=1
done
if [[ "$failed" == 1 ]]; then
    fail "Some processes are still stopping. Inspect logs/processes before stopping infrastructure."
fi
if [[ "${1:-}" == --infrastructure ]]; then
    for port in 8765 8000 8050; do
        ! port_listening "$port" || fail "Port $port is still in use; stop unmanaged services first."
    done
    if pgrep -f 'python(3([.][0-9]+)?)? -m src[.](stream_layer[.]|ml_layer[.]inference[.]|ml_layer[.]storage[.]archive_predictions)' >/dev/null; then
        fail "Unmanaged project jobs still running. Stop them before infrastructure."
    fi
    minikube stop -p "$CONTEXT"
    if [[ "$(docker inspect -f '{{.State.Running}}' "$KAFKA_CONTAINER" 2>/dev/null || true)" == true ]]; then
        docker stop "$KAFKA_CONTAINER"
    fi
fi
echo "Stopped managed services. No data, checkpoints or containers were deleted."
