#!/usr/bin/env bash
# Process the remaining streams and archive each processed topic sequentially.
# Keep the continuous weather query separate; don't share its processing checkpoint.
source "$(dirname "$0")/local_common.sh"
interval="${STREAM_EXTRA_INTERVAL:-300}"
[[ "$interval" =~ ^[0-9]+$ && "$interval" -ge 30 ]] || fail "STREAM_EXTRA_INTERVAL must be >=30 seconds."
trap 'exit 0' TERM INT
run_job() {
    local dataset="$1" mode="$2"
    echo "[$(date -Is)] $mode $dataset"
    if ! uv run --locked python -m src.stream_layer.stream_job --dataset "$dataset" --mode "$mode" --once; then
        echo "ERROR: $mode $dataset failed; retrying next cycle." >&2
    fi
}
while true; do
    for dataset in prices realtime; do run_job "$dataset" process; done
    for dataset in weather prices realtime; do run_job "$dataset" archive; done
    sleep "$interval"
done
