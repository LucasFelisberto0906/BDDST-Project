#!/usr/bin/env bash
source "$(dirname "$0")/local_common.sh"
# Avoid overlapping jobs that use the same Spark checkpoints.
if pgrep -f 'python(3([.][0-9]+)?)? -m src[.]stream_layer[.](stream_job|producers[.])' >/dev/null; then
    fail "Stop continuous streaming processes before running the one-shot pipeline."
fi
bash infrastructure/docker/run_local_streaming.sh
