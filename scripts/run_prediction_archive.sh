#!/usr/bin/env bash
source "$(dirname "$0")/local_common.sh"
if pgrep -f 'python(3([.][0-9]+)?)? -m src[.]ml_layer[.]storage[.]archive_predictions' >/dev/null; then
    fail "Prediction archive already running."
fi
# Foreground, stop with Ctrl+C; avoid an additional JVM on a memory-limited host.
exec uv run --locked python -m src.ml_layer.storage.archive_predictions
