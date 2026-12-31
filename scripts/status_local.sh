#!/usr/bin/env bash
source "$(dirname "$0")/local_common.sh"
echo "=== Managed services ==="
for name in phoenix rest dashboard inference weather dmi live-forecast energinet-prices energinet-realtime streaming-extra; do
    if pid="$(managed_pid "$name")"; then
        printf '%-22s RUNNING (%s)\n' "$name" "$pid"
    else
        printf '%-22s STOPPED / UNMANAGED\n' "$name"
    fi
done
echo
echo "=== Local infrastructure ==="
docker ps --filter "name=^/bddst-kafka$" --format '{{.Names}} {{.Status}}' || true
kube get pods || true
echo
echo "=== Kafka topic end offsets (not consumer lag) ==="
timeout 15 docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --time -1 2>/dev/null |
    grep -v '^__consumer_offsets:' || true
echo
echo "=== HTTP and most recent live data ==="
for pair in "REST:http://127.0.0.1:8000/" "Dashboard:http://127.0.0.1:8050/"; do
    name="${pair%%:*}"; url="${pair#*:}"
    if curl -fsS --max-time 5 "$url" >/dev/null 2>&1; then
        echo "$name: HTTP OK"
    else
        echo "$name: unavailable"
    fi
done
for endpoint in weather predictions; do
    echo "--- $endpoint ---"
    if response="$(curl -fsS --max-time 5 "http://127.0.0.1:8000/$endpoint")"; then
        printf '%s\n' "$response" | python3 -m json.tool || true
    else
        echo "Unavailable"
    fi
done
echo "Logs: $STATE_DIR/logs"
