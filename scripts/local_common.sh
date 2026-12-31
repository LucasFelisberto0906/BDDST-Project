#!/usr/bin/env bash
# Shared configuration and process management for Linux/WSL.
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
CONTEXT="bddst-local"
NAMESPACE="bddst-local"
KAFKA_CONTAINER="bddst-kafka"

# Keep runtime state outside the repository; separate state for each checkout.
STATE_KEY="$(printf '%s' "$ROOT" | sha256sum | cut -c1-12)"
STATE_DIR="${XDG_STATE_HOME:-$HOME/.local/state}/bddst/$STATE_KEY"
mkdir -p "$STATE_DIR/logs" "$STATE_DIR/pids"

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_CONTAINER
export KAFKA_INTERNAL_BROKER=localhost:9092
export PHOENIX_URL=http://localhost:8765/
export SPARK_LOCAL_IP="${SPARK_LOCAL_IP:-127.0.0.1}"
export PYSPARK_PYTHON="$ROOT/.venv/bin/python"
export PYSPARK_SUBMIT_ARGS="${PYSPARK_SUBMIT_ARGS:---master local[2] --driver-memory 1g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 pyspark-shell}"
export STREAM_CHECKPOINT_ROOT="${STREAM_CHECKPOINT_ROOT:-$ROOT/data/checkpoints/streaming}"
export STREAM_ARCHIVE_ROOT="${STREAM_ARCHIVE_ROOT:-$ROOT/data/processed/streaming}"
export PYTHONUNBUFFERED=1

kube() { kubectl --context "$CONTEXT" -n "$NAMESPACE" "$@"; }

fail() { echo "ERROR: $*" >&2; exit 1; }
log_path() { printf '%s/logs/%s.log\n' "$STATE_DIR" "$1"; }
pid_path() { printf '%s/pids/%s.pid\n' "$STATE_DIR" "$1"; }

# Linux process start time prevents signalling a reused numeric PID.
proc_token() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ && -r "/proc/$pid/stat" ]] || return 1
    sed 's/^.*) //' "/proc/$pid/stat" 2>/dev/null | awk '$1 != "Z" {print $20}'
}
managed_pid() {
    local file pid token actual group
    file="$(pid_path "$1")"
    [[ -s "$file" ]] || return 1
    read -r pid token < "$file" || return 1
    [[ "$pid" =~ ^[0-9]+$ && "$token" =~ ^[0-9]+$ ]] || return 1
    actual="$(proc_token "$pid")" || return 1
    [[ "$actual" == "$token" ]] || return 1
    group="$(ps -o pgid= -p "$pid" | tr -d '[:space:]')" || return 1
    [[ "$group" == "$pid" ]] || return 1
    printf '%s\n' "$pid"
}
lock_lifecycle() {
    exec 9>"$STATE_DIR/lifecycle.lock"
    flock -n 9 || fail "Another start/stop operation is running."
}
port_listening() { ss -H -ltn "sport = :$1" | grep -q .; }
start_service() {
    local name="$1" pid token
    shift
    if pid="$(managed_pid "$name")"; then
        echo "ALREADY RUNNING $name ($pid)"
        return
    fi
    # A separate session allows stopping the uv wrapper and its children
    # without signalling the user's terminal or unrelated applications.
    nohup setsid "$@" > "$(log_path "$name")" 2>&1 < /dev/null 9>&- &
    pid=$!
    for _ in {1..20}; do
        token="$(proc_token "$pid")" || token=""
        if [[ -n "$token" && "$(ps -o pgid= -p "$pid" | tr -d '[:space:]')" == "$pid" ]]; then
            printf '%s %s\n' "$pid" "$token" > "$(pid_path "$name")"
            break
        fi
        sleep 0.1
    done
    sleep 1
    managed_pid "$name" >/dev/null || fail "$name failed to start. See $(log_path "$name")"
    echo "STARTED $name ($pid)"
}
stop_service() {
    local name="$1" pid
    if ! pid="$(managed_pid "$name")"; then
        echo "NOT RUNNING $name (or not owned by these scripts)"
        return 0
    fi
    kill -TERM -- "-$pid" 2>/dev/null || true
    for _ in {1..20}; do
        if ! kill -0 -- "-$pid" 2>/dev/null; then
            rm -f -- "$(pid_path "$name")"
            echo "STOPPED $name"
            return 0
        fi
        # A terminated process can remain a zombie briefly in WSL.
        if ! ps -eo pgid=,stat= | awk -v p="$pid" '$1==p && $2 !~ /^Z/ {found=1} END{exit !found}'; then
            rm -f -- "$(pid_path "$name")"
            echo "STOPPED $name"
            return 0
        fi
        sleep 1
    done
    echo "WARNING: $name did not stop completely. Inspect process group $pid." >&2
    return 1
}
wait_port() {
    local name="$1" port="$2"
    for _ in {1..30}; do
        managed_pid "$name" >/dev/null || fail "$name exited; see $(log_path "$name")"
        if port_listening "$port"; then return 0; fi
        sleep 1
    done
    fail "$name did not listen on port $port. See $(log_path "$name")"
}
wait_http() {
    local name="$1" url="$2"
    for _ in {1..30}; do
        managed_pid "$name" >/dev/null || fail "$name exited; see $(log_path "$name")"
        if curl -fsS --max-time 2 "$url" >/dev/null 2>&1; then return 0; fi
        sleep 1
    done
    fail "$name did not respond at $url. See $(log_path "$name")"
}
