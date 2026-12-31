#!/usr/bin/env bash
# Resume and validate the already provisioned local infrastructure.
# This intentionally does not delete/recreate clusters, databases or Kafka.
source "$(dirname "$0")/local_common.sh"
for command in docker minikube kubectl uv curl ss setsid flock java javac; do
    command -v "$command" >/dev/null || fail "Install $command before running setup."
done
docker info >/dev/null 2>&1 || fail "Start Docker Desktop/Engine first."
if ! minikube status -p "$CONTEXT" >/dev/null 2>&1; then
    # Only resume a known profile, never create a new cluster implicitly.
    kubectl config get-contexts "$CONTEXT" -o name | grep -qx "$CONTEXT" ||
        fail "Provision the $CONTEXT Minikube profile first."
    minikube start -p "$CONTEXT"
fi

docker inspect "$KAFKA_CONTAINER" >/dev/null 2>&1 ||
    fail "Provision the existing apache/kafka:3.9.1 container named $KAFKA_CONTAINER first."
if [[ "$(docker inspect -f '{{.State.Running}}' "$KAFKA_CONTAINER")" != true ]]; then
    docker start "$KAFKA_CONTAINER"
fi

echo "Synchronizing locked Python environment..."
uv sync --locked
uv run --locked python -c "import fastapi, uvicorn, phoenixdb, pyspark, kafka, dash, pyarrow; print('Python dependencies OK')"

echo "Checking local Kubernetes services..."
for service in namenode phoenix-queryserver spark-master-svc; do
    kube get svc "$service" >/dev/null ||
        fail "Local infrastructure is incomplete: service $service not found."
done
for workload in statefulset/namenode statefulset/datanode statefulset/zookeeper statefulset/hbase-master statefulset/hbase-regionserver deployment/phoenix-queryserver statefulset/spark-master statefulset/spark-worker; do
    kube rollout status "$workload" --timeout=180s
done
kube get pod hdfs-cli >/dev/null
kube wait --for=condition=Ready pod/hdfs-cli --timeout=120s

echo "Waiting for Kafka..."
ready=false
for _ in {1..30}; do
    if timeout 8 docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
        ready=true
        break
    fi
    sleep 2
done
[[ "$ready" == true ]] || fail "Kafka did not become ready."
bash infrastructure/docker/create_local_streaming_topics.sh
echo "Setup complete (existing infrastructure and data preserved)."
echo "Next: bash scripts/start_local.sh"
