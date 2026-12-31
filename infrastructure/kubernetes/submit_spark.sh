#!/usr/bin/env bash

set -euo pipefail

SCRIPT="${1:?Usage: submit_spark.sh <python-script> [namespace]}"

NAMESPACE="${2:-${K8S_NAMESPACE:-}}"

: "${NAMESPACE:?Provide a namespace or set K8S_NAMESPACE}"

export MSYS_NO_PATHCONV=1

if [[ ! -f "$SCRIPT" ]]; then
    echo "Error: Script not found: $SCRIPT"
    exit 1
fi

FILENAME=$(basename "$SCRIPT")

echo "Preparing Spark environment..."

bash "$(dirname "$0")/configure_spark.sh" "$NAMESPACE"

echo "Uploading $FILENAME to Spark master..."

kubectl cp "$SCRIPT" \
    "$NAMESPACE/spark-master-0:/tmp/$FILENAME"

echo "Submitting Spark application..."

kubectl exec -n "$NAMESPACE" spark-master-0 -- sh -c '
    export NSS_WRAPPER_PASSWD=/tmp/spark-passwd
    export NSS_WRAPPER_GROUP=/tmp/spark-group
    export LD_PRELOAD=/opt/bitnami/common/lib/libnss_wrapper.so
    export SPARK_SUBMIT_OPTS="-Duser.home=/tmp"
    export HADOOP_USER_NAME=spark

    spark-submit \
        --master spark://spark-master-svc:7077 \
        --conf spark.jars.ivy=/tmp/.ivy2 \
        --conf spark.driver.port=37000 \
        --conf spark.driver.blockManager.port=37001 \
        --conf spark.executorEnv.NSS_WRAPPER_PASSWD=/tmp/spark-passwd \
        --conf spark.executorEnv.NSS_WRAPPER_GROUP=/tmp/spark-group \
        --conf spark.executorEnv.LD_PRELOAD=/opt/bitnami/common/lib/libnss_wrapper.so \
        --conf spark.executorEnv.HADOOP_USER_NAME=spark \
        --conf spark.cores.max=2 \
        --conf spark.executor.cores=1 \
        --conf spark.executor.memory=512m \
        "$1"
' sh "/tmp/$FILENAME"

echo "Spark application completed successfully."