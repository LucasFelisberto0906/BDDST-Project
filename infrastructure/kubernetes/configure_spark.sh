#!/usr/bin/env bash

set -euo pipefail

NAMESPACE="${1:-${K8S_NAMESPACE:-}}"

: "${NAMESPACE:?Provide a namespace or set K8S_NAMESPACE}"

export MSYS_NO_PATHCONV=1

for POD in spark-master-0 spark-worker-0 spark-worker-1
do
    echo "Configuring $POD..."

    kubectl exec -n "$NAMESPACE" "$POD" -- sh -c '
        set -e

        cp /etc/passwd /tmp/spark-passwd
        cp /etc/group /tmp/spark-group

        if ! grep -q "^[^:]*:[^:]*:1001:" /tmp/spark-passwd; then
            echo "spark:x:1001:1001:Spark User:/tmp:/bin/bash" >> /tmp/spark-passwd
        fi

        if ! grep -q "^[^:]*:[^:]*:1001:" /tmp/spark-group; then
            echo "spark:x:1001:" >> /tmp/spark-group
        fi

        export NSS_WRAPPER_PASSWD=/tmp/spark-passwd
        export NSS_WRAPPER_GROUP=/tmp/spark-group
        export LD_PRELOAD=/opt/bitnami/common/lib/libnss_wrapper.so

        whoami
        id
    '
done

echo "Spark user configuration completed successfully."