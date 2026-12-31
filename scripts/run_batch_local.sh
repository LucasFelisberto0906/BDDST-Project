#!/usr/bin/env bash
source "$(dirname "$0")/local_common.sh"
# Existing historical scripts use the current kubectl context.
[[ "$(kubectl config current-context)" == "$CONTEXT" ]] ||
    fail "Switch explicitly with: kubectl config use-context $CONTEXT"
bash infrastructure/kubernetes/run_historical_pipeline.sh "$NAMESPACE"
