#!/usr/bin/env bash
# Delete and recreate the kind cluster and everything in it (Docker and the tools stay installed).
# Recorded telemetry in $RECORDER_DIR is kept.
source "$(dirname "$0")/lib.sh"
cd "$INFRA_DIR"
kind delete cluster --name "$CLUSTER_NAME" || true
bash 03_create_cluster.sh
bash 04_deploy_otel_demo.sh
bash 05_deploy_recorder.sh
bash 06_install_chaos_mesh.sh
sudo bash recorder_maintenance.sh --install
log "REBUILD OK"
