#!/usr/bin/env bash
# One-shot setup of the whole environment on a fresh Ubuntu VM (idempotent; safe to re-run).
source "$(dirname "$0")/lib.sh"
cd "$INFRA_DIR"
bash 01_install_docker.sh
bash 02_install_tools.sh
# A fresh docker group membership is not active in this shell yet; run the remaining steps under it.
sg docker -c "bash 03_create_cluster.sh && bash 04_deploy_otel_demo.sh && bash 05_deploy_recorder.sh && bash 06_install_chaos_mesh.sh"
sudo bash recorder_maintenance.sh --install
log "SETUP OK"
