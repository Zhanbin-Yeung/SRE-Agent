#!/usr/bin/env bash
# Install Chaos Mesh (namespace chaos-mesh); chaos-daemon runs on the app workers only.
source "$(dirname "$0")/lib.sh"
helm repo add chaos-mesh https://charts.chaos-mesh.org >/dev/null 2>&1 || true
helm repo update chaos-mesh >/dev/null
helm upgrade --install chaos-mesh chaos-mesh/chaos-mesh --version "$CHAOS_MESH_CHART_VERSION" -n chaos-mesh \
  --create-namespace -f "$INFRA_DIR/chaos-mesh/values.yaml" --wait --timeout 10m >/dev/null
log "chaos-mesh ${CHAOS_MESH_CHART_VERSION} installed: $(kubectl -n chaos-mesh get pods --no-headers | grep -c ' Running ') pods running"
