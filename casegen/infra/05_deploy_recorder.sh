#!/usr/bin/env bash
# Deploy rca-recorder: one collector that writes a complete copy of all telemetry to $RECORDER_DIR.
# The demo's collector agents already forward to it (otel-demo/values.yaml, exporter otlp_grpc/recorder).
source "$(dirname "$0")/lib.sh"
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
helm upgrade --install rca-recorder open-telemetry/opentelemetry-collector --version "$COLLECTOR_CHART_VERSION" \
  -n "$NAMESPACE" -f "$INFRA_DIR/recorder/values.yaml" --wait --timeout 5m >/dev/null
log "rca-recorder deployed; writing to ${RECORDER_DIR}"
