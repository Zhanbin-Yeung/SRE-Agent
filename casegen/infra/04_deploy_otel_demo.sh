#!/usr/bin/env bash
# Deploy the OpenTelemetry Demo with our overrides (otel-demo/values.yaml) and patched load generator.
source "$(dirname "$0")/lib.sh"
cd "$INFRA_DIR/otel-demo"
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
# Patched locustfile (see patch_locustfile.py) -> ConfigMap mounted by the load generator.
IMG="ghcr.io/open-telemetry/demo:${OTEL_DEMO_VERSION}-load-generator"
docker pull -q "$IMG" >/dev/null
docker run --rm --entrypoint cat "$IMG" /usr/src/app/locustfile.py > /tmp/locustfile.orig.py
python3 patch_locustfile.py /tmp/locustfile.orig.py /tmp/locustfile.py
kubectl -n "$NAMESPACE" create configmap load-generator-locustfile --from-file=locustfile.py=/tmp/locustfile.py \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
helm repo add open-telemetry https://open-telemetry.github.io/opentelemetry-helm-charts >/dev/null 2>&1 || true
helm repo update open-telemetry >/dev/null
helm upgrade --install otel-demo open-telemetry/opentelemetry-demo --version "$OTEL_DEMO_CHART_VERSION" \
  -n "$NAMESPACE" -f values.yaml --wait --timeout 20m >/dev/null
# The locustfile is mounted via subPath, which does not hot-reload: restart to pick up changes.
kubectl -n "$NAMESPACE" rollout restart deployment/load-generator >/dev/null
kubectl -n "$NAMESPACE" rollout status deployment/load-generator --timeout 5m >/dev/null
log "otel-demo ${OTEL_DEMO_VERSION} deployed: $(kubectl -n "$NAMESPACE" get pods --no-headers | grep -c ' Running ') pods running"
