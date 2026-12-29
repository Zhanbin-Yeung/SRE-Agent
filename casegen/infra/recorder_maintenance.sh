#!/usr/bin/env bash
# Compress finished recorder files and prune old ones, and drop the demo's OpenSearch log indices older than
# OPENSEARCH_KEEP_DAYS (it keeps every day otherwise and fills the disk). Runs every 10 minutes as a systemd timer
# (install with --install; cron is not present on GCE Ubuntu images). Logs: journalctl -u rca-recorder-maintenance
# The file exporter writes <signal>.jsonl and rotates it to <signal>-<timestamp>.jsonl at 256 MB (~16x smaller as .zst).
source "$(dirname "$0")/lib.sh"
if [[ "${1:-}" == "--install" ]]; then
  sudo tee /etc/systemd/system/rca-recorder-maintenance.service >/dev/null <<UNIT
[Unit]
Description=Compress and prune rca-recorder telemetry files and old OpenSearch logs
[Service]
Type=oneshot
Environment=KUBECONFIG=$HOME/.kube/config
ExecStart=/usr/bin/bash $(readlink -f "$0")
UNIT
  sudo tee /etc/systemd/system/rca-recorder-maintenance.timer >/dev/null <<UNIT
[Unit]
Description=Run rca-recorder maintenance every 10 minutes
[Timer]
OnCalendar=*:0/10
Persistent=true
[Install]
WantedBy=timers.target
UNIT
  sudo rm -f /etc/cron.d/rca-recorder   # earlier cron-based install (no cron daemon on GCE Ubuntu)
  sudo systemctl daemon-reload
  sudo systemctl enable --now rca-recorder-maintenance.timer >/dev/null
  log "installed systemd timer rca-recorder-maintenance.timer"
  exit 0
fi
find "$RECORDER_DIR" -name '*-*.jsonl' -mmin +2 -print0 | xargs -0 -r -n 8 zstd -q -T2 --rm
find "$RECORDER_DIR" -name '*.zst' -mtime +"$RECORDER_KEEP_DAYS" -delete
os() { kubectl -n "$NAMESPACE" exec opensearch-0 -c opensearch -- curl -s "$@"; }
oldest_kept=$(date -u -d "$((OPENSEARCH_KEEP_DAYS - 1)) days ago" +%Y-%m-%d)
for idx in $(os "localhost:9200/_cat/indices/otel-logs-*?h=index" || true); do
  if [[ "${idx#otel-logs-}" < "$oldest_kept" ]]; then
    os -X DELETE "localhost:9200/$idx" >/dev/null && log "deleted OpenSearch index $idx"
  fi
done
log "$(du -sh "$RECORDER_DIR" | cut -f1) used, disk $(df --output=pcent / | tail -1 | tr -d ' ')"
