"""Run instant PromQL queries against the in-cluster Prometheus and print a compact table.

On the VM: kubectl -n otel-demo port-forward svc/prometheus 9090:9090 &
    python3 promq.py 'sum by (service_name) (rate(traces_span_metrics_calls_total[2m]))' [more queries...]
"""
import json
import sys
import urllib.parse
import urllib.request

PROM = "http://localhost:9090/api/v1/"


def query(expr):
    url = PROM + "query?" + urllib.parse.urlencode({"query": expr})
    return json.load(urllib.request.urlopen(url, timeout=30))["data"]["result"]


for expr in sys.argv[1:]:
    rows = query(expr)
    print(f"# {expr}  ({len(rows)} series)")
    for r in sorted(rows, key=lambda r: -float(r["value"][1]))[:40]:
        labels = ",".join(f"{k}={v}" for k, v in sorted(r["metric"].items()) if k != "__name__")
        print(f"  {float(r['value'][1]):12.3f}  {labels}")
