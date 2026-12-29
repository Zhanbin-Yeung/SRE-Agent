"""Print a sanity summary of an exported case directory (KPI catalog, sample values, topology, events, logs).

    ~/casegen/venv/bin/python tools/check_case.py <case_dir>
"""
import json
import sys
from pathlib import Path

import pandas as pd

pd.set_option("display.width", 220)
d = Path(sys.argv[1])
m = pd.read_parquet(d / "metrics.parquet")
print("KPI catalog (entity_type: #entities, metrics):")
for et, g in m.groupby("entity_type"):
    print(f"  {et:10} {g.entity_id.nunique():3} entities  {sorted(g.metric.unique())}")

last = m[m.ts_ms == m.ts_ms.max() - 60_000]


def show(eid, metrics):
    r = last[(last.entity_id == eid) & last.metric.isin(metrics)].set_index("metric")["value"].round(3).to_dict()
    print(f"  {eid:58} {r}")


print("\nsample values (one 30 s bin, 1 min before the end):")
show("service:frontend-proxy", ["request_count", "error_rate", "p95_latency_ms"])
show("operation:checkout::oteldemo.CheckoutService/PlaceOrder", ["request_count", "error_count", "avg_latency_ms"])
show("service:payment", ["request_count", "error_count", "error_rate", "avg_latency_ms"])
for n in sorted(last[last.entity_type == "node"].entity_id.unique()):
    show(n, ["cpu_cores", "cpu_utilization", "memory_utilization", "ready"])
for p in sorted(last[(last.entity_type == "pod") & last.entity_name.str.startswith("payment")].entity_id.unique()):
    show(p, ["cpu_cores", "memory_working_set_bytes", "memory_utilization", "restarts", "ready"])
show("deployment:otel-demo/payment", ["desired_replicas", "available_replicas"])
show("service:ad", ["jvm_heap_used_bytes", "jvm_gc_count_per_min", "jvm_threads"])
show("service:fraud-detection", ["kafka_consumer_lag", "jvm_heap_used_bytes"])
show("service:valkey-cart", ["redis_commands_per_s", "redis_clients_connected"])
show("service:astronomy-db", ["postgres_backends", "postgres_commits_per_s"])

t = json.loads((d / "topology.json").read_text())
print("\ntopology:", t["stats"])
calls = sorted(e["src"].split(":", 1)[1] + " -> " + e["dst"].split(":", 1)[1] for e in t["edges"] if e["relation"] == "calls")
print("calls:", calls)
ev = pd.read_parquet(d / "events.parquet")
print("\nevents by reason:", ev.reason.value_counts().to_dict())
lg = pd.read_parquet(d / "logs.parquet", columns=["level", "service"])
print("log levels:", lg.level.value_counts().to_dict())
sp = pd.read_parquet(d / "traces.parquet", columns=["service", "status_code"])
print("error spans by service:", sp[sp.status_code == 2].service.value_counts().to_dict())
