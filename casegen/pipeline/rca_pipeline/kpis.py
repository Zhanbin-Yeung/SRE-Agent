"""Entity-level KPIs at a fixed step (30 s, like RCA100), in long format:
    ts_ms | entity_type | entity_id | entity_name | metric | value

APM KPIs (requests, errors, latency per service and per operation) are computed from the spans themselves.
Infrastructure, runtime and middleware KPIs come from the raw metric points. Unlike RCA100, a quiet bin is written
as an explicit 0 (e.g. error_count) instead of being left out.
"""
import orjson
import pandas as pd
import pyarrow.compute as pc

from . import topology as topo

STEP_MS = 30_000
PER_MIN = 60_000 / STEP_MS


def _bin(ts_ms):
    return (ts_ms // STEP_MS) * STEP_MS


# HTTP status code on a server span: OTel semconv (frontend: "http.response.status_code": 422) or Envoy
# (frontend-proxy: "http.status_code": "422"). 4xx is not a span error under the semconv, so it gets its own KPI.
_HTTP_CODE = r'"http\.(response\.)?status_code":"?'
_HTTP_4XX = _HTTP_CODE + r'4\d\d"?[,}]'


def apm(spans):
    """Requests, errors, 4xx share and latency of server/consumer spans, per service and per operation."""
    attrs = spans.column("attributes")
    df = spans.select(["service", "span_name", "kind", "start_ns", "duration_ns", "status_code"]).append_column(
        "http", pc.fill_null(pc.match_substring_regex(attrs, _HTTP_CODE), False)).append_column(
        "c4xx", pc.fill_null(pc.match_substring_regex(attrs, _HTTP_4XX), False)).to_pandas()
    df = df[df["kind"].isin([2, 5]) & df["service"].notna()]
    df["ts_ms"] = _bin(df["start_ns"] // 1_000_000)
    df["lat_ms"] = df["duration_ns"] / 1e6
    df["err"] = (df["status_code"] == 2).astype(int)
    df["c4xx"] = df["c4xx"].astype(int)
    http_ops = set(map(tuple, df.loc[df["http"], ["service", "span_name"]].drop_duplicates().values))
    http_svcs = {s for s, _ in http_ops}
    out = []
    for level, keys in (("service", ["service"]), ("operation", ["service", "span_name"])):
        g = df.groupby(["ts_ms"] + keys)
        a = g.agg(n=("lat_ms", "size"), errors=("err", "sum"), avg=("lat_ms", "mean"), c4xx=("c4xx", "sum")).reset_index()
        a["p95"] = g["lat_ms"].quantile(0.95).values
        if level == "service":
            a["entity_id"] = a["service"].map(topo.service_id)
            a["entity_name"] = a["service"]
        else:
            a["entity_id"] = [topo.operation_id(s, n) for s, n in zip(a["service"], a["span_name"])]
            a["entity_name"] = a["service"] + "::" + a["span_name"]
        for metric, col in (("request_count", a["n"] * PER_MIN), ("error_count", a["errors"] * PER_MIN),
                            ("error_rate", a["errors"] / a["n"]), ("avg_latency_ms", a["avg"]),
                            ("p95_latency_ms", a["p95"])):
            out.append(pd.DataFrame({"ts_ms": a["ts_ms"], "entity_type": level, "entity_id": a["entity_id"],
                                     "entity_name": a["entity_name"], "metric": metric, "value": col.astype(float)}))
        h = a[a["service"].isin(http_svcs)] if level == "service" else \
            a[[k in http_ops for k in zip(a["service"], a["span_name"])]]
        out.append(pd.DataFrame({"ts_ms": h["ts_ms"], "entity_type": level, "entity_id": h["entity_id"],
                                 "entity_name": h["entity_name"], "metric": "http_4xx_rate",
                                 "value": (h["c4xx"] / h["n"]).astype(float)}))
    return pd.concat(out, ignore_index=True)


# (raw metric, entity level, output metric, how, scale, attribute filter, how series combine inside an entity)
#   how: gauge = mean per bin; rate = per-second rate of a monotonic counter; hist_count / hist_sum = rate of a
#        histogram's count / sum.  combine: sum (e.g. heap pools, interfaces) or mean.
SPECS = [
    ("k8s.pod.cpu.usage", "pod", "cpu_cores", "gauge", 1, None, "sum"),
    ("k8s.pod.memory.working_set", "pod", "memory_working_set_bytes", "gauge", 1, None, "sum"),
    ("k8s.container.memory_limit", "pod", "memory_limit_bytes", "gauge", 1, None, "sum"),
    ("k8s.pod.network.io", "pod", "network_rx_bytes_per_s", "rate", 1, {"direction": "receive"}, "sum"),
    ("k8s.pod.network.io", "pod", "network_tx_bytes_per_s", "rate", 1, {"direction": "transmit"}, "sum"),
    ("k8s.pod.network.errors", "pod", "network_errors_per_s", "rate", 1, None, "sum"),
    ("k8s.container.restarts", "pod", "restarts", "gauge", 1, None, "sum"),
    ("k8s.container.ready", "pod", "ready", "gauge", 1, None, "min"),
    ("k8s.node.cpu.usage", "node", "cpu_cores", "gauge", 1, None, "sum"),
    ("k8s.node.allocatable_cpu", "node", "allocatable_cpu", "gauge", 1, None, "sum"),
    ("k8s.node.memory.working_set", "node", "memory_working_set_bytes", "gauge", 1, None, "sum"),
    ("k8s.node.allocatable_memory", "node", "allocatable_memory_bytes", "gauge", 1, None, "sum"),
    ("k8s.node.network.io", "node", "network_rx_bytes_per_s", "rate", 1, {"direction": "receive"}, "sum"),
    ("k8s.node.network.io", "node", "network_tx_bytes_per_s", "rate", 1, {"direction": "transmit"}, "sum"),
    ("k8s.node.condition_ready", "node", "ready", "gauge", 1, None, "min"),
    ("k8s.node.filesystem.usage", "node", "filesystem_usage_bytes", "gauge", 1, None, "sum"),
    ("k8s.node.filesystem.capacity", "node", "filesystem_capacity_bytes", "gauge", 1, None, "sum"),
    ("k8s.deployment.desired", "deployment", "desired_replicas", "gauge", 1, None, "sum"),
    ("k8s.deployment.available", "deployment", "available_replicas", "gauge", 1, None, "sum"),
    # JVM (ad, kafka, fraud-detection)
    ("jvm.memory.used", "service", "jvm_heap_used_bytes", "gauge", 1, {"jvm.memory.type": "heap"}, "sum"),
    ("jvm.memory.limit", "service", "jvm_heap_max_bytes", "gauge", 1, {"jvm.memory.type": "heap"}, "sum"),
    ("jvm.gc.duration", "service", "jvm_gc_count_per_min", "hist_count", 60, None, "sum"),
    ("jvm.gc.duration", "service", "jvm_gc_time_ms_per_min", "hist_sum", 60_000, None, "sum"),
    ("jvm.thread.count", "service", "jvm_threads", "gauge", 1, None, "sum"),
    ("jvm.cpu.recent_utilization", "service", "jvm_cpu_utilization", "gauge", 1, None, "mean"),
    # Go (product-catalog, checkout), Node.js (frontend, payment), .NET (cart, accounting)
    ("go.goroutine.count", "service", "go_goroutines", "gauge", 1, None, "sum"),
    ("go.memory.used", "service", "go_memory_used_bytes", "gauge", 1, None, "sum"),
    ("nodejs.eventloop.delay.p99", "service", "nodejs_eventloop_delay_p99_ms", "gauge", 1000, None, "mean"),
    ("nodejs.eventloop.utilization", "service", "nodejs_eventloop_utilization", "gauge", 1, None, "mean"),
    ("dotnet.gc.pause.time", "service", "dotnet_gc_pause_ms_per_min", "rate", 60_000, None, "sum"),
    ("dotnet.thread_pool.queue.length", "service", "dotnet_threadpool_queue_length", "gauge", 1, None, "sum"),
    # Middleware
    ("kafka.consumer_group.lag_sum", "consumer_group", "kafka_consumer_lag", "gauge", 1, None, "sum"),
    ("redis.commands.processed", "service", "redis_commands_per_s", "rate", 1, None, "sum"),
    ("redis.memory.used", "service", "redis_memory_used_bytes", "gauge", 1, None, "sum"),
    ("redis.clients.connected", "service", "redis_clients_connected", "gauge", 1, None, "sum"),
    ("redis.keyspace.misses", "service", "redis_keyspace_misses_per_s", "rate", 1, None, "sum"),
    ("postgresql.backends", "service", "postgres_backends", "gauge", 1, None, "sum"),
    ("postgresql.commits", "service", "postgres_commits_per_s", "rate", 1, None, "sum"),
    ("postgresql.rollbacks", "service", "postgres_rollbacks_per_s", "rate", 1, None, "sum"),
    ("postgresql.deadlocks", "service", "postgres_deadlocks_per_s", "rate", 1, None, "sum"),
]


def _entity(level, row_service, row_pod, row_node, row_ns, attrs, res):
    if level == "pod" and row_pod:
        return topo.pod_id(row_ns or "default", row_pod), row_pod
    if level == "node" and row_node:
        return topo.node_id(row_node), row_node
    if level == "service" and row_service:
        return topo.service_id(row_service), row_service
    if level == "deployment" and res.get("k8s.deployment.name"):
        return topo.deployment_id(row_ns or res.get("k8s.namespace.name", "default"), res["k8s.deployment.name"]), \
            res["k8s.deployment.name"]
    if level == "consumer_group" and attrs.get("group"):
        return topo.service_id(attrs["group"]), attrs["group"]   # demo consumer groups are named after the service
    return None, None


def infra(raw):
    names = {s[0] for s in SPECS}
    cols = ["time_ms", "metric", "type", "monotonic", "value", "count", "sum", "service", "pod", "node", "namespace",
            "container", "attributes", "resource"]
    df = raw.select(cols).to_pandas()
    df = df[df["metric"].isin(names)].copy()
    if df.empty:
        return pd.DataFrame(columns=["ts_ms", "entity_type", "entity_id", "entity_name", "metric", "value"])
    df["attrs"] = [orjson.loads(a) if a else {} for a in df["attributes"]]
    df["res"] = [orjson.loads(r) if r else {} for r in df["resource"]]
    df["series"] = (df["metric"] + "|" + df["service"].fillna("") + "|" + df["pod"].fillna("") + "|" +
                    df["node"].fillna("") + "|" + df["container"].fillna("") + "|" + df["attributes"] + "|" + df["resource"])
    out = []
    for metric, level, out_metric, how, scale, flt, combine in SPECS:
        d = df[df["metric"] == metric]
        if flt:
            d = d[[all(a.get(k) == v for k, v in flt.items()) for a in d["attrs"]]]
        if d.empty:
            continue
        ent = [_entity(level, s, p, n, ns, a, r) for s, p, n, ns, a, r in
               zip(d["service"], d["pod"], d["node"], d["namespace"], d["attrs"], d["res"])]
        d = d.assign(entity_id=[e[0] for e in ent], entity_name=[e[1] for e in ent]).dropna(subset=["entity_id"])
        if how == "gauge":
            d = d.assign(v=d["value"] * scale)
        else:
            col = {"rate": "value", "hist_count": "count", "hist_sum": "sum"}[how]
            d = d.sort_values(["series", "time_ms"])
            dv = d.groupby("series")[col].diff()
            dt = d.groupby("series")["time_ms"].diff() / 1000.0
            d = d.assign(v=(dv / dt) * scale)[(dv >= 0) & (dt > 0)]   # negative delta = counter reset: skip
        d = d.assign(ts_ms=_bin(d["time_ms"]))
        per_series = d.groupby(["ts_ms", "entity_id", "entity_name", "series"])["v"].mean().reset_index()
        agg = per_series.groupby(["ts_ms", "entity_id", "entity_name"])["v"].agg(combine).reset_index()
        out.append(agg.assign(entity_type="consumer_group" if level == "consumer_group" else level,
                              metric=out_metric).rename(columns={"v": "value"}))
    res = pd.concat(out, ignore_index=True) if out else pd.DataFrame()
    res.loc[res["entity_type"] == "consumer_group", "entity_type"] = "service"
    return _ratios(res)[["ts_ms", "entity_type", "entity_id", "entity_name", "metric", "value"]]


def _ratios(df):
    """Utilisation ratios from pairs of KPIs in the same bin (memory vs limit, CPU vs allocatable)."""
    extra = []
    for etype, num, den, name in (("pod", "memory_working_set_bytes", "memory_limit_bytes", "memory_utilization"),
                                  ("node", "cpu_cores", "allocatable_cpu", "cpu_utilization"),
                                  ("node", "memory_working_set_bytes", "allocatable_memory_bytes", "memory_utilization"),
                                  ("node", "filesystem_usage_bytes", "filesystem_capacity_bytes", "filesystem_utilization")):
        a = df[(df["entity_type"] == etype) & (df["metric"] == num)]
        b = df[(df["entity_type"] == etype) & (df["metric"] == den)]
        m = a.merge(b, on=["ts_ms", "entity_id", "entity_name"], suffixes=("", "_d"))
        m = m[m["value_d"] > 0]
        if not m.empty:
            extra.append(m.assign(metric=name, value=m["value"] / m["value_d"])[
                ["ts_ms", "entity_type", "entity_id", "entity_name", "metric", "value"]])
    return pd.concat([df] + extra, ignore_index=True) if extra else df


def rollup_deployments(df, topology):
    """Deployment-level resource usage = sum over its pods (RCA100 reports usage per deployment)."""
    pod_dep = {e["id"]: e["props"].get("deployment") for e in topology["entities"] if e["type"] == "pod"}
    ns = {e["id"]: e["props"].get("namespace") for e in topology["entities"] if e["type"] == "pod"}
    p = df[(df["entity_type"] == "pod") & df["metric"].isin(["cpu_cores", "memory_working_set_bytes"])].copy()
    p["dep"] = p["entity_id"].map(pod_dep)
    p = p.dropna(subset=["dep"])
    if p.empty:
        return df
    p["entity_id"] = [topo.deployment_id(ns[i], d) for i, d in zip(p["entity_id"], p["dep"])]
    agg = p.groupby(["ts_ms", "entity_id", "dep", "metric"])["value"].sum().reset_index()
    agg = agg.rename(columns={"dep": "entity_name"}).assign(entity_type="deployment")
    return pd.concat([df, agg[["ts_ms", "entity_type", "entity_id", "entity_name", "metric", "value"]]], ignore_index=True)
