"""What the telemetry shows at a moment, as a few numbers per metric: what the signs of the alert-noise skill
(skills/alert-noise) are read from when a batch of alerts is judged, and what oncall/evolution/ looks for new signs in.

An alert says that a threshold on latency, errors or calls was passed; it does not say what the machines under it are
doing. `signals` gives that for every metric the telemetry has, with none singled out, over all entities of a type
(pod, node, service, ...), for the last two minutes against each entity's own level before them:

    high    the highest value of any entity
    rise    the largest rise of one entity over its own median before (5 = five times)
    fall    the deepest fall of one entity under it (0.2 = a fifth is left)

`rise` and `fall` leave out entities too small to matter (under a tenth of the metric's highest value now, or before):
an idle pod that doubles is not a sign of anything. The metrics are one value a minute stamped at the minute's start,
so a minute counts only once it is over: nothing is read here that was not known at that moment.

The recording's metrics (metrics.parquet) measure each service from its own side. What a call between two services
went through is in the traces, and is read from them as one more entity type, `edge` (caller>callee), the way a
tracing backend's service graph gives it (Grafana Tempo: client and server latency per edge): the latency the caller
sees, and the part of it spent between the two sides, the caller's span less the callee's (`edges`). A service can be
slow on its own side or be reached slowly, and only the second is on the wire.
"""
from functools import lru_cache
from pathlib import Path

import pandas as pd

MIN_MS = 60_000
RECENT_MS = 2 * MIN_MS          # "now": the last two whole minutes
GAP_MS = 1 * MIN_MS             # left out between "now" and the level before, which the fault may already touch
BASELINE_MS = 20 * MIN_MS       # the level before
MIN_POINTS = 5                  # minutes an entity must have been seen in the baseline
MATTERS = 0.1
MEASURES = ("high", "rise", "fall")


SERVER, CLIENT = 2, 3            # OpenTelemetry span kinds
CALLS = 20                       # calls an edge needs in a minute: 1 / (1 - 0.95)


def edges(path):
    """Per minute and call edge, from a traces.parquet: `client_latency_p50_ms`, the median latency the caller saw;
    `network_latency_p50_ms` and `network_latency_p95_ms`, the median and 95th percentile of the caller's span less
    the callee's. A call to something without spans of its own (a database, a cache) is an edge to the address the
    call names, with the caller's side only. Stamped at the minute the call started, as the recorder's own latency
    metrics are. An edge's minute counts from CALLS calls on: under 20 a 95th percentile is the slowest call."""
    t = pd.read_parquet(path, columns=["span_id", "parent_span_id", "service", "kind", "start_ns", "duration_ns",
                                       "span_name"])
    server = t[t.kind == SERVER][["parent_span_id", "service", "duration_ns"]].rename(
        columns={"parent_span_id": "span_id", "service": "callee", "duration_ns": "server_ns"})
    calls = t[(t.kind == CLIENT) & t.service.notna()].merge(server, on="span_id", how="left")
    calls["entity_id"] = calls.service + ">" + calls.callee.fillna(calls.span_name)
    calls["ts_ms"] = calls.start_ns // 1_000_000 // MIN_MS * MIN_MS
    calls["client"] = calls.duration_ns / 1e6
    calls["network"] = (calls.duration_ns - calls.server_ns) / 1e6
    g = calls.groupby(["ts_ms", "entity_id"])
    enough, matched = g.size() >= CALLS, g.network.count() >= CALLS
    out = pd.concat([g.client.median().where(enough).rename("client_latency_p50_ms"),
                     g.network.median().where(matched).rename("network_latency_p50_ms"),
                     g.network.quantile(0.95).where(matched).rename("network_latency_p95_ms")], axis=1)
    out = out.reset_index().melt(id_vars=["ts_ms", "entity_id"], var_name="metric", value_name="value")
    out["entity_type"] = "edge"
    return out[["ts_ms", "entity_type", "entity_id", "metric", "value"]]


@lru_cache(maxsize=4)
def _table(data_dir):
    """A recording's metrics with its edges, or None without metrics."""
    path = Path(data_dir) / "metrics.parquet"
    if not path.exists():
        return None
    parts = [pd.read_parquet(path, columns=["ts_ms", "entity_type", "entity_id", "metric", "value"])]
    if (Path(data_dir) / "traces.parquet").exists():
        parts.append(edges(Path(data_dir) / "traces.parquet"))
    d = pd.concat(parts, ignore_index=True)
    return d[d.value.notna()].sort_values("ts_ms", kind="stable")


def signals(data_dir, at_ms):
    """{"node cpu_utilization": {"high", "rise", "fall"}, ...} at this moment, or None without telemetry for it."""
    d = _table(str(data_dir)) if data_dir else None
    if d is None:
        return None
    known = d[d.ts_ms <= at_ms - MIN_MS]
    if known.empty:
        return None
    last = at_ms - MIN_MS
    key = ["entity_type", "metric", "entity_id"]
    now = known[known.ts_ms > last - RECENT_MS].groupby(key).value.agg(["max", "min"])
    if now.empty:
        return None
    before = known[(known.ts_ms <= last - RECENT_MS - GAP_MS) & (known.ts_ms > last - BASELINE_MS)] \
        .groupby(key).value.agg(["median", "count"])
    out = {}
    for (entity, metric), g in now.join(before, how="left").groupby(level=["entity_type", "metric"]):
        top = g["max"].max()
        values = {"high": float(top)}
        seen = g[(g["count"] >= MIN_POINTS) & (g["median"] > 0)]
        up = seen[seen["max"] >= MATTERS * top]
        down = seen[seen["median"] >= MATTERS * seen["median"].max()] if len(seen) else seen
        if len(up):
            values["rise"] = float((up["max"] / up["median"]).max())
        if len(down):
            values["fall"] = float((down["min"] / down["median"]).min())
        out[f"{entity} {metric}"] = {k: round(v, 4) for k, v in values.items()}
    return out


def signals_at(source, at_ms):
    """The same from a Source (sources/alerts.py, sources/live.py): its recording at this moment; None without one."""
    event = source.event_at(at_ms) if source is not None else None
    if event is None:
        return None
    if hasattr(event, "prepare"):
        event.prepare(at_ms)
    return signals(event.data_dir, at_ms)
