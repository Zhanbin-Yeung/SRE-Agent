"""Anomaly detection on the 30 s KPI series of a case, against the pre-injection baseline. Used by gates and labels.

A fault-window bin is anomalous when it deviates from the baseline median, in the given direction, by
  (a) at least Z robust standard deviations (sigma = 1.4826 * MAD, floored so a flat baseline such as a constant
      zero error rate does not make any blip "infinitely" significant), and
  (b) at least a minimum practical effect for that metric.
Two levels: "lenient" = something visibly changed (G1, propagation, onset); "strict" = a change that matters
(G2, G3). A KPI is significant at a level when it has RUN consecutive anomalous bins inside the fault window, so a
single spike never counts.
"""
import collections
import copy

import numpy as np
import pandas as pd

STEP_MS = 30_000
Z = {"lenient": 3.0, "strict": 5.0}
RUN = {"lenient": 2, "strict": 3}
# Minimum effect = max(absolute, relative x |baseline median|). Count / rate values follow RCA100's alert rules
# (10 errors per minute, 5 % error rate, call count halved).
MIN_EFFECT = {
    "error_rate": {"lenient": (0.005, 0.0), "strict": (0.05, 0.0)},
    "http_4xx_rate": {"lenient": (0.005, 0.0), "strict": (0.05, 0.0)},
    "error_count": {"lenient": (2.0, 0.0), "strict": (10.0, 0.0)},
    "avg_latency_ms": {"lenient": (20.0, 0.3), "strict": (100.0, 1.0)},
    "p95_latency_ms": {"lenient": (20.0, 0.3), "strict": (100.0, 1.0)},
    "request_count": {"lenient": (2.0, 0.2), "strict": (10.0, 0.5)},
    # Memory is bounded by the container limit: a pod at 73 % of its limit is OOM-killed long before it could grow
    # by the default 50 % (emailMemoryLeak, 2026-10-21: 73 % -> 97 %, then killed). Use points of the limit instead.
    "memory_utilization": {"lenient": (0.03, 0.0), "strict": (0.10, 0.0)},
    "memory_working_set_bytes": {"lenient": (0.0, 0.05), "strict": (0.0, 0.15)},
}
DEFAULT_EFFECT = {"lenient": (0.0, 0.2), "strict": (0.0, 0.5)}
COUNT_METRICS = {"request_count", "error_count"}          # a bin without rows means zero
# 4xx counts too: OTel Demo 3.x answers a declined payment with HTTP 422, which is not a span error.
APM_SIGNALS = [("error_rate", "up"), ("error_count", "up"), ("http_4xx_rate", "up"), ("avg_latency_ms", "up"),
               ("p95_latency_ms", "up")]
ENTRY_SERVICES = ("frontend-proxy", "frontend")


def bin_of(ms):
    return ms // STEP_MS * STEP_MS


class KPIs:
    """metrics.parquet indexed by (entity_id, metric), reindexed onto the case's 30 s grid."""

    def __init__(self, metrics, start_ms, end_ms):
        self.grid = np.arange(bin_of(start_ms), end_ms, STEP_MS)
        self.groups = {k: g.drop_duplicates("ts_ms").set_index("ts_ms")["value"]
                       for k, g in metrics.groupby(["entity_id", "metric"])}
        ent = metrics[["entity_id", "entity_type", "entity_name"]].drop_duplicates("entity_id")
        self.types = dict(zip(ent["entity_id"], ent["entity_type"]))
        self.mask = None

    def masked(self, lo_ms, hi_ms):
        """A view whose series are blank in [lo, hi). The second fault of a two-fault event is compared with the
        baseline before the first fault: assess() takes every non-blank bin before the fault window as baseline."""
        v = copy.copy(self)
        v.mask = (bin_of(lo_ms), bin_of(hi_ms))     # assess() starts a window at the bin holding its start
        return v

    def get(self, entity_id, metric):
        s = self.groups.get((entity_id, metric))
        if s is None:
            if metric in COUNT_METRICS and (entity_id, "request_count") in self.groups:
                s = pd.Series(0.0, index=self.grid)
            else:
                return None
        else:
            s = s.reindex(self.grid)
            s = s.fillna(0.0) if metric in COUNT_METRICS else s
        if self.mask:
            s = s.where((s.index < self.mask[0]) | (s.index >= self.mask[1]))
        return s

    def operations(self, service):
        pre = f"operation:{service}::"
        return sorted({e for e, _ in self.groups if e.startswith(pre)})


def _min_effect(metric, level, med):
    a, r = MIN_EFFECT.get(metric, DEFAULT_EFFECT)[level]
    return max(a, r * abs(med))


def assess(s, metric, t_start_ms, t_end_ms, direction="up", level="lenient"):
    """Compare the fault window [t_start, t_end) of a series with its baseline (complete bins before t_start)."""
    if s is None:
        return {"significant": False, "reason": "no series"}
    b = s[s.index < bin_of(t_start_ms)].dropna()
    f = s[(s.index >= bin_of(t_start_ms)) & (s.index < t_end_ms)]
    if len(b) < 5 or f.dropna().empty:
        return {"significant": False, "reason": "no data in baseline or fault window",
                "baseline_bins": len(b), "fault_bins_with_data": int(f.notna().sum())}
    med = float(b.median())
    mad = float(1.4826 * (b - med).abs().median())
    sigma = max(mad, _min_effect(metric, "lenient", med) / Z["lenient"], 1e-9)
    need = _min_effect(metric, level, med)
    dev = {"up": f - med, "down": med - f, "both": (f - med).abs()}[direction]
    anom = ((dev >= Z[level] * sigma) & (dev >= need)).fillna(False).to_numpy()
    onset, run, longest, cur = None, 0, 0, 0
    for i, a in enumerate(anom):
        cur = cur + 1 if a else 0
        longest = max(longest, cur)
        if onset is None and cur >= RUN[level]:
            onset, run = int(f.index[i - cur + 1]), cur
    fv = f.dropna()
    mean_shift = float({"up": fv.mean() - med, "down": med - fv.mean(), "both": abs(fv.mean() - med)}[direction])
    peak = float(fv.max() if direction != "down" else fv.min())
    return {"significant": onset is not None, "level": level, "metric": metric, "direction": direction,
            "onset_ms": onset, "longest_run_bins": longest, "anomalous_bins": int(anom.sum()), "fault_bins": len(f),
            "baseline_median": round(med, 6), "baseline_sigma": round(sigma, 6), "min_effect": round(need, 6),
            "fault_median": round(float(fv.median()), 6), "fault_peak": round(peak, 6),
            "mean_shift": round(mean_shift, 6), "mean_shift_sigmas": round(mean_shift / sigma, 2)}


def window_shift(r, level="lenient"):
    """Weaker test for sparse effects (e.g. a few errors per minute): the fault-window mean moved by at least the
    minimum effect and two sigmas, even if no two consecutive bins are anomalous."""
    return bool(r.get("mean_shift") is not None and r["mean_shift"] >= r["min_effect"] and r["mean_shift_sigmas"] >= 2
                if r.get("level") == level else False)


def service_anomaly(k, service, t_start_ms, t_end_ms, level="lenient", signals=APM_SIGNALS):
    """Earliest significant APM signal of a service, looking at the service and each of its operations."""
    hits = []
    for eid in [f"service:{service}"] + k.operations(service):
        for metric, direction in signals:
            r = assess(k.get(eid, metric), metric, t_start_ms, t_end_ms, direction, level)
            if r["significant"]:
                hits.append({"entity_id": eid, **r})
    hits.sort(key=lambda h: (h["onset_ms"], -h["longest_run_bins"]))
    return {"significant": bool(hits), "onset_ms": hits[0]["onset_ms"] if hits else None, "signals": hits}


def callers(topology):
    out = collections.defaultdict(set)
    for e in topology["edges"]:
        if e["relation"] == "calls":
            out[e["dst"].split(":", 1)[1]].add(e["src"].split(":", 1)[1])
    return out


def propagation(k, topology, roots, t_start_ms, t_end_ms, seed_onset_ms=None, tolerance_bins=1, seed_first=False):
    """Propagation graph from the root service(s): follow callers that are anomalous no earlier than the service they
    call (minus a tolerance). A root that shows no anomaly itself (a network fault only visible in its callers, an
    uninstrumented database, a frozen node that sends no data) starts at seed_onset_ms, the onset found on the root
    KPIs, if one was found. seed_first: the fault shows at the callers first by design (the root KPIs that timed it are
    the callers'), so a root that is anomalous itself still starts at seed_onset_ms when that is earlier.
    Returns nodes {service: {onset_ms, signals}}, edges [callee, caller], reached_entry."""
    nodes, queue, up = {}, [], callers(topology)
    for r in roots:
        a = service_anomaly(k, r, t_start_ms, t_end_ms)
        if a["significant"]:
            # Rate limiting answers 429 at the network layer, so shipping's own spans never show it; during a
            # traffic flood shipping's latency moved a minute after checkout started failing, and the chain broke at
            # the first hop. Only for such faults: a root timed by its own KPIs (CPU of a busy loop) whose callers
            # move first is affecting them some other way (a noisy neighbour on the same node), not along the calls.
            if seed_first and seed_onset_ms is not None and seed_onset_ms < a["onset_ms"]:
                a = {**a, "onset_ms": seed_onset_ms, "onset_from_root_kpis": True}
            nodes[r] = a
        elif seed_onset_ms is not None:
            nodes[r] = {"significant": True, "onset_ms": seed_onset_ms, "signals": [], "seeded": True}
        if r in nodes:
            queue.append(r)
    edges = []
    while queue:
        s = queue.pop(0)
        for a in sorted(up.get(s, ())):
            r = nodes.get(a) or service_anomaly(k, a, t_start_ms, t_end_ms)
            if r["significant"] and r["onset_ms"] >= nodes[s]["onset_ms"] - tolerance_bins * STEP_MS:
                if [s, a] not in edges:
                    edges.append([s, a])
                if a not in nodes:
                    nodes[a] = r
                    queue.append(a)
    return {"nodes": nodes, "edges": edges, "roots": [r for r in roots if r in nodes],
            "reached_entry": any(s in nodes for s in ENTRY_SERVICES)}


def _bfs(edges, roots):
    prev, frontier = {r: None for r in roots}, list(roots)
    nxt = collections.defaultdict(list)
    for a, b in edges:
        nxt[a].append(b)
    while frontier:
        s = frontier.pop(0)
        for b in nxt[s]:
            if b not in prev:
                prev[b] = s
                frontier.append(b)
    return prev


def hops(edges, roots):
    """Call-graph distance from the nearest root along propagation edges: {service: hops}."""
    prev, out = _bfs(edges, roots), {}
    for s in prev:
        n, x = 0, s
        while prev[x] is not None:
            n, x = n + 1, prev[x]
        out[s] = n
    return out


def path(edges, roots, target_service):
    """Shortest propagation path from the nearest root to target, as a list of services (None if unreachable)."""
    prev = _bfs(edges, roots)
    if target_service not in prev:
        return None
    out, s = [], target_service
    while s is not None:
        out.append(s)
        s = prev[s]
    return out[::-1]
