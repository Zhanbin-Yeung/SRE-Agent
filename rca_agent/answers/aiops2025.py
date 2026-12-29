"""AIOps2025's answers (data/raw/AIOps2025/groundtruth.jsonl) as answer cards, and which of each case's labelled key
evidence can count.

    python -m rca_agent.answers.aiops2025          # writes data/labels/aiops2025/key_evidence.csv, prints a summary
    python -m rca_agent.answers.aiops2025 summary  # summary only, from the csv

keys(): one CaseKey per case: one root cause (AIOps2025 cases have one), its names at the labelled level (the
instance, its service, and both ends of a network fault), the fault type with the label's own wording
(fault_description), and the countable key evidence from key_evidence.csv.

Key evidence: the labels list key evidence per case, but not all of it can be seen, or tells the fault apart: checked
on the raw files, a third of the metric evidence also shows in fault-free windows (rrt 48%, pod CPU 62%, pod memory
75%). So each piece is checked on what the agent sees (the data layer, with the dataset's own metric names; scrubbed
logs), in the fault window and in a fault-free window before it, and gets a status:

  countable     visible in the fault window and not in the fault-free window before it
  before_fault  visible, but the same check also fires in the fault-free window (not distinctive for this case)
  not_visible   the data is there but does not show it
  no_data       the modality or metric is missing at the root-cause entities in this window
  fingerprint   a log keyword that only the injector's own lines matched: gone once they are scrubbed

Windows (UTC epoch ms; s = fault start, floored to the minute):
  real pair:  baseline [s-15m, s)    vs fault  [s, s+14m] for metrics, [s, max(end, s+5m)] for logs and traces
  null pair:  baseline [s-30m, s-15m) vs        [s-15m, s-1m]
The previous fault always ends at least 34 minutes before s, so the null pair is fault-free.

Metrics: the agent's own change detector (agent.tools.change_stats, with its unit floors) scores each series at the
root-cause entities; an observation's score is the best score over its metrics. A metric counts as changed when its
score exceeds that metric's threshold: the 99th percentile of null-pair scores of the same metric over cases of the
same scope (service/pod, node, TiDB), and at least "any sustained change". Three changes the level comparison misses
also count (see `shapes`): the series stops reporting (a failed pod sends nothing); it drops to about zero from a
baseline below the detector's unit floor; or a single-minute peak beyond the same metric's own null calibration. The
first two fire on 144 and 48 pieces of otherwise invisible evidence in fault windows and on 0 and 7 in fault-free
ones. Single-minute spikes do not separate across all metrics pooled (96 vs 57), hence the per-metric threshold; for
node memory they do: a fault-free one-minute jump never exceeded 0.063 in 73 node cases, while 20 of 35 node memory
stresses jump by 0.13-0.68 in their first minutes.
Logs: lines containing all keywords, at least 3 in the fault window and at least 3x the baseline rate. Traces: a
labelled service's span p50 or p95 duration at least 1.5x (>= 10 spans on both sides), or its share of spans changed by
at least 30%. These fire in 0.1% and 0% of fault-free windows. The same log rule tells whether a pod logs more error
lines (rubric.pod_alone).
"""
import json
import re
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd

from ..agent.tools import REL_MIN, Z_MIN, change_stats
from ..data import aiops2025
from ..data.aiops2025 import metric_floor
from ..data.case_view import CaseView
from . import CaseKey, RootCause

ROOT = Path(__file__).resolve().parents[2]
GROUND_TRUTH = ROOT / "data/raw/AIOps2025/groundtruth.jsonl"
OUT = ROOT / "data/labels/aiops2025/key_evidence.csv"
MIN = 60_000
FAULT_METRIC_MIN = 14          # metric windows are 15 points on both pairs
LOG_RATIO, LOG_MIN = 3.0, 3
TRACE_RATIO, SHARE_CHANGE, TRACE_MIN = 1.5, 0.3, 10
NULL_Q = 0.99


def flat(x):
    if isinstance(x, (list, tuple)):
        for y in x:
            yield from flat(y)
    elif x:
        yield str(x)


def observations(g):
    # 6 cases have no key_observations, only key_metrics; the official score uses their union
    return g["key_observations"] or [{"type": "metric", "keyword": g["key_metrics"]}]


@lru_cache(maxsize=1)
def ground_truth():
    """uuid -> the label as written (instance, fault_type, fault_description, key_observations, ...)."""
    return {g["uuid"]: g for g in map(json.loads, open(GROUND_TRUTH))}


@lru_cache(maxsize=1)
def keys():
    """case_id -> CaseKey for every labelled case (excluded ones included; callers decide what to use)."""
    gt = ground_truth().values()
    ev = pd.read_csv(OUT)
    ev = ev[ev.status == "countable"]
    out = {}
    for g in gt:
        obs = observations(g)
        items = []
        for r in ev[ev.uuid == g["uuid"]].itertuples():
            o = obs[int(r.i)]
            items.append({"type": r.type, "keywords": list(flat(o["keyword"])),
                          "metrics": r.metrics.split(" | ") if isinstance(r.metrics, str) and r.metrics else [],
                          "where": r.where if isinstance(r.where, str) else "", "subtype": list(flat(o.get("subtype")))})
        # the labelled instance only, as the challenge scores it (not its service, not a pod judged by the data)
        root = RootCause(set(flat(g["instance"])), g["fault_type"], list(g.get("fault_description") or []))
        out[g["uuid"]] = CaseKey(g["uuid"], [root], items, vocabulary="aiops2025", pod_by_data=False)
    return out


def all_metric_names(gt):
    return sorted({k for g in gt for o in observations(g) if o["type"] == "metric" for k in flat(o["keyword"])})


class RawReader(aiops2025.Reader):
    """The same reader without the fingerprint scrub, to tell fingerprints from symptoms."""
    def _scrub(self, df):
        return df


def root_entities(view, g):
    names = set(flat([g["instance"], g["service"], g["source"], g["destination"]]))
    pods = {p for p in view.metrics().entity_name[view.metrics().entity_type == "pod"].unique()}
    ents = set()
    for n in names:
        if n.startswith("tidb-"):
            ents.add("service:" + re.sub(r"-\d+$", "", n))
        elif n.startswith(("aiops-k8s-", "k8s-master")):
            ents.add("node:" + n)
            hosts = view.reader.pod_hosts(view.start_ms, view.end_ms)
            ents |= {f"pod:{aiops2025.NAMESPACE}/{p}" for p in hosts.pod[hosts.node == n]}
        else:
            base = re.sub(r"-\d+$", "", n)
            ents.add("service:" + base)           # a pod's own service also shows its symptoms
            ents |= {f"pod:{aiops2025.NAMESPACE}/{p}" for p in pods if re.fullmatch(re.escape(base) + r"-\d+", p)}
    return ents


def root_kind(g):
    """Calibration group: node faults are checked on the node and every pod on it (10-20 series per metric), so their
    best-of-series scores run higher than those of service and pod faults (a service and its 3 pods)."""
    names = " ".join(flat([g["instance"], g["service"]]))
    return "node" if g["instance_type"] == "node" else "tidb" if "tidb-" in names else "service_pod"


def shapes(v, t, b0, b1, w0, w1, metric):
    """Changes that the sustained level comparison misses:
    stops    the series reported every minute of the baseline but in under half of the window's minutes (a failed
             pod sends nothing: OpenRCA 2.0's "presence bias");
    to_zero  a baseline that never went near zero spends at least 3 window minutes at <= 10% of its median;
    and the single-minute peak score (|value - baseline median| / sigma, as in change_stats but without the 2-minute
    run), which is calibrated per metric like the level score: a node memory stress shows as one minute at 70-85%."""
    b = v[(t >= b0) & (t < b1)]
    w = v[(t >= w0) & (t <= w1)]
    if len(b) < 10:
        return set(), 0.0
    out = {"stops"} if len(w) < 0.5 * ((w1 - w0) // MIN + 1) else set()
    med = float(np.median(b))
    if len(w) and med > 0 and float(b.min()) > 0.1 * med and int((np.abs(w) <= 0.1 * med).sum()) >= 3:
        out.add("to_zero")
    if not len(w):
        return out, 0.0
    floor = max(metric_floor(metric), REL_MIN * abs(med))
    spread = float(np.quantile(b, 0.95) - np.quantile(b, 0.05)) / 4
    sigma = max(1.4826 * float(np.median(np.abs(b - med))), spread, floor / Z_MIN, 1e-9)
    dev = np.abs(w - med)
    return out, float((dev[dev >= floor] / sigma).max()) if (dev >= floor).any() else 0.0


def metric_scores(view, ents, metric_names, s):
    """Per metric: the best level-change score on each window pair (and where), the shapes seen on each, and whether
    the metric had data at the root-cause entities before the fault."""
    df = view.metrics(entities=list(ents), metrics=metric_names, start_ms=s - 30 * MIN, end_ms=s + FAULT_METRIC_MIN * MIN)
    pairs = {"real": (s - 15 * MIN, s, s, s + FAULT_METRIC_MIN * MIN), "null": (s - 30 * MIN, s - 15 * MIN, s - 15 * MIN, s - MIN)}
    out = {}
    for m, gm in df.groupby("metric"):
        r = {"real": 0.0, "null": 0.0, "where": "", "real_shapes": {}, "null_shapes": {}, "data": False,
             "real_peak": 0.0, "null_peak": 0.0}
        for (eid, labels), g in gm.groupby(["entity_id", "labels"]):
            v, t = g.value.to_numpy(float), g.ts_ms.to_numpy()
            ent = eid + (f"{{{labels}}}" if labels else "")
            r["data"] |= int(((t >= s - 15 * MIN) & (t < s)).sum()) >= 3
            for name, (b0, b1, w0, w1) in pairs.items():
                score = (change_stats(v, t, b0, b1, w0, w1, metric_floor(m)) or {}).get("score", 0.0)
                if score > r[name]:
                    r[name] = score
                    if name == "real":
                        r["where"] = ent
                found, peak = shapes(v, t, b0, b1, w0, w1, m)
                for sh in found:
                    r[f"{name}_shapes"].setdefault(sh, ent)
                if peak > r[f"{name}_peak"]:
                    r[f"{name}_peak"] = peak
                    if name == "real":
                        r["peak_where"] = ent
        out[m] = r
    return out


def log_counts(logs, kw, b0, f0, f1):
    m = pd.Series(True, index=logs.index)
    for k in kw:
        m &= logs.body.str.contains(k, case=False, regex=False)
    t = logs.time_ns[m] // 1_000_000
    return int(((t >= b0) & (t < f0)).sum()), int(((t >= f0) & (t <= f1)).sum())


def log_pass(nb, nf, b0, f0, f1):
    return nf >= LOG_MIN and nf / ((f1 - f0) / MIN + 1) >= LOG_RATIO * nb / ((f0 - b0) / MIN)


def trace_pass(tr, svcs, subs, b0, f0, f1):
    """(passes, service, data present) for one window pair."""
    t = tr.start_ns // 1_000_000
    b, f = tr[(t >= b0) & (t < f0)], tr[(t >= f0) & (t <= f1)]
    if b.empty or f.empty:
        return False, "", False
    present = False
    for svc in svcs:
        sb, sf = b.duration_ns[b.service == svc], f.duration_ns[f.service == svc]
        if sb.empty or sf.empty:
            continue
        present = True
        lat = (len(sb) >= TRACE_MIN and len(sf) >= TRACE_MIN and
               max(sf.median() / max(sb.median(), 1), sf.quantile(.95) / max(sb.quantile(.95), 1)) >= TRACE_RATIO)
        share = abs((len(sf) / len(f)) / (len(sb) / len(b)) - 1) >= SHARE_CHANGE
        if ("latency_anomalies" in subs and lat) or ("request_proportion_anomalies" in subs and share):
            return True, svc, True
    return False, "", present


def check_case(args):
    g, split, metric_names = args
    view = aiops2025.load_case(g["uuid"])
    s = int(datetime.fromisoformat(g["start_time"].replace("Z", "+00:00")).timestamp() * 1000) // MIN * MIN
    e = int(datetime.fromisoformat(g["end_time"].replace("Z", "+00:00")).timestamp() * 1000)
    f1 = max(e, s + 5 * MIN)
    obs = observations(g)
    ents = root_entities(view, g)
    kind = root_kind(g)
    scores = metric_scores(view, ents, metric_names, s)          # every metric: also the null sample for calibration
    rows = []
    logs = raw = tr = None
    if any(o["type"] == "log" for o in obs):
        logs = view.logs(start_ms=s - 30 * MIN, end_ms=f1)
        if view.reader.scrub_stats["dropped"]:
            raw = CaseView(view.case, RawReader(), view.start_ms, view.end_ms).logs(start_ms=s - 30 * MIN, end_ms=f1)
    if any(o["type"] == "trace" for o in obs):
        tr = view.traces(start_ms=s - 30 * MIN, end_ms=f1)
    for i, o in enumerate(obs):
        kw = list(flat(o["keyword"]))
        row = {"uuid": g["uuid"], "split": split, "fault_type": g["fault_type"], "kind": kind, "i": i, "type": o["type"],
               "keyword": " | ".join(kw), "metrics": "", "where": "", "real": "", "null": ""}
        if o["type"] == "metric":
            ms = kw
            row["metrics"] = " | ".join(ms)
            have = {m: scores[m] for m in ms if m in scores}
            row["status"] = "no_data" if not any(v["data"] for v in have.values()) else "pending"   # after calibration
            row["where"] = max(have.values(), key=lambda v: v["real"])["where"] if have else ""
            row["real"] = json.dumps({m: round(v["real"], 2) for m, v in have.items()})
            row["null"] = json.dumps({m: round(v["null"], 2) for m, v in have.items()})
            row["real_shapes"] = json.dumps({f"{m} {sh}": e for m, v in have.items() for sh, e in v["real_shapes"].items()})
            row["null_shapes"] = json.dumps({f"{m} {sh}": e for m, v in have.items() for sh, e in v["null_shapes"].items()})
            row["real_peak"] = json.dumps({m: round(v["real_peak"], 2) for m, v in have.items()})
            row["null_peak"] = json.dumps({m: round(v["null_peak"], 2) for m, v in have.items()})
        elif o["type"] == "log":
            nb, nf = log_counts(logs, kw, s - 15 * MIN, s, f1)
            pb, pf = log_counts(logs, kw, s - 30 * MIN, s - 15 * MIN, s - MIN)
            real, null = log_pass(nb, nf, s - 15 * MIN, s, f1), log_pass(pb, pf, s - 30 * MIN, s - 15 * MIN, s - MIN)
            row["real"], row["null"] = f"base={nb} fault={nf}", f"base={pb} fault={pf}"
            fault_logs = ((logs.time_ns // 1_000_000) >= s).sum()
            # a fingerprint names the injector, or its lines were mostly the injector's (removed by the scrub)
            rb, rf = log_counts(raw, kw, s - 15 * MIN, s, f1) if raw is not None else (nb, nf)
            if aiops2025.Reader.INJECTOR.search(" ".join(kw)) or rb + rf > 2 * (nb + nf):
                row["status"], row["real"] = "fingerprint", row["real"] + f" (before scrub: base={rb} fault={rf})"
                rows.append(row)
                continue
            row["status"] = ("no_data" if fault_logs == 0 else "not_visible" if not real
                             else "before_fault" if null else "countable")
        else:
            subs = set(flat(o.get("subtype")))
            real, svc, present = trace_pass(tr, kw, subs, s - 15 * MIN, s, f1)
            null, _, _ = trace_pass(tr, kw, subs, s - 30 * MIN, s - 15 * MIN, s - MIN)
            row["where"], row["real"], row["null"] = svc, str(real), str(null)
            row["status"] = ("no_data" if not present else "not_visible" if not real
                             else "before_fault" if null else "countable")
        rows.append(row)
    null_sample = [{"uuid": g["uuid"], "kind": kind, "metric": m, "null": v["null"], "real": v["real"],
                    "null_peak": v["null_peak"], "real_peak": v["real_peak"]}
                   for m, v in scores.items() if v["data"]]
    return rows, null_sample


def decide_metrics(ev, sample):
    thr = sample.groupby(["metric", "kind"]).agg(threshold=("null", lambda v: v.quantile(NULL_Q)),
                                                 peak_threshold=("null_peak", lambda v: v.quantile(NULL_Q)),
                                                 n=("null", "size")).reset_index()
    t = {(m, k): v for m, k, v in zip(thr.metric, thr.kind, thr.threshold)}
    tp = {(m, k): v for m, k, v in zip(thr.metric, thr.kind, thr.peak_threshold)}

    def how(r, side):
        """How the evidence shows on one window pair: 'level' (score over the threshold), 'stops', 'to_zero'."""
        level = any(v > 0 and v > t.get((m, r.kind), 0) for m, v in json.loads(r[side]).items())
        peak = any(v > 0 and v > tp.get((m, r.kind), 0) for m, v in json.loads(r[f"{side}_peak"]).items())
        return ({"level"} if level else set()) | ({"peak"} if peak else set()) | {
            k.split()[-1] for k in json.loads(r[f"{side}_shapes"])}

    def status(r):
        if r.type != "metric" or r.status != "pending":
            return r.status, ""
        real, null = how(r, "real"), how(r, "null")
        return ("not_visible" if not real else "before_fault" if null else "countable"), " ".join(sorted(real))
    ev[["status", "how"]] = ev.apply(status, axis=1, result_type="expand")
    return ev, thr


def summary(ev):
    pd.set_option("display.width", 250)
    order = ["countable", "before_fault", "not_visible", "no_data", "fingerprint"]
    print("All evidence by modality:")
    print(pd.crosstab(ev.type, ev.status)[[c for c in order if c in ev.status.unique()]].to_string(), "\n")
    per_case = ev.groupby(["uuid", "fault_type"]).agg(n=("status", "size"),
                                                      countable=("status", lambda s: (s == "countable").sum()))
    by_type = per_case.groupby("fault_type").agg(cases=("n", "size"), evidence=("n", "sum"),
                                                 countable=("countable", "sum"),
                                                 cases_with_none=("countable", lambda c: (c == 0).sum()))
    by_type["share"] = (by_type.countable / by_type.evidence).map("{:.0%}".format)
    st = pd.crosstab(ev.fault_type, ev.status)
    by_type = by_type.join(st[[c for c in order[1:] if c in st.columns]])
    print("By fault type (cases not excluded; train and eval):")
    print(by_type.sort_values("cases", ascending=False).to_string(), "\n")
    print(f"Total: {per_case.countable.sum()} countable of {per_case.n.sum()}; "
          f"{(per_case.countable == 0).sum()} of {len(per_case)} cases have none")


def main(args):
    if args and args[0] == "summary":
        summary(pd.read_csv(OUT))
        return
    gt = [json.loads(line) for line in open(GROUND_TRUTH)]
    split = {c.case_id: c.split for c in aiops2025.cases()}
    names = all_metric_names(gt)
    todo = [(g, split[g["uuid"]], names) for g in gt if split[g["uuid"]] != "excluded"]
    rows, sample = [], []
    with ProcessPoolExecutor(16) as ex:
        for k, (r, n) in enumerate(ex.map(check_case, todo, chunksize=2), 1):
            rows += r
            sample += n
            if k % 25 == 0:
                print(f"{k}/{len(todo)}", flush=True)
    ev, _ = decide_metrics(pd.DataFrame(rows), pd.DataFrame(sample))
    ev.to_csv(OUT, index=False)
    summary(ev)


if __name__ == "__main__":
    main(sys.argv[1:])
