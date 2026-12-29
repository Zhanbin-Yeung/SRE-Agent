"""Which cases of the three public benchmarks are used, and for what: their exclusions and splits, written to
data/cases/<dataset>.jsonl (case_id, split, group). Every dataset's cases() takes its splits from there. Our own cases'
list comes from casegen/handoff/split_cases.py instead: they need no filter, since the case generator's gates already
require a fault that shows in the data.

    python -m rca_agent.data.filter                    # write the three case lists from the audited exclusions
    python -m rca_agent.data.filter --audit openrca    # rerun a visibility audit -> data/labels/<dataset>/
    python -m rca_agent.data.filter --audit rca100     #   {visibility,excluded}.csv, then the case lists

The rule, the same for all three, fixed before any model was run or scored on them and looking only at the data:
a case is excluded when its fault left nothing to see in its own data, or the data it needs is missing; never because
it is hard. Its reason is in data/labels/<dataset>/excluded.csv.

AIOps2025 (TRAIN_DATES are training, the other 13 days evaluation): split by Beijing date, because the cases of one
day share telemetry and a day never straddles the split. The dataset injects different faults before and after 06-15
(JVM faults and pod kill only before; code error, DNS error, I/O fault and port misconfiguration only after), so the
training days are two of each period, which hold every one of the 18 types 3-8 times. Its 39 exclusions were audited in
three rounds (2026-10-22/23): a detector screen listed the cases where none of the labelled key evidence could be
reproduced, and each was then judged by hand on the raw data (e.g. a DNS fault on a pod without traffic, node stresses
that never took effect, JVM faults that showed only through the injector's own log lines). Being a human judgment, the
list is not recomputed: data/labels/aiops2025/excluded.csv is read as it is.

OpenRCA and RCA100 (evaluation only) are audited by code, on what the agent sees (the CaseView of the case, clipped to
its visible range) with the agent's own change detector (agent.tools.scan_series, the one scan_anomalies and
query_metrics report from), so "visible" means visible to the agent's tools.

OpenRCA: record.csv gives each failure's time s, component and reason only; a case's root causes are the records
inside its question window. Each one is checked at the component (Market service: all its pods; Telecom database: also
the spans calling it) with baseline [s-16m, s-1m) against [s-1m, s+10m]:
  kind      a metric of the reason's kind (REASON_METRICS: CPU, memory, disk read, ...) changed, stopped or spiked;
            for network, process and database reasons also the component's spans (p50/p95 duration >= 1.5x, error
            share up by >= 5 points, or volume halved); for JVM OOM also an OOM log line
  other     no change of the reason's kind, but some other metric, span or error-log change at the component
  none      nothing at the component changed
  no_baseline  nothing changed, and the component has under 3 minutes of data before s (the day before is missing):
            there is nothing to compare with, so the fault cannot be told from normal
  no_data   the component reports nothing in the visible range
A case is excluded when any of its root causes is none, no_baseline or no_data (a case with two failures needs both).
"other" is kept: the component can be found, only the reason is hard. The same check on a fault-free pair (baseline
[s-46m, s-31m) against [s-31m, s-20m], kept only when no failure of the system lies within 50 minutes before s)
measures how often it fires by chance; it is printed with the summary.

RCA100: each case's answer key has reasoning steps; the cause steps carry checkpoints (signal, comparator, expected
value, time hint). A checkpoint is reproduced when some series of that signal at the step's target (its service,
instances, operations, deployment or node) meets the comparator within 10% of the expected value in the hinted time
+-2 minutes. Events checkpoints count events whose reason is the signal. A case is excluded when none of its cause
checkpoints is reproduced and the agent's change detector finds no change at the root-cause entities either.

This file reads answers (to audit; the exclusion lists name faults). It runs offline and writes only case ids and
splits; nothing that runs in an episode imports it.
"""
import json
import re
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import timezone
from pathlib import Path

import numpy as np
import pandas as pd

from ..agent.tools import Context, scan_series
from ..answers import openrca as openrca_answers, rca100 as rca100_answers
from . import aiops2025, openrca, rca100
from .case_view import CaseView
from .openrca import SYSTEMS
from .openrca.reader import Reader as OpenRCAReader
from .schema import CASE_LISTS

ROOT = Path(__file__).resolve().parents[2]
LABELS = ROOT / "data/labels"
MIN = 60_000
TRAIN_DATES = {"2025-06-09", "2025-06-11", "2025-06-17", "2025-06-19"}
TRACE_RATIO, ERROR_SHARE, VOLUME_DROP, TRACE_MIN = 1.5, 0.05, 0.5, 10
LOG_RATIO, LOG_MIN = 3.0, 3
BEFORE_SHARE = 0.5

# Reason keyword -> metric-name pattern of that kind (case-insensitive; across Market, Bank and Telecom names). The
# first matching keyword wins, so the JVM reasons come before plain CPU and memory.
REASON_METRICS = [
    (r"JVM Out of Memory", r"heap|mem|gc"),
    (r"JVM CPU", r"cpu|gc|thread"),
    (r"CPU", r"cpu|load"),
    (r"memory", r"mem|swap|rss|working_set|heap"),
    (r"read", r"read|rd_|disk|(?<![a-z])io(?![a-z])|dsk"),
    (r"write", r"writ|wr_|disk|(?<![a-z])io(?![a-z])|dsk"),
    (r"disk space", r"disk|(?<![a-z])fs|space|avail|dsk"),
    (r"network|packet|latency|delay|loss", r"net|tcp|packet|receive|transmit|retrans|ping|recv|sent|traffic|socket"),
    (r"process termination", r"."),
    (r"db connection", r"sess|connect|login|proc"),
    (r"db close", r"."),
]
TRACE_REASONS = r"network|packet|latency|delay|loss|process|db "
OOM_LOG = r"OutOfMemory|\bOOM\b|java heap space"


WHY = {"none": "{c} 在 {t} 前后指标、链路、日志都没有变化（{r}）",
       "no_baseline": "数据集缺故障前的数据（{c} 的数据从故障前几分钟才开始），没有基线可比，看不出变化（{r}）",
       "no_data": "{c} 在可见时间段内没有任何数据（{r}）",
       "kind": "另一个根因看得见，但本题要答对全部根因（{c}，{r}）",
       "other": "另一个根因看得见，但本题要答对全部根因（{c}，{r}）"}


def reason_pattern(reason):
    return next(p for k, p in REASON_METRICS if re.search(k, reason, re.I))


# --- OpenRCA: visibility audit -------------------------------------------------------------------------------------------------------
def _members(view, system, comp):
    """Metric entities, and the span and log pods or services, that stand for the component."""
    ents = view.metrics()[["entity_id", "entity_name"]].drop_duplicates()
    if system.startswith("market") and not re.search(r"-\d$|^node", comp):     # a service: all its pods too
        names = {n for n in ents.entity_name if view.reader.service_of(n) == comp} | {comp}
    else:
        names = {comp}
    return set(ents.entity_id[ents.entity_name.isin(names)]), names


def _span_change(view, names, b0, b1, w0, w1):
    tr = view.traces(start_ms=b0, end_ms=w1)
    if tr.empty:
        return None, False
    sel = tr[tr.pod.isin(names) | tr.service.isin(names) | tr.peer_service.isin(names)]   # Bank, Telecom: services
    if sel.empty:
        return None, False
    t = sel.start_ns // 1_000_000
    b, w = sel[(t >= b0) & (t < b1)], sel[(t >= w0) & (t <= w1)]
    out = []
    rb, rw = len(b) / (b1 - b0), len(w) / (w1 - w0 + MIN)
    if len(b) >= TRACE_MIN and rw <= VOLUME_DROP * rb:
        out.append(f"spans {len(b) / (b1 - b0) * MIN:.0f}->{len(w) / (w1 - w0 + MIN) * MIN:.0f}/min")
    if len(b) >= TRACE_MIN and len(w) >= TRACE_MIN:
        for q in (0.5, 0.95):
            x, y = b.duration_ns.quantile(q), w.duration_ns.quantile(q)
            if x > 0 and y >= TRACE_RATIO * x:
                out.append(f"span p{int(q * 100)} {x / 1e6:.0f}->{y / 1e6:.0f}ms")
                break
        eb, ew = (b.status_code == 2).mean(), (w.status_code == 2).mean()
        if ew - eb >= ERROR_SHARE:
            out.append(f"span errors {eb:.0%}->{ew:.0%}")
    return "; ".join(out) or None, True


def _log_change(view, names, b0, b1, w0, w1, pattern=None):
    lg = view.logs(start_ms=b0, end_ms=w1)
    lg = lg[lg.pod.isin(names) | lg.service.isin(names)]                  # Bank's components are services
    if lg.empty:
        return None, False
    if pattern:
        hit = lg[lg.body.str.contains(pattern, case=False, regex=True)]
    else:
        hit = lg[lg.level.isin(["error", "fatal"])]
    t = hit.time_ns // 1_000_000
    nb, nw = int(((t >= b0) & (t < b1)).sum()), int(((t >= w0) & (t <= w1)).sum())
    rate_b, rate_w = nb / (b1 - b0), nw / (w1 - w0 + MIN)
    if nw >= LOG_MIN and rate_w >= LOG_RATIO * rate_b:
        return f"{'OOM' if pattern else 'error'} log lines {nb}->{nw}", True
    return None, True


def check_root(view, ctx, system, comp, reason, s, null=False):
    """One root cause on one window pair -> (status, kind evidence, other evidence)."""
    s = s // MIN * MIN
    if null:
        b0, b1, w0, w1 = s - 46 * MIN, s - 31 * MIN, s - 31 * MIN, s - 20 * MIN
    else:
        b0, b1, w0, w1 = s - 16 * MIN, s - MIN, s - MIN, s + 10 * MIN
    ids, names = _members(view, system, comp)
    df = view.metrics(entities=sorted(ids), start_ms=b0, end_ms=w1)
    res = scan_series(df, b0, b1, w0, w1, ctx.floors, ctx.metric_minutes)
    has_data = len(df) > 0
    kind, other = [], []
    if len(res):
        hit = res[res.onset.notna() | res.stopped.notna() | res.spike.notna()]
        pat = reason_pattern(reason)
        for r in hit.itertuples():
            how = "stopped" if pd.notna(r.stopped) else "spike" if r.onset is None or pd.isna(r.onset) else "changed"
            txt = f"{r.entity.split(':', 1)[1]} {r.metric} {how} {r.base:.3g}->{r.peak if how != 'spike' else r.spike['value']:.3g}"
            (kind if re.search(pat, r.metric, re.I) else other).append(txt)
    span, has_spans = _span_change(view, names, b0, b1, w0, w1)
    if span:
        (kind if re.search(TRACE_REASONS, reason, re.I) else other).append(span)
    if re.search("OOM", reason):
        oom, _ = _log_change(view, names, b0, b1, w0, w1, OOM_LOG)
        if oom:
            kind.append(oom)
    err, has_logs = _log_change(view, names, b0, b1, w0, w1)
    if err:
        other.append(err)
    before = len(df) and df.ts_ms[df.ts_ms < b1].floordiv(MIN).nunique() >= 3     # change_stats needs 3 points
    status = ("kind" if kind else "other" if other else "no_data" if not (has_data or has_spans or has_logs) else
              "none" if before else "no_baseline")
    return status, kind, other


def _openrca_case(args):
    system, case_id, roots, all_ms = args
    view = openrca.load_case(case_id)
    ctx = Context(view)
    rows = []
    for r in roots:
        s = int(r["ms"])
        st, kind, other = check_root(view, ctx, system, r["component"], r["reason"], s)
        # fault-free pair: same component and reason, 20-46 minutes earlier, no failure within 50 minutes before s
        null = None
        if not any(s - 50 * MIN <= t < s for t in all_ms):
            nv = CaseView(view.case, OpenRCAReader(system), s - 50 * MIN, s)
            null = check_root(nv, Context(nv), system, r["component"], r["reason"], s, null=True)[0]
        rows.append({"case_id": case_id, "system": system, "task_type": view.case.meta["task_type"],
                     "n_roots": len(roots), "time_utc": pd.Timestamp(s, unit="ms", tz=timezone.utc).isoformat(),
                     "component": r["component"], "reason": r["reason"], "status": st,
                     "kind_evidence": " | ".join(kind[:6]), "other_evidence": " | ".join(other[:6]),
                     "null_status": null})
    return rows


def run_openrca():
    todo = []
    for system in SYSTEMS:
        roots = openrca_answers.root_causes(system)
        all_ms = sorted(int(r["ms"]) for rs in roots.values() for r in rs)
        todo += [(system, cid, rs, all_ms) for cid, rs in roots.items()]
    rows = []
    with ProcessPoolExecutor(8) as ex:
        for k, r in enumerate(ex.map(_openrca_case, todo), 1):
            rows += r
            if k % 25 == 0:
                print(f"{k}/{len(todo)}", flush=True)
    return pd.DataFrame(rows)


# --- RCA100: visibility audit --------------------------------------------------------------------------------------------------------
_ISO = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?[+-]\d{2}:\d{2}")


def _hint(text, case):
    """The step's time hint as (start, end) ms; the alert window when the hint gives no two timestamps."""
    text = re.split(r"baseline", text or "", flags=re.I)[0]      # some hints go on to quote the baseline window
    ts = sorted(pd.Timestamp(t).value // 1_000_000 for t in _ISO.findall(text))
    if len(ts) >= 2 and ts[-1] > ts[0]:
        return ts[0], ts[-1]
    return case.window_start_ms, case.window_end_ms


def _related(names, target, service_of):
    """Entity names that stand for a target: itself, its instances and operations, or the pods of its service (a pod
    named in the key is sometimes a replica that no longer reports)."""
    svc = service_of(target.split("::")[0])
    return {n for n in names if n == target or n.startswith((target + "-", target + "::"))
            or service_of(n.split("::")[0]) == svc}


def _meets(values, comparator, expected):
    tol = 0.1 * abs(expected)
    if comparator == ">=":
        return values >= expected - tol
    if comparator == "<=":
        return values <= expected + tol
    return np.abs(values - expected) <= max(tol, 1e-9)


def _checkpoint(view, o, ents, h0, h1):
    """(reproduced in [h0-2m, h1+2m], normal state) for one checkpoint. Normal state: on every series that meets it in
    the window, it also holds in at least half of the 15 minutes before (node_ready_status == 1, a request count under a
    cap it never reaches); an earlier burst of the same fault inside those 15 minutes does not make it normal."""
    e = o["expected"]
    w0, w1, b0 = h0 - 2 * MIN, h1 + 2 * MIN, h0 - 17 * MIN
    if o["source_type"] == "events":
        ev = view.events(start_ms=b0, end_ms=w1)
        ev = ev[(ev.reason == o["signal"]) & ev.object_name.map(lambda n: any(n.startswith(x) for x in ents))]
        n_w, n_b = int((ev.time_ms >= w0).sum()), int((ev.time_ms < h0 - 2 * MIN).sum())
        return bool(_meets(np.array([n_w]), e["comparator"], e["value"])[0]), n_b >= max(n_w, 1)
    if o["source_type"] != "metric":
        return None, None
    df = view.metrics(metrics=[o["signal"]], start_ms=b0, end_ms=w1)
    df = df[df.entity_name.isin(ents)]
    if df.empty:
        return None, None
    shares = []
    for _, g in df.groupby("entity_id"):
        g = g.sort_values("ts_ms")
        v, t = g.value.to_numpy(float), g.ts_ms.to_numpy()
        per_min = v + np.r_[0, v[:-1]]          # keys sometimes quote per-minute sums of 30-second points
        met = _meets(v, e["comparator"], e["value"])
        if e["comparator"] == ">=":
            met |= _meets(per_min, ">=", e["value"])
        if met[(t >= w0) & (t <= w1)].any():
            shares.append(met[t < w0].mean() if (t < w0).any() else 0.0)
    if not shares:
        return False, False
    return True, min(shares) >= BEFORE_SHARE


def _rca100_case(tid):
    key = rca100_answers.raw(tid)
    raw = key["raw_ground_truth"]
    view = rca100.load_case(tid)
    ctx = Context(view)
    names = set(view.metrics().entity_name)
    so = view.reader.service_of
    cps, change = [], []
    for s in raw["reasoning"]["steps"]:
        if s["step_type"] != "cause":
            continue
        h0, h1 = _hint(s.get("time_range_hint"), view.case)
        ents = _related(names, s["target"], so)
        for o in s.get("observability") or []:
            met, before = _checkpoint(view, o, ents, h0, h1)
            st = ("no_data" if met is None else "reproduced" if met and not before else
                  "normal_state" if met else "not_met")
            cps.append(f"{s['target']} {o['signal']} {o['expected']['comparator']} {o['expected']['value']:.4g}: {st}")
        # the agent's change detector at the step's target: baseline 15 minutes before the hinted window
        ids = sorted(set(view.metrics()[lambda d: d.entity_name.isin(ents)].entity_id))
        b0, b1, w0, w1 = h0 - 17 * MIN, h0 - 2 * MIN, h0 - 2 * MIN, max(h1, h0 + 5 * MIN) + 2 * MIN
        res = scan_series(view.metrics(entities=ids, start_ms=b0, end_ms=w1), b0, b1, w0, w1, ctx.floors,
                          ctx.metric_minutes)
        if len(res):
            hit = res[res.onset.notna() | res.stopped.notna()]
            change += [f"{r.entity.split(':', 1)[1]} {r.metric} {'stopped' if pd.notna(r.stopped) else 'changed'} "
                       f"{r.base:.3g}->{r.peak:.3g}" for r in hit.itertuples()]
    status = ("reproduced" if any(c.endswith(": reproduced") for c in cps) else "changed" if change else
              "no_data" if all(c.endswith(": no_data") for c in cps) else "none")
    return {"case_id": tid, "fault_type": "+".join(key["root_cause_types"]),
            "root_cause": "+".join(key["root_cause_entities"]), "status": status, "checkpoints": " | ".join(cps),
            "detector_changes": " | ".join(change[:6]), "n_changes": len(change)}


def run_rca100():
    with ProcessPoolExecutor(8) as ex:
        return pd.DataFrame(ex.map(_rca100_case, [c.case_id for c in rca100.cases()]))


def audit(ds):
    """Rerun the visibility audit of OpenRCA or RCA100 -> data/labels/<ds>/{visibility,excluded}.csv."""
    out = LABELS / ds
    out.mkdir(parents=True, exist_ok=True)
    if ds == "openrca":
        df = run_openrca()
        bad = df[df.status.isin(["none", "no_baseline", "no_data"])]
        exc = df[df.case_id.isin(bad.case_id)].copy()
        exc["why"] = [WHY[r.status].format(c=r.component, t=r.time_utc, r=r.reason) for r in exc.itertuples()]
        print(pd.crosstab(df.system, df.status), "\n")
        null = df[df.null_status.notna()]
        print(f"Fault-free pairs ({len(null)} root causes): how often the same check fires by chance")
        print(null.null_status.value_counts().to_string(), "\n")
    else:
        df = run_rca100()
        exc = df[df.status.isin(["none", "no_data"])].assign(why="原因检查点没有复现，根因实体上也没有任何变化")
        print(df.status.value_counts().to_string(), "\n")
    df.to_csv(out / "visibility.csv", index=False)
    exc.to_csv(out / "excluded.csv", index=False)
    print(f"{exc.case_id.nunique()} of {df.case_id.nunique()} cases excluded -> {out / 'excluded.csv'}")


# --- the case lists ---------------------------------------------------------------------------------------------------
def _excluded(ds):
    exc = pd.read_csv(LABELS / ds / "excluded.csv")
    return set(exc["uuid" if ds == "aiops2025" else "case_id"])


def case_lists():
    """dataset -> [{case_id, split, group}] of the three public benchmarks."""
    out = {}
    exc = _excluded("aiops2025")
    out["aiops2025"] = [{"case_id": c.case_id, "split": "excluded" if c.case_id in exc else
                         "train" if c.meta["bj_date"] in TRAIN_DATES else "eval", "group": c.meta["bj_date"]}
                        for c in aiops2025.cases()]
    exc = _excluded("openrca")
    out["openrca"] = [{"case_id": c.case_id, "split": "excluded" if c.case_id in exc else "eval",
                       "group": c.meta["system"]} for c in openrca.cases()]
    exc = _excluded("rca100")
    out["rca100"] = [{"case_id": c.case_id, "split": "excluded" if c.case_id in exc else "eval", "group": ""}
                     for c in rca100.cases()]
    return out


def write_case_lists():
    for ds, rows in case_lists().items():
        with open(CASE_LISTS / f"{ds}.jsonl", "w") as f:
            f.writelines(json.dumps(r, ensure_ascii=False) + "\n" for r in rows)
        n = pd.Series([r["split"] for r in rows]).value_counts()
        print(f"{ds}: " + ", ".join(f"{s} {n[s]}" for s in ("train", "eval", "excluded") if s in n),
              f"-> {CASE_LISTS / f'{ds}.jsonl'}")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--audit"]:
        audit(sys.argv[2])
    write_case_lists()
