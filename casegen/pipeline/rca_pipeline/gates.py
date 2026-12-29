"""Validity gates G1-G8 for one injection event (docs/pipeline.md, "Gates"), the G9 triage, and for two-fault
events the per-fault gates plus G10 (the faults can be told apart).

Each gate returns {"result": "pass" | "fail" | "uncertain", "reason": ..., "evidence": {...}}. Any fail rejects the
event; otherwise any uncertain sends it to review (G9); otherwise it is accepted. Thresholds live in detect.py
(MIN_EFFECT, Z, RUN) and here (the constants below); they were set by hand and checked while calibrating the faults.
"""
import numpy as np
import pandas as pd

from . import detect
from .detect import STEP_MS, assess, bin_of

ONSET_PASS_BINS, ONSET_UNSURE_BINS = 2, 4      # G4: root onset at most 1 min (pass) / 2 min (review) after injection
NEAR_MISS = 0.5                                # G2/G3: mean shift >= half the strict effect -> review instead of fail
BASELINE_ENTRY_MAX_ERR, BASELINE_ENTRY_MED_ERR = 0.02, 0.005   # G7
COVERAGE_BIN_MS, COVERAGE_LOW = 60_000, 0.3    # G8: a minute with < 30 % of the median volume is a hole
NEW_POD_GRACE_MS = 60_000


def _gate(result, reason, **evidence):
    return {"result": result, "reason": reason, "evidence": evidence}


class Root:
    """The root-cause entity of an event and the KPI entities that describe it: the entity itself, its services,
    their operations and pods ("self"), or the services calling it ("callers")."""

    def __init__(self, rec, spec, topology, k):
        r = rec.get("root") or {"entity_id": rec["target"], "level": spec["level"],   # the first records lack root
                                "services": [rec["target"].split(":", 1)[1]], "affected": {}}
        self.entity, self.level, self.services = r["entity_id"], r["level"], list(r["services"])
        e = topology["edges"]
        ids = {x["id"] for x in topology["entities"]}
        # service -> deployment from the spans' pod attribute, or by name: cart's spans carry no pod attribute, so
        # without the name match its pods (and their ready / restarts KPIs) were never looked at
        deps = {x["dst"] for x in e if x["relation"] == "runs_as" and x["src"].split(":", 1)[1] in self.services}
        deps |= {d for s in self.services if (d := f"deployment:otel-demo/{s}") in ids}
        topo_pods = sorted({x["dst"] for x in e if x["relation"] == "manages" and x["src"] in deps})
        affected = (r.get("affected") or {}).get("pods") or []
        self.pods = affected or topo_pods
        topo_pods = sorted(set(topo_pods) | set(affected))
        self.vars = {"service": self.services[0] if self.services else "", "pod": self.pods[0] if self.pods else "",
                     "node": self.entity if self.level == "node" else ""}
        own = [self.entity] + [x for s in self.services for x in [f"service:{s}"] + k.operations(s)] + topo_pods
        self.self_entities = list(dict.fromkeys(own))
        up = detect.callers(topology)
        cs = sorted({c for s in self.services for c in up.get(s, ())} - set(self.services))
        self.caller_entities = [x for c in cs for x in [f"service:{c}"] + k.operations(c)]

    def entities(self, scope):
        return self.caller_entities if scope == "callers" else self.self_entities

    def fill(self, template):
        return template.format(**self.vars)


def _item(item):
    """"metric[:up|down][@callers]" -> (metric, direction, scope)."""
    body, _, scope = item.partition("@")
    m, _, d = body.partition(":")
    return m, d or ("down" if m in ("request_count", "ready", "available_replicas") else "up"), scope or "self"


def g1_effective(k, root, spec, ts, te, spans, base_end=None):
    """base_end: end of the baseline for span counts (the first fault's start, for the second fault of a pair)."""
    base_end = base_end or ts
    checks = []
    for sig in spec["expected_signals"]:
        if "any_of" in sig:     # alternative fingerprints, e.g. a leak shows as growing memory or, when strong, OOM restarts
            sub = g1_effective(k, root, {"expected_signals": sig["any_of"]}, ts, te, spans, base_end)["evidence"]["checks"]
            ok = [c for c in sub if c["ok"]]
            checks.append({"signal": sig, "ok": bool(ok), **(ok[0] if ok else {"alternatives": sub})})
        elif "entity" in sig:
            d = sig.get("direction", "up")
            ents = root.entities("callers") if sig.get("scope") == "callers" else [root.fill(sig["entity"])]
            rs = [{"entity_id": e, **assess(k.get(e, sig["metric"]), sig["metric"], ts, te, d)} for e in ents]
            hits = [r for r in rs if r["significant"] or detect.window_shift(r)]
            best = hits[0] if hits else (max(rs, key=lambda r: r.get("mean_shift") or -1e18) if rs else
                                         {"reason": "no entity to evaluate"})
            checks.append({"signal": sig, "ok": bool(hits), **best})
        elif sig.get("source") == "spans":
            m = (spans["service"] == sig["service"]) & spans["status_message"].str.contains(sig["status_message"],
                                                                                            regex=False, na=False)
            t = spans.loc[m, "start_ns"] // 1_000_000
            n_f, n_b = int(((t >= ts) & (t < te)).sum()), int((t < base_end).sum())
            base_min = max((base_end - k.grid[0]) / 60_000, 1)
            rate_f, rate_b = n_f / max((te - ts) / 60_000, 1e-9), n_b / base_min
            ok = bool(n_f >= 3 and rate_f >= 5 * rate_b)
            checks.append({"signal": sig, "ok": ok, "count_fault": n_f, "count_baseline": n_b,
                           "per_min_fault": round(rate_f, 3), "per_min_baseline": round(rate_b, 3)})
    n_ok = sum(c["ok"] for c in checks)
    if n_ok == len(checks):
        return _gate("pass", "every expected signal of the fault is present", checks=checks)
    if n_ok == 0:
        why = "no expected signal appeared"
        kpi = [c for c in checks if "entity" in c["signal"] or "any_of" in c["signal"]]
        if kpi and all(c.get("reason", "").startswith("no ") for c in kpi):
            why += " (no data on the target: the faulty code path was probably never exercised)"
        return _gate("fail", why, checks=checks)
    return _gate("uncertain", f"{n_ok}/{len(checks)} expected signals present", checks=checks)


def _strict_any(k, entity_ids, metric_dirs, ts, te):
    best, near = None, []
    for eid in entity_ids:
        for metric, d in metric_dirs:
            r = assess(k.get(eid, metric), metric, ts, te, d, "strict")
            if r["significant"] and (best is None or r["onset_ms"] < best["onset_ms"]):
                best = {"entity_id": eid, **r}
            elif r.get("mean_shift") is not None and r["mean_shift"] >= NEAR_MISS * r["min_effect"]:
                near.append({"entity_id": eid, **r})
    return best, sorted(near, key=lambda r: -r["mean_shift"] / max(r["min_effect"], 1e-9))[:3]


def _root_items(k, root, spec, ts, te, level):
    """Every (entity, metric) the catalog lists as a root KPI, assessed at `level`."""
    out = []
    for item in spec["root_kpis"]:
        m, d, scope = _item(item)
        for eid in root.entities(scope):
            out.append({"entity_id": eid, "scope": scope, **assess(k.get(eid, m), m, ts, te, d, level)})
    return out


def g2_root_abnormal(k, root, spec, ts, te):
    rs = _root_items(k, root, spec, ts, te, "strict")
    sig = sorted([r for r in rs if r["significant"]], key=lambda r: r["onset_ms"])
    best = sig[0] if sig else None
    near = sorted([r for r in rs if not r["significant"] and r.get("mean_shift") is not None
                   and r["mean_shift"] >= NEAR_MISS * r["min_effect"]],
                  key=lambda r: -r["mean_shift"] / max(r["min_effect"], 1e-9))[:3]
    if best:
        return _gate("pass", f"{best['entity_id']} {best['metric']} clearly off baseline", strongest=best)
    if near:
        return _gate("uncertain", "root KPIs moved, but less than the strict effect size", near_misses=near)
    return _gate("fail", "root-cause KPIs show no clear deviation from baseline")


def g3_user_visible(k, prop, ts, te):
    """A user-facing operation changed clearly, on an entry service the fault propagated to, and not before the root
    went wrong. A system-wide hiccup that happens to fall in the fault window (seen at 17:12 on 2026-10-20 during a
    1 % payment fault) must not count as the fault being user-visible."""
    sig = detect.APM_SIGNALS + [("request_count", "down")]
    reached = [s for s in detect.ENTRY_SERVICES if s in prop["nodes"]]
    ents = [e for s in reached for e in [f"service:{s}"] + k.operations(s)]
    best, near = _strict_any(k, ents, sig, ts, te)
    root_onset = min((n["onset_ms"] for n in prop["nodes"].values()), default=None)
    if best and best["onset_ms"] >= root_onset - STEP_MS:
        return _gate("pass", f"entry {best['entity_id']} {best['metric']} clearly off baseline", strongest=best)
    if near:
        return _gate("uncertain", "entry KPIs moved along the propagation path, but less than the strict effect size",
                     near_misses=near)
    other, _ = _strict_any(k, [e for s in detect.ENTRY_SERVICES for e in [f"service:{s}"] + k.operations(s)], sig, ts, te)
    if other:
        return _gate("fail", "the entry changed, but not along the root cause's propagation path (unrelated noise?)",
                     unrelated=other)
    return _gate("fail", "no user-facing operation changed clearly")


def g4_time_aligned(k, root, spec, ts, te):
    sig = sorted([r for r in _root_items(k, root, spec, ts, te, "lenient") if r["significant"]],
                 key=lambda r: r["onset_ms"])
    best = sig[0] if sig else None
    if best is None:
        return _gate("fail", "root KPIs have no onset inside the fault window")
    delay = (best["onset_ms"] - bin_of(ts)) // STEP_MS
    ev = {"onset_ms": best["onset_ms"], "delay_bins": int(delay), "signal": f"{best['entity_id']} {best['metric']}",
          "scope": best["scope"]}
    if delay <= ONSET_PASS_BINS:
        return _gate("pass", f"anomaly starts {delay} bin(s) after injection", **ev)
    if delay <= ONSET_UNSURE_BINS:
        return _gate("uncertain", f"anomaly starts {delay} bins after injection", **ev)
    return _gate("fail", f"anomaly starts {delay} bins after injection", **ev)


def g5_propagation(prop):
    nodes = {s: n["onset_ms"] for s, n in prop["nodes"].items()}
    if prop["reached_entry"]:
        return _gate("pass", "time-consistent path from the root to the entry", onsets=nodes, edges=prop["edges"])
    if nodes:
        return _gate("fail", "propagation stops before reaching the entry", onsets=nodes, edges=prop["edges"])
    return _gate("fail", "root service shows no anomaly to propagate from")


def side_effects(k, metrics, events, topology, lo, hi, ref_lo, ref_hi, ev_range=None):
    """Pod restarts, readiness loss, pod replacement, OOM kills and Warning events in [lo, hi) compared with the
    reference window [ref_lo, ref_hi). `ev_range` overrides [lo, hi) for the Warning events."""
    found = {}
    pods = [e for e in topology["entities"] if e["type"] == "pod"]
    for p in pods:
        r = k.get(p["id"], "restarts")
        if r is not None:
            a, b = r[(r.index >= lo) & (r.index < hi)].max(), r[(r.index >= ref_lo) & (r.index < ref_hi)].max()
            if pd.notna(a) and pd.notna(b) and a > b:
                found.setdefault("restart", []).append(p["name"])
                if "OOMKilled" in (p["props"].get("last_termination_reasons") or []):
                    found.setdefault("oom", []).append(p["name"])
        rd = k.get(p["id"], "ready")
        if rd is not None:
            a, b = rd[(rd.index >= lo) & (rd.index < hi)].min(), rd[(rd.index >= ref_lo) & (rd.index < ref_hi)].min()
            if pd.notna(a) and a < 1 and (pd.isna(b) or b >= 1):
                found.setdefault("not_ready", []).append(p["name"])
        first = p["props"].get("first_seen_ms")
        if first and lo + NEW_POD_GRACE_MS < first < hi:
            found.setdefault("replaced_pod", []).append(p["name"])
    if len(events):
        ev_lo, ev_hi = ev_range or (lo, hi)
        w = events[(events["type"] == "Warning") & (events["time_ms"] >= ev_lo) & (events["time_ms"] < ev_hi)]
        if len(w):
            found["warning_event"] = sorted({f"{r.object_name}: {r.reason}" for r in w.itertuples()})
    return found


def g6_no_side_effects(k, metrics, events, topology, spec, ts, te, w_end, ev_cut):
    # restart_after faults: the runner restarts the service itself right after reverting (cleanup, not a symptom)
    hi = bin_of(te) if spec.get("restart_after") else w_end
    found = side_effects(k, metrics, events, topology, ts, hi, k.grid[0], ts, ev_range=(min(ts, ev_cut), hi))
    expected = set(spec.get("expected_side_effects", []))
    if "restart" in expected:
        expected.add("not_ready")    # a restarting container is briefly not ready (recommendation OOM, 2026-10-21)
    unexpected = {c: v for c, v in found.items() if c not in expected}
    if unexpected:
        return _gate("fail", f"unexpected consequences: {sorted(unexpected)}", found=found)
    return _gate("pass", "no unexpected consequences" + (f" (expected: {sorted(found)})" if found else ""), found=found)


def g7_clean_baseline(k, metrics, events, topology, rec, other_injections, w_start, ts, ev_cut):
    problems, ev = [], {}
    # the planned baseline, not the export window: that one is widened to whole 30 s bins and may reach a few seconds
    # into the previous injection's (long finished) recovery period
    base_start = ts - int(rec["planned"]["baseline_s"] * 1000)
    overlap = [o["event_id"] for o in other_injections if o["event_id"] != rec["event_id"] and o.get("t_start_ms")
               and o["t_start_ms"] < ts and (o.get("t_end_ms") or ts) + o["planned"]["recovery_s"] * 1000 > base_start]
    if overlap:
        problems.append(f"overlaps injections {overlap}")
    e = k.get("service:frontend-proxy", "error_rate")
    if e is not None:
        b = e[(e.index >= w_start) & (e.index < bin_of(ts))].dropna()
        ev["entry_error_rate_max"], ev["entry_error_rate_median"] = float(b.max()), float(b.median())
        if b.max() > BASELINE_ENTRY_MAX_ERR or b.median() > BASELINE_ENTRY_MED_ERR:
            problems.append("entry error rate already raised in the baseline")
    # pods already running at the window start are first seen within one snapshot interval, inside the grace period
    # up to the bin holding the injection, which already shows the fault (e.g. the restart pod-failure causes)
    found = side_effects(k, metrics, events, topology, w_start + STEP_MS, bin_of(ts), w_start, w_start + STEP_MS,
                         ev_range=(w_start + STEP_MS, min(bin_of(ts), ev_cut)))
    if found:
        problems.append(f"baseline already has {sorted(found)}")
        ev["baseline_side_effects"] = found
    pre = rec.get("precheck", {})
    if not pre.get("flags_clean", True) or pre.get("dirty"):
        problems.append(f"environment was not clean before injecting: {pre.get('dirty') or 'flags'}")
    if problems:
        return _gate("fail", "; ".join(problems), **ev)
    return _gate("pass", "baseline is quiet and free of other injections", **ev)


def g8_complete(times_by_modality, w_start, w_end, ts, te, gap_expected=False):
    """Holes are a fail, except inside the fault window (+2 min) when the fault itself silences a node, and except
    for traces and logs inside the fault window while the metrics have no hole at all. Metrics are scraped on a
    clock, spans and logs come with requests: a fault that throttles the frontend (cpuLimit 100m) cuts the traffic of
    the whole shop to 10-30 %, and the recording is intact while that happens."""
    report, worst = {}, "pass"
    grid = np.arange(w_start // COVERAGE_BIN_MS * COVERAGE_BIN_MS, w_end, COVERAGE_BIN_MS)

    def low_minutes(t_ms):
        counts = pd.Series(t_ms // COVERAGE_BIN_MS * COVERAGE_BIN_MS).value_counts().reindex(grid, fill_value=0)
        counts = counts.iloc[1:-1] if len(counts) > 2 else counts   # edge minutes are partial
        return counts, counts < COVERAGE_LOW * max(counts.median(), 1)

    recording_ok = "metrics" in times_by_modality and not low_minutes(times_by_modality["metrics"])[1].any()
    for name, t_ms in times_by_modality.items():
        counts, low = low_minutes(t_ms)
        in_fault = low[(low.index >= ts) & (low.index < te)].to_numpy()
        consecutive = bool(np.any(in_fault[1:] & in_fault[:-1])) if len(in_fault) > 1 else False
        if gap_expected or (recording_ok and name in ("traces", "logs")):
            low = low[(low.index < ts) | (low.index >= te + 120_000)]
            consecutive = False
        frac = float(low.mean())
        res = "fail" if frac > 0.10 or consecutive else "uncertain" if frac > 0.05 else "pass"
        report[name] = {"holes": int(low.sum()), "minutes": len(low), "median_per_min": float(counts.median()),
                        "hole_minutes_in_fault": int(in_fault.sum()), "result": res}
        worst = max(worst, res, key=["pass", "uncertain", "fail"].index)
    return _gate(worst, "every modality is continuous" if worst == "pass" else "holes in some modality", **report)


def evaluate(rec, spec, metrics, events, topology, spans, times_by_modality, other_injections):
    ts, te = rec["t_start_ms"], rec["t_end_ms"]
    w_start, w_end = rec["window"]["start_ms"], rec["window"]["end_ms"]
    # Kubernetes event times are truncated to whole seconds: an event the injection caused 0.2 s after applying it
    # can carry a time just before the apply (a FailedScheduling caused by podPendingUnschedulable)
    ev_cut = (rec.get("apply", {}).get("t_apply_ms") or ts) // 1000 * 1000
    k = detect.KPIs(metrics, w_start, w_end)
    root = Root(rec, spec, topology, k)
    g4 = g4_time_aligned(k, root, spec, ts, te)
    prop = detect.propagation(k, topology, root.services, ts, te, seed_onset_ms=g4["evidence"].get("onset_ms"),
                              seed_first=g4["evidence"].get("scope") == "callers")
    gates = {
        "G1": g1_effective(k, root, spec, ts, te, spans),
        "G2": g2_root_abnormal(k, root, spec, ts, te),
        "G3": g3_user_visible(k, prop, ts, te),
        "G4": g4,
        "G5": g5_propagation(prop),
        "G6": g6_no_side_effects(k, metrics, events, topology, spec, ts, te, w_end, ev_cut),
        "G7": g7_clean_baseline(k, metrics, events, topology, rec, other_injections, w_start, ts, ev_cut),
        "G8": g8_complete(times_by_modality, w_start, w_end, ts, te,
                          "telemetry_gap" in spec.get("expected_side_effects", [])),
    }
    fails = [g for g, r in gates.items() if r["result"] == "fail"]
    unsure = [g for g, r in gates.items() if r["result"] == "uncertain"]
    verdict = "rejected" if fails else "needs_review" if unsure else "accepted"
    gates["G9"] = _gate("pending" if verdict == "needs_review" else "n/a",
                        f"review {unsure}" if verdict == "needs_review" else "nothing to review")
    report = {"event_id": rec["event_id"], "verdict": verdict, "failed": fails, "uncertain": unsure,
              "root": {"entity_id": root.entity, "level": root.level, "services": root.services}, "gates": gates}
    return report, prop, k, root


# ---------------------------------------------------------------- two-fault events

def pair_windows(rec):
    """Where each fault of a two-fault event is judged. The first fault: until the second starts (overlap) or until it
    ends (sequential), so nothing of the second is mixed in. The second: from its start to its end."""
    a, b = rec["faults"]
    first_end = b["t_start_ms"] if rec["mode"] == "overlap" else a["t_end_ms"]
    return [(a["t_start_ms"], first_end), (b["t_start_ms"], b["t_end_ms"])]


def _root_gates(k, sub, spec, topology, spans, lo, hi, base_end):
    root = Root(sub, spec, topology, k)
    g4 = g4_time_aligned(k, root, spec, lo, hi)
    prop = detect.propagation(k, topology, root.services, lo, hi, seed_onset_ms=g4["evidence"].get("onset_ms"),
                              seed_first=g4["evidence"].get("scope") == "callers")
    gates = {"G1": g1_effective(k, root, spec, lo, hi, spans, base_end), "G2": g2_root_abnormal(k, root, spec, lo, hi),
             "G3": g3_user_visible(k, prop, lo, hi), "G4": g4, "G5": g5_propagation(prop)}
    return gates, prop, root


def g10_separable(k, k_b, rec, prop_b, lo_b, hi_b):
    """The second fault is visible to users on its own: an entry KPI on its propagation path changes clearly (strict)
    from its start on, and had not changed (lenient) just before it started, i.e. in the first fault's window when they
    overlap, or in the gap after the first fault when they follow each other."""
    a, _ = rec["faults"]
    pre_lo = a["t_start_ms"] if rec["mode"] == "overlap" else a["t_end_ms"] + 60_000
    pre_hi = lo_b
    if pre_hi - pre_lo < 2 * STEP_MS:
        return _gate("fail", "no room before the second fault to tell the two apart", pre_window=[pre_lo, pre_hi])
    k_pre = k.masked(a["t_start_ms"], pre_lo) if pre_lo > a["t_start_ms"] else k
    sig = detect.APM_SIGNALS + [("request_count", "down")]
    reached = [s for s in detect.ENTRY_SERVICES if s in prop_b["nodes"]]
    found, shared = [], []
    for eid in [e for s in reached for e in [f"service:{s}"] + k.operations(s)]:
        for m, d in sig:
            r = assess(k_b.get(eid, m), m, lo_b, hi_b, d, "strict")
            if not (r["significant"] and r["onset_ms"] >= bin_of(lo_b)):
                continue
            pre = assess(k_pre.get(eid, m), m, pre_lo, pre_hi, d, "lenient")
            (shared if pre["significant"] or detect.window_shift(pre) else found).append({"entity_id": eid, **r})
    if found:
        best = min(found, key=lambda r: (r["onset_ms"], -r["mean_shift_sigmas"]))
        return _gate("pass", f"{best['entity_id']} {best['metric']} changes only once the second fault starts",
                     own=best, pre_window=[pre_lo, pre_hi])
    if shared:
        return _gate("fail", "every entry KPI the second fault moves had already moved before it started",
                     shared=shared[:3], pre_window=[pre_lo, pre_hi])
    return _gate("fail", "no entry KPI changes clearly once the second fault starts", pre_window=[pre_lo, pre_hi])


def evaluate_pair(rec, specs, metrics, events, topology, spans, times_by_modality, other_injections):
    """Gates of a two-fault event: G1-G5 for each fault in its own window (the second compared with the baseline
    before the first), G10 for the pair, G6-G8 once for the event. Any fail rejects the event."""
    a, b = rec["faults"]
    ts, te = rec["t_start_ms"], rec["t_end_ms"]                 # first start, last end
    w_start, w_end = rec["window"]["start_ms"], rec["window"]["end_ms"]
    k = detect.KPIs(metrics, w_start, w_end)
    (lo_a, hi_a), (lo_b, hi_b) = pair_windows(rec)
    k_b = k.masked(lo_a, lo_b)
    per = []
    for i, (sub, spec, kk, lo, hi) in enumerate(((a, specs[0], k, lo_a, hi_a), (b, specs[1], k_b, lo_b, hi_b))):
        g, prop, root = _root_gates(kk, sub, spec, topology, spans, lo, hi, base_end=ts)
        per.append({"fault": sub["fault"], "window": [lo, hi], "gates": g, "prop": prop, "root": root, "k": kk})
    ev_cut = (a.get("apply", {}).get("t_apply_ms") or ts) // 1000 * 1000
    union = {"expected_side_effects": sorted({x for sp in specs for x in sp.get("expected_side_effects", [])}),
             "restart_after": any(sp.get("restart_after") for sp in specs)}
    gates = {
        "G6": g6_no_side_effects(k, metrics, events, topology, union, ts, te, w_end, ev_cut),
        "G7": g7_clean_baseline(k, metrics, events, topology, rec, other_injections, w_start, ts, ev_cut),
        "G8": g8_complete(times_by_modality, w_start, w_end, ts, te, "telemetry_gap" in union["expected_side_effects"]),
        "G10": g10_separable(k, k_b, rec, per[1]["prop"], lo_b, hi_b),
    }
    results = [(f"{i + 1}:{g}", r) for i, p in enumerate(per) for g, r in p["gates"].items()] + list(gates.items())
    fails = [g for g, r in results if r["result"] == "fail"]
    unsure = [g for g, r in results if r["result"] == "uncertain"]
    verdict = "rejected" if fails else "needs_review" if unsure else "accepted"
    gates["G9"] = _gate("pending" if verdict == "needs_review" else "n/a",
                        f"review {unsure}" if verdict == "needs_review" else "nothing to review")
    report = {"event_id": rec["event_id"], "verdict": verdict, "failed": fails, "uncertain": unsure, "mode": rec["mode"],
              "roots": [{"fault": p["fault"], "entity_id": p["root"].entity, "level": p["root"].level,
                         "services": p["root"].services, "window": p["window"], "gates": p["gates"]} for p in per],
              "gates": gates}
    return report, per
