"""Turn one logged injection into cases: export -> alerts -> gates -> labels -> package (docs/pipeline.md).

    ~/casegen/venv/bin/python build_event.py <event_id>      # or --all for every finished, unbuilt event
    ~/casegen/venv/bin/python build_event.py <event_id> --reuse-export   # recompute everything but the export

Run it as the normal user (the recorder files are world-readable); under sudo, ~/casegen/cases would point at /root.

Layout under <out> (default ~/casegen/cases):
  events/<event_id>/data/        exported, scrubbed window (shared by all questions of the event)
  events/<event_id>/alerts_all.parquet   every alert record of every operation (packaging input, not for agents)
  cases/<case_id>/               what an agent sees: task.json + alerts.parquet + hard links to the event's data
  answer_key/<case_id>.gt.json   ground truth (never shown to an agent)
  gate_reports/<event_id>.json   G1-G9 verdicts with numeric evidence
  manifest.jsonl                 one line per case: question tags + event id (split train/test by event id)
  events.jsonl                   one line per built event: verdict and reasons, including rejected events
Case ids are opaque hashes, because event ids name the fault.
"""
import argparse
import fcntl
import hashlib
import json
import os
import shutil
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

import export_window
from rca_pipeline import alerts, detect, faults, gates, labels, questions as qtext
from rca_pipeline.cluster import iso, now_ms
from rca_pipeline.detect import assess

DATA_FILES = ["metrics.parquet", "metrics_raw.parquet", "traces.parquet", "logs.parquet", "events.parquet",
              "topology.json"]
RECORDER_LAG_MS = int(os.environ.get("RECORDER_LAG_MS", 120_000))   # data still being flushed
OUT = Path("~/casegen/cases").expanduser()


def _jsonl_replace(path, key, value, new_rows):
    """Replace the rows of one event, under a lock: the calibrator packages events in parallel processes."""
    with open(path.with_suffix(".lock"), "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        rows = [json.loads(x) for x in path.read_text().splitlines() if x.strip()] if path.exists() else []
        rows = [r for r in rows if r.get(key) != value] + new_rows
        tmp = path.with_suffix(".tmp")
        tmp.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows))
        tmp.rename(path)


def choose_alerts(all_alerts, prop, k, ts, te):
    """One candidate alert per hop distance from the root: the earliest alert that starts firing during the fault
    on a service of the propagation graph, never fired in the baseline, and matches an anomaly of its own entity."""
    if all_alerts.empty or not prop["nodes"]:
        return {}
    dist = detect.hops(prop["edges"], prop["roots"])
    noisy = set(map(tuple, all_alerts.loc[all_alerts["time_ms"] < ts, ["rule_id", "entity_id"]].values))
    occ = all_alerts[(all_alerts["status"] == "OCCURRED") & (all_alerts["time_ms"] >= ts)
                     & (all_alerts["time_ms"] <= te) & all_alerts["service"].isin(list(dist))]
    order = {r[0]: i for i, r in enumerate(alerts.RULES)}
    best = {}
    for a in sorted(occ.to_dict("records"), key=lambda a: (a["time_ms"], order[a["rule_id"]])):
        if (a["rule_id"], a["entity_id"]) in noisy:
            continue
        if not any(assess(k.get(a["entity_id"], m), m, ts, te, d)["significant"]
                   for m, d in labels.RULE_SIGNALS[a["rule_id"]]):
            continue
        best.setdefault(dist[a["service"]], a)
    return dict(sorted(best.items()))


def task_json(case_id, rec, alert, window):
    attrs = (f'event_id="{alert["alert_id"]}" rule_name="{alert["rule_name"]}" alert_time="{iso(alert["time_ms"])}" '
             f'entity_id="{alert["entity_id"]}" entity_name="{alert["entity_name"]}" entity_type="operation" '
             f'entity_domain="apm"')
    return {"task_id": case_id, "task_version": "rca-agent-v1", "question_type": "alert",
            "alert_event_id": alert["alert_id"], "alert_title": alert["rule_name"],
            "alert_trigger_time": iso(alert["time_ms"]),
            "alert_window": {"start": iso(rec["t_start_ms"]), "end": iso(rec["t_end_ms"])},
            "alert_entity": {"entity_id": alert["entity_id"], "entity_name": alert["entity_name"],
                             "entity_type": "operation", "entity_domain": "apm"},
            "prompt_text": f'<alert_event {attrs} /> 帮我分析下根因。',
            "data_window": {"start": iso(window["start_ms"]), "end": iso(window["end_ms"]),
                            "start_ms": window["start_ms"], "end_ms": window["end_ms"]},
            "available_modalities": ["metrics", "logs", "traces", "events", "alerts", "topology"],
            "time_note": "All times are UTC: epoch ms / ns in the data, ISO strings with +00:00."}


def _load(data):
    metrics = pd.read_parquet(data / "metrics.parquet")
    events = pd.read_parquet(data / "events.parquet")
    topology = json.loads((data / "topology.json").read_text())
    span_tbl = pq.read_table(data / "traces.parquet")
    spans = span_tbl.select(["trace_id", "service", "span_name", "kind", "start_ns", "status_code",
                             "status_message"]).to_pandas()
    logs = pd.read_parquet(data / "logs.parquet", columns=["time_ns", "service", "level", "body", "trace_id"])
    raw_t = pd.read_parquet(data / "metrics_raw.parquet", columns=["time_ms"])["time_ms"]
    times = {"traces": (spans["start_ns"] // 1_000_000).to_numpy(), "logs": (logs["time_ns"] // 1_000_000).to_numpy(),
             "metrics": raw_t.to_numpy()}
    log_path = OUT / "injection_log.jsonl"
    others = [json.loads(x) for x in log_path.read_text().splitlines() if x.strip()] if log_path.exists() else []
    return metrics, events, topology, span_tbl, spans, logs, times, others


def _clear_old(event_id):
    """Remove what an earlier build of this event produced."""
    for old in [json.loads(x) for x in (OUT / "manifest.jsonl").read_text().splitlines() if x.strip()] \
            if (OUT / "manifest.jsonl").exists() else []:
        if old["event_id"] == event_id:
            shutil.rmtree(OUT / "cases" / old["case_id"], ignore_errors=True)
            (OUT / "answer_key" / f"{old['case_id']}.gt.json").unlink(missing_ok=True)


def _review(rec, report):
    if rec.get("invalid"):        # set by `calibrate.py invalidate`: the data is unusable for a known reason
        report.update(verdict="invalid", invalid=rec["invalid"])
    elif rec.get("review") and report["verdict"] == "needs_review":    # G9, set by `calibrate.py review`
        rv = rec["review"]
        report["gates"]["G9"] = {"result": "pass" if rv["decision"] == "accept" else "fail",
                                 "reason": f"reviewed by {rv['by']}: {rv['reason']}", "evidence": rv}
        report["verdict"] = "accepted" if rv["decision"] == "accept" else "rejected"


def _link_case(case_id, data):
    cdir = OUT / "cases" / case_id
    cdir.mkdir(parents=True, exist_ok=True)
    for f in DATA_FILES:
        (cdir / f).unlink(missing_ok=True)
        os.link(data / f, cdir / f)
    return cdir


def _write_report(event_id, ev_dir, rec, report, timings, fault_name):
    report["timings_s"] = {k_: round(v, 1) for k_, v in timings.items()}
    (OUT / "gate_reports").mkdir(exist_ok=True)
    for p in (OUT / "gate_reports" / f"{event_id}.json", ev_dir / "gate_report.json"):
        p.write_text(json.dumps(report, ensure_ascii=False, indent=1, default=str))
    summary = {"event_id": event_id, "fault": fault_name, "params": rec.get("params"), "verdict": report["verdict"],
               "failed": report["failed"], "uncertain": report["uncertain"],
               "reasons": {g: _gate_of(report, g)["reason"] for g in report["failed"] + report["uncertain"]},
               "cases": list(report["questions"]), "built_at": iso(now_ms())}
    _jsonl_replace(OUT / "events.jsonl", "event_id", event_id, [summary])
    return summary


def _gate_of(report, name):
    """"G3" -> the event's gate; "2:G3" -> gate G3 of the second fault of a two-fault event."""
    if ":" in name:
        i, g = name.split(":")
        return report["roots"][int(i) - 1]["gates"][g]
    return report["gates"][name]


def described_task(case_id, question, w):
    return {"task_id": case_id, "task_version": "rca-agent-v1", "question_type": "described",
            "style": question["style"], "n_faults": question["n_faults"], "asked": question["asked"],
            "time_range": {"start": iso(question["range_ms"][0]), "end": iso(question["range_ms"][1]),
                           "start_ms": question["range_ms"][0], "end_ms": question["range_ms"][1]},
            "prompt_text": question["text"],
            "data_window": {"start": iso(w["start_ms"]), "end": iso(w["end_ms"]),
                            "start_ms": w["start_ms"], "end_ms": w["end_ms"]},
            "available_modalities": ["metrics", "logs", "traces", "events", "topology"],
            "time_note": "All times are UTC: epoch ms / ns in the data, ISO strings with +00:00."}


def build_pair(event_id, rec, reuse_export=False):
    """Two-fault event: per-fault gates + G10, then OpenRCA-style described questions (no alert questions)."""
    catalog = faults.load_catalog()
    subs = rec["faults"]
    specs = [catalog[f["fault"]] for f in subs]
    w = dict(zip(("start_ms", "end_ms"), export_window.align(rec["window"]["start_ms"], rec["window"]["end_ms"])))
    rec = {**rec, "window": w}
    ev_dir = OUT / "events" / event_id
    data = ev_dir / "data"
    timings = {}
    t = time.time()
    if not (reuse_export and (data / "metrics.parquet").exists()):
        export_window.export(w["start_ms"], w["end_ms"], data, case_id=event_id)
    timings["export"] = time.time() - t
    t = time.time()
    metrics, events, topology, span_tbl, spans, logs, times, others = _load(data)
    report, per = gates.evaluate_pair(rec, specs, metrics, events, topology, spans, times, others)
    timings["gates"] = time.time() - t
    t = time.time()
    _clear_old(event_id)
    _review(rec, report)
    report["questions"] = {}
    manifest = []
    if report["verdict"] in ("accepted", "needs_review"):
        roots = []
        for i, (p, sub, spec) in enumerate(zip(per, subs, specs)):
            entry = _entry_of(report["gates"]["G10"] if i == 1 else p["gates"]["G3"], p["window"][0])
            ev = labels.key_evidence(spans, logs, events, p["root"].services, p["root"].pods, sub["t_start_ms"],
                                     sub["t_end_ms"], node=p["root"].entity if p["root"].level == "node" else None)
            roots.append(labels.described_root(p["k"], sub, spec, topology, p["root"], p["prop"], *p["window"], ev,
                                               entry, i + 1))
        rng = qtext.rng_for(event_id, "openrca")
        lo, hi = qtext.time_range(rng, rec["t_start_ms"], rec["t_end_ms"], w["start_ms"], w["end_ms"])
        # every question of the event: all three fields, plus one other OpenRCA task drawn at random
        for asked in (qtext.VARIANTS[-1], rng.choice(qtext.VARIANTS[:-1])):
            case_id = "c" + hashlib.sha1(f"{event_id}|described|{'+'.join(asked)}".encode()).hexdigest()[:11]
            question = {"style": "openrca", "n_faults": 2, "asked": list(asked), "range_ms": [lo, hi],
                        "text": qtext.openrca(rng, 2, asked, lo, hi)}
            cdir = _link_case(case_id, data)
            (cdir / "alerts.parquet").unlink(missing_ok=True)
            (cdir / "task.json").write_text(json.dumps(described_task(case_id, question, w), ensure_ascii=False,
                                                       indent=1))
            gt = labels.build_described(case_id, question, rec, roots)
            (OUT / "answer_key").mkdir(exist_ok=True)
            (OUT / "answer_key" / f"{case_id}.gt.json").write_text(json.dumps(gt, ensure_ascii=False, indent=1))
            d = gt["difficulty"]
            manifest.append({"case_id": case_id, "event_id": event_id, "question_type": "described",
                             "style": "openrca", "asked": list(asked), "n_faults": 2, "mode": rec["mode"],
                             "fault": "+".join(s["fault"] for s in subs),
                             "faults": [s["fault"] for s in subs],
                             "fault_type_l1": [sp["fault_type"]["l1"] for sp in specs],
                             "fault_type_l3": [sp["fault_type"]["l3"] for sp in specs],
                             "root_cause_level": [p["root"].level for p in per],
                             "root_cause": [p["root"].entity for p in per],
                             "duration_s": [s["planned"]["duration_s"] for s in subs],
                             "verdict": report["verdict"], "telemetry_note": rec.get("telemetry_note", ""),
                             "hops_root_to_entry": d["hops_root_to_entry"], "cross_layer": d["cross_layer"],
                             "modalities_needed": d["modalities_needed"]})
            report["questions"][case_id] = {"style": "openrca", "asked": list(asked)}
    _jsonl_replace(OUT / "manifest.jsonl", "event_id", event_id, manifest)
    timings["package"] = time.time() - t
    return _write_report(event_id, ev_dir, rec, report, timings, "+".join(s["fault"] for s in subs))


def build(event_id, reuse_export=False):
    rec = json.loads((OUT / "injections" / f"{event_id}.json").read_text())
    if not rec.get("t_end_ms") or "window" not in rec:
        return {"event_id": event_id, "skipped": f"status {rec['status']}"}
    if now_ms() < rec["window"]["end_ms"] + RECORDER_LAG_MS:
        return {"event_id": event_id, "skipped": "recovery window not over yet"}
    if rec.get("faults"):
        return build_pair(event_id, rec, reuse_export)
    spec = faults.load_catalog()[rec["fault"]]
    ts, te = rec["t_start_ms"], rec["t_end_ms"]
    w = dict(zip(("start_ms", "end_ms"), export_window.align(rec["window"]["start_ms"], rec["window"]["end_ms"])))
    rec = {**rec, "window": w}
    ev_dir = OUT / "events" / event_id
    data = ev_dir / "data"
    timings = {}

    t = time.time()
    if not (reuse_export and (data / "metrics.parquet").exists()):
        export_window.export(w["start_ms"], w["end_ms"], data, case_id=event_id)
    timings["export"] = time.time() - t

    t = time.time()
    metrics, events, topology, span_tbl, spans, logs, times, others = _load(data)
    report, prop, k, root = gates.evaluate(rec, spec, metrics, events, topology, spans, times, others)
    timings["gates"] = time.time() - t

    t = time.time()
    all_alerts = alerts.evaluate(span_tbl, w["start_ms"], w["end_ms"], ts, seed=event_id)
    all_alerts.to_parquet(ev_dir / "alerts_all.parquet", index=False)
    timings["alerts"] = time.time() - t

    # Remove what an earlier build of this event produced, then package the questions.
    _clear_old(event_id)
    _review(rec, report)
    questions = choose_alerts(all_alerts, prop, k, ts, te) if report["verdict"] in ("accepted", "needs_review") else {}
    report["questions"] = {}
    manifest = []
    if report["verdict"] in ("accepted", "needs_review"):
        evidence = labels.key_evidence(spans, logs, events, root.services, root.pods, ts, te,
                                       node=root.entity if root.level == "node" else None)
    for hop, alert in questions.items():
        case_id = "c" + hashlib.sha1(f"{event_id}|alert|{hop}".encode()).hexdigest()[:11]
        cdir = _link_case(case_id, data)
        mine = all_alerts[all_alerts["entity_id"] == alert["entity_id"]]
        mine.drop(columns=["service", "operation"]).to_parquet(cdir / "alerts.parquet", index=False)
        (cdir / "task.json").write_text(json.dumps(task_json(case_id, rec, alert, w), ensure_ascii=False, indent=1))
        chain = detect.path(prop["edges"], prop["roots"], alert["service"])
        gt = labels.build(case_id, rec, spec, topology, k, prop, alert, evidence, chain, root)
        (OUT / "answer_key").mkdir(exist_ok=True)
        (OUT / "answer_key" / f"{case_id}.gt.json").write_text(json.dumps(gt, ensure_ascii=False, indent=1))
        d = gt["difficulty"]
        manifest.append({"case_id": case_id, "event_id": event_id, "question_type": "alert", "fault": rec["fault"],
                         "fault_type_l1": spec["fault_type"]["l1"], "fault_type_l2": spec["fault_type"]["l2"],
                         "fault_type_l3": spec["fault_type"]["l3"], "root_cause_level": root.level,
                         "root_cause": root.entity, "injector": rec["injector"], "params": rec["params"],
                         "duration_s": rec["planned"]["duration_s"], "alert_entity": alert["entity_id"],
                         "alert_rule": alert["rule_id"], "n_faults": 1, "verdict": report["verdict"],
                         "telemetry_note": rec.get("telemetry_note", ""), **d})
        report["questions"][case_id] = {"hops": hop, "alert": alert["entity_id"], "rule": alert["rule_id"],
                                        "alert_time": iso(alert["time_ms"])}
    if report["verdict"] in ("accepted", "needs_review"):
        manifest += _described_single(event_id, rec, spec, report, k, topology, prop, root, evidence, data)
    _jsonl_replace(OUT / "manifest.jsonl", "event_id", event_id, manifest)
    timings["package"] = time.time() - t
    return _write_report(event_id, ev_dir, rec, report, timings, rec["fault"])


def _entry_of(gate, lo):
    """The entry KPI that showed the fault to users: G3's (or G10's) pick; when G3 was left for review, its strongest
    near miss from the start of the fault window `lo`."""
    entry = gate["evidence"].get("own") or gate["evidence"].get("strongest")
    return entry or {**gate["evidence"]["near_misses"][0], "onset_ms": detect.bin_of(lo)}


def _described_single(event_id, rec, spec, report, k, topology, prop, root, evidence, data):
    """Two described questions of a single-fault event: one OpenRCA task drawn at random, and one AIOps2025-style
    anomaly window. They also cover events whose fault fired no alert. Returns the manifest rows."""
    ts, te, w = rec["t_start_ms"], rec["t_end_ms"], rec["window"]
    roots = [labels.described_root(k, rec, spec, topology, root, prop, ts, te, evidence,
                                   _entry_of(report["gates"]["G3"], ts), 1)]
    rows = []
    for style in ("openrca", "aiops2025"):
        rng = qtext.rng_for(event_id, style)
        lo, hi = qtext.time_range(rng, ts, te, w["start_ms"], w["end_ms"])
        if style == "openrca":
            asked = rng.choice(qtext.VARIANTS)
            text = qtext.openrca(rng, 1, asked, lo, hi)
        else:
            asked, text = ("component", "reason"), qtext.aiops2025(rng, lo, hi)
        case_id = "c" + hashlib.sha1(f"{event_id}|described|{style}".encode()).hexdigest()[:11]
        question = {"style": style, "n_faults": 1, "asked": list(asked), "range_ms": [lo, hi], "text": text}
        cdir = _link_case(case_id, data)
        (cdir / "alerts.parquet").unlink(missing_ok=True)
        (cdir / "task.json").write_text(json.dumps(described_task(case_id, question, w), ensure_ascii=False, indent=1))
        gt = labels.build_described(case_id, question, rec, roots)
        (OUT / "answer_key").mkdir(exist_ok=True)
        (OUT / "answer_key" / f"{case_id}.gt.json").write_text(json.dumps(gt, ensure_ascii=False, indent=1))
        d = gt["difficulty"]
        rows.append({"case_id": case_id, "event_id": event_id, "question_type": "described", "style": style,
                     "asked": list(asked), "n_faults": 1, "fault": rec["fault"],
                     "fault_type_l1": spec["fault_type"]["l1"], "fault_type_l2": spec["fault_type"]["l2"],
                     "fault_type_l3": spec["fault_type"]["l3"], "root_cause_level": root.level,
                     "root_cause": root.entity, "injector": rec["injector"], "params": rec["params"],
                     "duration_s": rec["planned"]["duration_s"], "verdict": report["verdict"],
                     "telemetry_note": rec.get("telemetry_note", ""), "hops_root_to_entry": d["hops_root_to_entry"],
                     "cross_layer": d["cross_layer"], "modalities_needed": d["modalities_needed"]})
        report["questions"][case_id] = {"style": style, "asked": list(asked)}
    return rows


def main():
    global OUT
    ap = argparse.ArgumentParser()
    ap.add_argument("event_id", nargs="?")
    ap.add_argument("--all", action="store_true", help="build every finished event without a gate report")
    ap.add_argument("--reuse-export", action="store_true")
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    OUT = Path(a.out).expanduser()
    ids = [a.event_id] if a.event_id else sorted(
        p.stem for p in (OUT / "injections").glob("ev-*.json") if not (OUT / "gate_reports" / f"{p.stem}.json").exists()
        and json.loads(p.read_text()).get("purpose", "case") == "case")      # smoke tests are not packaged
    for i in ids:
        print(json.dumps(build(i, a.reuse_export), ensure_ascii=False), flush=True)


if __name__ == "__main__":
    sys.exit(main())
