"""Ground truth for one question (docs/pipeline.md): what the injector knows (root cause, fault type, time)
plus what is verified in the data (onset, propagation chain, KPI checkpoints, key evidence).

The layout follows RCA100's answer key (outcome / reasoning.steps with observability checkpoints / metadata) and adds
fault_time, propagation graph, key_evidence and difficulty tags. Everything under "forensics" is evidence collected
for review and must never be shown to an agent.
"""
import re

from .cluster import iso
from .detect import STEP_MS, assess, bin_of

RULE_SIGNALS = {"error_count": [("error_count", "up"), ("error_rate", "up")],
                "error_rate": [("error_rate", "up"), ("error_count", "up")],
                "rt_avg_300": [("avg_latency_ms", "up"), ("p95_latency_ms", "up")],
                "rt_avg_1000": [("avg_latency_ms", "up"), ("p95_latency_ms", "up")],
                "rt_p99_500": [("p95_latency_ms", "up"), ("avg_latency_ms", "up")],
                "rt_p99_rise": [("p95_latency_ms", "up"), ("avg_latency_ms", "up")],
                "count_drop": [("request_count", "down")]}


def hierarchy(topology, entity):
    """Entities above and below the root cause, so an answer one level off can still be matched:
    service -> deployments -> pods -> nodes; pod -> service, deployment, node; node -> pods, services."""
    e, ents = topology["edges"], {x["id"]: x for x in topology["entities"]}
    kind, name = entity.split(":", 1)
    if kind == "node":
        pods = sorted({x["dst"] for x in e if x["relation"] == "hosts" and x["src"] == entity})
        apps = sorted({ents[p]["props"].get("app") for p in pods if p in ents} - {None})
        return {"pods": pods, "services": [f"service:{a}" for a in apps]}
    if kind == "pod":
        props = ents.get(entity, {}).get("props", {})
        ns = props.get("namespace", "otel-demo")
        return {"services": [f"service:{props['app']}"] if props.get("app") else [],
                "deployments": [f"deployment:{ns}/{props['deployment']}"] if props.get("deployment") else [],
                "nodes": [f"node:{props['node']}"] if props.get("node") else []}
    svc = f"service:{name.split('/', 1)[-1]}"
    deps = sorted({x["dst"] for x in e if x["relation"] == "runs_as" and x["src"] == svc}) or \
        ([entity] if kind == "deployment" else [])
    pods = sorted({x["dst"] for x in e if x["relation"] == "manages" and x["src"] in deps})
    nodes = sorted({x["src"] for x in e if x["relation"] == "hosts" and x["dst"] in pods})
    out = {"deployments": deps, "pods": pods, "nodes": nodes}
    if kind == "deployment":
        out["services"] = [svc]
    return out


RCA100_TYPES = {"service": "apm.service", "pod": "k8s.pod", "deployment": "k8s.deployment", "node": "k8s.node"}


def _template(s):
    s = re.sub(r"\b[0-9a-f]{16,}\b", "<id>", str(s))
    s = re.sub(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", "<uuid>", s)
    return re.sub(r"\d+(\.\d+)?", "<n>", s)[:300]


def key_evidence(spans, logs, events, root_services, root_pods, ts, te, top=3, node=None):
    """Messages that point straight at the root cause: error spans and new warn/error logs of the root service,
    and K8s Warning events on its pods, inside the fault window (with their baseline counts)."""
    out = []
    sp = spans[spans["service"].isin(root_services) & (spans["status_code"] == 2)].copy()
    sp["t"] = sp["start_ns"] // 1_000_000
    sp["tpl"] = sp["status_message"].map(_template)
    f, b = sp[(sp["t"] >= ts) & (sp["t"] < te)], sp[sp["t"] < ts]
    for tpl, g in sorted(f.groupby("tpl"), key=lambda x: -len(x[1]))[:top]:
        out.append({"source": "traces", "service": g["service"].iloc[0], "span_name": g["span_name"].mode().iloc[0],
                    "status_message": g["status_message"].iloc[0], "count_fault": len(g),
                    "count_baseline": int((b["tpl"] == tpl).sum()), "example_trace_id": g["trace_id"].iloc[0],
                    "example_time": iso(int(g["t"].iloc[0]))})
    lg = logs[logs["service"].isin(root_services) & logs["level"].isin(["warn", "error", "fatal"])].copy()
    lg["t"] = lg["time_ns"] // 1_000_000
    lg["tpl"] = lg["body"].map(_template)
    f, b = lg[(lg["t"] >= ts) & (lg["t"] < te)], lg[lg["t"] < ts]
    base_counts = b["tpl"].value_counts()
    for tpl, g in sorted(f.groupby("tpl"), key=lambda x: -len(x[1])):
        if len(g) >= 3 and base_counts.get(tpl, 0) == 0 and sum(o["source"] == "logs" for o in out) < top:
            out.append({"source": "logs", "service": g["service"].iloc[0], "level": g["level"].mode().iloc[0],
                        "body": g["body"].iloc[0][:500], "count_fault": len(g), "count_baseline": 0,
                        "example_trace_id": g["trace_id"].iloc[0], "example_time": iso(int(g["t"].iloc[0]))})
    if len(events):
        names = {p.split("/", 1)[1] for p in root_pods} | ({node.split(":", 1)[1]} if node else set())
        w = events[events["object_name"].isin(names) & (events["time_ms"] >= ts) & (events["time_ms"] < te)]
        for r in w.itertuples():
            out.append({"source": "events", "object": r.object_name, "reason": r.reason, "type": r.type,
                        "message": r.message[:300], "time": iso(int(r.time_ms))})
    return out


def _checkpoint(k, entity_id, metric, direction, sample_ms, ts, te):
    s = k.get(entity_id, metric)
    if s is None or sample_ms not in s.index or s.isna().get(sample_ms, True):
        return None
    base = assess(s, metric, ts, te, direction)
    v = float(s[sample_ms])
    return {"source_type": "metrics", "entity_id": entity_id, "signal": metric, "required": True,
            "expected": {"comparator": ">=" if direction == "up" else "<=", "value": round(v, 4)},
            "baseline_median": base.get("baseline_median"), "sample_time": iso(sample_ms), "sample_ms": sample_ms}


def _node_checkpoints(k, node, service, sample_ms, ts, te, prefer=None, limit=2):
    """KPI checkpoints for one chain node: its strongest anomalous signals, service-level first."""
    sigs = sorted(node["signals"], key=lambda h: (h["entity_id"] != f"service:{service}", h["onset_ms"]))
    if prefer:
        sigs = [h for h in sigs if h["entity_id"] == prefer] + [h for h in sigs if h["entity_id"] != prefer]
    out, seen = [], set()
    for h in sigs:
        key = (h["entity_id"], h["metric"])
        if key in seen:
            continue
        cp = _checkpoint(k, h["entity_id"], h["metric"], h["direction"], sample_ms, ts, te)
        if cp:
            out.append(cp)
            seen.add(key)
        if len(out) >= limit:
            break
    return out


def _root_checkpoints(k, root, spec, sample_ms, ts, te, limit=2):
    """Checkpoints for the root entity itself, from the catalog's root KPIs that are anomalous (e.g. node
    cpu_utilization, pod ready), preferring the root entity over its services."""
    from .gates import _item   # local import: gates imports this module's siblings only
    out = []
    for item in spec["root_kpis"]:
        m, d, scope = _item(item)
        for eid in root.entities(scope):
            if assess(k.get(eid, m), m, ts, te, d)["significant"] and (cp := _checkpoint(k, eid, m, d, sample_ms, ts, te)):
                out.append((eid != root.entity, cp))
    return [cp for _, cp in sorted(out, key=lambda x: x[0])][:limit]


def build(case_id, rec, spec, topology, k, prop, alert, evidence, chain, root):
    """Answer key for an alert-type question. `chain` = services from the root service to the alert's service;
    `root` = gates.Root (entity, level, services)."""
    ts, te = rec["t_start_ms"], rec["t_end_ms"]
    root_name = root.entity.split(":", 1)[1].split("/")[-1]
    sample_ms = max(bin_of(alert["time_ms"]) - STEP_MS, bin_of(ts))
    onset = min(n["onset_ms"] for n in prop["nodes"].values())
    l3 = spec["fault_type"]["l3"]
    # Like RCA100: cause, one propagation step per service up to the alert's service, then the alerting operation
    # (impact). A pod / deployment / node root is its own cause step, followed by the service it hosts.
    steps, infra = [], not root.entity.startswith("service:") or root.entity != f"service:{chain[0]}"
    if infra:
        steps.append({"step_type": "cause", "target": root.entity, "description": f"{root_name} 发生 {l3}",
                      "onset": iso(onset), "observability": _root_checkpoints(k, root, spec, sample_ms, ts, te)})
    for i, svc in enumerate(chain):
        node = prop["nodes"][svc]
        first = i == 0 and not infra
        obs = _node_checkpoints(k, node, svc, sample_ms, ts, te) or \
            (_root_checkpoints(k, root, spec, sample_ms, ts, te) if first else [])
        steps.append({"step_type": "cause" if first else "propagation", "target": f"service:{svc}",
                      "description": (f"{svc} 发生 {l3}" if first else
                                      f"{svc} 受 {root_name if i == 0 else chain[i - 1]} 影响出现异常"),
                      "onset": iso(node["onset_ms"]), "observability": obs})
    obs = [cp for m, d in RULE_SIGNALS[alert["rule_id"]] if (cp := _checkpoint(k, alert["entity_id"], m, d, sample_ms, ts, te))]
    steps.append({"step_type": "impact", "target": alert["entity_id"],
                  "description": f"告警实体 {alert['entity_name']} 触发「{alert['rule_name']}」",
                  "onset": iso(prop["nodes"][chain[-1]]["onset_ms"]), "observability": obs})
    steps = [{"step": i + 1, **st} for i, st in enumerate(steps)]
    keys = [x for x in dict.fromkeys(e.get("status_message") or e.get("body") or e.get("reason") for e in evidence) if x][:2]
    path = ([f"{root_name}（{root.level}）"] if infra else []) + chain     # a deployment / node named like its service
    conclusion = (f"根因是 {root_name}（{l3}）：自 {iso(onset)} 起出现异常"
                  + (f"，关键证据为 {'; '.join(str(x)[:120] for x in keys)}" if keys else "")
                  + (f"；经 {' → '.join(path)} 传播，触发" if len(path) > 1 else "；直接触发")
                  + f" {alert['entity_name']} 的「{alert['rule_name']}」告警。")
    modalities = ["metrics"] + sorted({e["source"] for e in evidence})
    return {
        "case_id": case_id, "schema_version": "rca-agent-gt-v1", "question_type": "alert",
        "outcome": {
            "root_cause_entities": [{"entity_id": root.entity, "entity_type": root.level, "entity_name": root_name,
                                     "related": hierarchy(topology, root.entity)}],
            "fault_type": {**spec["fault_type"], "synonyms": spec.get("synonyms", [])},
            "fault_time": {"injected_start": iso(ts), "injected_start_ms": ts, "injected_end": iso(te),
                           "injected_end_ms": te, "observed_onset": iso(onset), "observed_onset_ms": onset,
                           "observed_onset_resolution_s": STEP_MS // 1000},   # start of the first anomalous 30 s bin
            "expected_conclusion": conclusion,
        },
        "reasoning": {"steps": steps},
        "propagation": {"nodes": ([{"entity_id": root.entity, "onset_ms": onset, "onset": iso(onset), "signals": []}]
                                  if infra else []) +
                                 [{"entity_id": f"service:{s}", "onset_ms": n["onset_ms"], "onset": iso(n["onset_ms"]),
                                   "signals": sorted({f"{h['entity_id']}:{h['metric']}" for h in n["signals"]})[:6]}
                                  for s, n in sorted(prop["nodes"].items(), key=lambda x: x[1]["onset_ms"])],
                        "edges": [{"src": root.entity, "dst": f"service:{s}", "relation": "propagates_to"}
                                  for s in (prop.get("roots", []) if infra else [])] +
                                 [{"src": f"service:{a}", "dst": f"service:{b}", "relation": "propagates_to"}
                                  for a, b in prop["edges"]]},
        "key_evidence": evidence,
        "alert": {k_: alert[k_] for k_ in ("alert_id", "rule_id", "rule_name", "entity_id", "entity_name", "value")}
        | {"time": iso(alert["time_ms"]), "time_ms": int(alert["time_ms"])},
        "answer_formats": {"rca100": {"expected_fault_type": spec["fault_type"].get("rca100", l3),
                                      "target_entities": [{"entity_name": root_name,
                                                           "entity_type": RCA100_TYPES[root.level]}]}},
        "difficulty": {"hops_root_to_alert": len(chain) - 1 + int(infra), "chain_length": len(steps),
                       "cross_layer": root.level != "service", "modalities_needed": modalities},
        "forensics": {"event_id": rec["event_id"], "injector": rec["injector"], "params": rec["params"],
                      "sample_bin": iso(sample_ms)},
    }


# ---------------------------------------------------------------- described questions

def _entry_service(entity_id):
    return entity_id.split(":", 1)[1].split("::")[0]


def described_root(k, sub, spec, topology, root, prop, lo, hi, evidence, entry, order):
    """One root cause of a described question: the cause, the chain from the root service to the entry service, and
    the entry KPI that showed the fault to users (`entry`, an assess() result with entity_id), judged in [lo, hi)."""
    from . import detect
    root_name = root.entity.split(":", 1)[1].split("/")[-1]
    onset = min(n["onset_ms"] for n in prop["nodes"].values())
    l3 = spec["fault_type"]["l3"]
    chain = detect.path(prop["edges"], prop["roots"], _entry_service(entry["entity_id"])) or prop["roots"][:1]
    sample_ms = min(entry["onset_ms"] + STEP_MS, bin_of(hi - 1))      # second anomalous bin of the entry KPI
    steps, infra = [], not root.entity.startswith("service:") or root.entity != f"service:{chain[0]}"
    if infra:
        steps.append({"step_type": "cause", "target": root.entity, "description": f"{root_name} 发生 {l3}",
                      "onset": iso(onset), "observability": _root_checkpoints(k, root, spec, sample_ms, lo, hi)})
    for i, svc in enumerate(chain):
        node = prop["nodes"][svc]
        first = i == 0 and not infra
        obs = _node_checkpoints(k, node, svc, sample_ms, lo, hi) or \
            (_root_checkpoints(k, root, spec, sample_ms, lo, hi) if first else [])
        steps.append({"step_type": "cause" if first else "propagation", "target": f"service:{svc}",
                      "description": (f"{svc} 发生 {l3}" if first else
                                      f"{svc} 受 {root_name if i == 0 else chain[i - 1]} 影响出现异常"),
                      "onset": iso(node["onset_ms"]), "observability": obs})
    cp = _checkpoint(k, entry["entity_id"], entry["metric"], entry["direction"], sample_ms, lo, hi)
    if len(steps) > 1 and steps[-1]["target"] == entry["entity_id"]:
        steps.pop()           # the entry service itself showed the fault: one impact step, not propagation + impact
    steps.append({"step_type": "impact", "target": entry["entity_id"],
                  "description": f"用户可见：{entry['entity_id'].split(':', 1)[1]} 的 {entry['metric']} 明显偏离基线",
                  "onset": iso(entry["onset_ms"]), "observability": [cp] if cp else []})
    ts, te = sub["t_start_ms"], sub["t_end_ms"]
    keys = [x for x in dict.fromkeys(e.get("status_message") or e.get("body") or e.get("reason") for e in evidence) if x][:2]
    path = ([f"{root_name}（{root.level}）"] if infra else []) + chain     # a deployment / node named like its service
    conclusion = (f"根因 {order}：{root_name}（{l3}），自 {iso(onset)} 起出现异常"
                  + (f"，关键证据为 {'; '.join(str(x)[:120] for x in keys)}" if keys else "")
                  + (f"；经 {' → '.join(path)} 传到用户入口。" if len(path) > 1 else "。"))
    return {
        "order": order,
        "root_cause_entities": [{"entity_id": root.entity, "entity_type": root.level, "entity_name": root_name,
                                 "related": hierarchy(topology, root.entity)}],
        "fault_type": {**spec["fault_type"], "synonyms": spec.get("synonyms", [])},
        "fault_time": {"injected_start": iso(ts), "injected_start_ms": ts, "injected_end": iso(te),
                       "injected_end_ms": te, "observed_onset": iso(onset), "observed_onset_ms": onset,
                       "observed_onset_resolution_s": STEP_MS // 1000},
        "expected_conclusion": conclusion,
        "reasoning": {"steps": [{"step": i + 1, **st} for i, st in enumerate(steps)]},
        "propagation": {"nodes": ([{"entity_id": root.entity, "onset_ms": onset, "onset": iso(onset), "signals": []}]
                                  if infra else []) +
                                 [{"entity_id": f"service:{s}", "onset_ms": n["onset_ms"], "onset": iso(n["onset_ms"]),
                                   "signals": sorted({f"{h['entity_id']}:{h['metric']}" for h in n["signals"]})[:6]}
                                  for s, n in sorted(prop["nodes"].items(), key=lambda x: x[1]["onset_ms"])],
                        "edges": [{"src": root.entity, "dst": f"service:{s}", "relation": "propagates_to"}
                                  for s in (prop.get("roots", []) if infra else [])] +
                                 [{"src": f"service:{a}", "dst": f"service:{b}", "relation": "propagates_to"}
                                  for a, b in prop["edges"]]},
        "key_evidence": evidence,
        "difficulty": {"hops_root_to_entry": len(chain) - 1 + int(infra), "chain_length": len(steps),
                       "cross_layer": root.level != "service",
                       "modalities_needed": ["metrics"] + sorted({e["source"] for e in evidence})},
    }


def build_described(case_id, question, rec, roots):
    """Answer key of a described question; `roots` = described_root() results in order of occurrence."""
    subs = rec.get("faults") or [rec]
    return {
        "case_id": case_id, "schema_version": "rca-agent-gt-v2", "question_type": "described",
        "question": question, "n_faults": len(roots),
        "root_causes": roots,
        "answer_formats": {
            "openrca": [{"root cause occurrence datetime": r["fault_time"]["injected_start"],
                         "root cause component": r["root_cause_entities"][0]["entity_name"],
                         "root cause reason": r["fault_type"]["l3"]} for r in roots],
            "rca100": {"expected_fault_type": [r["fault_type"].get("rca100", r["fault_type"]["l3"]) for r in roots],
                       "target_entities": [{"entity_name": r["root_cause_entities"][0]["entity_name"],
                                            "entity_type": RCA100_TYPES[r["root_cause_entities"][0]["entity_type"]]}
                                           for r in roots]}},
        "difficulty": {"n_faults": len(roots), "mode": rec.get("mode", "single"),
                       "hops_root_to_entry": [r["difficulty"]["hops_root_to_entry"] for r in roots],
                       "cross_layer": any(r["difficulty"]["cross_layer"] for r in roots),
                       "modalities_needed": sorted({m for r in roots for m in r["difficulty"]["modalities_needed"]})},
        "forensics": {"event_id": rec["event_id"], "faults": [{"fault": s["fault"], "injector": s["injector"],
                                                               "params": s["params"]} for s in subs]},
    }
