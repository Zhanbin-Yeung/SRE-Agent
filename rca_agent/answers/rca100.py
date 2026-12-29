"""RCA100's answers (data/raw/RCA100/answer_key/) and our own cases' (data/raw/casegen/answer_key/, casegen_eval's
likewise), as answer cards.
Our answer keys follow RCA100's layout and use its fault-type taxonomy, so one module reads both.

Fault types: an RCA100 card's type is RCA100's taxonomy (answer_key/taxonomy.json: 29 L3 types, each under an L2 and
an L1 category), written in lower case as the taxonomy's `canonical` (httperror5xx). One of our cards' types is our
own (data/casegen/fault_types.py, what the agent labels with: networkDelay), with its RCA100 type beside it from
answer_formats.rca100: two of ours are finer than the taxonomy and map onto it there (networkDelay -> slowResource,
podFailure -> podCrashLoop), and networkLoss has no RCA100 type: it is kept, under the taxonomy's network L2
(EXTRA_TYPES). type_credit() is the taxonomy's own scoring rubric: the same L3 1.0, the same L2 0.5, the same L1 0.25,
else 0.

Names: RCA100 keys name the root entity (a service, node or deployment); ours also list, under `related`, the pods of
a root service or deployment and the service of a root pod: one level down or up, for the rubric's level check and
for partial credit. The level follows the rule all three benchmarks label by (OpenRCA states it; the agent's prompt
gives it): the service when all of its pods are affected, a pod only when one of several is. Our keys name the pod for
faults injected into a pod, but every such pod is its service's only replica, so the service is the expected answer
there, and the pod one level down. Times (ours only): the injection start and the onset seen in the data, both acceptable.
Key evidence (ours only): the root's error spans, new warn / error logs and K8s events, each with its count during the
fault and in the baseline; read as words that must appear in one tool output and in the answer (rubric).
"""
import json
import re
from functools import lru_cache
from pathlib import Path

from . import CaseKey, RootCause

ROOT = Path(__file__).resolve().parents[2]
RCA100_KEYS = ROOT / "data/raw/RCA100/answer_key"
EXTRA_TYPES = {"networkloss": ("3.1 网络问题", "3")}   # our type without an RCA100 counterpart

_POD = re.compile(r"-[a-z0-9]{6,10}-[a-z0-9]{5}$")           # Deployment pods: payment-5fc5c79fb4-cgqxv
_WORD = re.compile(r"[A-Za-z][A-Za-z_]{3,}")


def canonical(name):
    return re.sub(r"[^a-z0-9]", "", str(name).lower())


def service_of(pod):
    """The service of a Deployment pod name (both datasets run the OpenTelemetry demo on Kubernetes)."""
    return _POD.sub("", pod) if _POD.search(pod) else re.sub(r"-\d+$", "", pod)


@lru_cache(maxsize=1)
def taxonomy():
    """canonical L3 -> (L2, L1)."""
    t = json.loads((RCA100_KEYS / "taxonomy.json").read_text())
    return {d["canonical"]: (d["L2"], d["L1"]) for d in t["fault_definitions"].values()} | EXTRA_TYPES


def type_credit(pred, gold):
    """RCA100's fault-type rubric: 1.0 for the same L3, 0.5 for the same L2, 0.25 for the same L1, else 0."""
    tax = taxonomy()
    p, g = canonical(pred or ""), canonical(gold)
    if p == g:
        return 1.0
    if p not in tax or g not in tax:
        return 0.0
    return 0.5 if tax[p][0] == tax[g][0] else 0.25 if tax[p][1] == tax[g][1] else 0.0


def _root(names, fault_type, rca100, **kw):
    l2, l1 = taxonomy().get(canonical(rca100), ("", ""))
    return RootCause(set(names), fault_type, rca100=canonical(rca100), l2=l2, l1=l1, **kw)


def raw(task_id):
    """An RCA100 answer key as written: its root cause, types, and the reasoning steps with their checkpoints."""
    k = json.loads((RCA100_KEYS / f"{task_id}.gt.json").read_text())
    return {**k, "raw_ground_truth": json.loads(k["raw_ground_truth"])}


@lru_cache(maxsize=1)
def keys():
    """RCA100: task id (t001) -> CaseKey."""
    out = {}
    for p in sorted(RCA100_KEYS.glob("t*.gt.json")):
        k = json.loads(p.read_text())
        tid = p.name.split(".")[0]
        names = k["root_cause_entities"]
        t = canonical(k["root_cause_types"][0])
        steps = json.loads(k["raw_ground_truth"])["reasoning"]["steps"]
        out[tid] = CaseKey(tid, [_root(names, t, t, services={service_of(n) for n in names} - set(names))],
                           vocabulary="rca100", steps=_steps(steps))
    return out


def _steps(steps, unit_of=lambda signal: ""):
    """The required reference steps: the names its target entity (a node of the causal chain: the cause, what it
    propagates through, the alerted operation) goes by in an answer (an operation also by its own name, a pod also by
    its service) and its required checkpoints (_check)."""
    out = []
    for s in steps:
        if not s.get("required", True):
            continue
        t = s["target"]
        kind, _, name = t.partition(":") if re.match(r"(service|pod|node|deployment|operation):", t) else ("", "", t)
        name = name.split("/", 1)[1] if kind in ("pod", "deployment") and "/" in name else name
        names = [name] + ([name.split("::", 1)[1]] if "::" in name else []) + \
            ([service_of(name)] if _POD.search(name) else [])
        out.append({"names": names, "checks": [_check(o, unit_of) for o in s["observability"]
                                                if o.get("required", True)]})
    return out


def _check(o, unit_of):
    """A checkpoint: its signal and the condition the key expects of it (comparator, value, unit; RCA100's keys write
    the unit, ours leave it to the metric's own, `unit_of`)."""
    e = o.get("expected") or {}
    return {"signal": o["signal"], "comparator": e.get("comparator"), "value": e.get("value"),
            "unit": e.get("unit") or unit_of(o["signal"])}


def _casegen_unit(signal):
    """Our metrics' units (data/casegen/reader.METRICS) in RCA100's spelling."""
    from ..data.casegen.reader import METRICS
    u = METRICS.get(signal, ("", ""))[0]
    return {"per minute": "count/min", "0-1": "ratio", "per s": "count/s"}.get(u, u)


def _replicas(case_id, name):
    """deployment name -> replicas, from the case's Kubernetes inventory."""
    t = json.loads((ROOT / "data/raw" / name / "cases" / case_id / "topology.json").read_text())
    return {e["name"]: e["props"].get("replicas") for e in t["entities"] if e["type"] == "deployment"}


def _short(eid):
    return eid.split(":", 1)[1].split("/")[-1]


def _evidence(items):
    """Our key evidence as rubric items: words of the error message, log line or event that must all show."""
    out = []
    for e in items:
        if e["source"] == "events":
            words = [e["reason"], e["object"]]
        else:
            text = e.get("status_message") or e.get("body") or ""
            words = list(dict.fromkeys(w.lower() for w in _WORD.findall(text)))[:3]
        if words:
            out.append({"type": "text", "keywords": words, "metrics": [], "where": "", "subtype": [e["source"]]})
    return out


# Injection recipes with two true names (casegen/pipeline/fault_catalog.yaml), (service, labelled type) -> the other:
# flag-thrown errors on payment and ad (labelled httpError5xx) and on product-catalog (labelled codeDefect) are both a
# 5xx and a code path that throws; valkey-cart's pod failure (labelled redisUnavailable) is a pod failure, which is
# what chaos-mesh does; recommendation's cache leak (labelled cacheBreakdown) shows as memory pressure.
SECOND_NAME = {("payment", "httpError5xx"): "codeDefect", ("ad", "httpError5xx"): "codeDefect",
               ("product-catalog", "codeDefect"): "httpError5xx", ("valkey-cart", "redisUnavailable"): "podFailure",
               ("recommendation", "cacheBreakdown"): "memoryPressure"}


def _also_types(names, services, fault_type):
    comps = {re.sub(r"-\d+$", "", n.lower()) for n in names | services}
    return {t for (c, f), t in SECOND_NAME.items() if c in comps and f == fault_type}


@lru_cache(maxsize=None)
def casegen_keys(name="casegen"):
    """Our cases (data/raw/<name>/answer_key: casegen, or the evaluation set casegen_eval): case id -> CaseKey.
    Alert questions (schema v1) have one root cause under `outcome`; described
    questions (v2) list theirs under `root_causes`, in order of occurrence, with what the question asks."""
    out = {}
    for p in sorted((ROOT / "data/raw" / name / "answer_key").glob("*.gt.json")):
        k = json.loads(p.read_text())
        roots = [k["outcome"]] if "outcome" in k else k["root_causes"]
        rca100 = k["answer_formats"]["rca100"]["expected_fault_type"]
        rca100 = [rca100] if isinstance(rca100, str) else rca100
        replicas = _replicas(k["case_id"], name)
        cards, evidence = [], []
        for r, t in zip(roots, rca100):
            ents = r["root_cause_entities"]
            level = {e["entity_type"] for e in ents}
            rel = lambda kind: {_short(x) for e in ents for x in e["related"].get(kind, [])}   # noqa: E731
            names = {e["entity_name"] for e in ents}
            pods = rel("pods") if level & {"service", "deployment"} else set()
            services = rel("services") if level == {"pod"} else set()
            if level == {"pod"} and services and all(replicas.get(d) == 1 for d in rel("deployments")):
                names, pods, services = services, names, set()      # the only pod of its service: the service
            ft = r["fault_time"]
            ftype = r["fault_type"]["l3"]
            cards.append(_root(names, ftype, t, synonyms=r["fault_type"]["synonyms"],
                               also_types=_also_types(names, services, ftype),
                               times_ms=[ft["injected_start_ms"], ft["observed_onset_ms"]], pods=pods,
                               services=services))
            evidence += _evidence(r.get("key_evidence") or [])
        asked = tuple(k["question"]["asked"]) if "question" in k else ("component", "reason")
        steps = k["reasoning"]["steps"] if "reasoning" in k else [s for r in roots for s in r["reasoning"]["steps"]]
        out[k["case_id"]] = CaseKey(k["case_id"], cards, evidence, asked, "casegen",
                                    steps=_steps(steps, _casegen_unit))
    return out
