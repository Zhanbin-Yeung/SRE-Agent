"""The rubric: whether one trajectory (a saved episode, agent/loop.py) is right and earned, judged against its answer
card (rca_agent.answers.CaseKey). Dataset-agnostic. Used to filter the teacher's trajectories for SFT
(sft/filter_trajectories.py), to report the student's validation runs (eval/score.py), to build the DPO pairs
(dpo/) and as RL's reward (rl/reward.py). The evaluation sets are scored by their own rules instead
(eval/score.py).

Gates, all of which must hold for a trajectory to pass:
  count      as many root causes as the case has
  location   each root cause at the labelled level: the labelled entity, or a pod of a labelled service when the
             data shows the fault on that pod alone (pod_alone; not where the benchmark scores the labelled instance
             only, CaseKey.pod_by_data)
  type       each root cause's fault type (or another type the card counts as just as true, RootCause.types) as
             the agent labelled it after submitting (every training set has a
             labelling turn), and its reason must not name another type: Jev reads the reason's first words
             (answers.type_reader), and a reading of another type with confidence >= CONTRADICTS_CONF makes a right
             pick wrong (OpenRCA scores the pick from its candidates, AIOps2025 and RCA100 the reason text). Below
             that, the reading is not trusted: read blind against Jev, its disagreements with a right label under
             0.75 were mostly Jev misreading a plain reason or neighbouring types that both fit, those above it a
             reason that names another type (a container killed from outside described as a crash loop). Without a
             labelling turn, the reading alone. Checked when the question asks for the reason or a type was labelled
             or read
  time       each occurrence time within TIME_TOL of the fault's start, when the question asks for it
  traceable  every number and quote in the evidence, the reasons and the reasoning trace's observations appears in
             the tool outputs of the same episode
  grounded   the evidence names each answered component
  trace      when the prompt asks for a reasoning trace: there is one, and each step's action names a tool the agent
             called (the trace a benchmark counts must summarise the investigation, not invent one)
Two root causes are matched to the key's in whichever order fits best.

The verdict holds facts only: each gate's outcome and `passed`, and beside them what the stages rank or reward by:
  roots, located, solved   how many root causes there are (the larger of the submitted and the labelled number), how
                           many were located, and how many of those have the type and the time right too
  earned                   the evidence and the trace hold their gates (traceable, grounded, trace)
  key_hits, key_countable  the case's countable key evidence that the agent both saw in a tool output and cited
  specific                 the reason says the fault plainly, so a reader gets the type from its words alone: Jev
                           reads, from its first words, the type the agent labelled (or the label's other true
                           name, RootCause.types), with confidence >= SPECIFIC_CONF
                           (at that confidence Jev's reading agrees with the agent's own label far more often than
                           below it); the evaluation sets judge the reason text
  forced, waste            made to submit at the tool-call limit; repeated or failed tool calls
What a stage makes of them is written where the stage lives: which trajectories SFT copies and how they are ranked
(sft/filter_trajectories.py), the DPO pairs (dpo/), RL's reward (rl/reward.py), the validation table (eval/score.py).

The gates trust only what the tools returned, never the agent's own account (the lesson of the reference project's
ledger check). Rewording is allowed: rounding to the precision written, "~" approximations, ranges, and quotes
shortened with "...".
"""
import itertools
import json
import re
from concurrent.futures import ProcessPoolExecutor
from datetime import timezone
from pathlib import Path

import numpy as np
import pandas as pd

STEP_LIMIT_MARK = "You have used all"            # prompts.STEP_LIMIT_MESSAGE: the agent was made to submit

NUM = re.compile(r"(?<![\w.])-?\d+(?:\.\d+)?(?![\w.])")
SCI = re.compile(r"(?<![\w.])-?\d+(?:\.\d+)?(?:[eE][-+]?\d+)?(?![\w.])")   # tool tables print 3.80e-01
WORD = re.compile(r"[a-z][a-z0-9_]{2,}")
QUOTE = re.compile(r"(?<![A-Za-z])'([^']{8,})'(?![A-Za-z])|\"([^\"]{8,})\"")   # not the apostrophe of "checkout's"
# what a reasoning-trace step may call a tool by: its name, or the kind of data it reads ("SQL", "K8s events")
TOOL_WORDS = {"scan_anomalies": ("scan", "anomal"), "query_metrics": ("metric",), "describe_metrics": ("metric",),
              "search_logs": ("log",), "query_traces": ("trace", "span"), "get_trace": ("trace", "span"),
              "search_events": ("event",), "query_sql": ("sql",), "get_topology": ("topolog", "caller", "callee")}
APPROX = re.compile(r"(?:~|≈|about |around |approx\.? |roughly )$", re.I)
RANGE = re.compile(r"\d\s*(?:-|–|to)\s*$")
APPROX_TOL = 0.15                                  # relative tolerance for "~5000" and range endpoints
QUOTE_COVER = 0.8          # a quote is traceable when 80% of its words appear in the tool outputs: the agent quotes
                           # loosely (a table row rewritten with its column names, "..." cuts, lower case)
NUM_SLACK = 1              # numbers per answer that may be untraceable: derived values (a sum, a bound "<0.015")
TIME_TOL_MS = 60_000      # OpenRCA's own tolerance for an occurrence time
SPECIFIC_CONF = 0.9
CONTRADICTS_CONF = 0.75


def norm(name):
    return re.sub(r"^(service|pod|node):(?:[^/]+/)?", "", str(name).strip()).lower()


def service_of(name):
    return re.sub(r"-\d+$", "", name)


def location(answer, root):
    """exact, pod_of_service (a pod of a labelled service), service_of_pod (the service of a labelled pod), or wrong.
    Network faults list both ends among the names."""
    a = norm(answer)
    names = {norm(n) for n in root.names}
    if a in names:
        return "exact"
    if a in {norm(p) for p in root.pods} or (service_of(a) != a and service_of(a) in names):
        return "pod_of_service"
    if a in {norm(x) for x in root.services} or any(service_of(n) == a for n in names if service_of(n) != n):
        return "service_of_pod"
    return "wrong"


# --- traceability ---------------------------------------------------------------------------------------------

def _numbers(text):
    return np.array(sorted(float(x) for x in SCI.findall(text)))


def number_traceable(token, before, seen):
    """A cited number is traceable if it appears in the tool outputs, rounded to the precision it is written with,
    or within 15% when written as an approximation (~, about) or as a range endpoint."""
    v = float(token)
    decimals = len(token.split(".")[1]) if "." in token else 0
    tol = 0.5 * 10 ** -decimals + 1e-9
    if APPROX.search(before) or RANGE.search(before):
        tol = max(tol, APPROX_TOL * abs(v))
    i = np.searchsorted(seen, v - tol)
    return i < len(seen) and seen[i] <= v + tol


def range_start(text, m):
    """True when the number at match m opens a range ("5000-9000"): its end is then approximate too."""
    return bool(re.match(r"\s*(?:-|–|to)\s*\d", text[m.end():]))


def untraceable(item, hay, seen, hay_words):
    """What in one evidence item cannot be found in the tool outputs: numbers with 2+ significant digits, and quotes
    whose words are mostly absent. Assertions without numbers or quotes are not checked."""
    bad = []
    for m in NUM.finditer(item):
        tok = m.group()
        if len(tok.replace(".", "").lstrip("-0")) < 2 or tok in hay:
            continue
        before = item[max(0, m.start() - 12): m.start()]
        if range_start(item, m):
            before += "~"
        if not number_traceable(tok, before, seen):
            bad.append(tok)
    for q in QUOTE.findall(item):
        words = WORD.findall((q[0] or q[1]).lower())
        if len(words) >= 3 and sum(w in hay_words for w in words) < QUOTE_COVER * len(words):
            bad.append(f"'{(q[0] or q[1])[:80]}'")
    return bad


# --- key evidence -----------------------------------------------------------------------------------------------

def _stem(metric):
    return re.sub(r"_(ms|count|rate|per_s|bytes_per_s|packets_per_s|raw|bytes|utilization)$", "", metric)


def _mentions_metric(text, metrics):
    low = text.lower()
    return any(m.lower() in low or _stem(m).lower() in low or _stem(m).replace("_", " ").lower() in low for m in metrics)


def key_evidence_hits(key, items, tool_texts, root_tokens):
    """Countable key evidence that the agent both saw in a tool output and cited (in an evidence item or the
    explanation). Returns (hits, countable) or (None, 0) when the case has no countable evidence."""
    if not key.key_evidence:
        return None, 0
    hits = 0
    for k in key.key_evidence:
        if k["type"] == "metric":
            ms, where = k["metrics"], k.get("where", "")
            tokens = root_tokens | ({norm(where.split("{")[0])} if where else set())
            seen = any(_mentions_metric(line, ms) and any(t in line.lower() for t in tokens)
                       for t_ in tool_texts for line in t_.split("\n"))
            cited = any(_mentions_metric(it, ms) for it in items)
        elif k["type"] in ("log", "text"):
            words = [w.lower() for w in k["keywords"]]
            seen = any(all(w in t.lower() for w in words) for t in tool_texts)
            cited = any(all(w in it.lower() for w in words) for it in items)
        else:
            svcs = [s.lower() for s in k["keywords"]]
            cue = ("p50", "p95", "latency", "duration", " ms") if "latency_anomalies" in k.get("subtype", []) \
                else ("spans", "calls", "requests", "share", "count")
            seen = any(any(s in t.lower() for s in svcs) and any(c in t.lower() for c in cue) for t in tool_texts)
            cited = any(any(s in it.lower() for s in svcs) and any(c in it.lower() for c in cue) for it in items)
        hits += seen and cited
    return hits, len(key.key_evidence)


# --- one episode ------------------------------------------------------------------------------------------------

def root_causes(answer):
    """(root causes, labels) of a saved answer; labels is None until the labelling step ran."""
    return answer["root_causes"], answer.get("labels")


def _ms(iso):
    try:
        t = pd.Timestamp(str(iso).strip())
    except (ValueError, TypeError):
        return None
    return (t.tz_localize(timezone.utc) if t.tzinfo is None else t).value // 1_000_000        # no offset: UTC, as the tools


def _root_verdict(rc, label, root, key, level_ok, read=None):
    """(location, type_ok, time_ok, level_note) of one submitted root cause against one of the key's. `read(text) ->
    answers.type_reader.Reading` gives the type when the agent labelled none."""
    loc, note = location(rc.get("component", ""), root), ""
    if loc == "pod_of_service" and level_ok is not None and key.pod_by_data:
        accepted, note = level_ok(norm(rc["component"]))
        loc = "pod_by_data" if accepted else loc
    reading = read(rc.get("reason", "")) if read else None
    said = reading.type if reading else None
    typ = label or said
    type_ok = None if typ is None and "reason" not in key.asked else typ in root.types
    if type_ok and label and said not in (None, "none", *root.types) and reading.confidence >= CONTRADICTS_CONF:
        type_ok = False                                   # a right label, a reason that plainly names another type
    time_ok = None
    if "time" in key.asked and root.times_ms:
        t = _ms(rc.get("occurrence_time"))
        time_ok = t is not None and min(abs(t - x) for x in root.times_ms) <= TIME_TOL_MS
    return loc, type_ok, time_ok, note


def judge(ep, key, level_ok=None, read=None):
    """The rubric's verdict on one saved episode (the module docstring lists what it holds).
    `level_ok(pod) -> (bool, reason)` accepts a pod of a labelled service when the data shows the fault on that pod
    alone (pod_alone). `read(text) -> Reading` reads a reason (default: Jev on the key's vocabulary)."""
    if read is None and key.vocabulary:
        from .answers.type_reader import reader
        read = reader(key.vocabulary).read
    a = ep.get("answer") or {}
    if not a:
        return {"case_id": ep["case_id"], "run": ep.get("repeat", 1), "fault_type": key.fault_type, "answer": "",
                "label": None, "passed": False, "fail": ["no answer"], "roots": len(key.roots), "located": 0, "solved": 0,
                "earned": False}
    rcs, labels = root_causes(a)
    labels = labels or [None] * len(rcs)
    out = {"case_id": ep["case_id"], "run": ep.get("repeat", 1), "fault_type": " + ".join(r.fault_type for r in key.roots),
           "answer": " + ".join(r["component"] for r in rcs), "label": " + ".join(x for x in labels if x) or None}
    tool_texts = [m["content"] for m in ep["messages"] if m["role"] == "tool"]
    question = [m["content"] for m in ep["messages"] if m["role"] == "user" and not m["content"].startswith(
        STEP_LIMIT_MARK)]
    hay = "\n".join(tool_texts + question)
    seen, hay_words = _numbers(hay), set(WORD.findall(hay.lower()))
    evidence = a.get("evidence") or []
    evidence = [evidence] if isinstance(evidence, str) else [str(e) for e in evidence]
    trace = [s for s in a.get("reasoning_trace") or [] if isinstance(s, dict)]
    checked = {**dict(enumerate(evidence)), **{f"reason {i + 1}": str(rc.get("reason", "")) for i, rc in enumerate(rcs)},
               **{f"step {i + 1}": str(s.get("observation", "")) for i, s in enumerate(trace)}}
    bad = {i: b for i, it in checked.items() if (b := untraceable(it, hay, seen, hay_words))}
    n_bad_num = sum(not x.startswith("'") for b in bad.values() for x in b)
    fabricated = n_bad_num > NUM_SLACK or any(x.startswith("'") for b in bad.values() for x in b)

    fail = []
    if len(rcs) != len(key.roots):
        fail.append(f"submitted {len(rcs)} root causes for {len(key.roots)}")
        pairs = list(zip(rcs, labels, key.roots))
    else:     # the order that fits best: most locations right, then most types
        def fit(order):
            v = [_root_verdict(rc, lb, key.roots[j], key, None, read) for (rc, lb), j in zip(zip(rcs, labels), order)]
            return (sum(x[0] != "wrong" for x in v), sum(bool(x[1]) for x in v))
        order = max(itertools.permutations(range(len(rcs))), key=fit)
        pairs = [(rc, lb, key.roots[j]) for (rc, lb), j in zip(zip(rcs, labels), order)]
    verdicts = [_root_verdict(rc, lb, root, key, level_ok, read) for rc, lb, root in pairs]
    for loc, type_ok, time_ok, _ in verdicts:
        if loc not in ("exact", "pod_by_data"):
            fail.append(f"location {loc}")
        if type_ok is False:
            fail.append("type")
        if time_ok is False:
            fail.append("time")
    comps = [norm(rc["component"]) for rc, _, _ in pairs]
    grounded = all(any(c in it.lower() or service_of(c) in it.lower() for it in evidence) for c in comps)
    if fabricated:
        fail.append(f"untraceable evidence {sorted(bad, key=str)}")
    called = {x["tool"] for x in ep.get("tool_log", [])}
    trace_bad = None
    if "reasoning_trace" in (ep["messages"][0].get("content") or ""):     # the prompt asked for one
        named = lambda act: any(t in act or any(w in act for w in TOOL_WORDS.get(t, ())) for t in called)  # noqa: E731
        off = [i + 1 for i, s in enumerate(trace) if not named(str(s.get("action", "")).lower())]
        trace_bad = "no reasoning trace" if not trace else (f"trace steps {off} name no call made" if off else None)
        if trace_bad:
            fail.append(trace_bad)
    if not evidence:
        fail.append("no evidence")
    elif not grounded:
        fail.append("no evidence on the answered component")

    root_tokens = {norm(n) for n in key.names} | set(comps)
    hits, countable = key_evidence_hits(key, evidence + [a.get("explanation", "")], tool_texts, root_tokens)
    specific = None
    if read is not None:
        readings = [read(rc.get("reason", "")) for rc, _, _ in pairs]
        specific = all((g.type == (lb or g.type) or {g.type, lb} <= root.types) and g.type != "none"
                       and g.confidence >= SPECIFIC_CONF for g, (_, lb, root) in zip(readings, pairs))
    forced = any(m["role"] == "user" and m["content"].startswith(STEP_LIMIT_MARK) for m in ep["messages"])
    calls = [(x["tool"], x["arguments"]) for x in ep.get("tool_log", [])]
    waste = (len(calls) - len(set(calls))) + sum(x.get("error", False) for x in ep.get("tool_log", []))
    located = [v[0] in ("exact", "pod_by_data") for v in verdicts]
    solved = [ok and v[1] is not False and v[2] is not False for ok, v in zip(located, verdicts)]
    join = lambda xs: " + ".join(str(x) for x in xs)                      # noqa: E731
    return {**out, "passed": not fail, "fail": fail, "location": join(v[0] for v in verdicts),
            "level_note": join(v[3] for v in verdicts if v[3]), "type_ok": _all(v[1] for v in verdicts),
            "time_ok": _all(v[2] for v in verdicts), "untraceable": json.dumps(bad, ensure_ascii=False) if bad else "",
            "type_read": join(g.type for g in readings) if read is not None else None,
            "grounded": grounded, "trace_steps": len(trace), "key_hits": hits, "key_countable": countable, "specific": specific,
            "forced": forced, "waste": waste, "roots": max(len(rcs), len(key.roots)), "located": sum(located),
            "solved": sum(solved), "earned": bool(evidence) and grounded and not fabricated and not trace_bad}


def _all(xs):
    """True / False over the checked root causes, None when none was checked."""
    xs = [x for x in xs if x is not None]
    return all(xs) if xs else None


# --- the level check ------------------------------------------------------------------------------------------------
# An answer one level below the label, a pod of the labelled service, is right when the data shows the fault on that
# pod alone, the way OpenRCA defines the level ("if all pods of a service are faulty, the root cause is the service
# itself"):
# - the answered pod changed in a golden signal (requests, errors, latency, timeouts), stopped reporting, or logs
#   clearly more error lines (some faults, like a JVM exception, show only in logs), and
# - every other pod of the service carried traffic in the baseline and the window and shows no symptom: no change in
#   errors, latency or timeouts, no stop, no rise in error lines. Their request counts are not a symptom: when one pod
#   fails, the load balancer moves its traffic to the others.
# Error lines rise when the window has at least 3 and at least 3 times the baseline rate (the log rule of the key
# evidence check, answers/aiops2025.py, which fires in 0.1% of fault-free windows). Pods without traffic cannot show
# anything, so a service with idle pods is not accepted (conservative). The check uses the agent's own change detector,
# on the question window against the 30 minutes before.
# golden signals by metric name: our cases' names, then AIOps2025's own
GOLDEN = ["request_count", "error_count", "error_rate", "avg_latency_ms", "p95_latency_ms", "timeout_count",
          "request", "error", "error_ratio", "rrt", "timeout"]
TRAFFIC = ("request_count", "request")
ERROR_LINES = r"error|exception|fail|refused|timeout|unavailable"


def _log_rise(view, pod, b0, w0, w1):
    lg = view.logs(pods=[pod], start_ms=b0, end_ms=w1)
    if lg.empty:
        return False
    hit = lg.body.str.contains(ERROR_LINES, case=False, regex=True)
    t = lg.time_ns[hit] // 1_000_000
    nb, nf = int((t < w0).sum()), int((t >= w0).sum())
    return nf >= 3 and nf / max((w1 - w0) / 60_000, 1) >= 3 * nb / max((w0 - b0) / 60_000, 1)


def pod_alone(view, service, pod):
    """(accepted, reason) for answering `pod` when the label is `service`."""
    from .agent.tools import Context, scan_series
    ctx = Context(view)
    w0, w1 = ctx.window
    b0, b1 = ctx.baseline(w0)
    pods = sorted(n for _, (t, n) in ctx.entities().items() if t == "pod" and view.reader.service_of(n) == service)
    if pod not in pods:
        return False, f"{pod} is not a pod of {service}"
    if len(pods) < 2:
        return False, "the service has a single pod"
    ids = {p: eid for eid, (t, p) in ctx.entities().items() if t == "pod" and p in pods}
    df = view.metrics(entities=list(ids.values()), metrics=GOLDEN, start_ms=b0, end_ms=w1)
    res = scan_series(df, b0, b1, w0, w1, ctx.floors, ctx.metric_minutes)
    moved = lambda r: (r.onset is not None and not np.isnan(r.onset)) or (r.stopped is not None and not np.isnan(r.stopped))  # noqa: E731
    changed = {r.entity for r in res.itertuples() if moved(r)} if len(res) else set()
    symptom = {r.entity: r.metric for r in res.itertuples() if moved(r) and r.metric not in TRAFFIC} if len(res) else {}
    if ids[pod] not in changed and not _log_rise(view, pod, b0, w0, w1):
        names = ", ".join(m for m in GOLDEN if m in set(df.metric))
        return False, f"{pod} shows no change in {names} and no rise in error lines"
    for other in pods:
        if other == pod:
            continue
        t = df[(df.entity_id == ids[other]) & df.metric.isin(TRAFFIC)]
        if (t[t.ts_ms < w0].value.median() if len(t[t.ts_ms < w0]) else 0) <= 0 or t[t.ts_ms >= w0].empty:
            return False, f"{other} has no traffic, so the data cannot tell whether it was affected"
        if ids[other] in symptom:
            return False, f"{other} shows a symptom too ({symptom[ids[other]]}): the service level fits"
        if _log_rise(view, other, b0, w0, w1):
            return False, f"{other} logs more error lines too: the service level fits"
    return True, f"only {pod} of {len(pods)} pods changed; the others carried traffic and stayed normal"


def level_check(dataset, case_id, key, pod):
    """(accepted, reason) for a pod answered where the key names its service: pod_alone on the case's data."""
    from . import data
    root = next((r for r in key.roots if location(pod, r) == "pod_of_service"), None)
    if root is None:
        return False, "no labelled service"
    view = data.dataset(dataset).load_case(case_id)
    service = next((n for n in root.names if view.reader.service_of(pod) == n), None)
    if service is None:
        return False, "no labelled service"
    return pod_alone(view, service, pod)


def _level(args):
    from . import answers
    dataset, case_id, pod = args
    return (case_id, pod), level_check(dataset, case_id, answers.keys(dataset)[case_id], pod)


def judge_dir(dataset, d, workers=16):
    """The verdict on every trajectory (<case>.r<k>.json) in directory d. Pods answered for a labelled service are
    checked on the data first, in parallel (each check reads the case's telemetry), and every reason is read at once
    (answers.type_reader: in parallel, cached), so judging reads from the cache."""
    from . import answers
    keys = answers.keys(dataset)
    eps = [json.loads(p.read_text()) for p in sorted(Path(d).glob("*.r*.json"))]
    todo = set()
    for ep in eps:
        for rc in root_causes(ep["answer"])[0] if ep["answer"] else []:
            comp = norm(rc["component"])
            key = keys[ep["case_id"]]
            if key.pod_by_data and any(location(comp, r) == "pod_of_service" for r in key.roots):
                todo.add((dataset, ep["case_id"], comp))
    with ProcessPoolExecutor(workers, max_tasks_per_child=1) as ex:
        checks = dict(ex.map(_level, sorted(todo)))
    from .answers.type_reader import reader
    r = reader(next(iter(keys.values())).vocabulary)
    r.read_many([rc.get("reason", "") for ep in eps if ep["answer"] for rc in root_causes(ep["answer"])[0]])
    return [judge(ep, keys[ep["case_id"]], level_ok=lambda pod, c=ep["case_id"]: checks.get((c, pod), (False, "")),
                  read=r.read) for ep in eps]
