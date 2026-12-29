"""Score the student's trajectories: each evaluation set by its own rules, our validation cases by the rubric and by
RCA100's protocol (our answer keys share RCA100's layout and taxonomy).

    python -m rca_agent.eval.score openrca results/eval/openrca/<name>       # writes scores.csv there, prints the table
    python -m rca_agent.eval.score casegen results/eval/casegen/<name>

Excluded cases (data/filter.py) are not scored. Every table counts trajectories (samples), so two samples per case
weigh each case twice. Every table also reports, beside the accuracy, what a trajectory cost: its mean tool calls
(calls) and the tokens the model generated (out tokens, the labelling turn included), as AIOpsLab reports cost apart
from correctness.

OpenRCA: the benchmark's own evaluation (repos/OpenRCA/main/evaluate.py), so the numbers compare with the paper's.
Each answer becomes the prediction string it parses, one JSON object per submitted root cause:
- occurrence datetime: the agent's ISO time (tools speak UTC; a time without an offset is taken as UTC) in UTC+8,
  "%Y-%m-%d %H:%M:%S", the questions' clock;
- component: the answered entity without its type prefix, in the candidates' spelling when it matches one ignoring
  case (the evaluation compares exactly);
- reason: the label the agent chose from the candidate reasons after submitting.
A score is the share of scoring points met (0 if the number of root causes differs from the number of failures);
strict accuracy counts score 1.0. Difficulty follows the paper: tasks 1-3 easy, 4-6 middle, 7 hard.

AIOps2025: the challenge's published formula (rules of track 1; the dataset's README; its organizers' paper, arXiv
2606.29193): Final = (0.4 LA + 0.4 TA + 0.1 Efficiency + 0.1 Explainability) x 100, with
  LA              share of answers whose component is the label's instance (either end, for a network fault)
  TA              share of answers whose reason, its first 20 words, names the label's fault type: it contains one of
                  the label's key_metrics as a word ("含有对应字段算对"; some are plain words: request, error),
                  or Jev reads the label's type from it (the README's
                  semantic match on fault_description; answers.type_reader). The labelling turn's pick is reported
                  beside it (label_ok) but not scored: the challenge judges the reason text
  Efficiency      exp(-(APL - 5) / 5), at most 1; APL the mean length of the reasoning trace (its steps) of the
                  answers whose component is right, as the organizers' paper defines it; an answer without a trace
                  (an earlier prompt) counts its tool calls
  Explainability  key points observed / key points, over all answers: a point (one of the label's key_observations,
                  or its key_metrics when it lists none: the challenge takes their union) is observed when one of its
                  keywords begins within the first 20 characters of an observation of the reasoning trace (the
                  paper's rule: "each observation contributes only its first 20 characters"; read as where the name
                  must begin, since many of the labels' own metric names are longer than 20 characters); without a
                  trace, anywhere in the trajectory (tool outputs or the agent's own text)
Metric names are matched as written: the data layer shows AIOps2025's own names.
The challenge publishes no scoring code, and not its semantic model or threshold; these numbers compare between our
runs, not with the challenge's leaderboard (which also used other data).

RCA100: its published protocol is Final = 0.4 Entity + 0.3 Fault + 0.3 Process. Entity: 1 for the labelled entity,
0.5 one level up or down (a pod of the labelled service, the service of a labelled pod); Fault: the taxonomy's rubric
(answers.rca100.type_credit: 1 / 0.5 / 0.25 / 0) of the type Jev reads from the reason's first 20 words
(answers.type_reader): RCA100 gives the agent no list to pick from (its README forbids answer_key/ content, where the
taxonomy is, in the agent's context), so the type is judged from the text. Process: the paper's "causal-chain node
match rate + checkpoint hit rate", on the answer key's reference steps (CaseKey.steps: each step's target entity, the
cause, what it propagates through and the alerted operation, and its checkpoints: a signal with the condition its
value meets). RCA100 publishes no matching code; its README asks that a checkpoint's numeric condition hold, not
merely its metric name. So a node counts when the reasoning trace names it, and a checkpoint when the answer's own
words (the trace's observations and the evidence) name its signal with a number right after it that meets the
condition, within CHECK_TOL (checkpoint_hit); units are converted where written. The tolerance and the conversions
are ours (10%, 20% and 30% rank our runs alike). Process is the mean of the two shares (process()). An
approximation: it compares our runs, not with RCA100's leaderboard. Two root causes are matched in the order that fits
best; a wrong number of root causes scores 0.

Our validation cases (casegen, split val): the rubric's verdict (rubric.judge_dir: pass rate, and per gate; the type
as labelled, unless the reason plainly names another) and RCA100's protocol on the reason text, as RCA100 is scored; settings and epochs are chosen on these.
Our evaluation set casegen_eval is scored the same way; it only reports, nothing is chosen on it.
"""
import importlib.util
import itertools
import json
import math
import re
import sys
from datetime import timedelta, timezone
from pathlib import Path

import pandas as pd

from .. import data
from ..answers import aiops2025 as aiops2025_answers, openrca as openrca_answers, rca100 as rca100_answers
from ..answers import keys
from ..answers.type_reader import first_words, reader
from ..data.openrca import SYSTEMS
from ..data.openrca.candidates import COMPONENTS, REASONS, family
from ..rubric import judge_dir, location, norm, root_causes

ROOT = Path(__file__).resolve().parents[2]
UTC8 = timezone(timedelta(hours=8))
TRACE_CHARS = 20           # what AIOps2025's explainability reads of each trace observation (organizers' paper)
CHECK_TOL = 0.2            # how far short of an RCA100 checkpoint's value a number may fall (10-30% rank runs alike)
NUMBER_SPAN = 160          # characters after a signal's mention read for its numbers
_SECONDS = {"ns": 1e-9, "µs": 1e-6, "us": 1e-6, "ms": 1e-3, "s": 1, "sec": 1, "min": 60}
_BYTES = {"b": 1, "bytes": 1, "kb": 1e3, "kib": 1024, "mb": 1e6, "mib": 1024 ** 2, "gb": 1e9, "gib": 1024 ** 3}
_UNIT = r"ns|µs|us|ms|sec|s|min|%|kib|kb|mib|mb|gib|gb|bytes|b|/30s|/min|/s"
_NUMBER = re.compile(rf"(-?\d+(?:\.\d+)?(?:e[-+]?\d+)?)\s*({_UNIT})?")
_TOKEN = re.compile(rf"\d{{1,2}}:\d{{2}}(?::\d{{2}})?|\(?x\d+(?:\.\d+)?\)?"
                    rf"|(?:(?<=[\s/(>])-)?\d+(?:\.\d+)?(?:e[-+]?\d+)?\s*(?:{_UNIT})?(?![a-z0-9])"   # "-1" after a space, not "6-10"
                    r"|[a-z_]+|->|→|[^\s\w]")
_CLOCK = re.compile(r"\d{1,2}:\d{2}(?::\d{2})?")
_TIMES = re.compile(r"\(?x\d+(?:\.\d+)?\)?")
_JOINING = {"to", "from", "at", "x", "about", "approx", "around", "only", "still", "stays", "stayed", "unchanged", "rose",
            "rising", "rises", "fell", "falls", "dropped", "drops", "jumped", "jumps", "peak", "peaked", "max", "of", "per",
            "by", "up", "down", "then", "and", "baseline", "vs", "now", "spikes", "spiked", "reached", "hits", "hit", "flat",
            "constant", "steady", "normal", "high", "low", "remains", "remained", "is", "was", "were", "near"}
_UNITS = {"ns", "us", "ms", "sec", "s", "min", "kib", "kb", "mib", "mb", "gib", "gb", "bytes", "b", "req", "reqs",
          "requests", "count", "per", "minute", "second"}
SYSTEM_NAMES = {"market1": "Market", "market2": "Market", "bank": "Bank", "telecom": "Telecom"}


def _costs(eps):
    """Per trajectory: its tool calls (not the labelling turn's pick) and the tokens the model generated."""
    return pd.DataFrame([{"case_id": ep["case_id"], "run": ep.get("repeat", 1), "calls": ep.get("tool_calls"),
                          "out_tokens": sum(u.get("completion_tokens") or 0 for u in ep.get("usage") or [])}
                         for ep in eps], columns=["case_id", "run", "calls", "out_tokens"])


def _cost(df):
    return {"calls": round(df.calls.mean(), 1), "out tokens": round(df.out_tokens.mean())}


def _episodes(dataset, d):
    """The saved episodes of directory d whose case is scored (not excluded)."""
    split = {c.case_id: c.split for c in data.dataset(dataset).cases()}
    eps = [json.loads(p.read_text()) for p in sorted(Path(d).glob("*.r*.json"))]
    return [ep for ep in eps if split.get(ep["case_id"]) != "excluded"]


# --- OpenRCA: the benchmark's own evaluation --------------------------------------------------------------------------

def _official():
    spec = importlib.util.spec_from_file_location("openrca_evaluate", ROOT / "repos/OpenRCA/main/evaluate.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _local_time(iso):
    if not iso:
        return ""
    try:
        t = pd.Timestamp(str(iso).strip())
    except (ValueError, TypeError):
        return ""
    t = t.tz_localize(timezone.utc) if t.tzinfo is None else t
    return t.tz_convert(UTC8).strftime("%Y-%m-%d %H:%M:%S")


def _component(name, system):
    name = re.sub(r"^(service|pod|node):(?:[^/]+/)?", "", str(name).strip())
    name = name.split(".", 1)[1] if family(system) == "market" and re.match(r"node-\d+\.", name) else name
    return next((c for c in COMPONENTS[family(system)] if c.lower() == name.lower()), name)


def _reason(label, raw, system):
    for x in (label, raw):
        hit = next((r for r in REASONS[family(system)] if x and r.lower() == str(x).strip().lower()), None)
        if hit:
            return hit
    return label or raw or ""


def prediction(ep, system):
    """The prediction string of one episode, in the format the official evaluation parses."""
    a = ep.get("answer") or {}
    labels = a.get("labels") or []
    items = []
    for i, rc in enumerate(a.get("root_causes") or []):
        items.append(json.dumps({"root cause occurrence datetime": _local_time(rc.get("occurrence_time")),
                                 "root cause component": _component(rc.get("component", ""), system),
                                 "root cause reason": _reason(labels[i] if i < len(labels) else None,
                                                              rc.get("reason"), system)}, ensure_ascii=False))
    return "\n".join(items)


def score_openrca(d):
    official = _official()
    points = {}
    for s in SYSTEMS:
        points |= openrca_answers.scoring_points(s)
    task = {c.case_id: int(c.meta["task_type"].split("_")[-1]) for c in data.dataset("openrca").cases()}
    rows = []
    for ep in _episodes("openrca", d):
        system = ep["case_id"].rsplit("-", 1)[0]
        pred = prediction(ep, system)
        passed, failed, score = official.evaluate(pred, points[ep["case_id"]])
        rows.append({"case_id": ep["case_id"], "run": ep.get("repeat", 1), "system": SYSTEM_NAMES[system],
                     "score": score, "strict": score == 1.0, "passed": json.dumps(passed), "failed": json.dumps(failed),
                     "prediction": pred, "end_reason": ep.get("end_reason"), "task": task[ep["case_id"]]})
    return pd.DataFrame(rows)


def table_openrca(df):
    """Strict and partial accuracy by system and difficulty, the layout of the paper's results."""
    df = df.assign(difficulty=df.task.map(lambda t: "easy" if t <= 3 else "middle" if t <= 6 else "hard"))
    out = []
    for k, g in [(("all", "all"), df)] + list(df.groupby(["system", "difficulty"])) + \
            [((s, "all"), g) for s, g in df.groupby("system")]:
        out.append({"system": k[0], "difficulty": k[1], "n": len(g), "strict": round(g.strict.mean(), 3),
                    "partial": round(g.score.mean(), 3), **_cost(g)})
    return pd.DataFrame(out).sort_values(["system", "difficulty"])


# --- AIOps2025: the challenge's formula -------------------------------------------------------------------------------

def _flat(x):
    return list(aiops2025_answers.flat(x))


def _reasons(eps):
    return [rc.get("reason", "") for ep in eps if ep.get("answer") for rc in ep["answer"].get("root_causes") or []]


def _trace(ep):
    return [s for s in (ep.get("answer") or {}).get("reasoning_trace") or [] if isinstance(s, dict)]


def _trajectory_text(ep):
    return "\n".join((m.get("content") or "") + " ".join(c["function"]["arguments"] for c in m.get("tool_calls") or [])
                     for m in ep["messages"] if m["role"] in ("tool", "assistant")).lower()


def _observed(keyword, ep, steps):
    """A keyword (metric name, log keyword, trace node) begins within the first TRACE_CHARS characters of one of the
    trace's observations; an answer without a trace (an earlier prompt): anywhere in the trajectory."""
    k = keyword.lower()
    if not steps:
        return k in _trajectory_text(ep)
    return any(0 <= str(s.get("observation", "")).lower().find(k) < TRACE_CHARS for s in steps)


def score_aiops2025(d):
    gt = aiops2025_answers.ground_truth()
    eps = _episodes("aiops2025", d)
    r = reader("aiops2025")
    r.read_many(_reasons(eps))                     # in parallel, cached
    read = r.read
    rows = []
    for ep in eps:
        g = gt[ep["case_id"]]
        a = ep.get("answer") or {}
        rcs, labels = root_causes(a) if a else ([], None)
        comp = norm(rcs[0]["component"]) if rcs else ""
        la = comp in {norm(x) for x in _flat(g["instance"])}
        reason = first_words(rcs[0].get("reason", "")) if rcs else ""
        metrics = {k.lower() for k in _flat(g.get("key_metrics"))}
        word = [k for k in metrics if re.search(rf"(?<![a-z0-9_]){re.escape(k)}(?![a-z0-9_])", reason.lower())]
        jev = bool(reason) and read(reason).type == g["fault_type"]
        ta = bool(word) or jev
        steps = _trace(ep)
        points = aiops2025_answers.observations(g)
        seen = sum(any(_observed(k, ep, steps) for k in _flat(o["keyword"])) for o in points)
        rows.append({"case_id": ep["case_id"], "run": ep.get("repeat", 1), "fault_type": g["fault_type"],
                     "answer": comp, "reason": reason, "label": labels[0] if labels else None, "LA": la, "TA": ta,
                     "label_ok": bool(labels) and labels[0] == g["fault_type"], "TA_jev": jev, "TA_words": " ".join(word),
                     "points_seen": seen, "points": len(points), "trace_steps": len(steps),
                     "end_reason": ep.get("end_reason")})
    return pd.DataFrame(rows)


def table_aiops2025(df):
    right = df[df.LA]
    path = (right.trace_steps.where(right.trace_steps > 0, right.calls) if "trace_steps" in right
            else right.calls)                                             # the trace's length, else the tool calls
    apl = path.mean() if len(right) else float("nan")
    eff = min(1.0, math.exp(-(apl - 5) / 5)) if len(right) else 0.0
    expl = df.points_seen.sum() / df.points.sum() if df.points.sum() else 0.0
    final = (0.4 * df.LA.mean() + 0.4 * df.TA.mean() + 0.1 * eff + 0.1 * expl) * 100
    return pd.DataFrame([{"n": len(df), "LA": round(df.LA.mean(), 3), "TA": round(df.TA.mean(), 3),
                          "TA by Jev alone": round(df.TA_jev.mean(), 3),
                          "label_ok (not scored)": round(df.label_ok.mean(), 3), "APL": round(apl, 1), "Efficiency": round(eff, 3), "Explainability": round(expl, 3),
                          "Final": round(final, 1), **_cost(df)}])


# --- RCA100's protocol (RCA100, and our validation cases) -------------------------------------------------------------

def _entity(component, root):
    loc = location(component, root)
    if loc == "exact":
        return 1.0
    if loc in ("pod_of_service", "service_of_pod") or rca100_answers.service_of(norm(component)) in root.names:
        return 0.5
    return 0.0


def protocol(ep, key, read):
    """(Entity, Fault) of one episode by RCA100's protocol; `read(reason) -> Reading` on RCA100's taxonomy."""
    a = ep.get("answer") or {}
    if not a:
        return 0.0, 0.0
    rcs, _ = root_causes(a)
    if len(rcs) != len(key.roots):
        return 0.0, 0.0
    types = [read(rc.get("reason", "")).type for rc in rcs]
    best = (0.0, 0.0)
    for order in itertools.permutations(range(len(rcs))):
        e = f = 0.0
        for rc, t, j in zip(rcs, types, order):
            root = key.roots[j]
            e += _entity(rc.get("component", ""), root)
            f += rca100_answers.type_credit(t, root.rca100)
        best = max(best, (e / len(rcs), f / len(rcs)), key=lambda x: 0.4 * x[0] + 0.3 * x[1])
    return best


def _agent_words(ep):
    """What the answer itself says it saw: the reasoning trace's observations and the evidence (not tool outputs,
    which name every metric whether or not the agent read them)."""
    a = ep.get("answer") or {}
    return [str(x).lower() for x in [s.get("observation", "") for s in _trace(ep)] + list(a.get("evidence") or [])]


def _mentions(signal, text):
    return re.finditer(rf"(?<![a-z0-9_]){re.escape(signal.lower())}(?![a-z0-9_])", text)


def _numbers_after(signal, text):
    """(number, unit as written) of the numeric expression right after each mention of the signal: numbers joined by
    arrows, slashes, dashes, units and _JOINING words ("0.003 -> 0.53 s", "1845 to 8", "unchanged 0.0057/0.0027"),
    up to any other word or a sentence break; clock times (15:31) and multipliers (x8385) are skipped, not read; a
    minus sign is read after a space, slash or arrow ("1 -> -1"), a dash between numbers as a range ("6-10")."""
    out = []
    for m in _mentions(signal, text):
        for tok in _TOKEN.finditer(text[m.end():m.end() + NUMBER_SPAN]):
            t = tok.group(0).strip()
            if _CLOCK.fullmatch(t) or _TIMES.fullmatch(t):
                continue
            n = _NUMBER.fullmatch(t)
            if n:
                out.append((float(n.group(1)), (n.group(2) or "").lower()))
            elif t in (".", ";") or re.fullmatch(r"[a-z_]+", t) and t not in _JOINING and t not in _UNITS:
                break
    return out


def _in_unit(x, written, unit):
    """A number in the checkpoint's unit: written units are converted (time, % and ratio, bytes, rate windows); a bare
    number is read in the checkpoint's unit (a bare number up to 1 for a % checkpoint as a ratio)."""
    u = unit.lower()
    if u in _SECONDS and written in _SECONDS:
        return x * _SECONDS[written] / _SECONDS[u]
    if u == "ratio":
        return x / 100 if written == "%" else x
    if u == "%":
        return x if written == "%" or x > 1 else x * 100
    if u == "bytes" and written in _BYTES:
        return x * _BYTES[written]
    if u.endswith("/30s"):
        return x / 2 if written in ("/min", "per minute") else x * 30 if written in ("/s", "per second") else x
    if u.endswith("/min"):
        return x * 60 if written in ("/s", "per second") else x * 2 if written == "/30s" else x
    return x


def checkpoint_hit(check, words):
    """A checkpoint is hit when the answer's own words (_agent_words) name its signal and a number written right
    after it meets the key's condition within CHECK_TOL: '>=' the largest such number >= (1 - CHECK_TOL) x value,
    '<=' the smallest <= (1 + CHECK_TOL) x value (at most the value when it is 0 or below), '==' one equal to it; a change
    "0 -> 0.49" gives both ends, so it is judged by the end the condition is about. A checkpoint without a numeric
    condition is hit by the name alone."""
    cmp, value, unit = check.get("comparator"), check.get("value"), str(check.get("unit") or "")
    if not isinstance(value, (int, float)) or isinstance(value, bool) or cmp not in (">=", "<=", "=="):
        return any(next(_mentions(check["signal"], t), None) for t in words)
    vals = [_in_unit(x, w, unit) for t in words for x, w in _numbers_after(check["signal"], t)]
    if not vals:
        return False
    if cmp == ">=":
        return max(vals) >= (1 - CHECK_TOL) * value
    if cmp == "<=":
        return min(vals) <= ((1 + CHECK_TOL) * value if value > 0 else value)
    return any(abs(v - value) < 1e-9 for v in vals)


def process(ep, key):
    """(nodes, checkpoints) of one episode against the key's reference steps: the share of the steps whose target
    (a node of the causal chain) the reasoning trace names, in an action or an observation, and the share of their
    checkpoints hit (checkpoint_hit)."""
    if not ep.get("answer") or not key.steps:
        return 0.0, 0.0
    steps = _trace(ep)
    text = (" ".join(f"{s.get('action', '')} {s.get('observation', '')}" for s in steps) if steps
            else _trajectory_text(ep)).lower()
    nodes = sum(any(n.lower() in text for n in s["names"]) for s in key.steps) / len(key.steps)
    checks = [c for s in key.steps for c in s["checks"]]
    words = _agent_words(ep)
    hit = sum(checkpoint_hit(c, words) for c in checks) / len(checks) if checks else 0.0
    return nodes, hit


def score_protocol(dataset, d):
    ks = keys(dataset)
    eps = _episodes(dataset, d)
    rd = reader("rca100")
    rd.read_many(_reasons(eps))                    # in parallel, cached
    rows = []
    for ep in eps:
        e, f = protocol(ep, ks[ep["case_id"]], rd.read)
        nodes, checks = process(ep, ks[ep["case_id"]])
        rows.append({"case_id": ep["case_id"], "run": ep.get("repeat", 1),
                     "fault_type": " + ".join(r.rca100 for r in ks[ep["case_id"]].roots),
                     "answer": " + ".join(rc["component"] for rc in (ep.get("answer") or {}).get("root_causes", [])),
                     "entity": e, "fault": f, "process_nodes": nodes, "process_checks": checks,
                     "process": (nodes + checks) / 2, "end_reason": ep.get("end_reason")})
    return pd.DataFrame(rows)


def table_protocol(df):
    return pd.DataFrame([{"n": len(df), "Entity": round(df.entity.mean(), 3), "Fault": round(df.fault.mean(), 3),
                          "Process": round(df.process.mean(), 3), "nodes": round(df.process_nodes.mean(), 3),
                          "checkpoints": round(df.process_checks.mean(), 3),
                          "Final": round((0.4 * df.entity + 0.3 * df.fault + 0.3 * df.process).mean(), 3),
                          **_cost(df)}])


# --- our validation cases ---------------------------------------------------------------------------------------------

def score_casegen(d, dataset="casegen"):
    scored = {(ep["case_id"], ep.get("repeat", 1)) for ep in _episodes(dataset, d)}
    rub = pd.DataFrame([r for r in judge_dir(dataset, d) if (r["case_id"], r["run"]) in scored])
    rub = rub.rename(columns={"passed": "rubric_passed", "fail": "rubric_fail"})
    proto = score_protocol(dataset, d)[["case_id", "run", "entity", "fault", "process_nodes", "process_checks",
                                          "process", "end_reason"]]
    return rub.merge(proto, on=["case_id", "run"])


def table_casegen(df):
    gate = lambda name: round(df.rubric_fail.map(lambda f: not any(x.startswith(name) for x in f)).mean(), 3)  # noqa: E731
    out = {"n": len(df), "rubric pass": round(df.rubric_passed.mean(), 3), "location": gate("location"),
           "type": gate("type"), "time": gate("time"), "traceable": gate("untraceable"), "count": gate("submitted")}
    return pd.concat([pd.DataFrame([out]), table_protocol(df).drop(columns="n")], axis=1)


SCORERS = {"openrca": (score_openrca, table_openrca), "aiops2025": (score_aiops2025, table_aiops2025),
           "rca100": (lambda d: score_protocol("rca100", d), table_protocol), "casegen": (score_casegen, table_casegen),
           "casegen_eval": (lambda d: score_casegen(d, "casegen_eval"), table_casegen)}


def score(dataset, d):
    """Score directory d -> d/scores.csv; returns the summary table."""
    run, table = SCORERS[dataset]
    df = run(Path(d)).merge(_costs(_episodes(dataset, d)), on=["case_id", "run"], how="left")
    df.to_csv(Path(d) / "scores.csv", index=False)
    return table(df)


def main(args):
    pd.set_option("display.width", 220)
    dataset, d = args[0], args[1]
    t = score(dataset, d)
    print(f"== {dataset} {d}")
    print(t.to_string(index=False))


if __name__ == "__main__":
    main(sys.argv[1:])
