"""OpenRCA (evaluation set): the question side. cases() lists one system's (or every system's) questions from the `instruction` column of
query.csv (the answers are never opened); load_case() gives the CaseView the agent works on. Raw files: reader.py;
the benchmark's candidate reasons, the labelling step's vocabulary: candidates.py.
Each case's split (eval, or excluded when its fault is not visible in its own data) is in data/cases/openrca.jsonl,
written by data/filter.py.
"""
import re
from datetime import datetime, timedelta, timezone

import pandas as pd

from ..case_view import CaseView
from ..schema import Case, splits
from .candidates import COMPONENTS, REASONS, family
from .reader import DATA, LOCAL, MIN, SYSTEMS, Reader

LOOKBACK_MS, LOOKAHEAD_MS = 30 * MIN, 10 * MIN

_MONTHS = "January February March April May June July August September October November December".split()

_DATE = re.compile(r"(" + "|".join(_MONTHS) + r") (\d{1,2}), (\d{4})")

_TIMES = re.compile(r"\b(\d{1,2}):(\d{2})\b")

def _window(text):
    m = _DATE.search(text)
    day = datetime(int(m.group(3)), _MONTHS.index(m.group(1)) + 1, int(m.group(2)), tzinfo=LOCAL)
    (h0, m0), (h1, m1) = _TIMES.findall(text)[:2]
    t0 = day + timedelta(hours=int(h0), minutes=int(m0))
    t1 = day + timedelta(hours=int(h1), minutes=int(m1))
    if t1 <= t0:
        t1 += timedelta(days=1)
    return int(t0.timestamp() * 1000), int(t1.timestamp() * 1000)

def _stated_failures(text):
    """How many failures the question says there were: 'two failures', else one ('a failure', 'one', 'a single')."""
    m = re.search(r"\b(two|three|four)\s+failures\b", text, re.I)
    return {"two": 2, "three": 3, "four": 4}[m.group(1).lower()] if m else 1

def _utc(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

def _candidates_note(system):
    """The benchmark's candidate components and reasons (candidates.py), shown in the question as OpenRCA shows them to
    every agent, so the scores compare with the paper's. The answer must name one of each exactly; the labelling step
    after submitting still maps the diagnosis onto the reasons. Market lists nodes, pods and services; a service means
    all of its pods are faulty."""
    level = (" A service name means all of its pods are faulty; a pod or node name means only that one."
             if family(system) == "market" else "")
    return (f"The root-cause component is one of: {', '.join(COMPONENTS[family(system)])}.{level}\n"
            f"The root-cause reason is one of: {'; '.join(REASONS[family(system)])}.")

def cases(system=None):
    """One system's questions, or every system's when system is None."""
    if system is None:
        return [c for s in SYSTEMS for c in cases(s)]
    q = pd.read_csv(DATA / SYSTEMS[system] / "query.csv", usecols=["task_index", "instruction"])
    split = splits("openrca")
    out = []
    for i, r in q.iterrows():
        w0, w1 = _window(r.instruction)
        question = (f"{r.instruction}\n\nTimes in this question are UTC+8: the window is {_utc(w0)} – {_utc(w1)}."
                    f"\n\n{_candidates_note(system)}")
        cid = f"{system}-{i:03d}"
        out.append(Case("openrca", cid, question, w0, w1, split.get(cid, "unlisted"),
                        {"system": system, "task_type": r.task_index, "fault_types": REASONS[family(system)],
                         "n_faults": _stated_failures(r.instruction)}))
    return out

def load_case(case_id):
    system = case_id.split("-")[0]
    case = next(c for c in cases(system) if c.case_id == case_id)
    return CaseView(case, Reader(system), case.window_start_ms - LOOKBACK_MS, case.window_end_ms + LOOKAHEAD_MS)
