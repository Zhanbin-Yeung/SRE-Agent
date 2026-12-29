"""RCA100 (evaluation set): the question side. cases() lists the questions from each task.json (the answer files are never
opened); load_case() gives the CaseView the agent works on. Raw files: reader.py.
Each case's split (eval, or excluded when its fault is not visible in its own data) is in data/cases/rca100.jsonl,
written by data/filter.py.
"""
import json
import re
from datetime import datetime, timezone

from ..case_view import CaseView
from ..schema import Case, splits
from .reader import DATA, Reader, _ms

def _utc(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

def alert_question(title, entity_type, entity_name, alert_ms, w0, w1):
    """The question of an alert case, in English with UTC times; our own alert cases (data/casegen) use the same
    wording, so training and this evaluation set read alike."""
    return (f"An alert fired: \"{title}\" on {entity_type} {entity_name}, first at {_utc(alert_ms)}. The alert window "
            f"is {_utc(w0)} – {_utc(w1)}. Find the root cause.")

def cases():
    split = splits("rca100")
    out = []
    for d in sorted(DATA.iterdir()):
        t = json.loads((d / "task.json").read_text())
        w0, w1 = _ms(t["alert_window"]["start"]), _ms(t["alert_window"]["end"])
        m = re.search(r'alert_time="([^"]+)"', t["prompt_text"])
        alert_ms = _ms(m.group(1)) if m else w0
        ent = t["alert_entity"]
        question = alert_question(t["alert_title"], ent["entity_type"], ent["entity_name"], alert_ms, w0, w1)
        out.append(Case("rca100", t["task_id"], question, w0, w1, split.get(t["task_id"], "unlisted"),
                        {"alert_entity": ent["entity_name"], "alert_entity_type": ent["entity_type"],
                         "alert_ms": alert_ms, "original_prompt": t["prompt_text"]}))
    return out

def load_case(case_id):
    case = next(c for c in cases() if c.case_id == case_id)
    r = Reader(DATA / case_id)
    t0, t1 = r.time_range()
    return CaseView(case, r, t0, t1)
