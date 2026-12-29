"""Our own generated cases (training; about 10 % of the injection events held out for validation): the question
side. cases() lists every question with its split from data/cases/casegen.jsonl (casegen/handoff/split_cases.py,
grouped by injection event); load_case() gives the CaseView the agent works on. Raw files: reader.py. Both take
the name of a set of our cases, so the evaluation set casegen_eval (data/casegen_eval) is read by the same code.

Alert questions are worded as RCA100's (rca100.alert_question); described questions (OpenRCA and AIOps2025 styles)
are task.json's own English text, and the OpenRCA-style ones end, as OpenRCA's do, with the candidate components and
reasons (_candidates_note). The visible range is the case's data window: about 20 minutes of baseline before the
injection, the fault, and its recovery. After submitting, the agent maps its diagnosis onto our fault types
(fault_types.py), as for AIOps2025.
"""
import json
from functools import lru_cache

from ..rca100 import alert_question
from ..case_view import CaseView
from ..schema import Case
from .fault_types import FAULT_TYPE_DESCRIPTIONS, FAULT_TYPES
from .reader import DATA, ROOT, Reader, _ms, cases_dir  # noqa: F401


@lru_cache(maxsize=None)
def _candidates_note(case_id, name="casegen"):
    """The candidates an OpenRCA question lists, for our OpenRCA-style questions: every service (or deployment) and
    node of the case's topology, and our fault types by name. Pods are left out: no answer of ours is a pod, and the
    pods a fault creates (a rollout's new one) would show in the list before any tool did."""
    topo = json.loads((cases_dir(name) / case_id / "topology.json").read_text())
    names = lambda *types: sorted({e["name"].split("/")[-1] for e in topo["entities"] if e["type"] in types})  # noqa
    return (f"The root-cause component is one of: {', '.join(names('service', 'deployment') + names('node'))}. "
            "A service name means the service is faulty; a node name means only that node.\n"
            f"The root-cause reason is one of: {'; '.join(FAULT_TYPES)}.")


def _case(row, name):
    t = json.loads((cases_dir(name) / row["case_id"] / "task.json").read_text())
    meta = {"question_type": t["question_type"], "group": row["group"], "fault_types": FAULT_TYPES,
            "fault_type_descriptions": FAULT_TYPE_DESCRIPTIONS}
    if t["question_type"] == "alert":
        w0, w1 = _ms(t["alert_window"]["start"]), _ms(t["alert_window"]["end"])
        ent = t["alert_entity"]
        question = alert_question(t["alert_title"], ent["entity_type"], ent["entity_name"],
                                  _ms(t["alert_trigger_time"]), w0, w1)
        meta |= {"alert_entity": ent["entity_name"], "alert_entity_type": ent["entity_type"]}
    else:
        w0, w1 = t["time_range"]["start_ms"], t["time_range"]["end_ms"]
        question = t["prompt_text"]
        if t["style"] == "openrca":
            question += "\n\n" + _candidates_note(row["case_id"], name)
        meta |= {"style": t["style"], "n_faults": t["n_faults"], "asked": t["asked"]}
    return Case(name, row["case_id"], question, w0, w1, row["split"], meta)


def cases(name="casegen"):
    """Every question of one set of our cases (name: casegen, or casegen_eval through its own package)."""
    return [_case(r, name) for r in map(json.loads, open(ROOT / f"data/cases/{name}.jsonl"))]


def load_case(case_id, name="casegen"):
    case = next(c for c in cases(name) if c.case_id == case_id)
    d = cases_dir(name) / case_id
    t = json.loads((d / "task.json").read_text())
    return CaseView(case, Reader(d), t["data_window"]["start_ms"], t["data_window"]["end_ms"])
