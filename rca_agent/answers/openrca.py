"""OpenRCA's answers: record.csv (the time, component and reason of every failure of a system) and the scoring points
of query.csv (what the benchmark's own evaluation checks of each answer). OpenRCA has no rubric: it is evaluation
only, scored by its own evaluation (eval/score.py) and audited for visibility (data/filter.py)."""
import pandas as pd

from ..data import openrca
from ..data.openrca import DATA, SYSTEMS


def root_causes(system):
    """case_id -> the failures recorded inside its question window (records with `ms`, the UTC epoch ms)."""
    rec = pd.read_csv(DATA / SYSTEMS[system] / "record.csv")
    rec["ms"] = (rec.timestamp.astype(float) * 1000).astype("int64")
    return {c.case_id: rec[(rec.ms >= c.window_start_ms) & (rec.ms < c.window_end_ms)].to_dict("records")
            for c in openrca.cases(system)}


def scoring_points(system):
    """case_id -> the scoring points of its question, the text the official evaluation parses."""
    q = pd.read_csv(DATA / SYSTEMS[system] / "query.csv", usecols=["scoring_points"])
    return {f"{system}-{i:03d}": p for i, p in enumerate(q.scoring_points)}
