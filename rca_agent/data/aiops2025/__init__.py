"""AIOps2025 (evaluation set; four of its days are training data).

    reader.py       raw files -> unified frames; the metric dictionary
    fault_types.py  the 18 fault types and their one-line descriptions
Which questions are used, and for what (exclusions, the train / eval split by date): data/filter.py, which writes
data/cases/aiops2025.jsonl.

    from rca_agent.data import aiops2025
    view = aiops2025.load_case("27956295-84")      # CaseView: what the agent may see of one case
"""
import json
import re
from datetime import datetime

from ..case_view import CaseView
from ..schema import Case, splits
from .fault_types import FAULT_TYPE_DESCRIPTIONS, FAULT_TYPES  # noqa: F401
from .reader import DATA, MIN, NAMESPACE, NODE_FIELDS, POD_FIELDS, Reader, bj, metric_floor  # noqa: F401

# What the agent may look at around the question window. Cases are at least 34.6 minutes apart, so 30 minutes before
# the window never contains the previous fault.
LOOKBACK_MS, LOOKAHEAD_MS = 30 * MIN, 10 * MIN


def _ms(iso):
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def cases():
    """All 400 questions (input.json; never the answers) with their stated window and their split."""
    split = splits("aiops2025")
    out = []
    for x in json.loads((DATA / "input.json").read_text()):
        text = x["Anomaly Description"]
        start, end = (_ms(t) for t in re.findall(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", text))
        out.append(Case("aiops2025", x["uuid"], text, start, end, split.get(x["uuid"], "unlisted"),
                        {"bj_date": bj(start).strftime("%Y-%m-%d"), "fault_types": FAULT_TYPES,
                         "fault_type_descriptions": FAULT_TYPE_DESCRIPTIONS}))
    return out


def load_case(case_id, lookback_ms=LOOKBACK_MS, lookahead_ms=LOOKAHEAD_MS):
    case = next(c for c in cases() if c.case_id == case_id)
    return CaseView(case, Reader(), case.window_start_ms - lookback_ms,
                    max(case.window_end_ms, case.window_start_ms + 5 * MIN) + lookahead_ms)
