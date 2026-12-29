"""Our own cases of the second production round (casegen/pipeline/plans/produce_variety.yaml: the faults of the
training cases on other services and at other intensities), kept apart as an evaluation set: every case's split is
eval (data/cases/casegen_eval.jsonl, casegen/handoff/split_cases.py). Raw files in data/raw/casegen_eval/cases/, in
the same format as casegen's, so casegen's question side, reader and fault types serve both.
"""
from .. import casegen
from ..casegen import FAULT_TYPE_DESCRIPTIONS, FAULT_TYPES  # noqa: F401

NAME = "casegen_eval"


def cases():
    return casegen.cases(NAME)


def load_case(case_id):
    return casegen.load_case(case_id, NAME)
