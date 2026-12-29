"""Data layer: every dataset is read through the same interface and comes back in the same shape (column names,
entity IDs `service:x` / `pod:ns/x` / `node:x`, UTC epoch times, units), so the agent's tools are written once and the
model sees the same kind of data in training (our own cases, four AIOps2025 days) and in evaluation (AIOps2025,
OpenRCA, RCA100). Only how data is read is unified, not what it contains: a system without traces simply has none.

    schema.py       the unified columns, DatasetReader (what every dataset's reader provides), Case (the question
                    side of a case) and MetricSpec (one metric's meaning, unit, smallest meaningful change,
                    reliability)
    case_view.py    CaseView: everything one case may show, clipped to its visible time range
    filter.py       which cases of the three public benchmarks are used, and for what -> data/cases/<dataset>.jsonl
    casegen/        our own generated cases: training, with held-out validation events
    casegen_eval/   our own cases of a later production round (the same faults on other targets and at other
                    intensities), kept apart as an evaluation set; read by casegen's code
    aiops2025/      evaluation set, four days training: reader, fault types
    openrca/        evaluation set (Market, Bank, Telecom)
    rca100/         evaluation set

    from rca_agent import data
    view = data.dataset("aiops2025").load_case("27956295-84")
    view.metrics(entities=["service:checkoutservice"], metrics=["rrt"])

The registry below is the one list of datasets: evaluation, teacher collection and the tool health check take a
dataset by its name from here. Adding a dataset is a subpackage with a reader (a schema.DatasetReader), cases() (every
question, with its split from data/cases/<dataset>.jsonl) and load_case(case_id) (its CaseView), plus one line in
DATASETS.

Nothing in this package reads answers (ground truth, answer keys) except filter.py, which runs offline and writes
only case ids and splits; nothing an episode runs imports it, and a test checks both. The same query always returns the
same rows in the same order.
"""
import importlib

DATASETS = ("casegen", "casegen_eval", "aiops2025", "openrca", "rca100")   # subpackages of rca_agent.data


def dataset(name):
    """The dataset's subpackage, with cases() and load_case(case_id). Imported on first use: a dataset's reader loads
    only when it is asked for."""
    if name not in DATASETS:
        raise ValueError(f"unknown dataset {name!r}; registered: {', '.join(DATASETS)}")
    mod = importlib.import_module(f".{name}", __name__)
    missing = [f for f in ("cases", "load_case") if not callable(getattr(mod, f, None))]
    if missing:
        raise TypeError(f"rca_agent.data.{name} lacks {', '.join(missing)}")
    return mod
