"""The answers: every dataset's answer files read into one answer card (CaseKey), the only code that opens them. Three
stages use it: data/filter.py (which cases to exclude), sft/filter_trajectories.py (which teacher trajectories to
keep, through rca_agent.rubric) and eval/score.py. The agent never does: nothing that runs in an episode (the data
readers, cases(), load_case(), the tools) imports this package, and a test checks it.

    aiops2025.py     groundtruth.jsonl; run as a script, which labelled key evidence can count
                     (-> data/labels/aiops2025/key_evidence.csv)
    openrca.py       record.csv (each case's failures) and the scoring points of query.csv
    rca100.py        RCA100's answer_key/ and our own cases' (same layout, RCA100's fault-type taxonomy)
    type_reader.py   which fault type a free text names (Jev), for reasons judged as text

    from rca_agent import answers
    key = answers.keys("casegen")["c008043aab42"]      # CaseKey
"""
from dataclasses import dataclass, field


@dataclass
class RootCause:
    names: set                                   # acceptable root-cause names at the labelled level
    fault_type: str                              # in the dataset's vocabulary (AIOps2025's 18 types; RCA100's L3)
    synonyms: list = field(default_factory=list)  # other wording of the fault type
    also_types: set = field(default_factory=set)  # other types in the same vocabulary that are just as true of this
                                                  # fault (one injection recipe, two names: answers.rca100.SECOND_NAME)
    times_ms: list = field(default_factory=list)  # acceptable occurrence times (injection start, observed onset)
    pods: set = field(default_factory=set)       # pods of a labelled service (one level down), when the key lists them
    services: set = field(default_factory=set)   # services of a labelled pod or node (one level up), likewise
    rca100: str = ""                             # the fault type in RCA100's taxonomy (canonical), for its protocol
    l2: str = ""                                 # its parents in the taxonomy, for partial credit
    l1: str = ""

    @property
    def types(self):
        """Every type that is a right answer: the labelled one and also_types."""
        return {self.fault_type} | self.also_types


@dataclass
class CaseKey:
    case_id: str
    roots: list                                  # RootCause, in order of occurrence
    key_evidence: list = field(default_factory=list)   # countable key evidence (rubric.key_evidence_hits)
    asked: tuple = ("component", "reason")       # what the question asks: component, reason, time
    vocabulary: str = ""                         # the fault-type vocabulary the agent labels with and a reason is
                                                 # read against (type_reader.vocabulary)
    pod_by_data: bool = True                     # a pod answered for a labelled service may pass when the data shows
                                                 # the fault on it alone (rubric.pod_alone); False where the benchmark
                                                 # scores the labelled instance only (AIOps2025)
    steps: list = field(default_factory=list)    # the reference reasoning (RCA100's layout, ours too): per step
                                                 # {"names": [its target entity's names], "checks": [{signal,
                                                 # comparator, value, unit}]} (answers.rca100._steps)

    @property
    def names(self):
        return set().union(*(r.names for r in self.roots))

    @property
    def fault_type(self):
        return self.roots[0].fault_type


def keys(dataset):
    """case_id -> CaseKey of every case of a dataset that has a rubric (training and validation data)."""
    if dataset == "aiops2025":
        from .aiops2025 import keys as k
    elif dataset in ("casegen", "casegen_eval"):
        from .rca100 import casegen_keys
        return casegen_keys(dataset)
    elif dataset == "rca100":
        from .rca100 import keys as k
    else:
        raise ValueError(f"no answer cards for {dataset}")
    return k()
