"""The RL reward of an episode:

    reward = max(FLOOR, answer reward - REPEAT_PENALTY x repeated calls - FORCED_PENALTY x made to submit)

The answer reward, per root cause (averaged over the larger of the submitted and the true number of root causes):
  0.5   the component is right (rubric.location at the labelled level, or a pod the data shows alone)
  0.25  the type picked in the labelling turn is a true type, when the component is right
  0.25  the reason's text reads as a true type (Jev, answers/type_reader.py), when the component is right
  -0.25 the component is right but the time is outside the rubric's tolerance, when the question asks for it
then -EVIDENCE_PENALTY when the evidence fails a gate (a fabricated number or quote, no evidence, evidence that does
not name the component, a trace that names no call made), never below 0.

Why the type is split from the component: the SFT student's failures on its training cases are almost all the type,
and a pass-or-fail term gives no spread between samples that all name the component. The pick and the reading both
count because the evaluation sets score the type from one or the other (OpenRCA the pick, AIOps2025 and RCA100 the
reason). When the reason reads confidently as one type and the pick names another, the root cause earns neither:
paying such answers 0.75 taught the policy to contradict itself. A type is true when the answer card counts it
(RootCause.types, two names for some recipes).

Where the rubric is stricter than the facts, the reward follows the facts (rubric.py stays as it is, since it also
judges the SFT data, the DPO pairs and the validation history): one number cited in several fields is one
untraceable number, and the text rubric.QUOTE finds between two quotes on a line is not a quote.

AIOps2025's network faults list both ends of the call and its scoring accepts either, while our network faults name
only the callee; rewarding either end there taught the policy to name the caller on ours. So those are rewarded at the
label's destination only (faulty_end), which AIOps2025's scoring still accepts.

The penalties. A repeated call (answered by the loop as a pointer to the earlier output, prompts.REPEAT_MESSAGE)
spends budget without changing the answer; once the student repeats it tends to loop, so each repeat costs, without a
cap. A forced submission (prompts.STEP_LIMIT_MESSAGE, after the whole budget) costs once: otherwise nothing tells a
run that has found the cause to stop checking. The low-budget warning before it costs nothing, so a run may still use
its whole budget on a case it has not solved. FLOOR is below 0 so that the penalties also count on a wrong answer:
at 0, a wrong answer that looped would come out ahead of one that did not.
"""
import argparse
import dataclasses
import itertools
import json
import re
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import pandas as pd

from .. import answers, rubric
from ..agent import prompts
from ..answers.type_reader import NONE

LOCATED, PICK, READ = 0.5, 0.25, 0.25
TIME_PENALTY = EVIDENCE_PENALTY = 0.25
REPEAT_PENALTY, FORCED_PENALTY, FLOOR = 0.1, 0.2, -0.5
REPEAT_MARK = prompts.REPEAT_MESSAGE.split("{")[0]
BETWEEN_QUOTES = re.compile(r"^'(?:[\s\W]|.*[\s:(\[{]')")   # rubric's quote token: "'" + text[:80] + "'"
AIOPS_NETWORK = {"network delay", "network loss", "network corrupt"}


def faulty_end(dataset, key):
    """The key the reward is computed against: for an AIOps2025 network fault, only the label's destination."""
    if dataset != "aiops2025" or key.roots[0].fault_type not in AIOPS_NETWORK:
        return key
    from ..answers.aiops2025 import ground_truth
    dest = rubric.norm(ground_truth()[key.case_id]["destination"])
    root = key.roots[0]
    names = {n for n in root.names if rubric.service_of(rubric.norm(n)) == dest}
    return dataclasses.replace(key, roots=[dataclasses.replace(root, names=names)] + key.roots[1:])


def contradicts(reading, label, true_types):
    """The reason reads (confidently, rubric.CONTRADICTS_CONF) as one type and the pick names another, unless both
    are true types of the fault."""
    if reading is None or reading.type == NONE or reading.confidence < rubric.CONTRADICTS_CONF or label is None:
        return False
    return reading.type != label and not (reading.type in true_types and label in true_types)


def fabricated(verdict):
    """An untraceable quote (not a span between two quotes), or more than rubric.NUM_SLACK distinct untraceable
    numbers across the evidence, the reasons and the trace."""
    bad = json.loads(verdict["untraceable"]) if verdict.get("untraceable") else {}
    tokens = [x for b in bad.values() for x in b]
    quotes = [x for x in tokens if x.startswith("'") and not BETWEEN_QUOTES.match(x)]
    return bool(quotes) or len({x for x in tokens if not x.startswith("'")}) > rubric.NUM_SLACK


def answer_reward(ep, key, level_ok=None, read=None):
    """(the answer's reward in [0, 1], its parts). `level_ok(pod)` and `read(text)` as in rubric.judge."""
    if read is None and key.vocabulary:
        from ..answers.type_reader import reader
        read = reader(key.vocabulary).read
    verdict = rubric.judge(ep, key, level_ok=level_ok, read=read)
    a = ep.get("answer") or {}
    if not a:
        return 0.0, {"located": 0.0, "pick": 0.0, "read": 0.0, "time_wrong": 0.0, "earned": False,
                     "rubric_passed": False}
    rcs, labels = rubric.root_causes(a)
    labels = labels or [None] * len(rcs)

    def located(rc, root):
        loc = rubric.location(rc.get("component", ""), root)
        if loc == "pod_of_service" and level_ok is not None and key.pod_by_data:
            loc = "pod_by_data" if level_ok(rubric.norm(rc["component"]))[0] else loc
        return loc in ("exact", "pod_by_data")

    def score(rc, label, root):
        """(located, pick right, reading right, time wrong) of one root cause."""
        ok = located(rc, root)
        reading = read(rc.get("reason", "")) if read else None
        time_wrong = ok and rubric._root_verdict(rc, label, root, key, None)[2] is False
        if contradicts(reading, label, root.types):
            return ok, False, False, time_wrong
        return ok, ok and label in root.types, ok and reading is not None and reading.type in root.types, time_wrong

    pairs = list(zip(rcs, labels))
    if len(rcs) == len(key.roots):      # match submitted to true root causes: most components, then most picks right
        order = max(itertools.permutations(range(len(rcs))),
                    key=lambda o: tuple(sum(x) for x in zip(*[score(rc, lb, key.roots[j])[:2]
                                                               for (rc, lb), j in zip(pairs, o)])))
        scores = [score(rc, lb, key.roots[j]) for (rc, lb), j in zip(pairs, order)]
    else:
        scores = [score(rc, lb, root) for (rc, lb), root in zip(pairs, key.roots)]
    n = max(len(rcs), len(key.roots))
    loc, pick, said, late = (sum(s[i] for s in scores) / n for i in range(4))
    trace_bad = any(f.startswith(("no reasoning trace", "trace steps")) for f in verdict["fail"])
    earned = bool(a.get("evidence")) and verdict["grounded"] and not trace_bad and not fabricated(verdict)
    r = max(0.0, LOCATED * loc + PICK * pick + READ * said - TIME_PENALTY * late - (0 if earned else EVIDENCE_PENALTY))
    return r, {"located": loc, "pick": pick, "read": said, "time_wrong": late, "earned": earned,
               "rubric_passed": verdict["passed"]}


def repeats(ep):
    """Tool calls the loop answered as exact repeats of an earlier call."""
    return sum(m["role"] == "tool" and m["content"].startswith(REPEAT_MARK) for m in ep["messages"])


def forced(ep):
    """The run was made to submit (rubric.STEP_LIMIT_MARK)."""
    return any(m["role"] == "user" and isinstance(m["content"], str) and m["content"].startswith(rubric.STEP_LIMIT_MARK)
               for m in ep["messages"])


def total(answer, n_repeats, was_forced):
    return max(FLOOR, answer - REPEAT_PENALTY * n_repeats - FORCED_PENALTY * was_forced)


def reward(ep):
    """(reward, its parts) of a finished episode on a training case."""
    dataset, case_id = ep["dataset"], ep["case_id"]
    key = faulty_end(dataset, answers.keys(dataset)[case_id])
    r, parts = answer_reward(ep, key, level_ok=lambda pod: rubric.level_check(dataset, case_id, key, pod))
    n, f = repeats(ep), forced(ep)
    return total(r, n, f), {"answer_reward": r, **parts, "repeats": n, "forced": f}


def judge_dir(dataset, d, workers=16):
    """The reward of every saved episode (<case>.r<k>.json) in directory d, one row each. The pods answered for a
    labelled service are checked on the data and the reasons read in one batch first, as rubric.judge_dir does."""
    keys = answers.keys(dataset)
    eps = [json.loads(p.read_text()) for p in sorted(Path(d).glob("*.r*.json"))]
    submitted = [(ep, rc) for ep in eps if ep.get("answer") for rc in rubric.root_causes(ep["answer"])[0]]
    todo = {(dataset, ep["case_id"], rubric.norm(rc["component"])) for ep, rc in submitted
            if keys[ep["case_id"]].pod_by_data and any(
                rubric.location(rubric.norm(rc["component"]), r) == "pod_of_service" for r in keys[ep["case_id"]].roots)}
    with ProcessPoolExecutor(workers, max_tasks_per_child=1) as ex:
        checks = dict(ex.map(rubric._level, sorted(todo)))
    from ..answers.type_reader import reader
    read = reader(next(iter(keys.values())).vocabulary)
    read.read_many([rc.get("reason", "") for _, rc in submitted])
    rows = []
    for ep in eps:
        c = ep["case_id"]
        r, parts = answer_reward(ep, faulty_end(dataset, keys[c]), read=read.read,
                                 level_ok=lambda pod, c=c: checks.get((c, pod), (False, "")))
        n, f = repeats(ep), forced(ep)
        rows.append({"case_id": c, "run": ep.get("repeat", 1), "reward": total(r, n, f), "answer_reward": r,
                     **parts, "repeats": n, "forced": f,
                     "label": " + ".join((ep.get("answer") or {}).get("labels") or []) or None})
    return pd.DataFrame(rows)


def main():
    """python -m rca_agent.rl.reward <dataset> <episodes dir> <out csv>: the rewards of saved episodes (the SFT
    student's samples, from which rl/cases.py picks the training cases)."""
    ap = argparse.ArgumentParser()
    ap.add_argument("dataset")
    ap.add_argument("episodes")
    ap.add_argument("out", type=Path)
    a = ap.parse_args()
    df = judge_dir(a.dataset, a.episodes)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(a.out, index=False)
    print(f"{len(df)} episodes -> {a.out}")


if __name__ == "__main__":
    main()
