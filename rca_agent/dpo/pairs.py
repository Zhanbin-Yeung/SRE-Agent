"""The DPO training set: decision pairs from the resubmissions on both training sets (our cases and the AIOps2025
training days), the checked AIOps2025 relabel pairs (relabel.py), the one-sided directions that dominate capped per
case, and a replay of the type those pairs pull down.

    python -m rca_agent.dpo.pairs                       # -> data/dpo/pairs/{train,heldout}.jsonl, scale.json, replay.jsonl
    ~/venv-vllm/bin/python -m rca_agent.dpo.focus       # -> data/dpo/pairs/focus.pt

A pair is a shared prompt (the run up to its submission turn) and two continuations, the submission turn and the
labelling turn: chosen and rejected. Every pair's two sides differ in the fault type picked.

Decision pairs (resubmit.py): each resubmitted state has all its evidence gathered, and the student redid the
submission N times from it. Where at least MIN_RATE of the redos that submitted were right, the evidence supports the
answer and the original failure was a slip of the decision. A pair is a right redo (chosen) against the original failed
submission, then against wrong redos, at most MAX_PAIRS per state, each side used once. A rejected side must be wrong
in the type alone, with a wrong type picked: one that failed another gate (a missing trace, a number not in the tool
outputs) differs where the pair does not teach, and one with the right type that failed because Jev read its reason as
another type taught a near-paraphrase (such pairs stayed at chance on held-out pairs).
Below MIN_RATE the student mostly concludes otherwise from the same evidence: between two neighbouring types a coin
flip already gives about half, so a right redo there may be a guess, and the pair would push toward an answer the
evidence may not support. With no right redo the failure lies before the submission (left to RL). The rate counts only
the redos that submitted (a redo that chose to query further gave no conclusion) and needs MIN_SUBMITTED of them.

Directions: a direction is (chosen type, rejected type). One-sided directions mostly fixed the error they target and
left the rejected type's own cases alone, except where one direction came from several times as many cases as the
others: its rejected type's own cases began to be answered as its chosen type. A direction counts its training cases (a
case's redos are near copies, so the case is the sample); above CAP_CASES, with the reverse direction below half of
it, each of its pairs is scaled by CAP_CASES / cases (scale.json; train.py applies it to the DPO and the NLL terms).
No pair is dropped.
Replay: REPLAY_TYPE was pulled down without a pair against it (the pairs raised its look-alike and rejected it for two
others), so its own cases began to be answered as the look-alike. REPLAY_N of the student's passing runs on its
training cases (one per case, the best by the SFT ranking, sft/filter_trajectories.quality) join the NLL term
(train.py --replay). More replay also brought back the SFT model's habit of answering it on its look-alikes' cases.
Mirror pairs (a passing run relabelled as a look-alike) are not used: under the SFT model their rejected label is
already near zero, so they only push an unlikely label further down, and the types they rejected lost on the
validation cases.

Splits are by case: the held-out cases (HELDOUT_CASES, written on the first run, HELDOUT of each dataset's cases with
pairs) watch the training and are never trained on.
"""
import collections
import json
import random
from pathlib import Path

import pandas as pd

from .. import data
from ..sft.build_dataset import to_record
from ..sft.filter_trajectories import quality
from . import relabel
from .resubmit import resubmit_dir, student_dir

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data/dpo/pairs"
HELDOUT_CASES = ROOT / "data/dpo/heldout_cases.txt"
DATASETS = ("casegen", "aiops2025")
MIN_RATE, MIN_SUBMITTED, MAX_PAIRS = 0.5, 6, 4
HELDOUT, SEED = 0.1, 0
CAP_CASES = 5
REPLAY_DATASET, REPLAY_TYPE, REPLAY_N = "casegen", "podRestartFlapping", 10


def picked(side):
    """The fault types a continuation's labelling call picked."""
    for m in side:
        for c in m.get("tool_calls") or []:
            if c["function"]["name"] == "choose_fault_type":
                a = c["function"]["arguments"]
                return set((json.loads(a) if isinstance(a, str) else a)["fault_types"])
    return set()


def decision_pairs(dataset):
    """The decision pairs of one dataset, and the states skipped by reason."""
    rubric = pd.read_csv(student_dir(dataset) / "rubric.csv").set_index(["case_id", "run"])
    meta = {c.case_id: c.meta for c in data.dataset(dataset).cases()}
    out = []
    skipped = collections.Counter()
    for d in sorted(resubmit_dir(dataset).iterdir()):
        if not (d / "summary.json").exists():           # still being resubmitted
            skipped["unfinished"] += 1
            continue
        s = json.loads((d / "summary.json").read_text())
        truth = rubric.loc[(s["case_id"], s["run"])]
        redos = [json.loads(p.read_text()) for p in sorted(d.glob("s*.json"))]
        sub = [e for e in redos if e.get("end_reason") == "submitted" and e.get("verdict")]
        good = [e for e in sub if e["verdict"]["passed"]]
        if not good:
            skipped["no right redo"] += 1
            continue
        if len(sub) < MIN_SUBMITTED:
            skipped["few submitted"] += 1
            continue
        rate = len(good) / len(sub)
        if rate < MIN_RATE:
            skipped["below MIN_RATE"] += 1
            continue
        orig = json.loads((student_dir(dataset) / f"{s['case_id']}.r{s['run']}.json").read_text())
        bad = [orig] if str(truth.fail) == "['type']" and truth.label != truth.fault_type else []
        bad += [e for e in sub if not e["verdict"]["passed"] and e["verdict"]["fail"] == ["type"]
                and e["verdict"]["label"] != truth.fault_type]
        if not bad:
            skipped["no rejected with a wrong type"] += 1
            continue
        types = meta[s["case_id"]]["fault_types"]
        rec = lambda m: to_record({"case_id": s["case_id"], "messages": m}, types)["messages"]  # noqa: E731
        prompt = to_record({"case_id": s["case_id"], "messages": orig["messages"][:s["submit_message"]]}, types)
        n = len(prompt["messages"])
        for k, (g, b) in enumerate(list(zip(good, bad))[:MAX_PAIRS]):
            p = {"id": f"{s['case_id']}.r{s['run']}#{k}", "dataset": dataset, "kind": "decision",
                 "case_id": s["case_id"], "run": s["run"], "category": s["category"], "rate": round(rate, 3),
                 "rejected_from": "original" if b is orig else "redo", "tools": prompt["tools"],
                 "prompt": prompt["messages"], "chosen": rec(g["messages"])[n:], "rejected": rec(b["messages"])[n:]}
            for side in ("chosen", "rejected"):      # the continuation starts at the submission turn on both sides
                assert p[side][0]["role"] == "assistant" and "submit_answer" in json.dumps(p[side][0].get("tool_calls"))
            out.append(p)
    return out, dict(skipped)


def heldout_cases(ps):
    """{(dataset, case)} held out: from HELDOUT_CASES, or drawn and written there on the first run."""
    if HELDOUT_CASES.exists():
        return {tuple(l.split()) for l in open(HELDOUT_CASES) if l.strip() and not l.startswith("#")}
    held = set()
    for ds in DATASETS:
        cases = sorted({p["case_id"] for p in ps if p["dataset"] == ds})
        held |= {(ds, c) for c in random.Random(SEED).sample(cases, round(len(cases) * HELDOUT))}
    HELDOUT_CASES.write_text("# DPO held-out cases (dpo/pairs.py): dataset case_id\n"
                             + "".join(f"{d} {c}\n" for d, c in sorted(held)))
    return held


def directions(ps):
    """(chosen type, rejected type) -> the training cases its pairs come from."""
    d = collections.defaultdict(set)
    for p in ps:
        a, b = picked(p["chosen"]), picked(p["rejected"])
        for x in a - b:
            for y in b - a:
                d[(x, y)].add((p["dataset"], p["case_id"]))
    return d


def scales(train):
    """{pair id: scale} for the pairs of a capped direction, and the capped directions with their case counts."""
    d = directions(train)
    capped = {k: CAP_CASES / len(v) for k, v in d.items()
              if len(v) > CAP_CASES and len(d.get((k[1], k[0]), ())) < len(v) / 2}
    out = {}
    for p in train:
        a, b = picked(p["chosen"]), picked(p["rejected"])
        s = [capped[(x, y)] for x in a - b for y in b - a if (x, y) in capped]
        if s:
            out[p["id"]] = round(min(s), 4)
    return out, {f"{x} > {y}": (len(d[(x, y)]), round(v, 3)) for (x, y), v in capped.items()}


def replay():
    """The student's best passing run on each of REPLAY_N training cases of REPLAY_TYPE, as SFT records."""
    r = pd.read_csv(student_dir(REPLAY_DATASET) / "rubric.csv")
    meta = {c.case_id: c for c in data.dataset(REPLAY_DATASET).cases()}
    r = r[r.case_id.map(lambda c: meta[c].split if c in meta else None) == "train"]
    ok = r[(r.fault_type == REPLAY_TYPE) & r.passed & ~r.forced.astype(bool)]
    ok = ok.assign(quality=ok.apply(quality, axis=1))
    best = ok.sort_values(["quality", "case_id", "run"], ascending=[False, True, True]).drop_duplicates("case_id")
    out = []
    for x in best.head(REPLAY_N).itertuples():
        ep = json.loads((student_dir(REPLAY_DATASET) / f"{x.case_id}.r{x.run}.json").read_text())
        out.append({"id": f"replay/{REPLAY_DATASET}/{x.case_id}.r{x.run}",
                    **to_record(ep, meta[x.case_id].meta["fault_types"])})
    return out


def write(path, rows):
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def main():
    ps = []
    for ds in DATASETS:
        got, skipped = decision_pairs(ds)
        print(f"{ds}: {len(got)} decision pairs from {len({(p['case_id'], p['run']) for p in got})} states "
              f"(skipped states: {skipped})")
        ps += got
    rel = [relabel.pair(c, r) for c, r in relabel.checked()]
    print(f"{relabel.DATASET}: {len(rel)} checked relabel pairs")
    ps += rel
    held = heldout_cases(ps)
    split = {"train": [p for p in ps if (p["dataset"], p["case_id"]) not in held],
             "heldout": [p for p in ps if (p["dataset"], p["case_id"]) in held]}
    OUT.mkdir(parents=True, exist_ok=True)
    for name, rows in split.items():
        write(OUT / f"{name}.jsonl", rows)
    sc, capped = scales(split["train"])
    (OUT / "scale.json").write_text(json.dumps(sc, indent=0))
    rep = replay()
    write(OUT / "replay.jsonl", rep)
    print({name: dict(collections.Counter((p["dataset"], p["kind"]) for p in rows)) for name, rows in split.items()})
    print(f"capped directions (cases, scale): {capped}; {len(sc)} training pairs scaled")
    print(f"replay: {len(rep)} passing {REPLAY_TYPE} runs -> {OUT}")


if __name__ == "__main__":
    main()
