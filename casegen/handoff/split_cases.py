"""Train / val split of our own cases -> data/cases/casegen.jsonl, and the evaluation list of
data/raw/casegen_eval (every case split "eval") -> data/cases/casegen_eval.jsonl. Run from the repo root after a sync:

    python casegen/handoff/split_cases.py

All questions of one injection event go to the same side, because they share the exported telemetry. 10 % of the
events of each fault type (at least one when the type has 5 or more events; two-fault events count as one more type)
are held out as val, for monitoring only. Events left for review or with a telemetry note never go to val, so its
score rests on the cleanest cases. The order within a type is a hash of the event id, so the split is stable when
events are added.

The output holds only the question side: the case id, an opaque group id (event ids name the fault), the split and
the question type. This script reads the manifest, which names each case's fault, so it lives with case generation
and not in rca_agent/data, which never reads answers.
"""
import collections
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "data/raw/casegen"
OUT = ROOT / "data/cases/casegen.jsonl"
EVAL_RAW = ROOT / "data/raw/casegen_eval"     # plans/produce_variety.yaml: the same faults on new targets / intensities
EVAL_OUT = ROOT / "data/cases/casegen_eval.jsonl"
VAL_SHARE = 0.10


def _h(s):
    return hashlib.sha1(s.encode()).hexdigest()


def _write(rows, split_of, out):
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w") as f:
        for r in sorted(rows, key=lambda r: (_h(r["event_id"]), r["case_id"])):
            f.write(json.dumps({"case_id": r["case_id"], "group": "g" + _h(r["event_id"])[:10],
                                "split": split_of(r["event_id"]),
                                "question_type": r["question_type"], "style": r.get("style", "rca100")}) + "\n")


def main():
    rows = [json.loads(line) for line in open(RAW / "manifest.jsonl")]
    by_event = collections.defaultdict(list)
    for r in rows:
        by_event[r["event_id"]].append(r)
    groups = collections.defaultdict(list)          # fault type (or "pair") -> events that may go to val
    for ev, rs in by_event.items():
        if all(r["verdict"] == "accepted" and not r["telemetry_note"] for r in rs):
            groups["pair" if rs[0]["n_faults"] == 2 else rs[0]["fault"]].append(ev)
    val = set()
    for g, evs in groups.items():
        n = sum(1 for e, rs in by_event.items() if ("pair" if rs[0]["n_faults"] == 2 else rs[0]["fault"]) == g)
        val.update(sorted(evs, key=lambda e: _h(f"{e}|val"))[:max(n >= 5, round(VAL_SHARE * n))])
    _write(rows, lambda e: "val" if e in val else "train", OUT)
    q = collections.Counter("val" if r["event_id"] in val else "train" for r in rows)
    print(f"events: train {len(by_event) - len(val)}, val {len(val)}; questions: train {q['train']}, "
          f"val {q['val']} -> {OUT.relative_to(ROOT)}")
    if (EVAL_RAW / "manifest.jsonl").exists():
        ev = [json.loads(line) for line in open(EVAL_RAW / "manifest.jsonl")]
        _write(ev, lambda e: "eval", EVAL_OUT)
        print(f"eval: events {len({r['event_id'] for r in ev})}, questions {len(ev)} -> {EVAL_OUT.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
