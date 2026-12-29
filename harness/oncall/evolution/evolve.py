"""One generation: read the evidence of a run under the current version, and when it is due (trigger.py) draft,
check, gate, adopt or refuse.

    source ~/.deepseek_env
    python -m oncall.evolution.versions results/evolve/versions --init none
    python -m oncall.evaluation.replay --executor oracle --split train --stream \\
        --skill results/evolve/versions/v0 --out results/evolve/v0-train       # the record under v0
    python -m oncall.evolution.evolve --versions results/evolve/versions \\
        --evidence results/evolve/v0-train/state --marks answers --gate-split val --hold-out

`--evidence` is the Store of the harness under the current version: a stream replay, or a live run's state.
`--marks answers` takes the noise labels from the answer key, standing in for a person at the window (an evaluation);
without it they are the Store's own (a person's noise marks). The gate replays `--gate-split` events, which must be
other events than the evidence's; `--gate-current` reuses replays of them under the current version that already
exist. A small gate cannot tell one lost fault from two, so `--hold-out` keeps every second event of the evidence
run from the draft and adds it to the gate. The drafts the gate refused under the current version are shown to the
model with the reasons, unless they were drafted from events this gate holds. A draft that passes becomes the
current version; one that fails is kept as refused with the reasons.
How many false Tickets a missed incident is worth is the owner's to say (Policy.miss_cost).

Nothing happens while the record holds too little the current version got wrong, so the command can be run after every
report; `--now` starts a generation anyway.
"""
import argparse
import json
from pathlib import Path

from ..app.client import RouterClient
from ..app.runtime import router_model
from ..app.store import SqliteStore
from ..evaluation.replay import answer_key_incidents, answer_key_marks, events_of
from ..evaluation.score import summarize
from ..policy import Policy
from ..sources.alerts import DATASETS, AlertStream
from . import versions
from .evidence import evidence, view
from .propose import draft, set_aside, words
from .trigger import due, time_of
from .verify import KEPT, run, verdict


def replayed_rows(state, dataset="casegen"):
    """(a replay's events, its Store's evidence with the labels of the answer key)."""
    events = sorted(json.loads(line)["score"]["event_id"] for line in open(Path(state).parent / "events.jsonl"))
    known = {e: ms for e, ms in answer_key_incidents(dataset).items() if e in events}
    store = SqliteStore(state)
    rows = evidence(store, answer_key_marks(dataset), known, AlertStream(events, DATASETS[dataset]))
    store.close()
    return events, rows


def counted(rows):
    return {"noise": sum(r["label"] == "noise" for r in rows), "not_noise": sum(r["label"] == "fault" for r in rows),
            "missed_by_the_current_rule": sum(bool(r.get("missed")) for r in rows),
            "ignored_batches": sum(r["label"] == "ignored" for r in rows),
            "incidents_without_an_alert": sum(r["label"] == "unseen" for r in rows)}


def refused_drafts(directory, parent, hold_out=False):
    """The drafts from this version that the gate refused, with why, for the model; not those gated on other terms."""
    return [{"clauses": v["clauses"], "signs": v.get("signs", []), "refused_for": v["gate"]["reasons"]}
            for v in (versions.read(directory, n) for n in versions.numbers(directory))
            if v["status"] == "refused" and v["parent"] == parent and v["gate"].get("hold_out", False) == hold_out]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--versions", required=True, help="the versions directory")
    ap.add_argument("--evidence", required=True, help="the Store directory of a run under the current version")
    ap.add_argument("--marks", choices=["store", "answers"], default="store")
    ap.add_argument("--dataset", default="casegen")
    ap.add_argument("--gate-split", default="val")
    ap.add_argument("--gate-current", nargs="+", help="stream replays under the current version that already exist "
                    "and hold the gate's events")
    ap.add_argument("--hold-out", action="store_true", help="every second event of the evidence run is kept from "
                    "the draft and joins the gate")
    ap.add_argument("--model", default="deepseek-flash", help="the model that drafts")
    ap.add_argument("--router-model", default="deepseek-flash")
    ap.add_argument("--now", action="store_true", help="start a generation whether it is due or not")
    ap.add_argument("--draft-only", action="store_true", help="stop before the gate: no replay, no version")
    args = ap.parse_args()
    if args.hold_out and args.marks != "answers":
        ap.error("--hold-out splits a replay's events: it needs --marks answers")
    log = lambda s: print(s, flush=True)  # noqa: E731

    miss_cost = Policy().miss_cost
    number, rule = versions.current(args.versions)
    held = []
    if args.marks == "answers":
        replayed, rows = replayed_rows(args.evidence, args.dataset)
        held = replayed[1::2] if args.hold_out else []
    else:
        store = SqliteStore(args.evidence)
        rows = evidence(store)
        store.close()
    before = versions.read_until(args.versions, number)
    go, why = due([r for r in rows if time_of(r) > before], miss_cost)
    log(f"v{number}: {why}")
    if not go and not args.now:
        return
    until = max(map(time_of, rows), default=0)
    rows = [r for r in rows if r["event"] not in held] if held else rows
    read, aside = set_aside(rows)
    seen = view(read)
    seen["drafts_the_gate_refused"] = refused_drafts(args.versions, number, args.hold_out)
    counts = {"source": args.evidence, "marks": args.marks, "started_by": why,
              "events_held_out_for_the_gate": len(held),
              "events_set_aside_from_the_model": len({r["event"] for r in aside})} | counted(rows)
    log(f"v{number}: {words(rule)}\nevidence: {json.dumps(counts)}")
    if not counts["noise"] and not counts["missed_by_the_current_rule"]:
        log("nothing in the record to change the rule on")
        return
    new, rationale, checked, attempts = draft(RouterClient(model=args.model, timeout=600), rule, read, aside, seen,
                                             miss_cost, log)
    if not args.draft_only:
        versions.mark_read(args.versions, number, until)
    if new is None:
        log(f"no draft: {rationale}")
        return
    if args.draft_only:
        log(f"kept: {words(new)}\n{json.dumps(checked | {'lost': len(checked['lost'])})}")
        return
    gate_dir = Path(args.versions) / "gate"
    events = sorted(events_of(args.gate_split, args.dataset) + held)
    client = router_model(args.router_model)
    if args.gate_current:
        scores = {s["event_id"]: s for d in args.gate_current
                  for s in (json.loads(line)["score"] for line in open(Path(d) / "events.jsonl"))}
        before = {k: summarize([scores[e] for e in events])[k] for k in KEPT}
    else:
        log(f"== gate: v{number} on {len(events)} events")
        before = run(events, rule, gate_dir / f"v{number}", client, args.dataset, log)
    candidate = max(versions.numbers(args.versions)) + 1
    log(f"== gate: the draft (v{candidate}) on {len(events)} events")
    after = run(events, new, gate_dir / f"v{candidate}", client, args.dataset, log)
    passed, reasons = verdict(before, after, miss_cost)
    written = versions.write(args.versions, new, "adopted" if passed else "refused", parent=number,
                             rationale=rationale, evidence=counts, check=checked, attempts=attempts,
                             gate={"split": args.gate_split, "events": len(events), "miss_cost": miss_cost,
                                   "hold_out": args.hold_out,
                                   "current": before, "draft": after, "passed": passed, "reasons": reasons})
    if passed:
        versions.use(args.versions, written)
    log(json.dumps({"current": before, "draft": after, "passed": passed, "reasons": reasons}, indent=1))
    log(f"v{written} {'adopted: it is the current version' if passed else 'refused; v' + str(number) + ' stays'}")


if __name__ == "__main__":
    main()
