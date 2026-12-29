"""Several generations in a row with nobody in between, as a harness that goes on working would have them.

    source ~/.deepseek_env
    python -m oncall.evolution.rolling --out results/evolve/rolling [--start DIR] [--parts 5] [--final casegen_eval]

The events are put in the order they happened and cut into parts. The harness starts with the skill in
`--start` (a folder, as a person would write one before anything ran; default: an empty one) and works through part 1. After each part it is asked whether a generation is due (trigger.py). If it is, a new rule is drafted
from the record of every part so far, each worked under the rule in use at the time (propose.py); the harness goes on
through the next part under the current rule, and the draft is replayed on that same part, which lies after everything
it was drafted from (verify.py); passed, it is the rule from the part after that on. A refused draft, or no draft,
leaves the rule as it is. If none is due, the harness goes on.

One part is a small sample, so a version that passed is on trial for as long as it is in use: the one it replaced is
replayed beside it on every later part, and the one that did better on all the parts both have worked since the draft
(verify.better) is in use on the next. The same comparison can put the newer one back.

`--then casegen_eval:3` goes on through another dataset's events, later ones, in as many parts more: each part is
worked under the rule in use before anything is read from it, so every part tests the rule and only then teaches it.

`--final` replays another dataset once under every adopted version at the end, for reporting: nothing is chosen on it.
The checksum of the code and the prompt that make up the mechanism is written down at the start and compared at the
end, so a run can say that nothing was changed between its generations. A stopped run goes on from its finished
replays when started again with the same arguments.
"""
import argparse
import hashlib
import json
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from ..app.client import RouterClient
from ..app.prompts import PROMPTS
from ..app.runtime import router_model
from ..evaluation.replay import answer_key_incidents, events_of
from ..policy import Policy, read_rule
from ..skills import ALERT_NOISE, as_dicts
from . import versions
from .evidence import view
from .evolve import counted, refused_drafts, replayed_rows
from .propose import draft, set_aside, words
from .trigger import due
from .verify import KEPT, better, run, total, verdict
from .verify import words as cost_words

CODE = Path(__file__).parent.parent


def checksum():
    """Of what decides a generation: the loop, the admission code and the prompts."""
    files = sorted((CODE / "evolution").glob("*.py")) + [CODE / x for x in (
        "policy.py", "skills.py", "sources/signals.py", "app/assessment.py", "core/evals.py", "core/engine.py")] \
        + [ALERT_NOISE / "scripts" / "check.py", PROMPTS / "propose.md", PROMPTS / "admission.md"]
    return hashlib.sha256(b"".join(f.read_bytes() for f in files)).hexdigest()[:16]


def play(events, rule, out, dataset, router):
    """One stream replay in a process of its own; its result is read back when it was already done."""
    out = Path(out)
    done = out / "done.json"
    if not done.exists():
        out.mkdir(parents=True, exist_ok=True)
        with open(out / "log.txt", "w") as f:
            result = run(events, rule, out, router_model(router), dataset, lambda s: print(s, file=f, flush=True))
        done.write_text(json.dumps(result))
    return json.loads(done.read_text())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--start", default="none", help="the skill folder to start from, or `none` for an empty skill")
    ap.add_argument("--parts", type=int, default=5)
    ap.add_argument("--splits", nargs="+", default=["train", "val"])
    ap.add_argument("--then", help="DATASET:PARTS, events to go on with after the first dataset's")
    ap.add_argument("--limit", type=int, help="only the first events (trying the script out)")
    ap.add_argument("--final", help="a dataset to report every adopted version on")
    ap.add_argument("--final-limit", type=int)
    ap.add_argument("--model", default="deepseek-flash", help="the model that drafts")
    ap.add_argument("--router-model", default="deepseek-flash")
    args = ap.parse_args()
    log = lambda s: print(s, flush=True)  # noqa: E731

    out, directory, miss_cost = Path(args.out), Path(args.out) / "versions", Policy().miss_cost
    started = checksum()

    def cut(dataset, splits, n):
        """[(dataset, events)], the dataset's events in the order they happened in n parts."""
        injected = answer_key_incidents(dataset)
        events = sorted((e for split in splits for e in events_of(split, dataset)), key=injected.get)[:args.limit]
        return [(dataset, events[i * len(events) // n:(i + 1) * len(events) // n]) for i in range(n)]

    parts = cut("casegen", args.splits, args.parts)
    if args.then:
        dataset, n = args.then.split(":")
        parts += cut(dataset, ["eval" if dataset == "casegen_eval" else "val"], int(n))
    log(f"{sum(len(e) for _, e in parts)} events in {len(parts)} parts of {[len(e) for _, e in parts]}; "
        f"mechanism {started}")
    kept = out / "no_rule.json"             # the generations that found no rule to gate: part -> why (for going on)
    no_rule = json.loads(kept.read_text()) if kept.exists() else {}
    if not versions.numbers(directory):
        first = ((), ()) if args.start == "none" else read_rule(args.start)
        versions.use(directory, versions.write(directory, first, "start", skill=args.start))
    with ProcessPoolExecutor(3, mp_context=multiprocessing.get_context("spawn")) as pool:
        def start(part, number, rule):
            where = out / f"part{part + 1}-v{number}"
            dataset, events = parts[part]
            return where, pool.submit(play, events, rule, where, dataset, args.router_model)

        number, rule = 0, read_rule(versions.path(directory, 0))
        live, under = {0: start(0, 0, rule)}, {0: 0}        # part -> its replay under the rule in use, and that version
        other, beside, seen_by = None, {}, {}   # the version on the other side of the last change (number, rule); part ->
        #                                         its replay there; version -> its results since the newer was drafted
        gated = {versions.read(directory, n)["gate"]["part"]: versions.read(directory, n)
                 for n in versions.numbers(directory) if n}
        rows_of, unread = {}, 0                              # part -> its evidence; the first part no generation read
        for part in range(1, len(parts) + 1):
            if part < len(parts):
                live[part], under[part] = start(part, number, rule), number
                if other:
                    beside[part] = start(part, *other)
            done = part - 1
            live[done][1].result()
            if done in beside:
                seen_by[number].append(live[done][1].result())
                seen_by[other[0]].append(beside[done][1].result())
                mine, theirs = total(seen_by[number]), total(seen_by[other[0]])
                back = better(theirs, mine, miss_cost)
                log(f"\non the {mine['events']} events since the last change: v{number} costs "
                    f"{cost_words(mine, miss_cost)}, v{other[0]} {cost_words(theirs, miss_cost)}"
                    + (f"; v{other[0]} is put back" if back else ""))
                if back:
                    (number, rule), other = other, (number, rule)
                    versions.use(directory, number)
                    if part < len(parts):
                        live[part], beside[part], under[part] = beside[part], live[part], number
            if part == len(parts):
                break
            rows_of[done] = [r | ({"ticket": f"p{part}/{r['ticket']}"} if r.get("ticket") else {})
                             for r in replayed_rows(live[done][0] / "state", parts[done][0])[1]]  # each part: a Store of its own
            go, why_now = due([r for p in range(unread, part) for r in rows_of[p]], miss_cost)
            log(f"\n== after part {part}: v{number} in use ({words(rule)})\n{why_now}")
            if not go:
                continue
            unread = part
            if str(part) in no_rule:
                log(f"no new rule: {no_rule[str(part)]}")
                continue
            if part + 1 in gated:
                v = gated[part + 1]
            else:
                rows = [r for p in range(part) for r in rows_of[p]]
                read, aside = set_aside(rows)
                counts = {"parts": part, "started_by": why_now,
                          "events_set_aside_from_the_model": len({r["event"] for r in aside})} | counted(rows)
                log(f"evidence: {json.dumps(counts)}")
                turned_down = refused_drafts(directory, number)
                if other and versions.read(directory, other[0])["parent"] == number:
                    turned_down.append(as_dicts(other[1]) | {"refused_for": [
                        f"in use for a while, then the current rule was put back: on the same events it cost "
                        f"{cost_words(total(seen_by[other[0]]), miss_cost)}, the current rule "
                        f"{cost_words(total(seen_by[number]), miss_cost)}"]})
                seen = view(read) | {"drafts_the_gate_refused": turned_down}
                new, why, checked, attempts = draft(RouterClient(model=args.model, timeout=600), rule, read, aside,
                                                    seen, miss_cost, log)
                if new is None or new == rule:
                    log(f"no new rule: {why}")
                    no_rule[str(part)] = why
                    kept.write_text(json.dumps(no_rule, ensure_ascii=False, indent=1))
                    continue
                candidate = max(versions.numbers(directory)) + 1
                tried = start(part, candidate, new)[1]
                before, after = live[part][1].result(), tried.result()
                passed, reasons = verdict(before, after, miss_cost)
                written = versions.write(directory, new, "adopted" if passed else "refused", parent=number,
                                         rationale=why, evidence=counts, check=checked, attempts=attempts,
                                         gate={"part": part + 1, "events": len(parts[part][1]),
                                               "miss_cost": miss_cost, "current": before, "draft": after,
                                               "passed": passed, "reasons": reasons})
                v = versions.read(directory, written)
            g = v["gate"]
            log(f"gate on part {part + 1}: v{number} {json.dumps(g['current'])}\n{' ' * 16}v{v['version']} "
                f"{json.dumps(g['draft'])}\nv{v['version']} {v['status']}"
                + (": " + "; ".join(g["reasons"]) if g["reasons"] else ""))
            if v["status"] == "adopted":
                other, beside = (number, rule), {}
                versions.use(directory, v["version"])
                number, rule = versions.current(directory)
                seen_by = {number: [g["draft"]], other[0]: [g["current"]]}
        log(f"\nin use at the end: v{number} ({words(rule)})\neach part under the rule in use when it came:")
        for p, (_, r) in live.items():
            log(f"  part {p + 1} v{under[p]} {json.dumps({k: r.result()[k] for k in KEPT})}")
        if args.final:
            split = "eval" if args.final == "casegen_eval" else "val"
            chosen = events_of(split, args.final)[:args.final_limit]
            adopted = [n for n in versions.numbers(directory) if versions.read(directory, n)["status"] != "refused"]
            runs = {n: pool.submit(play, chosen, read_rule(versions.path(directory, n)),
                                   out / f"final-v{n}", args.final, args.router_model) for n in adopted}
            log(f"== {args.final}, {len(chosen)} events, every version that was in use")
            for n, r in runs.items():
                log(f"v{n} {json.dumps({k: r.result()[k] for k in KEPT})}")
    log(f"mechanism {checksum()}: {'unchanged' if checksum() == started else 'CHANGED'} since the start")


if __name__ == "__main__":
    main()
