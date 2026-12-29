"""Replay recorded injection events through the harness and score them.

    source ~/.deepseek_env                                               # the Router's model (DeepSeek) needs the key
    python -m oncall.evaluation.replay --executor oracle --split val     # the flow and the Router, no agent
    python -m oncall.evaluation.replay --executor teacher --limit 3      # DeepSeek as the Executor too
    python -m oncall.evaluation.replay --executor student                # rca_agent's vLLM student (scripts/serve_qwen.sh)
    python -m oncall.evaluation.replay --accept observe --executor oracle   # observe mode: what would have opened
    python -m oncall.evaluation.replay --stream                          # all events as one stream: one Store, one
                                                                         # Router Session, Tickets numbered across events
    python -m oncall.evaluation.replay --stream --resume                 # continue a stopped stream where it was

Events come from rca_agent's casegen data (--dataset casegen, or casegen_eval: the second round, evaluation only):
those whose questions all belong to --split (data/cases/<dataset>.jsonl via the manifest; the answer side, read here
only to choose and to score). Two-fault events have no alert records and are skipped. Results go to --out (default results/<executor>-<split>[-observe][-stream]): events.jsonl (one
engine record plus its score per event), summary.json, router_calls.jsonl (every Router call with its card), the
Executor's full episodes under trajectories/, each ended Ticket's incident record under incidents/ and, for a stream,
the Store under state/.

One event at a time, the Store is in memory and each event starts clean (what the harness does within one
incident); `--workers` runs that many events at once, in time order, each starting with the lessons of the events
that ended before it started (`--experience`; `--experience-verify answers` lets the answer key confirm a
conclusion, standing in for a person who confirmed the root cause: an evaluation's stand-in, never a deployment's). As a stream, the Store is SQLite and persists: the Gate's learnt noise, the Ticket numbering and the
Router's conversation carry over, and a run that stops (Ctrl-C, a crash) continues with --resume from the clock it
reached, restarting the Assignments that were running.
"""
import argparse
import copy
import json
import shutil
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

from .. import RCA_AGENT
from ..app.incidents import render
from ..app.runtime import build, executor_for, experience_seed, router_model, session_worker_for
from ..app.session import dump_calls
from ..app.store import SqliteStore
from ..core.store import MemoryStore
from ..core.tickets import service_name
from ..policy import Policy, with_skill
from ..sources.alerts import CASEGEN, DATASETS, AlertReplay, AlertStream
from .score import Answers, score_event, summarize

RCA_CASES = RCA_AGENT / "data/cases"


def events_of(split, dataset="casegen"):
    root = DATASETS[dataset]
    splits = {r["case_id"]: r["split"] for r in map(json.loads, open(RCA_CASES / f"{dataset}.jsonl"))}
    by_event = {}
    for m in map(json.loads, open(root / "manifest.jsonl")):
        by_event.setdefault(m["event_id"], set()).add(splits.get(m["case_id"], "unlisted"))
    return [e for e, s in sorted(by_event.items())
            if s == {split} and (root / "events" / e / "alerts_all.parquet").exists()
            and (root / "events" / e / "data" / "task.json").exists()]


def report_line(score):
    return (f"  => tickets {score['tickets']} (false {score['tickets_false']}, would_accept {score['would_accept']}), "
            + (f"first {score['first']!r} {'right' if score['first_correct'] else 'wrong'}, agreed "
               f"{score['agreed']!r} {'right' if score['agreed_correct'] else 'wrong'} at "
               f"{score['minutes_agreed']} min, {score['assignments']} assignments"
               f" ({score['session_runs']} by the session worker, {score['dissents']} dissent(s))"
               if score.get("has_ticket") else "no ticket for the fault")
            + f", messages {score['messages']}, roots {score['roots']}")


CONFIRMED = "the on-call person confirmed its root cause"


def answer_key_verify(answers):
    """An evaluation's stand-in for a person confirming a Ticket's root cause (app/experience.verified): the answer
    key names its conclusion (service and fault type), or it was opened on noise and concluded noise."""
    def verify(ticket):
        roots, types, injected = answers.by_event.get(ticket.event_id, (set(), [], 0))
        c = ticket.conclusion
        if not c:
            return ""
        if ticket.alerts and all(a.time_ms < injected for a in ticket.alerts):
            return CONFIRMED if service_name(c["component"]) == "noise" else ""
        return CONFIRMED if service_name(c["component"]) in roots and c.get("fault_type") in types else ""
    return verify


def answer_key_marks(dataset="casegen"):
    """An evaluation's stand-in for a person marking a Ticket as a false alarm (evolution/evidence.py): the Ticket
    holds only alerts from before its event's injection."""
    answers = Answers(DATASETS[dataset])
    def marks(ticket):
        injected = answers.by_event.get(ticket.event_id, (None, None, None))[2]
        return injected is not None and bool(ticket.alerts) and all(a.time_ms < injected for a in ticket.alerts)
    return marks


def answer_key_incidents(dataset="casegen"):
    """event -> when its fault was injected: an evaluation's stand-in for the incidents people learn of some other way
    (a user's complaint, a postmortem), including those the harness opened nothing on."""
    return {e: injected for e, (_, _, injected) in Answers(DATASETS[dataset]).by_event.items()}


def merge_lessons(store, lessons):
    """An event's lessons into the shared ones: a lesson it was seeded with keeps its id (it may have been retired
    meanwhile); a new one whose id another event took meanwhile gets the next free id."""
    for id, d in store.rows("experience"):
        known = lessons.get("experience", id)
        if known is not None and (known["event_id"], known["ticket"]) == (d["event_id"], d["ticket"]):
            lessons.put("experience", id, d)
        elif known is None:
            lessons.put("experience", id, d)
        else:
            new = f"x{len(lessons.rows('experience')) + 1:04d}"
            lessons.put("experience", new, d | {"id": new})


def replay(events, policy, client, executor, out, accept="auto", stream=False, resume=False,
           log=print, session_worker=None, seed=None, workers=1, verify=None, root=CASEGEN):
    """Replay `events` under `policy` and write results under `out`; returns (scores, summary). With a session
    worker that keeps experience, lessons carry from one event to the next (in a stream, through its one Store;
    event by event, through `lessons`), starting from `seed`'s."""
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    policy = replace(policy, accept=accept)
    answers = Answers(root)
    started = time.time()

    def write_lessons(store):
        rows = [d for _, d in store.rows("experience")]
        if rows:          # what --experience-from reads in a later run
            (out / "lessons.jsonl").write_text("".join(json.dumps(d, ensure_ascii=False) + "\n" for d in rows))

    def write_incidents(store, prefix=""):
        for _, d in store.rows("incident"):
            path = out / "incidents" / f"{prefix}{d['id']}.md"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(render(d))

    scores = []
    if stream:
        if not resume and (out / "state").exists():
            shutil.rmtree(out / "state")
        store = SqliteStore(out / "state")
        engine = build(AlertStream(events, root), policy, client, executor, store, log=log,
                       session_worker=session_worker, experience_seed=seed, experience_verify=verify)
        log(f"stream of {len(events)} events" + (f", resumed at clock {engine.now_ms}" if resume else ""))
        engine.run()
        with open(out / "events.jsonl", "w") as f_events:
            for event in events:
                record = engine.record(event)
                score = score_event(record, answers)
                scores.append(score)
                f_events.write(json.dumps({"record": record, "score": score}, ensure_ascii=False) + "\n")
                log(f"{event}\n{report_line(score)}")
        dump_calls(store, out / "router_calls.jsonl")
        write_incidents(store)
        write_lessons(store)
        store.close()
    else:
        lessons = seed if seed is not None else MemoryStore()
        lock = threading.Lock()

        def one(i, event):
            say = log if workers == 1 else (lambda s, e=event: log(f"[{e[19:]}] {s}"))
            say(f"[{i}/{len(events)}] {event}")
            with lock:                                # the lessons of the events that ended before this one
                start = MemoryStore()
                for id, d in lessons.rows("experience"):
                    start.put("experience", id, d)
            worker = session_worker
            if workers > 1 and worker is not None:   # its `read` is bound to this event's Store
                worker = copy.copy(session_worker)
                worker._kept = {}
            store = MemoryStore()
            record = build(AlertReplay(event, root), policy, client, executor, store, log=say,
                           session_worker=worker, experience_seed=start, experience_verify=verify).run()
            score = score_event(record, answers)
            with lock:
                merge_lessons(store, lessons)
                scores.append(score)
                f_events.write(json.dumps({"record": record, "score": score}, ensure_ascii=False) + "\n")
                f_events.flush()
                for _, c in store.rows("model_call"):
                    f_calls.write(json.dumps({"event_id": event} | c, ensure_ascii=False) + "\n")
                write_incidents(store, prefix=f"{event}.")
                write_lessons(lessons)
            say(report_line(score))

        with open(out / "events.jsonl", "w") as f_events, open(out / "router_calls.jsonl", "w") as f_calls:
            with ThreadPoolExecutor(workers) as pool:
                for future in [pool.submit(one, i, e) for i, e in enumerate(events, 1)]:
                    future.result()
        write_lessons(lessons)
    summary = summarize(scores) | {"accept": accept, "stream": stream,
                                   "events": len(scores), "seconds": round(time.time() - started)}
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    return scores, summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--executor", choices=["oracle", "teacher", "student"], default="oracle")
    ap.add_argument("--dataset", choices=sorted(DATASETS), default="casegen")
    ap.add_argument("--split", help="default: val for casegen, eval for casegen_eval")
    ap.add_argument("--events", nargs="*", help="event ids instead of a split")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--accept", choices=["off", "observe", "auto"], default="auto")
    ap.add_argument("--router-model", default="deepseek-flash")
    ap.add_argument("--session-worker", choices=["off", "cloud"], default="off",
                    help="cloud: third opinions and a person's messages go to the session worker")
    ap.add_argument("--experience", action="store_true", help="the session worker keeps lessons from ended incidents")
    ap.add_argument("--experience-from", help="a Store directory whose lessons the session worker starts with")
    ap.add_argument("--experience-verify", choices=["actions", "answers"], default="actions",
                    help="what confirms a conclusion before a lesson is kept: actions that showed or did not, a "
                         "noise mark (as deployed), or the answer key (an evaluation's stand-in for a person)")
    ap.add_argument("--workers", type=int, default=1, help="events replayed at once (not with --stream)")
    ap.add_argument("--stream", action="store_true", help="all events as one stream with a persistent Store")
    ap.add_argument("--resume", action="store_true", help="continue a stopped --stream run")
    ap.add_argument("--skill", help="another version of the alert-noise skill: its folder (oncall/evolution/"
                                    "versions.py), or `none` for an empty one; default: skills/alert-noise")
    ap.add_argument("--out")
    args = ap.parse_args()

    args.split = args.split or ("eval" if args.dataset == "casegen_eval" else "val")
    root = DATASETS[args.dataset]
    events = args.events or events_of(args.split, args.dataset)
    if args.limit:
        events = events[:args.limit]
    out = Path(args.out or f"results/{args.executor}-{args.split if args.dataset == 'casegen' else args.dataset}"
               + ("-observe" if args.accept == "observe" else "") + ("-stream" if args.stream else ""))
    policy = with_skill(Policy(), args.skill) if args.skill else Policy()
    client = router_model(args.router_model)
    executor = executor_for(args.executor, out / "trajectories", root)
    _, summary = replay(events, policy, client, executor, out, accept=args.accept,
                        stream=args.stream, resume=args.resume, log=lambda s: print(s, flush=True),
                        session_worker=session_worker_for(args.session_worker, out / "trajectories", args.resume,
                                                          args.experience),
                        seed=experience_seed(args.experience_from), workers=1 if args.stream else args.workers,
                        verify=answer_key_verify(Answers(root)) if args.experience_verify == "answers" else None, root=root)
    summary |= {"executor": args.executor, "session_worker": args.session_worker, "dataset": args.dataset,
                "split": args.split,
                "experience": args.experience, "experience_verify": args.experience_verify, "workers": args.workers,
                "router_model": args.router_model}
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
