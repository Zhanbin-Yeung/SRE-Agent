"""The composition root (the prototype's Runtime, src/app/runtime): opens the Store, builds the Router Session and
its decisions, the Sources, the Executor and the Engine, and runs them. Two ways to run:

    python -m oncall.app.runtime --pace 60 --events <event> ...     # a paced replay with the chat window
    python -m oncall.app.runtime --pace 60 --split val --limit 3 --port 8765
    python -m oncall.app.runtime --live --executor teacher          # the VM's recorder, now, in real time
    python -m oncall.app.runtime --live --executor teacher --mitigate execute   # ... and actions really run
    python -m oncall.app.runtime --live --executor student --mitigate execute --approve-all   # measuring repair
    python -m oncall.app.runtime --pace 60 --executor teacher --session-worker off --mitigate off --events <event>

The window is at http://127.0.0.1:<port>. With --pace the clock runs against the wall clock (60: a replayed minute
per second; 1: real time) and a person can ask, stop, mark noise, approve while the alerts arrive. Stop with
Ctrl-C and start again with --resume to continue where it was (the Store is under <out>/state). Mitigation is a
rehearsal (dry-run) unless `--mitigate execute` with `--live`; only then does the Policy's standing Mandate let an
action run without a person's approval. The session worker (on by default here) chooses the actions, so mitigation
needs it. The evaluation replay (evaluation/replay.py)
builds the same components without the window, without a pace and without mitigation.
"""
import argparse
import json
import shutil
from pathlib import Path

from ..core.engine import Engine
from ..executors.mitigate import FakeCommands, Mitigation
from ..executors.oracle import OracleExecutor
from ..executors.rca_agent import AgentExecutor
from ..executors.session_worker import SessionWorker
from ..policy import Policy, with_skill
from ..sources.alerts import AlertReplay, AlertStream
from ..sources.chat import ChatSource
from ..sources.live import LiveAlerts
from .assessment import Assessment
from .dispatch import Dispatch
from .records import Records
from .replies import Replies
from .lookups import Lookups
from .session import RouterSession
from .store import SqliteStore


def router_model(model):
    """The Router's client (app/client.py)."""
    from .client import RouterClient
    return RouterClient(model=model)


def executor_for(kind, out_dir, root=None):
    """The local worker: the oracle (answering from `root`'s answer key), or rca_agent's loop on the teacher
    (DeepSeek) or the student (vLLM)."""
    if kind == "oracle":
        return OracleExecutor(**({"root": root} if root else {}))
    return AgentExecutor(kind, out_dir)


def session_worker_for(kind, out_dir, resume=False, experience=False):
    """The session worker (executors/session_worker.py) on a cloud model, or None: the local worker does its runs.
    Its conversations continue only when the run does (`resume`); with `experience` it keeps lessons
    (app/experience.py)."""
    if kind != "cloud":
        return None
    worker = SessionWorker(out_dir=out_dir)
    worker.learns = experience
    return worker if resume else worker.reset()


def experience_seed(path):
    """The lessons another run kept (`--experience-from`: its lessons.jsonl, or its Store directory), as a Store in
    memory, or None."""
    if not path:
        return None
    from ..core.store import MemoryStore
    seed = MemoryStore()
    if str(path).endswith(".jsonl"):
        for line in Path(path).read_text().splitlines():
            d = json.loads(line)
            seed.put("experience", d["id"], d)
        return seed
    other = SqliteStore(path)
    for id, d in other.rows("experience"):
        seed.put("experience", id, d)
    other.close()
    return seed


def build(source, policy, client, executor, store, chat=None, mitigation=None, pace=None, log=print,
          session_worker=None, experience_seed=None, experience_verify=None):
    """An Engine with the Router's decisions wired to one Session on `store`."""
    session = RouterSession(client, store, policy)
    if session_worker is not None:                    # its `read`: its own Ticket's records only
        session_worker.records = lambda ticket_id: Lookups(store, engine.tickets, scope=ticket_id)
    engine = Engine(source, policy, executor, Assessment(session, policy, source), Replies(session), Records(session),
                    Dispatch(session, store, policy), chat=chat, mitigation=mitigation, store=store,
                    pace=pace, log=log, session_worker=session_worker, experience_seed=experience_seed,
                    experience_verify=experience_verify)
    return engine


def mitigation_for(mode, vm=None):
    """`off`, `rehearsal` (dry-run commands; a fake channel when there is no VM) or `execute` (the VM, for real)."""
    if mode == "off":
        return None
    if mode == "execute":
        if vm is None:
            raise SystemExit("--mitigate execute needs --live (a VM to run on)")
        return Mitigation(vm, rehearsal=False)
    return Mitigation(vm if vm is not None else FakeCommands(), rehearsal=True)


def main():
    from ..evaluation.replay import events_of
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", nargs="*")
    ap.add_argument("--split", default="val")
    ap.add_argument("--limit", type=int)
    ap.add_argument("--executor", choices=["oracle", "teacher", "student"], default="oracle")
    ap.add_argument("--session-worker", choices=["off", "cloud"], default="cloud",
                    help="cloud: third opinions, a person's messages and the choice of action go to the session worker")
    ap.add_argument("--experience", action="store_true", help="the session worker keeps lessons from ended incidents")
    ap.add_argument("--experience-from", help="a Store directory whose lessons the session worker starts with")
    ap.add_argument("--router-model", default="deepseek-flash")
    ap.add_argument("--skill", help="another version of the alert-noise skill: its folder; default: "
                                    "skills/alert-noise")
    ap.add_argument("--pace", type=float, default=60.0, help="replayed seconds per wall second")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--out", default="results/live")
    ap.add_argument("--resume", action="store_true")
    ap.add_argument("--live", action="store_true", help="the VM's recorder as the Source, in real time")
    ap.add_argument("--mitigate", choices=["off", "rehearsal", "execute"], default="rehearsal")
    ap.add_argument("--live-window", type=int, default=40, help="live: the alert rules' window, minutes")
    ap.add_argument("--live-baseline", type=int, default=20,
                    help="live: the part of the window a relative rule compares with, minutes (the quiet time before "
                         "a fault: the injection plan's baseline when testing on the VM)")
    ap.add_argument("--approve-all", action="store_true",
                    help="measuring repair: every proposed action counts as approved (Policy.approve_all)")
    args = ap.parse_args()
    if args.mitigate != "off" and args.session_worker == "off":
        raise SystemExit("--mitigate needs the session worker (it chooses the action): --session-worker cloud, "
                         "or --mitigate off")

    from .http import serve
    events = args.events or events_of(args.split)
    if args.limit:
        events = events[:args.limit]
    out = Path(args.out)
    if not args.resume and (out / "state").exists():
        shutil.rmtree(out / "state")
    store = SqliteStore(out / "state")
    chat = ChatSource(store)
    vm = None
    if args.live:
        from ..vm import VM
        vm = VM()
        code, msg = vm.install()
        if code != 0:
            raise SystemExit(f"cannot install on the VM: {msg}")
        source, args.pace = LiveAlerts(store, vm, local_root=out / "exports", window_min=args.live_window,
                                       baseline_min=args.live_baseline, log=lambda s: print(s, flush=True)), 1.0
        what = "live from the VM"
    else:
        source = AlertStream(events) if len(events) > 1 else AlertReplay(events[0])
        what = f"{len(events)} event(s), pace {args.pace}x"
    policy = Policy(approve_all=args.approve_all)
    engine = build(source, with_skill(policy, args.skill) if args.skill else policy, router_model(args.router_model),
                   executor_for(args.executor, out / "trajectories"), store, chat=chat,
                   mitigation=mitigation_for(args.mitigate, vm), pace=args.pace, log=lambda s: print(s, flush=True),
                   session_worker=session_worker_for(args.session_worker, out / "trajectories", args.resume,
                                                     args.experience),
                   experience_seed=experience_seed(args.experience_from))
    server = serve(store, chat, args.port)
    print(f"window at http://127.0.0.1:{args.port}  ({what}; mitigation {args.mitigate}; Ctrl-C to stop)",
          flush=True)
    try:
        engine.run()
    except KeyboardInterrupt:
        print("stopped; start again with --resume to continue", flush=True)
    finally:
        if hasattr(source, "close"):
            source.close()
        server.shutdown()
        store.close()


if __name__ == "__main__":
    main()
