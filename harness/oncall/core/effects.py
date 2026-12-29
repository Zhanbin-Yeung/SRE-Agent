"""Stored work (docs/003-execution.md, "Stored work"; docs/007, the `effect` table): what the Engine does after a
decision is written to the Store first and done afterwards, so a crash between the two loses nothing.

Kinds, all performed by the Engine (core/engine.py):
    admission   ask the Router whether a batch of candidates is work
    look_again  read the telemetry for signs under a batch that was taken as noise
    launch      start the Executor's run for an Assignment that was already recorded on its Ticket
    report      the Executor's Report arrives at the Ticket; due when the run ends on the simulated clock
    reply       ask the Router whether the person is told something, and send it
    propose / mitigate / follow_up / undo
                the runbook's action, run under the standing Mandate or put to the person and run on approval;
                checked after its settle time; taken back when the conclusion it rested on is replaced
    record      the incident record when a Ticket ends

An effect is done in two phases: `prepare` (a model call, an Executor run: slow, no lock held, may fail) and
`apply` (the Store changes, in one transaction with marking the effect done, so a crash can neither lose the
result nor apply it twice). An effect that fails is retried after 2 s, then after a delay that doubles up to a
minute. A `launch` that fails fails its Assignment, as in the prototype (so does a run that breaks: core/runs.py
turns its error into the Report); any other effect is given up after
MAX_ATTEMPTS and the error is kept on the row, since on a simulated clock an endless retry would never end (ours).
"""
from dataclasses import dataclass

BACKOFF_MS = (2_000, 4_000, 8_000, 16_000, 32_000, 60_000)
MAX_ATTEMPTS = 5


@dataclass
class Effect:
    id: int
    kind: str
    payload: dict
    due_ms: int
    attempts: int = 0
    last_error: str = ""


class Effects:
    def __init__(self, store):
        self.store = store

    def add(self, kind, payload, due_ms):
        return self.store.insert("effect", {"kind": kind, "payload": payload, "due_ms": due_ms,
                                            "attempts": 0, "last_error": "", "done": 0})

    def pending(self):
        rows = [Effect(id, d["kind"], d["payload"], d["due_ms"], d["attempts"], d["last_error"])
                for id, d in self.store.rows("effect", done=0)]
        return sorted(rows, key=lambda e: (e.due_ms, e.id))

    def next_due_ms(self):
        pending = self.pending()
        return pending[0].due_ms if pending else None

    def drop(self, predicate):
        """Forget pending effects `predicate` accepts (a restart drops the Reports of restarted Assignments)."""
        for e in self.pending():
            if predicate(e):
                self._finish(e, "dropped")

    def run_due(self, now_ms, prepare, apply, gave_up, log):
        """Do every pending effect due by `now_ms`, in order: `result = prepare(effect, now_ms)` outside any
        transaction, then `apply(effect, result, now_ms)` and the effect's completion in one. Either may raise;
        `gave_up(effect, error, now_ms)` is told when an effect is not retried any more."""
        while True:
            due = [e for e in self.pending() if e.due_ms <= now_ms]
            if not due:
                return
            e = due[0]
            try:
                result = prepare(e, now_ms)
                with self.store.transaction():
                    apply(e, result, now_ms)
                    self._finish(e, "")
            except Exception as exc:  # noqa: BLE001 - any failure of the work is retried or given up, never fatal
                e.attempts += 1
                error = f"{type(exc).__name__}: {exc}"[:300]
                if e.kind == "launch" or e.attempts >= MAX_ATTEMPTS:
                    log(f"  {e.kind} #{e.id} failed for good ({e.attempts}): {error}")
                    self._finish(e, error)
                    gave_up(e, error, now_ms)
                else:
                    delay = BACKOFF_MS[min(e.attempts - 1, len(BACKOFF_MS) - 1)]
                    log(f"  {e.kind} #{e.id} failed ({e.attempts}), retry in {delay // 1000}s: {error}")
                    self.store.put("effect", e.id, {"kind": e.kind, "payload": e.payload, "due_ms": now_ms + delay,
                                                    "attempts": e.attempts, "last_error": error, "done": 0})

    def _finish(self, e, error):
        self.store.put("effect", e.id, {"kind": e.kind, "payload": e.payload, "due_ms": e.due_ms,
                                        "attempts": e.attempts, "last_error": error, "done": 1})
