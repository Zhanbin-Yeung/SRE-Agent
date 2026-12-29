"""The Engine: the Sources' streams through Eval, Tickets, Assignments and Reports, on a clock, with every change
written to the Store and every follow-up stored before it is done (core/effects.py), so it can be stopped and
started again where it was.

The clock: alert batches wait at their timestamps, stored work at its due time; the Engine takes whichever comes
first. Without `pace` the clock jumps between them (a replay takes as long as the Executor's runs, not the event's
40 minutes). With `pace` the clock runs against the wall clock at that speed (1 = real time, 60 = a minute per
second), the Engine waits for the next due item and meanwhile takes a person's messages from the chat Source,
stamped with the clock. An Executor reads the telemetry as it was at its dispatch time and its Report is due as
many seconds later as the run really took, so the alerts of a burst keep arriving while a Ticket is being
investigated, as in a deployment.

A paced Engine runs its Executors in the background (core/runs.py), as the prototype's Router never waits on a
Worker: while a Ticket is being investigated the Engine still takes alerts and answers the person, and other
Tickets' runs go on beside it. The paced clock fast-forwards at `pace` only through time the Engine spends waiting
with no run going; a Router call and an investigation take the time they take (else a 40-second run at pace 60
would span 40 replayed minutes and the incident would be over before its first Report, and the alerts of the
minutes a Router call took would all be handled at once behind a run's back). Without a pace the runs are inline:
the clock jumps, there is nothing in between to answer.

Per batch of Triggers (same minute, same Source lane; a person's message on its own):
    Gate         drop / context / candidate for each (core/evals.py)
    context      RECOVERED records reach the open Tickets subscribed to that alert. Once the minute's records are
                 all taken, a Ticket whose alerts have all recovered ends (an alert of the same minute that fired
                 again or newly went to it first), and the Router may tell the person. One with a run still
                 going ends when that run's Report arrives, if its alerts are still all recovered then: what the
                 run concludes belongs to the Ticket and is checked like any other conclusion (the review), and
                 alerts that recover and fire again meanwhile stay on the one Ticket
    fan-out      while an alert Ticket is open, every alert candidate is delivered to it without Eval: one fault at
                 a time (Subscription; core/tickets.py)
    admission    otherwise stored work: the Router judges the batch against the Policy with the alerts admitted in
                 the Policy's recent_ms before it and the Tickets that ended last. accept opens a Ticket (under
                 accept mode auto; observe only records would_accept),
                 ignore records why. A batch whose judgement waited while an alert Ticket opened goes to that Ticket
    dispatch     a person's message is stored work for the Router too, answered as a chat: it looks facts up in the
                 Store, takes the actions the person asked for (route the message to its Ticket, open an
                 investigation, stop, run again, this was noise, approve, take over, hand back, tell me when),
                 carried out here once its answer is complete, and answers (app/dispatch.py)
Per Ticket:
    launch       an Assignment is recorded at opening, and again whenever the Ticket owes a run (core/tickets.owed:
                 new alerts, a third opinion on a dissent, a person's message), with the worker
                 that run is for; starting its run is stored work; one Assignment per Ticket runs at a time. When
                 the run ends its Report becomes stored work. Without a session worker the local one does its runs
    report       the Ticket draws its conclusion (core/tickets.py); only when that changed something for a person
                 (a first claim, two runs agreeing, a revision, a run that found nothing, the outcome of a person's
                 message) does stored
                 work ask the Router to word it. A Report that changes nothing reaches nobody
    record       when the Ticket ends or is stopped, stored work writes its incident record (app/incidents.py),
                 the Router adding the summary
    relate       a claim is compared with the ended Tickets' conclusions (core/tickets.relation): a Ticket whose
                 fault is an ended Ticket's is noted as its continuation, or as the same place failing again
    propose      when the Ticket has a conclusion (preliminary or agreed) that no proposal rests on yet and a
                 mitigation Executor is configured, the session worker chooses the action from the incident's
                 evidence (task `mitigate`: one more run, after a person's message and a third opinion and before
                 a diagnosing run the Ticket owes), reading the runbook as a reference, the incident's records and
                 the ended incidents'; the runbook makes its choice into commands on the diagnosed service
                 (executors/mitigate.py). The action either runs at once under the Policy's standing Mandate (an
                 action that can be undone exactly, the first on the Ticket, really run: the person is told) or
                 is put to the person as a proposal with the worker's reasons and how far the conclusion stands.
                 When to act is set by what a wrong action costs, not by how many runs agree: an action that is
                 undone exactly costs little if the diagnosis was wrong, and whether the alerts recover after it
                 is a check of the diagnosis no other run can give, even when no later alert arrives. A conclusion
                 no action can act on (a node's fault), and a Ticket that has had the Policy's max_actions, go to
                 a person without a run
    mitigate     the action runs, on the standing Mandate or on the person's approval (dispatch), and its outcome
                 is recorded. An approval given while a dissent awaits its third opinion waits for it: the action
                 runs if the conclusion stands and is withdrawn if it is revised
    follow_up    whether it worked is what the alerts say next, and that is written back to the conclusion the
                 action was taken on (core/tickets.outcome). All recovered within the action's settle time: it
                 showed, and the Ticket's record says the diagnosis was acted on and the alerts recovered. Not recovered: the
                 person is told, the action stays, and the local worker looks at an alert still firing. If it
                 names the conclusion again, the session worker chooses again, seeing what was tried and what the
                 alerts did (to the person: one action per Ticket runs unasked); if the runs replace the
                 conclusion, an action taken on the old one that
                 can be undone is undone once its settle time shows it did not work: the alerts recovering
                 within it are the one check that is not another run, so a revision does not outvote it (the
                 action stays, the person is told it supports the old conclusion, the record says so)
    look_again   a batch taken as noise, by the Gate or by known-noise, is looked at once more in code after the Policy's
                 look_again_ms (one the Gate dropped also at once, since the Gate reads no telemetry): a fault's
                 first alerts can fire before the telemetry under them has moved, and noise is the one judgement
                 nobody else would check. When one of the Policy's signs holds, the batch goes to admission with it
    expect       a conclusion that the alerts are noise, and a choice of no action, are predictions too: that the
                 alerts recover on their own within the Policy's noise_horizon_ms. Due then: recovered, it held;
                 still firing, it failed, the person is told, and the Ticket takes the next look (noise: a
                 diagnosing run on an alert still firing; no action: the session worker chooses again). Every
                 conclusion and choice the harness acts on is thus checked by what the alerts do, not left standing
                 because nothing looked again. An action is only taken while the symptoms are there: a choice
                 that arrives after the alerts have all recovered is not run (there is nothing for it to repair,
                 and nothing to tell whether it worked)

Restart (docs/003-execution.md, "Restart"): an Engine that starts on a Store with work in it ends every running
Assignment as `dropped` ("host restarted"), drops those runs' pending starts and Reports, and launches a new
Assignment on each such Ticket; every other pending effect is done as stored; the Sources continue from their read
positions and the clock from where it stopped.
"""
import copy
import re
import time
from dataclasses import asdict, replace

from ..app.experience import NEAR, Experience, worth_learning
from ..app.incidents import fingerprint, incident_record
from ..policy import signs_holding
from ..sources.signals import signals_at
from . import tickets as lifecycle
from .effects import Effects
from .evals import Gate, batches
from .model import NO_ACTION, NOISE, Decision, Report, clock
from .runs import Runs
from .store import MemoryStore, ticket_doc, ticket_of, trigger_doc, trigger_of

POLL_S = 0.25           # how often a paced Engine looks at the chat inbox while waiting


class Engine:
    def __init__(self, source, policy, executor, assessment, replies, records=None, dispatch=None, chat=None,
                 mitigation=None, store=None, pace=None, log=print, session_worker=None,
                 experience_seed=None, experience_verify=None):
        self.source, self.policy, self.executor = source, policy, executor
        self.workers = {"local": executor, "session": session_worker or executor}
        if mitigation is not None and not getattr(self.workers["session"], "chooses", False):
            raise ValueError("mitigation needs a session worker: it chooses the action")
        # the review of an ended Ticket's unchecked conclusion is the session worker's; without one, none is made
        self.reviews = session_worker is not None and getattr(session_worker, "reviews", False)
        self.assessment, self.replies, self.records, self.dispatch = assessment, replies, records, dispatch
        self.chat, self.mitigation, self.pace, self.log = chat, mitigation, pace, log
        self.polled = [s for s in (source, chat) if hasattr(s, "take")]   # Sources asked while waiting
        self.store = store if store is not None else MemoryStore()
        self.effects = Effects(self.store)
        self.runs = Runs(background=bool(pace))
        self.stopped = False                     # stop(): a paced Engine with a window runs until told
        self.gate = Gate(policy)
        self.experience = None                   # the session worker's lessons, when it keeps them
        self.experience_verify = experience_verify   # what verifies a conclusion (app/experience.verified)
        if session_worker is not None and getattr(session_worker, "learns", False):
            self.experience = Experience(self.store, seed=experience_seed)
        self._batches = batches(source.triggers())
        self._load()
        self._recover()

    # -- the Store ----------------------------------------------------------------------------------------------------

    def _load(self):
        s = self.store
        self.now_ms = s.kv_get("clock")
        self.position = s.kv_get("source-position", 0)
        self.gate.restore(s.kv_get("gate", {}))
        self.triggers = {id: trigger_of(d) for id, d in s.rows("trigger")}
        self.tickets = [ticket_of(d) for _, d in s.rows("ticket")]
        self.decisions = [Decision(**{k: v for k, v in d.items() if k != "at"}) for _, d in s.rows("decision")]

    def _save_ticket(self, ticket):
        self.store.put("ticket", ticket.id, ticket_doc(ticket))

    def _decide(self, decision):
        self.decisions.append(decision)
        self.store.insert("decision", asdict(decision) | {"at": decision.time_ms})

    def _dispose(self, trigger, outcome, ticket_ids=()):
        self.store.put("disposition", trigger.id, {"outcome": outcome, "tickets": list(ticket_ids)})

    def _set_clock(self, now_ms):
        self.now_ms = now_ms
        self.store.kv_set("clock", now_ms)

    def _recover(self):
        if self.now_ms is None:
            return
        restarted = []
        for ticket in self.open_tickets:
            if ticket.running:
                lifecycle.drop_run(ticket.assignments[-1], "host restarted", self.now_ms)
                restarted.append(ticket)
        if not restarted:
            return
        ids = {t.id for t in restarted}
        with self.store.transaction():
            self.effects.drop(lambda e: e.kind in ("launch", "report") and e.payload["ticket_id"] in ids)
            for ticket in restarted:
                cut = ticket.assignments[-1]
                self.log(f"  {clock(self.now_ms)} {ticket.id} assignment {cut.number} dropped: host restarted")
                self._launch_new(ticket, self.now_ms, cut.worker, cut.task)

    # -- the clock ----------------------------------------------------------------------------------------------------

    def run(self, stop_ms=None):
        """Run until the Source and the stored work are exhausted (with a chat window and a pace: until `stop()`),
        or until the clock would pass `stop_ms`."""
        if self.pace:
            # the clock starts where it stopped, else at the first replayed batch, else (a live Source) now
            first = self._batches[0][0].time_ms if self._batches else int(time.time() * 1000)
            self._wall, self._sim = time.time(), float(self.now_ms if self.now_ms is not None else first)
            self._waited = False
        while not self.stopped:
            sim_now = self._paced_now() if self.pace else None
            self._collect(sim_now)
            next_batch = self._batches[self.position][0].time_ms if self.position < len(self._batches) else None
            next_due = self.effects.next_due_ms()
            due = [x for x in (next_batch, next_due) if x is not None]
            now_ms = min(due) if due else None
            if self.pace:
                if now_ms is None or now_ms > sim_now:
                    arrived = [t for s in self.polled for t in s.take(sim_now)]
                    if arrived:
                        with self.store.transaction():
                            self._set_clock(sim_now)
                            for batch in batches(sorted(arrived, key=lambda t: t.time_ms)):
                                self._triggers(batch, sim_now)
                        self._work(sim_now)
                        continue
                    if now_ms is None and not self.polled and not self.runs.in_flight:
                        break
                    self._waited = True
                    time.sleep(min(POLL_S, (now_ms - sim_now) / 1000 / self._rate()) if now_ms else POLL_S)
                    continue
            elif now_ms is None:
                break
            if stop_ms is not None and now_ms > stop_ms:
                break
            with self.store.transaction():
                self._set_clock(now_ms)
                if next_batch is not None and next_batch == now_ms and (next_due is None or next_batch < next_due):
                    self._triggers(self._batches[self.position], now_ms)
                    self.position += 1
                    self.store.kv_set("source-position", self.position)
            self._work(now_ms)
        return self.record()

    def stop(self):
        """Tell a running Engine to return from `run` (any thread)."""
        self.stopped = True

    def _rate(self):
        """Replayed seconds per wall second while waiting: real time while an Executor is running, else the pace."""
        return 1.0 if self.runs.in_flight else self.pace

    def _paced_now(self):
        """The paced clock, advanced by the wall time since last asked: at the waiting rate if the Engine was
        waiting, in real time if it was working (a Router call takes the seconds it takes)."""
        wall = time.time()
        self._sim += (wall - self._wall) * 1000 * (self._rate() if self._waited else 1.0)
        self._wall, self._waited = wall, False
        return int(self._sim)

    def _work(self, now_ms):
        """Do the stored work due by `now_ms`, and whatever the runs that ended meanwhile make due."""
        while True:
            self.effects.run_due(now_ms, self._prepare, self._apply, self._gave_up, self.log)
            if not self._collect(now_ms):
                return

    def _collect(self, now_ms):
        """The Reports of the runs that ended become stored work, due as long after the dispatch as the run took
        (never before the clock: a background run ends when it ends). Returns how many."""
        ended = self.runs.take()
        clock_ms = max(x for x in (now_ms, self.now_ms, 0) if x is not None)
        for (ticket_id, number), started_ms, report in ended:
            self.effects.add("report", {"ticket_id": ticket_id, "number": number, "report": asdict(report)},
                             max(clock_ms, started_ms + int(1000 * report.seconds)))
        return len(ended)

    def receive(self, now_ms):
        """Take what the polled Sources hold (a person's messages) at `now_ms` and do the work it causes: how a
        replay without a pace hands in a scripted person's messages (evaluation/scenarios.py)."""
        arrived = [t for s in self.polled for t in s.take(now_ms)]
        if arrived:
            with self.store.transaction():
                self._set_clock(now_ms)
                for batch in batches(sorted(arrived, key=lambda t: t.time_ms)):
                    self._triggers(batch, now_ms)
        self._work(now_ms)

    @property
    def open_tickets(self):
        return [t for t in self.tickets if t.state == "open"]

    # -- Triggers -----------------------------------------------------------------------------------------------------

    def _triggers(self, batch, now_ms):
        """One batch: the minute's records all taken first, then a Ticket whose alerts have all recovered ends. An
        alert of that minute that fires again, or a new one, went to the Ticket first and keeps it open: judged
        record by record, the last RECOVERED ended the Ticket and the same minute's OCCURRED opened a second one."""
        for ticket in self._take(batch, now_ms):
            if ticket.state == "open" and ticket.all_recovered and not ticket.running:
                self._end_recovered(ticket, now_ms)

    def _take(self, batch, now_ms):
        candidates, recovering, quieted = [], [], []
        held = {a for t in self.open_tickets for a in t.subscribed}
        for trigger in batch:
            decision = self.gate.admit(trigger, quiet=not self.open_tickets, held=held, batch=batch)
            self.triggers[trigger.id] = trigger
            self.store.put("trigger", trigger.id, trigger_doc(trigger) | {"at": trigger.time_ms})
            self._decide(decision)
            self._dispose(trigger, decision.outcome)
            if decision.outcome == "context":
                recovering += [t for t in self._recovered(trigger) if t not in recovering]
            elif decision.outcome == "candidate":
                candidates.append(trigger)
            elif decision.outcome == "drop" and trigger.kind == "alert" and trigger.status == "OCCURRED":
                quieted.append(trigger)               # the Gate took it as noise without looking at the telemetry
        self.store.kv_set("gate", self.gate.state())
        self._look_again(quieted, now_ms, now_ms, now_ms + self.policy.look_again_ms)
        if not candidates:
            return recovering
        if candidates[0].kind == "message":           # the messages taken together are answered together
            for trigger in candidates:
                self.log(f"  {clock(now_ms)} {trigger.author}: {trigger.text}")
            self.effects.add("dispatch", {"trigger_ids": [t.id for t in candidates]}, now_ms)
            return recovering
        ticket = self._alert_ticket(candidates[0].lane)
        if ticket is not None:
            self._deliver(ticket, candidates, now_ms)
            return recovering
        self.effects.add("admission", {"trigger_ids": [t.id for t in candidates]}, now_ms)
        return recovering

    def _alert_ticket(self, lane):
        """The open alert Ticket of this lane, if any (a Ticket a person's request opened takes no alerts): one
        fault at a time, so there is at most one. A lane is one recording of a replayed stream (consecutive
        recordings overlap by half a minute); live there is one."""
        return next((t for t in self.open_tickets if not t.request and t.alerts and t.alerts[0].lane == lane), None)

    def _earlier(self, batch):
        """The alerts the Gate admitted in the Policy's recent_ms before `batch` on its lane and no Ticket took: what
        Assessment sees beside the batch. One a Ticket took is shown by that Ticket among the ended ones, with what
        it concluded; listed here as well, an ended noise Ticket's error or latency alerts read as unhandled ones
        and the next pure-noise batch opened a second Ticket (the train replays: 4 to 6 per run, most of which then
        took the fault that began minutes later)."""
        first, lane, ids, out = batch[0].time_ms, batch[0].lane, {t.id for t in batch}, []
        taken = {a.id for ticket in self.tickets for a in ticket.alerts}
        for d in reversed(self.decisions):
            if d.time_ms < first - self.policy.recent_ms:
                break
            if d.by == "gate" and d.outcome == "candidate" and d.trigger_ids[0] not in ids:
                t = self.triggers.get(d.trigger_ids[0])
                if t is not None and t.kind == "alert" and t.lane == lane and t.time_ms <= first and t.id not in taken:
                    out.append(t)
        return out[::-1]

    def _deliver(self, ticket, candidates, now_ms):
        lifecycle.deliver(ticket, candidates)
        for t in candidates:
            self._dispose(t, "delivered", [ticket.id])
        self._save_ticket(ticket)
        self._launch_owed(ticket, now_ms)

    def _recovered(self, trigger):
        """A RECOVERED record reaches the open Tickets holding that alert (an ended one receives nothing more).
        Returns those whose alerts have now all recovered."""
        out = []
        for ticket in self.open_tickets:
            if trigger.alert in ticket.subscribed:
                lifecycle.recovered(ticket, trigger)
                self._save_ticket(ticket)
                if ticket.all_recovered:
                    out.append(ticket)
        return out

    def _return_unread(self, ticket, now_ms):
        """A person's messages a Ticket took but no run took up before it ended go back to the Router, which was the
        one that told the person they would be answered (the prototype: unread messages return when a Ticket ends).
        Left on the Ticket, they would never be answered."""
        taken = max((a.messages for a in ticket.assignments), default=0)
        unread = [m for m in ticket.inputs[taken:] if m.id in self.triggers]
        if unread:
            self.log(f"  {clock(now_ms)} {ticket.id} ended with {len(unread)} message(s) unread: back to the Router")
            self.effects.add("dispatch", {"trigger_ids": [m.id for m in unread],
                                          "returned": {"from_ticket": ticket.id, "why": (
                                              f"{ticket.id} ended ({ticket.end_reason}) before its investigation "
                                              "took these messages; answer them yourself, or open an investigation "
                                              "if they need the telemetry")}}, now_ms)

    def _end_recovered(self, ticket, now_ms):
        if ticket.expect.get("state") == "pending":
            ticket.expect |= {"state": "held", "checked_ms": now_ms}
        ticket.end(now_ms)
        self._return_unread(ticket, now_ms)
        for i, a in enumerate(ticket.actions):        # recovered within the settle time (else judged already)
            if a["ok"] and not a["rehearsal"] and a.get("effective") is None:
                self._showed(ticket, i, a, now_ms)
        asks = lifecycle.fulfil(ticket, "recovered", now_ms)
        self._save_ticket(ticket)
        self.log(f"  {clock(now_ms)} {ticket.id} ended: alerts recovered")
        self.effects.add("reply", {"ticket_id": ticket.id, "event": "ended",
                                   "asks": [a["text"] for a in asks]}, now_ms)
        if self._review_due(ticket):                  # the record waits for it (_reviewed)
            self._launch_new(ticket, now_ms, "session", "review")
        else:
            self.effects.add("record", {"ticket_id": ticket.id}, now_ms)

    def _review_due(self, ticket):
        """An alert Ticket that ended on recovery with a conclusion no second look settled and nothing outside the
        runs verified (core/tickets.unchecked): its alerts recovering says nothing about which claim was right
        (faults end, and noise stops), and noise Tickets end within minutes, before another run comes. The session
        worker looks once more, with the data to the end, before the record is written."""
        return (self.reviews and bool(ticket.alerts) and not ticket.handler and not ticket.running
                and lifecycle.unchecked(ticket))

    def _showed(self, ticket, i, a, now_ms):
        """An action after which the alerts all recovered within its settle time: written on the conclusion it was
        taken on. If the runs have since replaced that conclusion, the action stays and the person is told why."""
        a["effective"] = True
        lifecycle.outcome(ticket, a, "recovered", now_ms)
        if a.pop("undo", None) == "pending":
            self._send(ticket, f"[{ticket.id}] 此前按 {a['rests_on']} 执行的动作「{a['description']}」之后，"
                               f"告警在它的见效时间内全部恢复：这支持原先对 {a['rests_on']} 的判断"
                               f"（后来的结论是 {ticket.diagnosis}）。动作保留，没有撤销。",
                       f"{ticket.id}#kept{i}", now_ms)

    # -- stored work --------------------------------------------------------------------------------------------------
    # Each kind has a prepare phase (model call or Executor run, no lock held) and an apply phase (Store changes,
    # one transaction with the effect's completion); core/effects.py runs them.

    def _prepare(self, effect, now_ms):
        fn = getattr(self, "_prepare_" + effect.kind, None)
        return fn(effect, now_ms) if fn else None

    def _apply(self, effect, result, now_ms):
        getattr(self, "_apply_" + effect.kind)(effect, result, now_ms)

    def _gave_up(self, effect, error, now_ms):
        """Work given up after its retries. A run that cannot start fails its Assignment. When the Router cannot be
        asked (its calls fail, or its answers cannot be read), what reaches a person does not wait for it, and
        nothing is done on its behalf: a batch opens a Ticket unjudged (ignoring it would leave it to nobody), an
        owed message goes out in a fixed form, the record is written without its summary, and a person's message
        is told to try again, with none of the actions it asked for."""
        if effect.kind in ("admission", "reply", "record", "dispatch"):
            self.log(f"  {clock(now_ms)} Router unavailable for {effect.kind} #{effect.id}: fallback ({error[:120]})")
            with self.store.transaction():
                getattr(self, "_fallback_" + effect.kind)(effect, error, now_ms)
            return
        if effect.kind == "launch":
            ticket = self._ticket(effect.payload["ticket_id"])
            assignment = ticket.assignments[effect.payload["number"] - 1]
            with self.store.transaction():
                lifecycle.receive(ticket, assignment, Report(end_reason=f"error: {error}"), now_ms)
                self._save_ticket(ticket)
                self.effects.add("reply", {"ticket_id": ticket.id, "event": "report"}, now_ms)

    def _fallback_admission(self, effect, error, now_ms):
        ids = effect.payload["trigger_ids"]
        outcome = {"auto": "accept", "observe": "would_accept"}.get(self.policy.accept, "ignore")
        self._apply_admission(effect, Decision(now_ms, list(ids), outcome, f"Router unavailable, not judged: {error[:200]}",
                                               rule_id="router-unavailable", by="assessment"), now_ms)

    def _fallback_reply(self, effect, error, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        if not self.store.get("outbox", f"{ticket.id}#{effect.id}"):
            self._send(ticket, self.replies.fallback(ticket, effect.payload["event"]), f"{ticket.id}#{effect.id}", now_ms)

    def _fallback_record(self, effect, error, now_ms):
        self._apply_record(effect, "", now_ms)

    def _fallback_dispatch(self, effect, error, now_ms):
        self._apply_dispatch(effect, {"text": "我现在处理不了你的消息，没有执行任何操作，请稍后再试。",
                                      "actions": []}, now_ms)

    def _ticket(self, id):
        return next(t for t in self.tickets if t.id == id)

    def _event_id(self, start_ms, end_ms=None):
        event = self.source.event_at(start_ms, end_ms)
        return event.event_id if event else ""

    # admission: the Router judges a batch of alert candidates

    def _prepare_admission(self, effect, now_ms):
        candidates = [self.triggers[i] for i in effect.payload["trigger_ids"]]
        if self._alert_ticket(candidates[0].lane) is not None:
            return None                               # an alert Ticket opened while this batch waited: it is its
        signs = {"signs": effect.payload["signs"]} if effect.payload.get("signs") else {}
        return self.assessment.assess(candidates, self._earlier(candidates), self.tickets, now_ms, **signs)

    def _apply_admission(self, effect, decision, now_ms):
        candidates = [self.triggers[i] for i in effect.payload["trigger_ids"]]
        open_ticket = self._alert_ticket(candidates[0].lane)
        if open_ticket is not None:
            decision = Decision(now_ms, [t.id for t in candidates], "attach",
                                f"{open_ticket.id} opened while this batch waited: one fault at a time",
                                ticket_id=open_ticket.id, by="assessment")
            self._catch_up(open_ticket, candidates)
            self._deliver(open_ticket, candidates, now_ms)
            self._decide(decision)
            return
        if decision is None:                          # judged while a Ticket was open that is no longer
            decision = Decision(now_ms, [t.id for t in candidates], "ignore", "not judged", by="assessment")
        self.log(f"  {clock(now_ms)} {decision.outcome} {len(candidates)} alert(s) "
                 f"({candidates[0].service}: {candidates[0].title}): {decision.reason}")
        if decision.outcome == "accept":
            ticket = lifecycle.open_ticket(self.tickets, candidates, self.policy, decision,
                                           event_id=self._event_id(now_ms))
            if effect.payload.get("signs"):
                ticket.opened_ms = now_ms             # not when its alerts fired: they were taken as noise then
            self.log(f"  {clock(now_ms)} open {ticket.id}")
            for t in candidates:
                self._dispose(t, "accepted", [ticket.id])
            self._catch_up(ticket, candidates)
            self._save_ticket(ticket)
            self._launch_new(ticket, now_ms)
        elif decision.rule_id == "known-noise":
            self._look_again(candidates, now_ms, now_ms + self.policy.look_again_ms)
        self._decide(decision)

    # look_again: does the telemetry under a batch taken as noise show what noise does not do?

    def _look_again(self, batch, now_ms, *due):
        if batch and self.policy.signs:
            for at in due:
                self.effects.add("look_again", {"trigger_ids": [t.id for t in batch], "since_ms": now_ms}, at)

    def _prepare_look_again(self, effect, now_ms):
        """The Policy's signs that hold now, in words. An open Ticket on the lane already has someone looking, and
        without telemetry there is nothing new to say."""
        if self._alert_ticket(self.triggers[effect.payload["trigger_ids"][0]].lane) is not None:
            return []
        seen = signals_at(self.source, now_ms)
        return [] if seen is None else [f"{s.words()} (now {seen[s.signal][s.measure]:g})"
                                        for s in signs_holding(self.policy.signs, seen)]

    def _apply_look_again(self, effect, shown, now_ms):
        if shown:
            ids = effect.payload["trigger_ids"]
            self.log(f"  {clock(now_ms)} {len(ids)} alert(s) taken as noise at {clock(effect.payload['since_ms'])} "
                     f"are judged again: {'; '.join(shown)}")
            self.effects.add("admission", {"trigger_ids": ids, "signs": shown}, now_ms)

    def _catch_up(self, ticket, batch):
        """A batch that waited for its judgement reaches its Ticket late: the RECOVERED records of its alerts that
        arrived meanwhile reached no Ticket (context goes to the open ones), so they are applied now. Without this
        the Ticket held those alerts as firing for good (live, 2026-11-20: a stream started on a window's backlog
        sends a burst and its recovery in one go, and the Ticket the burst opened never ended)."""
        alerts = {t.alert for t in batch}
        for t in self.triggers.values():
            if t.kind == "alert" and t.status == "RECOVERED" and t.alert in alerts and t.lane == batch[0].lane:
                lifecycle.recovered(ticket, t)

    # dispatch: the Router decides what a person's message is and what to do

    def _prepare_dispatch(self, effect, now_ms):
        triggers = [self.triggers[i] for i in effect.payload["trigger_ids"]]
        return self.dispatch.route(triggers, self.tickets, now_ms, returned=effect.payload.get("returned"))

    def _apply_dispatch(self, effect, route, now_ms):
        """The person's message: the actions the Router took, in the order it took them, then its answer. They were
        checked when it called them, against these same Tickets; an action that no longer holds is skipped.
        Messages taken together (written in a burst, or while the Engine was busy) are one message to act on: two
        answered apart showed each other in the wrong order and answered the first without the second."""
        triggers = [self.triggers[i] for i in effect.payload["trigger_ids"]]
        trigger = triggers[0] if len(triggers) == 1 else replace(triggers[-1],
                                                                  text="\n".join(t.text for t in triggers))
        text, done, touched = route.get("text", ""), [], []
        for step in route.get("actions", []):
            ticket = self._act(trigger, step, now_ms)
            if ticket is None:
                self.log(f"  {clock(now_ms)} {step['action']} {step.get('ticket_id', '')} skipped: no longer holds")
                continue
            done.append(step["action"])
            touched.append(ticket)
        for t in triggers:
            self._dispose(t, "+".join(done) or "answered", sorted({x.id for x in touched}))
        named = re.match(r"\[(t\d+)\]", text)          # an answer about a Ticket opens with its id
        ticket = touched[0] if touched else (self._ticket(named.group(1)) if named else None)
        self._decide(Decision(now_ms, [t.id for t in triggers], "+".join(done) or "answer", text[:300],
                              ticket_id=ticket.id if ticket else "", by="dispatch"))
        if text:
            self._send(ticket, text, f"chat#{effect.id}", now_ms)

    def _act(self, trigger, step, now_ms):
        """One action a person asked for; the Ticket it acted on, or None when it no longer holds."""
        action = step["action"]
        if action == "open":
            minutes = step.get("minutes") or self.policy.request_window_ms // 60000
            window = (now_ms - int(minutes) * 60000, now_ms)
            ticket = lifecycle.open_request(self.tickets, trigger, self.policy, window, now_ms,
                                            event_id=self._event_id(*window))
            self.log(f"  {clock(now_ms)} open {ticket.id} on {trigger.author}'s request")
            self._save_ticket(ticket)
            self._launch_new(ticket, now_ms)
            return ticket
        ticket = self._ticket(step.get("ticket_id", ""))
        if action == "noise" and ticket is not None and ticket.state != "open" and ticket.alerts:
            self._mark_noise(ticket, trigger, now_ms)  # ended already: only the judgement is kept
            return ticket
        if ticket is None or ticket.state != "open":
            return None
        if action == "attach":
            lifecycle.deliver_message(ticket, trigger)
            self._save_ticket(ticket)
            self._launch_owed(ticket, now_ms)
        elif action == "rerun":
            lifecycle.deliver_message(ticket, trigger)
            self._save_ticket(ticket)
            if not ticket.running:
                self._launch_new(ticket, now_ms)
        elif action == "approve":
            if not ticket.proposal or ticket.proposal.get("state") != "proposed":
                return None
            waits = bool(ticket.dissent)              # a run disagreed: the third opinion decides first
            ticket.proposal |= {"state": "approved_waiting" if waits else "approved", "approved_by": trigger.author,
                                "approved_ms": now_ms}
            self._save_ticket(ticket)
            if not waits:
                self.effects.add("mitigate", {"ticket_id": ticket.id}, now_ms)
        elif action == "takeover":
            if ticket.handler:
                return None
            lifecycle.take_over(ticket, trigger.author)
            self.log(f"  {clock(now_ms)} {ticket.id} taken over by {trigger.author}")
            self._save_ticket(ticket)
        elif action == "handback":
            if not ticket.handler:
                return None
            lifecycle.hand_back(ticket)
            self.log(f"  {clock(now_ms)} {ticket.id} handed back by {trigger.author}")
            self._save_ticket(ticket)
            self._launch_owed(ticket, now_ms)
        elif action == "notify":
            lifecycle.ask(ticket, trigger, step["when"])
            self.log(f"  {clock(now_ms)} {ticket.id} ask: tell {trigger.author} when {step['when']}")
            self._save_ticket(ticket)
        elif action in ("stop", "noise"):
            reason = ("marked as noise" if action == "noise" else "stopped") + f" by {trigger.author}: {trigger.text}"
            if ticket.running:                        # its Report would be dropped: cut it now (core/runs.py)
                self.runs.cancel((ticket.id, ticket.assignments[-1].number), "its Ticket was stopped")
            lifecycle.stop(ticket, now_ms, reason)
            self.log(f"  {clock(now_ms)} {ticket.id} {reason}")
            self._save_ticket(ticket)
            if action == "noise":
                self._mark_noise(ticket, trigger, now_ms)
            self.effects.add("record", {"ticket_id": ticket.id}, now_ms)
        return ticket

    def _mark_noise(self, ticket, trigger, now_ms):
        """A person's judgement that a Ticket was a false alarm: kept as feedback for whoever edits the Policy
        (app/ledger.py) and on the incident record, never used by the Gate or the Router on their own."""
        self.store.insert("feedback", {"time_ms": now_ms, "author": trigger.author, "ticket_id": ticket.id,
                                       "kind": "noise", "text": trigger.text, "fingerprint": fingerprint(ticket.alerts),
                                       "services": ticket.services})
        record = self.store.get("incident", ticket.id)
        if record is not None:                        # ended before: the record is updated in place
            self.store.put("incident", ticket.id, record | {"marked_noise": {"by": trigger.author, "time_ms": now_ms,
                                                                            "text": trigger.text}})
        self.log(f"  {clock(now_ms)} {ticket.id} marked as a false alarm by {trigger.author}")

    # launch: the Executor's run is started (core/runs.py); its Report is due when the run ends on the clock

    def _launch_new(self, ticket, now_ms, worker="local", task="diagnose"):
        assignment = lifecycle.dispatch(ticket, now_ms, worker, task)
        about = next((f", asked about {a.service}: {a.title}" for a in ticket.alerts if a.id == assignment.entry), "")
        self.log(f"  {clock(now_ms)} {ticket.id} assignment {assignment.number} dispatched to the {worker} worker"
                 f"{'' if task == 'diagnose' else ' (' + task + ')'} ({assignment.inputs} input(s) so far{about})")
        self._save_ticket(ticket)
        self.effects.add("launch", {"ticket_id": ticket.id, "number": assignment.number}, now_ms)

    def _launch_owed(self, ticket, now_ms):
        """The Ticket's next run: a person's message and a third opinion first (core/tickets.owed), then the
        proposal its conclusion is due, then a diagnosing run on new alerts or after an action that did not show."""
        owed = lifecycle.owed(ticket)
        if owed and owed[1] != "diagnose":
            self._launch_new(ticket, now_ms, *owed)
        elif self._proposal_due(ticket):
            self._propose_next(ticket, now_ms)
        elif owed:
            self._launch_new(ticket, now_ms, *owed)

    def _proposal_due(self, ticket):
        """A conclusion to repair that no live proposal rests on: none yet, or withdrawn or replaced with the
        conclusion it rested on, or one whose action did not show while a run since named the conclusion again."""
        if not (self.mitigation and ticket.state == "open" and ticket.alerts and ticket.conclusion
                and not ticket.handler and not ticket.dissent and not ticket.running
                and self.mitigation.wanted(ticket)):
            return False
        state = ticket.proposal.get("state")
        if state in (None, "withdrawn", "replaced", "lapsed"):     # lapsed: no action was chosen, and the alerts
            return True                                           # did not recover on their own
        judged = [a["checked_ms"] for a in ticket.actions if a.get("checked_ms")]
        return state == "ineffective" and bool(judged) and any(
            a.number in ticket.conclusion.get("by", ()) and a.dispatched_ms >= judged[-1] for a in ticket.assignments)

    def _propose_next(self, ticket, now_ms):
        """The session worker's run that chooses the action, or a person at once when there is nothing to choose."""
        n = len(ticket.actions)
        why = (f"这个工单已经做过 {n} 个动作，告警仍未全部恢复，需要人处理。" if n >= self.policy.max_actions
               else "" if not (nothing := self.mitigation.nothing_to_run(ticket))
               else f"手册里没有能作用在 {ticket.diagnosis} 上的动作（{nothing}），需要人处理。")
        if why:
            self._propose(ticket, self.mitigation.escalation(ticket, why), f"{ticket.id}#escalate{n}", now_ms)
            return
        self._launch_new(ticket, now_ms, "session", "mitigate")

    def _reviewed(self, ticket, assignment, report, now_ms):
        """The review of the ended Ticket's conclusion arrives: the conclusion stands or is replaced (core/tickets.
        review); the person hears only of a change; the incident record is written now, with what it settled."""
        was = dict(ticket.conclusion)
        change = lifecycle.review(ticket, assignment, report, now_ms)
        self.log(f"  {clock(now_ms)} {ticket.id} assignment {assignment.number} (review): {report.status} "
                 f"{report.component!r} ({report.tool_calls} calls, {report.seconds}s)"
                 + (f" -> {was.get('component')!r} replaced by {ticket.diagnosis!r}" if change else
                    f" -> {ticket.diagnosis!r} stands" if report.status == "claim" else ""))
        self._save_ticket(ticket)
        if change:
            self.effects.add("reply", {"ticket_id": ticket.id, "event": "reviewed", "asks": []}, now_ms)
        self.effects.add("record", {"ticket_id": ticket.id}, now_ms)

    def _chosen(self, ticket, assignment, report, now_ms):
        """The session worker's choice arrives: proposed (or run under the standing Mandate); a run that chose
        nothing, or chose what cannot act on the conclusion, puts the conclusion to a person."""
        lifecycle.receive(ticket, assignment, report, now_ms)
        self.log(f"  {clock(now_ms)} {ticket.id} assignment {assignment.number}: chose "
                 f"{report.action.get('action', 'nothing')!r} ({report.tool_calls} calls, {report.seconds}s)")
        if self._ends_now(ticket, now_ms):            # the symptoms went while it chose: nothing to act on
            return
        if ticket.state != "open" or not ticket.conclusion or not self.mitigation.wanted(ticket):
            self._save_ticket(ticket)                 # ended, or no longer a conclusion to repair, meanwhile
            if ticket.state == "open":
                self._launch_owed(ticket, now_ms)
            return
        key = f"{ticket.id}#propose{assignment.number}"
        if report.status == "proposal" and report.action.get("action") == NO_ACTION:
            self._hold_off(ticket, report.action, key, now_ms)
            self._launch_owed(ticket, now_ms)
            return
        try:
            if report.status != "proposal":
                raise ValueError(f"没能选出动作（{report.end_reason[:80] or '没有选择'}）")
            proposal = self.mitigation.action(ticket, report.action)
        except ValueError as exc:                     # no choice, or runbook.NotApplicable (checked when chosen too)
            proposal = self.mitigation.escalation(ticket, f"{exc}，需要人判断。")
        self._propose(ticket, proposal, key, now_ms)
        self._launch_owed(ticket, now_ms)

    def _ends_now(self, ticket, now_ms):
        """A Ticket whose alerts all recovered while a run was going ends once no run is (core/tickets.py): now,
        with what the run found. Returns whether it ended."""
        if ticket.state == "open" and ticket.all_recovered and not ticket.running:
            self.log(f"  {clock(now_ms)} {ticket.id}: its alerts recovered while the run was going")
            self._end_recovered(ticket, now_ms)
            return True
        return False

    def _hold_off(self, ticket, choice, key, now_ms):
        """The session worker chose no action: a prediction that the alerts recover on their own, checked at the
        Policy's noise horizon (_apply_expect); the person is told why."""
        if ticket.proposal:
            ticket.withdrawn.append(ticket.proposal)
        why = str(choice.get("why", "")).strip().rstrip("。") or "证据不需要动作"
        ticket.proposal = {"kind": NO_ACTION, "service": lifecycle.service_name(ticket.diagnosis),
                           "description": f"暂不动作：{why}", "why": why, "evidence": list(choice.get("evidence", [])),
                           "time_ms": now_ms, "state": "none"}
        self._expect(ticket, "none", now_ms)
        self.log(f"  {clock(now_ms)} {ticket.id} proposal: none")
        minutes = round(self.policy.noise_horizon_ms / 60000)
        self._send(ticket, f"[{ticket.id}] 暂不动作：{why}。预期告警在 {minutes} 分钟内自行恢复；到时仍未恢复会重新选择动作。",
                   key, now_ms)

    def _expect(self, ticket, what, now_ms):
        """A prediction to check: the alerts recover on their own within the Policy's noise horizon."""
        due = now_ms + self.policy.noise_horizon_ms
        ticket.expect = {"what": what, "since_ms": now_ms, "due_ms": due, "state": "pending"}
        self._save_ticket(ticket)
        self.effects.add("expect", {"ticket_id": ticket.id, "since_ms": now_ms}, due)

    # expect: did the alerts recover on their own as predicted? Not: the next look (core/tickets.lapsed, or the
    # session worker chooses again)

    def _apply_expect(self, effect, _, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        e = ticket.expect
        if ticket.state != "open" or e.get("since_ms") != effect.payload["since_ms"] or e.get("state") != "pending":
            return
        noise = e["what"] == "noise"
        if (lifecycle.service_name(ticket.diagnosis) != NOISE) if noise else ticket.proposal.get("state") != "none":
            e["state"] = "moot"                       # the conclusion or the choice changed meanwhile
            self._save_ticket(ticket)
            return
        if ticket.all_recovered:                      # a run is going: the Ticket ends when it returns
            e |= {"state": "held", "checked_ms": now_ms}
            self._save_ticket(ticket)
            return
        e |= {"state": "failed", "checked_ms": now_ms}
        if not noise:
            ticket.proposal["state"] = "lapsed"
        self._save_ticket(ticket)
        firing = len(ticket.subscribed - ticket.recovered)
        minutes = round((now_ms - e["since_ms"]) / 60000)
        self.log(f"  {clock(now_ms)} {ticket.id} expected recovery on its own ({e['what']}) did not come in "
                 f"{minutes} min ({firing} alert(s) still firing)")
        self._send(ticket, f"[{ticket.id}] {'判断为噪声' if noise else '暂不动作'}时预期告警在 {minutes} 分钟内自行恢复，"
                           f"但仍有 {firing} 条在响：{'重新调查' if noise else '重新选择动作'}。",
                   f"{ticket.id}#expect{effect.id}", now_ms)
        self._launch_owed(ticket, now_ms)

    def _prepare_launch(self, effect, now_ms):
        ticket = copy.deepcopy(self._ticket(effect.payload["ticket_id"]))     # the run reads it as it is now
        worker = self.workers[ticket.assignments[effect.payload["number"] - 1].worker]
        self.runs.start((ticket.id, effect.payload["number"]), now_ms,
                        lambda: worker.run(self.source, ticket, now_ms))

    def _apply_launch(self, effect, _, now_ms):
        pass                                          # started; the Report comes through _collect when the run ends

    # report: the Ticket draws its conclusion; the Router is asked only when that changed something for a person

    def _apply_report(self, effect, _, now_ms):
        payload = effect.payload
        ticket = self._ticket(payload["ticket_id"])
        assignment = ticket.assignments[payload["number"] - 1]
        if assignment.report is not None:
            return                                    # the run was restarted meanwhile; this Report is stale
        if ticket.state == "stopped":
            # stopped while the run was going: it receives nothing
            lifecycle.drop_run(assignment, f"ticket {ticket.end_reason.split(':')[0]}", now_ms)
            self.log(f"  {clock(now_ms)} {ticket.id} assignment {assignment.number} dropped: {ticket.end_reason}")
            self._save_ticket(ticket)
            return
        report = Report(**payload["report"])
        if assignment.task == "mitigate" and not report.root_causes:
            self._chosen(ticket, assignment, report, now_ms)
            return
        if assignment.task == "review":
            self._reviewed(ticket, assignment, report, now_ms)
            return
        was = dict(ticket.conclusion)
        change = lifecycle.receive(ticket, assignment, report, now_ms)
        self.log(f"  {clock(now_ms)} {ticket.id} assignment {assignment.number}: {report.status} "
                 f"{report.component!r} ({report.tool_calls} calls, {report.seconds}s)"
                 + (f" -> {change}: {ticket.conclusion.get('state', '')} {ticket.diagnosis!r}" if change else "")
                 + (f"; dissent, {ticket.diagnosis!r} stands until a third opinion" if ticket.dissent else ""))
        revised = change == "revised"
        state = ticket.proposal.get("state")
        if revised and state in ("proposed", "approved_waiting"):
            ticket.proposal |= {"state": "withdrawn", "withdrawn_ms": now_ms}
            self.log(f"  {clock(now_ms)} {ticket.id} proposal withdrawn: diagnosis revised")
        elif revised and state:                       # it ran, or went to a person, on a conclusion now replaced
            ticket.proposal["state"] = "replaced"
        elif state == "approved_waiting" and not ticket.dissent and report.status == "claim":
            ticket.proposal["state"] = "approved"     # the third opinion left the conclusion standing
            self.effects.add("mitigate", {"ticket_id": ticket.id}, now_ms)
        if revised and ticket.state == "open":        # an action taken on the old conclusion: what its alerts say
            for i, a in enumerate(ticket.actions):
                if lifecycle.service_name(a["rests_on"]) == lifecycle.service_name(ticket.diagnosis):
                    if a.get("undo") == "pending":    # the runs came back to the service it acted on
                        a.pop("undo")
                    continue
                if not (a.get("undo_commands") and a["ok"]) or "undo" in a:
                    continue
                if a.get("effective") is False:       # judged: it did not show, so it is taken back now
                    a["undo"] = "due"
                    self.effects.add("undo", {"ticket_id": ticket.id, "action": i}, now_ms)
                elif a.get("effective") is None:      # its settle time still runs: recovery within it keeps it
                    a["undo"] = "pending"
        if ticket.state == "open" and lifecycle.answered(ticket, report):
            ticket.end(now_ms, "answered")
            self.log(f"  {clock(now_ms)} {ticket.id} ended: answered")
            self._return_unread(ticket, now_ms)
        self._save_ticket(ticket)
        if report.status == "claim":
            self._relate(ticket, now_ms)
        if revised and ticket.proposal.get("state") == "withdrawn" and "withdrawn_sent" not in ticket.proposal:
            ticket.proposal["withdrawn_sent"] = True
            self._send(ticket, f"[{ticket.id}] 结论有变：此前{lifecycle.basis_zh(was)}的 {was['component']} 未再得到支持，"
                               f"针对它的动作「{ticket.proposal['description']}」不再提议。",
                       f"{ticket.id}#withdraw{effect.id}", now_ms)
        asks = lifecycle.fulfil(ticket, "agreed", now_ms) if change and ticket.agreed else []
        if asks:
            self._save_ticket(ticket)
        if change or asks:
            self.effects.add("reply", {"ticket_id": ticket.id, "event": change or "agreed",
                                       "asks": [a["text"] for a in asks]}, now_ms)
        if ticket.state == "open":
            if self._ends_now(ticket, now_ms):        # its alerts recovered while the run was going
                return
            if lifecycle.service_name(ticket.diagnosis) == NOISE and not (ticket.expect.get("what") == "noise"
                                                                         and ticket.expect.get("state") == "pending"):
                self._expect(ticket, "noise", now_ms)
            self._launch_owed(ticket, now_ms)
        else:       # answered: the record gains what the run found
            self.effects.add("record", {"ticket_id": ticket.id}, now_ms)

    # relate: a claim compared with the ended Tickets' (core/tickets.relation)

    def _relate(self, ticket, now_ms):
        """After a claim on `ticket`: the latest ended Ticket at the same place is noted on it."""
        if ticket.state != "open" or not ticket.alerts or ticket.related:
            return
        seen = [(t, how) for t in self.tickets if t is not ticket and t.alerts and t.state != "open"
                for how in [lifecycle.relation(ticket.conclusion, t.conclusion)] if how]
        if seen:
            other, how = max(seen, key=lambda x: x[0].ended_ms or now_ms)
            ticket.related = {"ticket": other.id, "relation": "continuation" if how == "same_fault" else how}
            self.log(f"  {clock(now_ms)} {ticket.id} related to {other.id}: {ticket.related['relation']}")
            self._save_ticket(ticket)

    # reply: the Router decides what the person is told

    def _prepare_reply(self, effect, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        if self.store.get("outbox", f"{ticket.id}#{effect.id}"):
            return None
        return self.replies.reply(ticket, effect.payload["event"], now_ms, asks_due=effect.payload.get("asks", []))

    def _apply_reply(self, effect, text, now_ms):
        if text:
            self._send(self._ticket(effect.payload["ticket_id"]), text, f"{effect.payload['ticket_id']}#{effect.id}",
                       now_ms)

    def _send(self, ticket, text, receipt_id, now_ms):
        """A message to the person: a receipt in the outbox (what the chat window shows), noted on the Ticket."""
        if ticket is not None:
            ticket.messages.append({"time_ms": now_ms, "text": text})
            self._save_ticket(ticket)
        self.store.put("outbox", receipt_id, {"ticket_id": ticket.id if ticket else "", "status": "sent",
                                              "text": text, "time_ms": now_ms})
        self.log(f"  {clock(now_ms)} -> person: {text}")

    # propose / mitigate: the chosen action, put to the person, run on their approval

    def _propose(self, ticket, proposal, key, now_ms):
        if ticket.proposal:
            ticket.withdrawn.append(ticket.proposal)
        # the standing Mandate: an action the Policy lets run unasked, that can be undone exactly, really run
        # (a rehearsal changes nothing, so there is nothing to gain by not asking), the first on this Ticket
        standing = proposal["kind"] in self.policy.auto_actions and bool(proposal["undo_commands"]) \
            and not proposal["dry_run"] and not ticket.dissent and not ticket.handler and not ticket.actions
        simulated = self.policy.approve_all and proposal["kind"] != "escalate" and not standing
        ticket.proposal = proposal | {"time_ms": now_ms, "state": "escalated" if proposal["kind"] == "escalate"
                                      else "approved" if standing else "proposed"}
        if standing:
            ticket.proposal |= {"standing": True, "approved_ms": now_ms}
            self.effects.add("mitigate", {"ticket_id": ticket.id}, now_ms)
        elif simulated:                               # the Policy's approve_all: as a person's approval (dispatch)
            waits = bool(ticket.dissent)
            ticket.proposal |= {"state": "approved_waiting" if waits else "approved", "approved_by": "approve_all",
                                "approved_ms": now_ms}
            if not waits:
                self.effects.add("mitigate", {"ticket_id": ticket.id}, now_ms)
        self._save_ticket(ticket)
        self.log(f"  {clock(now_ms)} {ticket.id} proposal: {proposal['kind']} {proposal['service']}"
                 + (" (standing Mandate)" if standing else ""))
        if standing:
            return                                    # the person is told once it ran (_apply_mitigate)
        again = f"复查仍指向 {ticket.diagnosis}，此前的动作未见效。" if proposal["tried"] else ""
        if proposal["kind"] == "escalate":
            text = f"[{ticket.id}] {again}{proposal['description']}"
        else:
            how = "演练模式，只做 dry-run" if proposal["dry_run"] else "将真的执行"
            basis = proposal.get("evidence") or lifecycle.notes(ticket)["evidence"][:2]
            text = (f"[{ticket.id}] {again}建议动作：{proposal['description']}（{how}；"
                    f"诊断是{lifecycle.basis_zh(ticket.conclusion)}）。"
                    + (f"理由：{proposal['why'].rstrip('。')}。" if proposal.get("why") else "")
                    + (f"依据：{'；'.join(basis[:3])}。" if basis else "")
                    + (f"风险：{proposal['risk']}。" if proposal.get("risk") else "")
                    + (f"撤销：{proposal['undo']}。" if proposal.get("undo") else "")
                    + f"目前 {len(ticket.subscribed)} 条告警已恢复 {len(ticket.recovered & ticket.subscribed)} 条。"
                    + ("评估模式：视为已批准，直接执行。" if simulated else f"回复「批准 {ticket.id}」执行，或说明不做。"))
        self._send(ticket, text, key, now_ms)

    def _prepare_mitigate(self, effect, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        if ticket.proposal.get("state") != "approved" or ticket.state != "open":
            return None                               # the conclusion it rested on was replaced, or the Ticket
                                                      # ended, meanwhile
        return self.mitigation.run(ticket.proposal)

    def _apply_mitigate(self, effect, outcome, now_ms):
        if outcome is None:
            return
        ticket = self._ticket(effect.payload["ticket_id"])
        p = ticket.proposal
        ticket.actions.append({"time_ms": now_ms, "kind": p["kind"], "service": p["service"],
                               "description": p["description"], "approved_by": p.get("approved_by", ""),
                               "standing": bool(p.get("standing")), "rests_on": ticket.diagnosis,
                               "how_undone": p.get("undo", ""),
                               "undo_commands": [] if outcome["dry_run"] else list(p.get("undo_commands", [])),
                               "rehearsal": outcome["dry_run"], "ok": outcome["ok"], "ran": outcome["ran"]})
        ticket.proposal["state"] = "done" if outcome["ok"] else "failed"
        self._save_ticket(ticket)
        self.log(f"  {clock(now_ms)} {ticket.id} action {p['kind']} on {p['service']}: "
                 f"{'ok' if outcome['ok'] else 'FAILED'}" + (" (rehearsal)" if outcome["dry_run"] else ""))
        if outcome["ok"] and not outcome["dry_run"] and p.get("settle_ms"):
            self.effects.add("follow_up", {"ticket_id": ticket.id, "action": len(ticket.actions) - 1},
                             now_ms + p["settle_ms"])
        if outcome["ok"] and p.get("standing"):
            basis = lifecycle.notes(ticket)["evidence"][:2]
            text = (f"[{ticket.id}] 已自动执行：{p['description']}这类动作可以原样撤销、只涉及被诊断的服务，"
                    f"按策略的事先授权直接执行，未逐次请示（诊断是{lifecycle.basis_zh(ticket.conclusion)}，"
                    f"告警是否恢复也是对它的检验）。"
                    + (f"依据：{'；'.join(basis)}。" if basis else "")
                    + (f"风险：{p['risk']}。" if p.get("risk") else "")
                    + (f"撤销：{p['undo']}。" if p.get("undo") else "")
                    + "等告警恢复后工单结束；到时未恢复会重新调查。")
        elif outcome["ok"]:
            text = (f"[{ticket.id}] 已{'演练' if outcome['dry_run'] else '执行'}：{p['description']}"
                    f"{'' if outcome['dry_run'] else ' 等告警恢复后工单结束。'}")
        else:
            text = f"[{ticket.id}] 动作执行失败：{outcome['ran'][-1]['output'][-200:] if outcome['ran'] else '无输出'}。需要人处理。"
        self._send(ticket, text, f"{ticket.id}#mitigate{effect.id}", now_ms)

    # follow_up: after the action's settle time, did it show? Not recovered: written back to the conclusion it was
    # taken on, and the Ticket owes a run on an alert still firing (core/tickets.not_shown)

    def _apply_follow_up(self, effect, _, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        action = ticket.actions[effect.payload["action"]]
        if ticket.state != "open" or action.get("effective") is not None:
            return                                    # the alerts recovered (effective, set on ending) or it was judged
        if ticket.all_recovered:                      # recovered in time, the Ticket kept open by a run still going
            self._showed(ticket, effect.payload["action"], action, now_ms)
            self._save_ticket(ticket)
            return
        action |= {"effective": False, "checked_ms": now_ms}
        if action.get("undo") == "pending":           # its conclusion was replaced and it did not show: taken back
            action["undo"] = "due"
            lifecycle.outcome(ticket, action, "not_recovered", now_ms)
            self._save_ticket(ticket)
            self.effects.add("undo", {"ticket_id": ticket.id, "action": effect.payload["action"]}, now_ms)
            return
        if ticket.proposal.get("state") == "done":
            ticket.proposal["state"] = "ineffective"
        lifecycle.outcome(ticket, action, "not_recovered", now_ms)
        self._save_ticket(ticket)
        minutes = round((now_ms - action["time_ms"]) / 60000)
        self.log(f"  {clock(now_ms)} {ticket.id} action {action['kind']} on {action['service']} did not show "
                 f"in {minutes} min ({len(ticket.recovered)}/{len(ticket.subscribed)} alerts recovered)")
        looks = lifecycle.not_shown(ticket) is not None and not ticket.handler
        self._send(ticket, f"[{ticket.id}] 动作「{action['description']}」执行 {minutes} 分钟后告警仍未恢复"
                           f"（{len(ticket.recovered)}/{len(ticket.subscribed)} 条已恢复），动作未见效。"
                           + ("将对仍在响的告警重新调查。" if looks else
                              f"需要人判断：回复「再查 {ticket.id}」重新调查，或「停止 {ticket.id}」自行处理。")
                           + (f"动作暂时保留；{action['how_undone']}。" if action.get("undo_commands") else ""),
                   f"{ticket.id}#follow{effect.id}", now_ms)
        self._launch_owed(ticket, now_ms)

    # undo: an action taken on a conclusion the runs then replaced is taken back, when it can be

    def _prepare_undo(self, effect, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        return self.mitigation.undo(ticket.actions[effect.payload["action"]])

    def _apply_undo(self, effect, outcome, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        action = ticket.actions[effect.payload["action"]]
        action |= {"undo": "done" if outcome["ok"] else "failed", "undone_ms": now_ms, "effective": False}
        self._save_ticket(ticket)
        self.log(f"  {clock(now_ms)} {ticket.id} action {action['kind']} on {action['service']} "
                 f"{'undone' if outcome['ok'] else 'UNDO FAILED'}: it rested on {action['rests_on']!r}")
        if outcome["ok"]:
            text = (f"[{ticket.id}] 结论已变，此前按 {action['rests_on']} 执行的动作「{action['description']}」已撤销，"
                    f"恢复到操作前的状态。")
        else:
            text = (f"[{ticket.id}] 结论已变，但撤销此前的动作「{action['description']}」失败："
                    f"{outcome['ran'][-1]['output'][-200:] if outcome['ran'] else '无输出'}。需要人处理：{action['how_undone']}。")
        self._send(ticket, text, f"{ticket.id}#undo{effect.id}", now_ms)

    # learn: the session worker's lesson from an ended Ticket (app/experience.py)

    def _prepare_learn(self, effect, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        near = self.experience.relevant(ticket, limit=NEAR)
        answer = self.workers["session"].learn(self.source, ticket, near, effect.payload["why"], now_ms)
        return {"answer": answer, "shown": [d["id"] for d in near]}

    def _apply_learn(self, effect, result, now_ms):
        ticket, answer = self._ticket(effect.payload["ticket_id"]), result["answer"]
        if "error" in answer:
            self.log(f"  {clock(now_ms)} {ticket.id} no lesson: {answer['error']}")
            return
        lesson, retired, dropped = self.experience.add(ticket, answer, effect.payload["why"], now_ms, result["shown"])
        self.log(f"  {clock(now_ms)} {ticket.id} lesson " + (f"{lesson['id']}: {lesson['confused']}" if lesson
                                                             else f"none ({dropped})")
                 + "".join(f"; retired {i}: {r}" for i, r in retired))

    # record: the Ticket's incident record, with the Router's summary

    def _prepare_record(self, effect, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        return self.records.summarize(ticket, now_ms) if self.records else ""

    def _apply_record(self, effect, summary, now_ms):
        ticket = self._ticket(effect.payload["ticket_id"])
        self.store.put("incident", ticket.id, incident_record(ticket, summary))
        self.log(f"  {clock(now_ms)} {ticket.id} recorded" + (f": {summary}" if summary else ""))
        why = worth_learning(ticket, self.experience_verify) if self.experience is not None else ""
        if why:
            self.effects.add("learn", {"ticket_id": ticket.id, "why": why}, now_ms)

    # -- the record ---------------------------------------------------------------------------------------------------

    def record(self, event_id=None):
        """What happened, for scoring; with `event_id`, only that recorded event's part of a stream."""
        tickets = []
        for t in self.tickets:
            if event_id and t.event_id != event_id:
                continue
            d = asdict(t)
            d["alerts"] = [{"id": a.id, "time_ms": a.time_ms, "service": a.service, "title": a.title}
                           for a in t.alerts]
            d["inputs"] = [{"id": a.id, "time_ms": a.time_ms, "author": a.author, "text": a.text} for a in t.inputs]
            d.pop("recovered_ms")
            d["recovered"] = sorted(t.recovered)
            d["diagnosis"], d["agreed"] = t.diagnosis, t.agreed
            tickets.append(d)
        mine = (lambda s: s.startswith(event_id + "/")) if event_id else (lambda s: True)  # noqa: E731
        decisions = [d for d in self.decisions if mine(d.trigger_ids[0])]
        outcomes = {}
        for d in decisions:
            outcomes[d.outcome] = outcomes.get(d.outcome, 0) + 1
        source = self.source.replay(event_id) if event_id else self.source
        incidents = [d for _, d in self.store.rows("incident") if not event_id or d["event_id"] == event_id]
        return {"event_id": event_id or self.source.event_id, "policy": asdict(self.policy),
                "window_start_ms": source.window_start_ms, "window_end_ms": source.window_end_ms,
                "decisions": [asdict(d) for d in decisions if d.by != "gate"],
                "outcomes": outcomes, "tickets": tickets, "incidents": incidents,
                "messages": sum(len(t["messages"]) for t in tickets)}
