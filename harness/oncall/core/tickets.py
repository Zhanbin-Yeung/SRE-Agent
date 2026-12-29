"""A Ticket's lifecycle (docs/001-domain.md, 003-execution.md), adapted to incidents:

    open      an accept opens it on a batch of alerts under an inferred Mandate; or a person's request opens it
              under an explicit Mandate, with the window they asked about
    Inputs    while an alert Ticket is open, every alert the Gate admits is delivered to it without Eval (one
              fault at a time: what fires while it is open is its fault spreading, so two alert Tickets are never
              open together); a person's message the Router routes to it is too. An
              Assignment that was dispatched before an Input arrived does not see it, so the Ticket may run again
              (`owed`). A person's message is also what releases a blocked or failed Ticket (docs/003): it is an
              Input, so the Ticket runs again
    Report    a worker gives an answer, the Ticket draws the conclusion. A worker answers on partial data and
              cannot know whether another run will agree, so a Report is evidence and the Ticket holds one
              conclusion: `preliminary` when one run named it, `agreed` when two did (the same service and the
              same fault type: what the person is told). Agreement is two runs saying the same thing, not
              proof. One Report that names something else does not move the conclusion: it
              is a dissent, and the Ticket owes a third opinion; of the three (the conclusion, the dissent, the
              third) two that agree stand, and if all differ the latest stands as preliminary and nothing more
              runs by itself. A revision withdraws a proposed action not yet run (engine)
    Tickets   a Ticket's conclusion is compared with the ended Tickets' (`relation`): one that matches a Ticket
              already ended is marked as its continuation, or as the same place failing again when it began at
              another time. An ended Ticket is never reopened
    Workers   the local worker is the main line: it diagnoses at opening, asked about the Ticket's first alert,
              and when alerts new to the Ticket arrive, asked about the latest of them (`_entry`: where the fault
              has spread to); the window always starts at the Ticket's first alert and only grows, the telemetry
              reaching up to the run's dispatch. A first claim is a preliminary conclusion; it is agreed when a
              later run, brought by new alerts, names it again: a check on new information, not the same
              question asked twice. Once agreed, only an alert from a service the Ticket had no alert from brings
              another run (`_news`): the rest is the fault spreading where it already showed (on the student's
              validation replay the runs after an agreement changed no conclusion but once turned a right one
              wrong), while a new service may be what a Ticket opened on something else has not looked at yet
              (a Ticket opened on noise is still open when a fault begins). Without such alerts the Ticket waits
              (for alerts, a person, or the recovery). The session worker, which keeps a conversation per
              Ticket and reads the investigation notes, is the fallback for what a fresh run cannot do: the
              third opinion on a dissent, and a person's message to the Ticket (a question about the incident,
              information, a doubt). It runs once and the next alerts go to the local worker again; its Report
              counts as any other. `owed` says which run a Ticket owes, if any. A run that found nothing or
              broke owes nothing: the Ticket waits for Inputs or a person. A conclusion does not end the Ticket
              (the prototype's rule for work without a pull request): the incident is the pull request here,
              still open until its alerts recover
    Actions   an action taken on the conclusion (executors/mitigate.py) is the one check of it that does not come
              from another run: `outcome` on the conclusion records whether the alerts recovered within the
              action's settle time (`recovered`) or not (`not_recovered`). Recovery after the action is evidence
              for the diagnosis, not proof (a fault can end by itself). An action that did not show leaves the
              agreement standing as what the runs said, and the Ticket owes a local run on an alert still
              firing; what that run names goes through the same rules as any Report
    ended     every alert the Ticket subscribed to has a RECOVERED record later than its latest OCCURRED one (an
              alert that recovers and fires again is firing). Alerts never resume an ended Ticket;
              later alerts go to Eval, which sees the ended Ticket's incident record. A Ticket opened on a
              person's request has no alerts to recover: it ends when a run answers (the prototype's rule for
              work without a pull request: a result ends the Ticket); a run that finds nothing leaves it open,
              waiting for the person
    stopped   a person stopped it (docs/001: "A Ticket a person stopped receives nothing"); also how a person says
              an incident was noise, which is kept as feedback for the Policy. A run still going then ends as
              `dropped` when its Report arrives, as does a run a restart cut off: nobody waits for it
    handed    a person took it over (ours; not the prototype's stop): the harness runs nothing and proposes nothing
              on it, but keeps its subscription, reports the recovery and ends it like any other; a hand-back
              resumes the work. What a person asks to be told ("tell me when it recovers / once two runs agree") is an
              ask on the Ticket, fulfilled by code when the event happens and put to the Router to say; it does
              not live in the conversation, where later alerts would push it out.
"""
import re

from .model import NOISE, Assignment, Mandate, Report, Ticket, clock

DIAGNOSING = ("diagnose", "third_opinion", "review")   # the runs asked for a root cause (a person's task may too)
# How a conclusion was reached, as the person reads it: one run named it; two runs named it with no disagreement
# between them; a disagreement was settled by one more look (a third opinion, or the review when the Ticket ended);
# three runs, three answers. Every one is a judgement: what verifies one is outside the runs (an action that showed,
# a person), and is said apart from it.
BASIS_ZH = {"one": "初步判断", "agreed": "复查一致", "reviewed": "经复核", "unsettled": "尚无定论"}


def basis_zh(conclusion):
    return BASIS_ZH.get((conclusion or {}).get("basis") or ("agreed" if (conclusion or {}).get("state") == "agreed"
                                                           else "one"), "初步判断")


def service_name(component):
    """A reported component as a service name: strips an entity prefix (service:, pod:otel-demo/), a Kubernetes pod
    hash (valkey-cart-6c87b7897d-kphs9) or a replica suffix (cart-0), so two claims of one root cause compare equal."""
    n = re.sub(r"^(service|pod|node|deployment):(?:[^/]+/)?", "", str(component).strip()).lower()
    n = re.sub(r"-[0-9a-f]{5,10}-[a-z0-9]{5}$", "", n)
    return re.sub(r"-\d+$", "", n)


def _new_id(tickets):
    return f"t{len(tickets) + 1:03d}"


def open_ticket(tickets, batch, policy, decision, event_id=""):
    """A Ticket on a batch of alerts, under an inferred Mandate."""
    mandate = Mandate("inferred", decision.rule_id, tuple(t.id for t in batch))
    ticket = Ticket(id=_new_id(tickets), mandate=mandate, opened_ms=batch[0].time_ms, event_id=event_id,
                    alerts=list(batch))
    tickets.append(ticket)
    decision.ticket_id = ticket.id
    return ticket


def open_request(tickets, trigger, policy, window, now_ms, event_id=""):
    """A Ticket on a person's request, under an explicit Mandate: no rule needed, the person asked."""
    mandate = Mandate("explicit", "", (trigger.id,))
    ticket = Ticket(id=_new_id(tickets), mandate=mandate, opened_ms=now_ms, event_id=event_id,
                    request=trigger.text, window=tuple(window), inputs=[trigger])
    tickets.append(ticket)
    return ticket


def deliver(ticket, triggers):
    """Inputs: OCCURRED alerts fanned out to an open Ticket."""
    ticket.alerts.extend(triggers)


def deliver_message(ticket, trigger):
    """Inputs: a person's message the Router routed to the Ticket."""
    ticket.inputs.append(trigger)


def recovered(ticket, trigger):
    """Context: the RECOVERED record of an alert the Ticket subscribed to."""
    ticket.recovered_ms[trigger.alert] = max(ticket.recovered_ms.get(trigger.alert, 0), trigger.time_ms)


def new_alerts(ticket, run):
    """The alerts that arrived after `run` was dispatched and that the Ticket did not hold then. An alert that fired
    again (it recovered, or flaps) is not new: another run on it would be asked what was already asked."""
    seen = run.inputs - run.messages
    known = {a.alert for a in ticket.alerts[:seen]}
    return [a for a in ticket.alerts[seen:] if a.alert not in known]


def _news(ticket, run):
    """The new alerts that bring another run after `run`: all of them while the conclusion is not agreed; once it
    is, only those from a service the Ticket had no alert from when `run` was dispatched."""
    new = new_alerts(ticket, run)
    if not ticket.agreed:
        return new
    known = {a.service for a in ticket.alerts[:run.inputs - run.messages]}
    return [a for a in new if a.service not in known]


def _entry(ticket, task):
    """The alert a diagnosing run is asked about. The opening run: the Ticket's first. A run that new alerts brought:
    the latest of them (where the fault has spread to; of a batch, one on a service the Ticket had no alert from
    first). After an action that did not show: an alert still firing (what is still wrong). A third opinion, with
    nothing new: the alert the dissenting run was asked about, not the first (the session worker's conversation
    opens on that question too, before the notes with both claims). Asked about the first, it repeats the first
    run's question, which in a Ticket opened on noise that the fault then reached predates the fault; the local
    worker, giving the third opinion where there is no session worker (the replays), then outvoted the run that
    saw it. Whichever it is, the question's window starts at the Ticket's first alert and only grows
    (executors/rca_agent.py)."""
    if task not in DIAGNOSING or not ticket.alerts:
        return ""
    diagnosing = [a for a in ticket.assignments if a.task == "diagnose"]
    news = _news(ticket, diagnosing[-1]) if diagnosing else []
    if news:
        latest = [a for a in news if a.time_ms == max(x.time_ms for x in news)]
        seen = diagnosing[-1].inputs - diagnosing[-1].messages
        known = {a.service for a in ticket.alerts[:seen]}
        return next((a for a in latest if a.service not in known), latest[0]).id
    firing = [a for a in ticket.alerts if a.alert not in ticket.recovered]
    if not_shown(ticket) and firing:
        return firing[0].id
    if task in ("third_opinion", "review") and diagnosing and diagnosing[-1].entry:
        return diagnosing[-1].entry
    return ticket.alerts[0].id


def dispatch(ticket, now_ms, worker="local", task="diagnose"):
    """A new Assignment; the caller starts the worker's run."""
    assignment = Assignment(len(ticket.assignments) + 1, now_ms, inputs=ticket.input_count, worker=worker, task=task,
                            messages=len(ticket.inputs), entry=_entry(ticket, task))
    ticket.assignments.append(assignment)
    return assignment


def _named(assignment, report):
    return {"component": report.root_causes[0]["component"],
            "fault_type": report.labels[0] if report.labels else "",
            "began_ms": report.root_causes[0].get("began_ms"), "by": [assignment.number]}


def same(a, b):
    """Two claims name one root cause: the same service, the same fault type."""
    return service_name(a["component"]) == service_name(b["component"]) and a["fault_type"] == b["fault_type"]


def _added(ticket, earlier, later):
    """What the run that agreed looked at beyond the run it agreed with: kept with the agreement, so that how much
    a second opinion adds can be counted rather than assumed."""
    first, second = ticket.assignments[earlier - 1], ticket.assignments[later - 1]
    before = {s for a in ticket.assignments[:later - 1] if a.report is not None for s in a.report.examined}
    return {"by": [earlier, later], "worker": second.worker,
            "examined_new": sorted(set(second.report.examined) - before),
            "evidence_new": sum(e not in first.report.evidence for e in second.report.evidence),
            "minutes_later": round((second.dispatched_ms - first.dispatched_ms) / 60000, 1)}


def receive(ticket, assignment, report, now_ms):
    """The Assignment's Report arrives. The Ticket sets its status and draws its conclusion; returns what changed for
    a person, if anything: `preliminary` (a first claim), `agreed` (a second run named it too), `revised` (the
    conclusion was replaced), `stalled` (the run found nothing or broke, and the one before did not), `answer` (a
    plain answer to the person's question), or None (nothing a person has not been told). A run on a person's
    message always tells them its outcome: `checked` when its claim left the conclusion where it was (it named
    it again, or is a dissent now awaiting a third opinion). A run that chose an action (task `mitigate`) is not
    evidence about the root cause: it draws nothing (the Engine makes its proposal); one that found the
    conclusion wrong and submitted a root cause instead is a claim like any other."""
    if assignment.task == "mitigate" and not report.root_causes:      # a claim instead of a choice is a claim
        assignment.report, assignment.ended_ms = report, now_ms
        report.status = "proposal" if report.action and not report.end_reason.startswith("error") else "failed"
        return None
    change = _conclude(ticket, assignment, report, now_ms)
    if change is None and assignment.task == "person":
        return "checked" if report.status == "claim" else "stalled"
    return change


def _conclude(ticket, assignment, report, now_ms):
    before = next((a.report.status for a in reversed(ticket.assignments) if a is not assignment and a.report
                   is not None and a.task != "mitigate" and a.report.status != "dropped"), "")
    assignment.report, assignment.ended_ms = report, now_ms
    if report.end_reason.startswith("error"):
        report.status = "failed"
    elif report.root_causes:
        report.status = "claim"
    elif report.text:
        report.status = "answer"
    else:
        report.status = "blocked"
    if report.status in ("failed", "blocked"):
        return "stalled" if before not in ("failed", "blocked") else None
    if report.status == "answer":
        return "answer"
    claim, held = _named(assignment, report), ticket.conclusion
    if not held:
        ticket.conclusion = claim | {"state": "preliminary", "since_ms": now_ms, "basis": "one"}
        return "preliminary"
    if same(claim, held):
        held["by"].append(assignment.number)
        held.pop("unsettled", None)
        if held.get("began_ms") is None:
            held["began_ms"] = claim["began_ms"]
        settled = bool(ticket.dissent)                # a disagreement was there, and this look settled it
        ticket.dissent = {}
        if settled:
            held["basis"] = "reviewed"
        if held["state"] == "preliminary":
            held |= {"state": "agreed", "since_ms": now_ms, "basis": "reviewed" if settled else "agreed",
                     "second_opinion": _added(ticket, held["by"][-2], assignment.number)}
            return "agreed"
        return None
    if not ticket.dissent:
        ticket.dissent = claim | {"since_ms": now_ms}
        return None
    dissent, ticket.dissent = ticket.dissent, {}
    ticket.replaced.append(held | {"replaced_ms": now_ms})
    if same(claim, dissent):
        by = dissent["by"] + [assignment.number]
        ticket.conclusion = {"component": dissent["component"], "fault_type": dissent["fault_type"],
                             "began_ms": dissent.get("began_ms") or claim["began_ms"], "by": by,
                             "state": "agreed", "since_ms": now_ms, "basis": "reviewed",
                             "second_opinion": _added(ticket, by[-2], by[-1])}
    else:       # three runs, three answers: the latest saw the most data; it stands, and says so
        ticket.conclusion = claim | {"state": "preliminary", "since_ms": now_ms, "unsettled": True,
                                     "basis": "unsettled"}
    return "revised"


def unchecked(ticket):
    """Whether the Ticket's conclusion is one no second look settled and nothing outside the runs verified: one run
    named it, a disagreement awaits its third opinion, or three runs gave three answers; an action on it that showed
    verifies it."""
    held = ticket.conclusion
    if not held or (held.get("outcome") or {}).get("state") == "recovered":
        return False
    return bool(ticket.dissent) or held.get("basis") in ("one", "unsettled") or (
        "basis" not in held and held["state"] == "preliminary")


def review(ticket, assignment, report, now_ms):
    """The review of an ended Ticket's unchecked conclusion arrives (task `review`): the one more look that settles
    it, like a third opinion. Naming the conclusion, it stands; naming the dissent, the dissent stands; naming
    anything else (noise included), that is the conclusion now, as what the last and fullest look found. Every one
    is `reviewed`. Returns `revised` when the conclusion changed, else None; a review that names nothing changes
    nothing."""
    assignment.report, assignment.ended_ms = report, now_ms
    report.status = ("failed" if report.end_reason.startswith("error") else "claim" if report.root_causes
                     else "blocked")
    if report.status != "claim" or not ticket.conclusion:
        return None
    claim, held, dissent = _named(assignment, report), ticket.conclusion, ticket.dissent
    ticket.dissent = {}
    if same(claim, held):
        held["by"].append(assignment.number)
        held.pop("unsettled", None)
        held |= {"basis": "reviewed"} | ({"state": "agreed", "since_ms": now_ms} if held["state"] == "preliminary"
                                         else {})
        return None
    ticket.replaced.append(held | {"replaced_ms": now_ms})
    if dissent and same(claim, dissent):
        ticket.conclusion = dissent | {"by": dissent["by"] + [assignment.number], "state": "agreed",
                                       "since_ms": now_ms, "basis": "reviewed"}
    else:
        ticket.conclusion = claim | {"state": "preliminary", "since_ms": now_ms, "basis": "reviewed"}
    return "revised"


SAME_ONSET_MS = 5 * 60_000   # two runs' estimates of when one fault began differ by less than this: the runs of one
                             # Ticket that name its conclusion never differed by more on the validation events


def relation(held, other):
    """How one Ticket's conclusion stands to an ended Ticket's. A fault whose alerts all recovered and then fired
    again opens a second Ticket, and one place may fail twice:

        same_fault   the same service, the same fault type, and it began at the same time (a continuation)
        again        the same service and type, but it began at another time: it happened again
        same_place   the same service and type; one of them does not say when it began
        ''           something else
    """
    if not held or not other or not same(held, other):
        return ""
    a, b = held.get("began_ms"), other.get("began_ms")
    if a is None or b is None:
        return "same_place"
    return "same_fault" if abs(a - b) <= SAME_ONSET_MS else "again"


def outcome(ticket, action, state, now_ms):
    """What an action's result says about the conclusion it was taken on: `recovered` (the alerts recovered within
    its settle time) or `not_recovered`. Written on that conclusion, the present one or, when the runs have since
    replaced it, the replaced one (evidence for or against it either way)."""
    rests_on = service_name(action.get("rests_on", ""))
    held = ticket.conclusion if rests_on == service_name(ticket.diagnosis) else \
        next((c for c in reversed(ticket.replaced) if service_name(c["component"]) == rests_on), None)
    if held is not None:
        held["outcome"] = {"state": state, "action": action["kind"], "time_ms": now_ms,
                           "minutes": round((now_ms - action["time_ms"]) / 60000, 1)}


def not_shown(ticket):
    """The action on the present conclusion that ran and did not show, while no diagnosing run has looked since."""
    judged = [a for a in ticket.actions if a.get("checked_ms") and a.get("effective") is False
              and service_name(a.get("rests_on", "")) == service_name(ticket.diagnosis)]
    if not judged or any(a.task in DIAGNOSING and a.dispatched_ms >= judged[-1]["checked_ms"]
                         for a in ticket.assignments):
        return None
    return judged[-1]


def lapsed(ticket):
    """The prediction of a noise conclusion, that the alerts recover on their own, failed while the conclusion is
    still noise, and no diagnosing run has looked since."""
    e = ticket.expect
    if e.get("what") != "noise" or e.get("state") != "failed" or service_name(ticket.diagnosis) != NOISE:
        return None
    if any(a.task in DIAGNOSING and a.dispatched_ms >= e["checked_ms"] for a in ticket.assignments):
        return None
    return e


def owed(ticket):
    """The run the Ticket owes, as (worker, task), or None; nothing while a run is going or a person handles it.

        a person's message since the last run      the session worker takes it (task `person`)
        a dissent                                   the session worker gives the third opinion
        alerts new to the Ticket since the last     the local worker diagnoses with them (an alert firing
        diagnosing run (`_news`: once the           again is not new)
        conclusion is agreed, only those from a
        service the Ticket had no alert from)
        an action that did not show                 the local worker diagnoses an alert still firing
        a noise conclusion whose alerts did not     the same: the prediction failed, so the next look
        recover on their own in time

    A run that found nothing or broke owes no run by itself, and neither does a conclusion three runs split on."""
    if ticket.state != "open" or ticket.handler or ticket.running or not ticket.assignments:
        return None
    last = ticket.assignments[-1]
    if len(ticket.inputs) > last.messages:
        return "session", "person"
    diagnosing = [a for a in ticket.assignments if a.task in DIAGNOSING]
    if (diagnosing and _news(ticket, diagnosing[-1])) or not_shown(ticket) or lapsed(ticket):
        return ("session", "third_opinion") if ticket.dissent else ("local", "diagnose")
    if last.report.status in ("blocked", "failed"):
        return None
    if ticket.dissent:
        return "session", "third_opinion"
    return None


def notes(ticket):
    """The investigation so far, as structured notes rather than a summary: the conclusion with the evidence of the
    run that last named it, a dissent awaiting a third opinion, the other claims that named something else, the
    services the runs looked at (and which of those no run named: looked at, nothing to name), what the session
    worker answered, what the person added, the action proposed and the actions taken, and what the Ticket still
    owes. Built from the Reports alone; the full
    episodes stay on disk (Report.transcript). What the person at the window, the Router, the session worker and the
    incident record read instead of the episodes."""
    claims = [(a.number, a.report) for a in ticket.assignments if a.report is not None and a.report.component]
    held, backing = ticket.conclusion, ticket.backing
    examined = sorted({s for a in ticket.assignments if a.report is not None for s in a.report.examined})
    named = {service_name(r.component) for _, r in claims}
    last = ticket.reports[-1] if ticket.reports else None
    owes = owed(ticket)
    if ticket.state != "open":
        owes = ""
    elif ticket.handler:
        owes = f"nothing from the harness: {ticket.handler} handles it (hand it back to resume)"
    elif ticket.running:
        owes = "a run is in progress"
    elif owes:
        owes = {"person": "an answer to the person's message", "third_opinion": "a third opinion: two runs disagree",
                "diagnose": "a run on an alert still firing: the action did not show" if not_shown(ticket)
                else "a run on an alert still firing: the alerts were expected to recover on their own (noise) "
                     "and did not" if lapsed(ticket)
                else "a run on the new alerts"}[owes[1]]
    elif last is not None and last.status in ("blocked", "failed"):
        owes = "the person's message (the last run found nothing or broke)"
    elif ticket.proposal.get("state") == "proposed":
        owes = "the person's approval of the proposed action"
    elif ticket.expect.get("state") == "pending":
        owes = (f"the alerts recovering on their own by {clock(ticket.expect['due_ms'])} UTC, as "
                + ("the noise conclusion predicts" if ticket.expect["what"] == "noise" else "the choice of no action "
                   "predicts") + "; if they do not, " + ("another run looks" if ticket.expect["what"] == "noise"
                                                        else "the action is chosen again"))
    elif ticket.proposal.get("state") == "ineffective":
        owes = "the person's judgement (the action ran but the alerts did not recover in time)"
    elif held and held["state"] == "preliminary" and ticket.alerts:
        owes = "new alerts: a run on them checks the preliminary claim"
    elif ticket.alerts:
        owes = "the alerts recovering (an alert from a service with no alert yet would bring another run)"
    else:
        owes = "an answer"
    was = {n: c["state"] for c in ticket.replaced for n in c["by"]}
    return {"claim": ({"assignment": held["by"][-1], "component": held["component"], "fault_type": held["fault_type"],
                       "reason": backing.root_causes[0]["reason"], "state": held["state"],
                       "basis": basis_zh(held),
                       "named_by_assignments": list(held["by"]), "unsettled": bool(held.get("unsettled")),
                       "outcome": held.get("outcome", {}).get("state", "")}
                      if held else None),
            "evidence": list(backing.evidence) if held else [],
            "dissent": ({"assignment": ticket.dissent["by"][0], "component": ticket.dissent["component"],
                         "fault_type": ticket.dissent["fault_type"],
                         "reason": ticket.assignments[ticket.dissent["by"][0] - 1].report.root_causes[0]["reason"]}
                        if ticket.dissent else None),
            "earlier_claims": [{"assignment": n, "component": r.component,
                                "fault_type": r.labels[0] if r.labels else "", "was": was.get(n, "")}
                               for n, r in claims
                               if held and service_name(r.component) != service_name(held["component"])
                               and not (ticket.dissent and n in ticket.dissent["by"])],
            "examined": examined, "examined_not_named": [s for s in examined if s not in named],
            "answers": [{"assignment": a.number, "text": a.report.text} for a in ticket.assignments
                        if a.report is not None and a.report.text],
            "person": [{"time_ms": m.time_ms, "author": m.author, "text": m.text} for m in ticket.inputs],
            "handler": ticket.handler,
            "asks": [{"when": a["when"], "author": a["author"], "text": a["text"], "done": a["done_ms"] is not None}
                     for a in ticket.asks],
            "related": dict(ticket.related),
            "proposal": ({k: ticket.proposal.get(k, "") for k in ("description", "state", "risk", "undo", "why")}
                         if ticket.proposal else None),
            "actions": [{"time_ms": a["time_ms"], "what": a["description"], "rehearsal": a["rehearsal"],
                         "ok": a["ok"], "effective": a.get("effective"), "standing": bool(a.get("standing")),
                         "undone": bool(a.get("undone_ms"))} for a in ticket.actions],
            "owes": owes}


def answered(ticket, report):
    """A request Ticket's work is done when a run gives an answer."""
    return bool(ticket.request) and not ticket.alerts and bool(report.root_causes or report.text)


def take_over(ticket, author):
    """A person handles the Ticket from now on."""
    ticket.handler = author


def hand_back(ticket):
    """The person hands the Ticket back; the caller runs it again if it owes a run."""
    ticket.handler = ""


ASK_WHEN = ("recovered", "agreed")


def ask(ticket, trigger, when):
    """What the person asked to be told, bound to the Ticket."""
    ticket.asks.append({"time_ms": trigger.time_ms, "author": trigger.author, "when": when, "text": trigger.text,
                        "done_ms": None})


def fulfil(ticket, when, now_ms):
    """The event a person asked to be told about happened: those asks are done; returns them."""
    due = [a for a in ticket.asks if a["when"] == when and a["done_ms"] is None]
    for a in due:
        a["done_ms"] = now_ms
    return due


def drop_run(assignment, reason, now_ms):
    """The Assignment's run is not waited for any more (the host restarted, the Ticket was stopped)."""
    assignment.report, assignment.ended_ms = Report(status="dropped", end_reason=reason), now_ms


def stop(ticket, now_ms, reason):
    """A person stopped the Ticket: it receives nothing from now on."""
    ticket.end(now_ms, reason, state="stopped")
