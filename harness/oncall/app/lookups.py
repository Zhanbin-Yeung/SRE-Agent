"""What the Router and the session worker may read of the harness's own records: one `read` tool over resource
paths (the prototype's `orchestrator_read`, docs/007: both roles read through it, each within its own scope). Every
resource is a query over the Store, run by code. Nothing here reads telemetry: the worker has its diagnosis tools for
that, and the Router never reads it.

    tickets                       the open Tickets, then the last ended ones
    ticket/<id>                   one Ticket: what it opened under, its alerts, its runs, actions and whether they
                                  showed, the proposal, the messages sent, what the person said, a false-alarm mark
    ticket/<id>/runs              every run's claim, reason and the evidence lines it cited
    ticket/<id>/run/<n>/steps     what run n did: its tool calls and the start of each output
    ticket/<id>/messages          what the person said about the Ticket, each with the chat around it
    incidents?service=&minutes=&limit=   past incidents; by `minutes`, every one that ended in that window
    incident/<id>                 one past incident's record: the card, its timeline, the investigation as it ended
                                  (conclusion, evidence, conclusions replaced) and the actions with what they showed
    runbook?service=&fault=       the runbook as a reference for a diagnosis (executors/runbook.reference): each
                                  action, what it would do there or why it cannot, its risk, its way back, how soon it
                                  should show, how the kind of fault is repaired by hand; a session worker's default
                                  is its Ticket's conclusion
    alerts?minutes=&service=      the alerts of a window and what became of each (its Ticket, ignored by the Router
                                  with the reason, dropped by the Gate with the reason), also those the Gate dropped
    lessons                       the session worker's lessons from earlier incidents (app/experience.py), one line
                                  each: the symptoms, the root causes confused, the conclusion and what verified it
    lesson/<id>                   one lesson in full: what told the root causes apart, the action and what it showed

The Router reads the records; a session worker reads its own Ticket's, the ended Tickets' and incidents' (it chooses
the action on its Ticket's conclusion, and what was done on an earlier incident like it and whether it showed is
what that choice needs), the runbook and the lessons (scope, WORKER_READ); never another open Ticket. The
lessons are read when the worker decides to, not put in front of it: which earlier incident is like this one is a
judgement on the symptoms, and a key fixed in code (the services a dissent named) brought lessons about other faults,
since the services wrongly blamed are the same few on many incidents. What the Router can recall of the past
is what these return, since it keeps no conversation for its judgements and the chat window is cut when long; one
tool with paths rather than a tool per question, so a new kind of record is a new path, not a new tool.
"""
from urllib.parse import parse_qsl

from ..core.model import stamp, utc
from .incidents import action_card, incident_card

BATCHES = 20            # alert batches listed one by one; earlier ones are counted
NEAR = 4                # chat lines shown before and after a person's message
STEP_CHARS = 400        # of a tool output, on a run's steps

READ = {"type": "function", "function": {
    "name": "read",
    "description": "Read the harness's records by path. tickets: the open Tickets, then the last ended. ticket/<id>: "
                   "one Ticket in full (opened under, alerts, runs, actions taken and whether they showed, the "
                   "proposal, messages sent, what the person said, false-alarm mark). ticket/<id>/runs: each run's "
                   "claim, reason and cited evidence. ticket/<id>/run/<n>/steps: run n's tool calls and outputs. "
                   "ticket/<id>/messages: the person's messages about it, with the chat around each. "
                   "incidents?service=&minutes=&limit=: past incidents (minutes: all that ended in the window). "
                   "alerts?minutes=&service=: alerts of a window and what became of each.",
    "parameters": {"type": "object", "properties": {"resource": {"type": "string"}}, "required": ["resource"]}}}
TOOLS = [READ]
WORKER_READ = {"type": "function", "function": {
    "name": "read",
    "description": "Read this incident's records, earlier incidents' and the runbook by path. ticket/<id>: this "
                   "incident in full (alerts, runs, actions and whether they showed, the proposal, messages sent, "
                   "what the person said). ticket/<id>/runs: each run's claim, reason and cited evidence. "
                   "ticket/<id>/run/<n>/steps: run n's tool calls and outputs. ticket/<id>/messages: the person's "
                   "messages, with the chat around each. The same paths read an ended incident's Ticket. "
                   "incidents?service=&limit=: ended incidents, newest first (diagnosis, evidence, actions and whether "
                   "they showed); incident/<id>: one in full, with its timeline. runbook: the actions that can act on "
                   "this incident's conclusion, each with what it would do, its risk, how it is undone and how soon it "
                   "should show, and how this kind of fault is repaired by hand (runbook?service=&fault= for another "
                   "diagnosis). lessons: what earlier incidents in this system showed about telling look-alike root "
                   "causes or repairs apart, one line each; lesson/<id>: one in full, with the check that told them "
                   "apart. An earlier incident or a lesson is a hint to check against the data now, not an answer.",
    "parameters": {"type": "object", "properties": {"resource": {"type": "string"}}, "required": ["resource"]}}}


class Lookups:
    def __init__(self, store, tickets, scope=None):
        """`scope`: a Ticket id the reader is limited to (a session worker), or None (the Router)."""
        self.store, self.tickets, self.scope = store, tickets, scope

    def run(self, name, args, now_ms):
        if name != "read":
            return {"error": f"no such tool: {name}"}
        return self.read(str(args.get("resource", "")), now_ms)

    def read(self, resource, now_ms):
        path, _, query = resource.strip().strip("/").partition("?")
        q = dict(parse_qsl(query))
        parts = path.split("/")
        lessons = parts[0] in ("lessons", "lesson")
        if self.scope and not (lessons or parts[0] in ("runbook", "incidents", "incident")
                               or (parts[0] == "ticket" and len(parts) > 1 and self._readable(parts[1]))):
            return {"error": f"outside what this worker reads: ticket/{self.scope} (and /runs, /run/<n>/steps, "
                             f"/messages), an ended Ticket's same paths, incidents, incident/<id>, runbook, lessons "
                             f"or lesson/<id>"}
        if lessons and not self.scope:
            return {"error": "the lessons are the session worker's"}
        try:
            if parts == ["lessons"]:
                return self._lessons()
            if parts[0] == "lesson" and len(parts) == 2:
                return self._lesson(parts[1])
            if parts == ["tickets"]:
                return self._tickets(now_ms)
            if parts[0] == "ticket" and len(parts) == 2:
                return self._ticket(now_ms, parts[1])
            if parts[0] == "ticket" and len(parts) == 3 and parts[2] == "runs":
                return self._evidence(now_ms, parts[1])
            if parts[0] == "ticket" and len(parts) == 5 and parts[2] == "run" and parts[4] == "steps":
                return self._steps(parts[1], int(parts[3]))
            if parts[0] == "ticket" and len(parts) == 3 and parts[2] == "messages":
                return self._messages(parts[1])
            if parts == ["incidents"]:
                return self._incidents(now_ms, q.get("service", ""), int(q.get("limit") or 5), q.get("minutes"))
            if parts[0] == "incident" and len(parts) == 2:
                return self._incident(now_ms, parts[1])
            if parts == ["runbook"]:
                return self._runbook(q.get("service", ""), q.get("fault", ""))
            if parts == ["alerts"]:
                return self._alerts(now_ms, int(q.get("minutes") or 60), q.get("service", ""))
        except (TypeError, ValueError) as exc:
            return {"error": f"{resource}: {exc}"}
        return {"error": f"no such resource: {resource}", "resources": ["tickets", "ticket/<id>", "ticket/<id>/runs",
                "ticket/<id>/run/<n>/steps", "ticket/<id>/messages", "incidents?service=&minutes=&limit=",
                "incident/<id>", "runbook?service=&fault=", "alerts?minutes=&service="]}

    def _readable(self, ticket_id):
        """A session worker reads its own Ticket and the ended ones, never another open Ticket."""
        t = self._ticket_obj(ticket_id)
        return ticket_id == self.scope or (t is not None and t.state != "open")

    def _runbook(self, service, fault):
        from ..executors.runbook import reference
        if not service and self.scope:
            held = (self._ticket_obj(self.scope) or type("T", (), {"conclusion": {}})).conclusion
            service, fault = held.get("component", ""), fault or held.get("fault_type", "")
        if not service:
            return {"error": "no conclusion to act on: give runbook?service=<service>&fault=<fault type>"}
        return reference(service, fault)

    def _incident(self, now_ms, id):
        d = self.store.get("incident", id)
        if d is None:
            return {"error": f"no incident record {id}: read incidents for the list (a Ticket gets one when it ends)"}
        return incident_card(d, now_ms) | {
            "end_reason": d["end_reason"], "minutes": d["minutes"], "alerts_by_rule": d["alerts_by_rule"],
            "replaced": [f"{c['component']} ({c.get('fault_type', '')})" for c in d.get("replaced", [])],
            "investigation": d.get("investigation", {}),
            "proposal": {k: (d.get("proposal") or {}).get(k, "") for k in ("description", "state", "why")},
            "timeline": [f"{utc(x['time_ms'])} {x['what']}" for x in d["timeline"]],
            "runs": f"ticket/{id}/runs and ticket/{id}/run/<n>/steps, while the harness still holds it"}

    def _active_lessons(self):
        return sorted((d for _, d in self.store.rows("experience") if d.get("status") == "active"),
                      key=lambda d: -d.get("time_ms", 0))

    @staticmethod
    def _confused(d):
        return " vs ".join(f"{c} ({t})" for c, t in d["claims"]) if d.get("claims") else " vs ".join(d["confused"])

    def _lessons(self):
        rows = self._active_lessons()
        if not rows:
            return {"lessons": [], "note": "no lessons kept yet"}
        from .experience import repairs_line
        return {"lessons": [{"id": d["id"], "symptoms": d["symptoms"], "confused": self._confused(d)}
                            | ({"repairs": repairs_line(d)} if d.get("repairs") else {})
                            | {"concluded": f"{d['conclusion']['component']} ({d['conclusion']['fault_type']})",
                               "verified": d.get("why", "")} for d in rows]}

    def _lesson(self, id):
        d = next((d for d in self._active_lessons() if d["id"] == id), None)
        if d is None:
            return {"error": f"no active lesson {id}: read lessons for the list"}
        after = {"recovered": "the alerts recovered after it", "not_recovered": "it did not show"}.get(d["outcome"], "")
        from .experience import repairs_line
        return {"id": d["id"], "symptoms": d["symptoms"], "services_that_alerted": d["services"],
                "confused": self._confused(d), "telling_apart": d["telling_apart"],
                "concluded": f"{d['conclusion']['component']} ({d['conclusion']['fault_type']}, "
                             f"{d['conclusion']['state']})", "verified": d.get("why", ""),
                "action": (f"{d['action']} ({after})" if after else d["action"]) or "none",
                **({"repairs": repairs_line(d)} if d.get("repairs") else {})}

    def _tickets(self, now_ms):
        from .prompts import ticket_card
        opened = [ticket_card(t, now_ms) for t in self.tickets if t.state == "open"]
        ended = sorted((t for t in self.tickets if t.state != "open" and t.ended_ms), key=lambda t: -t.ended_ms)
        return {"open": opened, "ended": [ticket_card(t, now_ms) for t in ended[:10]]}

    def _steps(self, ticket_id, number):
        import json
        t = self._ticket_obj(ticket_id)
        a = t.assignments[number - 1] if t is not None and 0 < number <= len(t.assignments) else None
        if a is None or a.report is None or not a.report.transcript:
            return {"steps": [], "note": "no recorded steps for this run"}
        messages = json.loads(open(a.report.transcript).read()).get("messages", [])
        out, pending = [], {}
        for m in messages:
            for c in m.get("tool_calls") or []:
                pending[c["id"]] = {"tool": c["function"]["name"], "arguments": c["function"]["arguments"]}
            if m.get("role") == "tool" and m.get("tool_call_id") in pending:
                out.append(pending.pop(m["tool_call_id"]) | {"output": str(m.get("content", ""))[:STEP_CHARS]})
        return {"run": number, "steps": out}

    def _messages(self, ticket_id):
        t = self._ticket_obj(ticket_id)
        if t is None:
            return {"error": f"no Ticket {ticket_id}"}
        chat = sorted([(d.get("time_ms") or 0, 0, d.get("author", ""), d["text"]) for _, d in self.store.rows("inbox")
                       if d.get("taken")] + [(d["time_ms"], 1, "harness", d["text"]) for _, d in self.store.rows("outbox")])
        out = []
        for m in t.inputs:
            i = next((k for k, c in enumerate(chat) if c[0] == m.time_ms and c[1] == 0), None)
            around = chat[max(0, i - NEAR):i + NEAR + 1] if i is not None else []
            out.append({"time": utc(m.time_ms), "author": m.author, "text": m.text,
                        "chat_around": [{"time": utc(c[0]), "who": c[2], "text": c[3]} for c in around]})
        return {"ticket": t.id, "messages": out}

    def _ticket_obj(self, ticket_id):
        return next((t for t in self.tickets if t.id == ticket_id), None)

    def _ticket(self, now_ms, ticket_id):
        t = self._ticket_obj(ticket_id)
        if t is None:
            return {"error": f"no Ticket {ticket_id}"}
        by = {}
        for a in t.alerts:
            by.setdefault(a.service, {})
            by[a.service][a.title] = by[a.service].get(a.title, 0) + 1
        accepted = next((d for _, d in self.store.rows("decision") if d.get("by") == "assessment"
                         and d["outcome"] == "accept" and set(d["trigger_ids"]) & set(t.mandate.trigger_ids)), None)
        return {"id": t.id, "state": t.state, "end_reason": t.end_reason, "opened": utc(t.opened_ms),
                "opened_under": ({"rule": accepted.get("rule_id", ""), "reason": accepted["reason"]} if accepted
                                 else {"request": t.request} if t.request else {}),
                "ended": utc(t.ended_ms) if t.ended_ms else "", "request": t.request,
                "alerts_by_service": by, "alerts_recovered": f"{len(t.recovered)}/{len(t.subscribed)}",
                "diagnosis": t.diagnosis, "conclusion": t.conclusion.get("state", "none"),
                "assignments": [{"number": a.number, "dispatched": utc(a.dispatched_ms), "worker": a.worker,
                                 "task": a.task, "status": a.report.status if a.report else "running",
                                 "root_cause": a.report.component if a.report else "",
                                 "fault_type": (a.report.labels[0] if a.report and a.report.labels else "")}
                                | ({"answer": a.report.text} if a.report and a.report.text else {})
                                for a in t.assignments],
                "actions": [action_card(a) for a in t.actions],
                "proposal": ({k: t.proposal.get(k, "") for k in ("description", "state")} if t.proposal else {}),
                "sent": [{"time": utc(m["time_ms"]), "text": m["text"]} for m in t.messages],
                "person_said": [{"time": utc(m.time_ms), "author": m.author, "text": m.text} for m in t.inputs],
                "marked_noise": any(d.get("kind") == "noise" for _, d in self.store.rows("feedback", ticket_id=t.id))}

    def _incidents(self, now_ms, service="", limit=5, minutes=None):
        rows = [d for _, d in self.store.rows("incident")]
        if minutes:
            since = now_ms - int(minutes) * 60_000
            rows = [d for d in rows if d["ended_ms"] and d["ended_ms"] >= since]
        if service:
            s = service.lower()
            rows = [d for d in rows if any(s in x.lower() for x in d["services"]) or s in d["diagnosis"].lower()]
        rows.sort(key=lambda d: d["ended_ms"] or 0, reverse=True)
        return [incident_card(d, now_ms) | {"minutes": d["minutes"], "end_reason": d["end_reason"]}
                for d in (rows if minutes else rows[:max(1, min(int(limit or 5), 20))])]

    def _evidence(self, now_ms, ticket_id, number=None):
        t = self._ticket_obj(ticket_id)
        if t is None:
            return {"error": f"no Ticket {ticket_id}"}
        reported = [a for a in t.assignments if a.report is not None and a.report.root_causes]
        if number:
            reported = [a for a in reported if a.number == number]
        return [{"number": a.number, "status": a.report.status, "root_cause": a.report.component,
                 "reason": a.report.root_causes[0]["reason"][:600], "evidence": list(a.report.evidence)[:8],
                 "fault_type": a.report.labels[:1],
                 "tool_calls": a.report.tool_calls} for a in reported]

    def _alerts(self, now_ms, minutes=60, service=""):
        since, s = now_ms - int(minutes or 60) * 60_000, (service or "").lower()
        fired = {id: d for id, d in self.store.rows("trigger") if d.get("kind") == "alert"
                 and d.get("status") == "OCCURRED" and since <= d["time_ms"] <= now_ms
                 and (not s or s in d.get("service", "").lower())}
        why = {}
        for _, d in self.store.rows("decision"):
            if d["outcome"] in ("drop", "ignore") and d["time_ms"] >= since:
                for tid in d["trigger_ids"]:
                    if tid in fired:
                        why[tid] = ("dropped by the Gate" if d.get("by") == "gate" else
                                    f"ignored by the Router ({d.get('rule_id') or 'no rule'})", d["reason"])
        batches, counts = {}, {}
        for id, d in sorted(fired.items(), key=lambda x: x[1]["time_ms"]):
            went = self.store.get("disposition", id) or {}
            if went.get("tickets"):
                outcome, reason = f"Ticket {went['tickets'][0]}", ""
            else:
                outcome, reason = why.get(id, ("not judged yet", ""))
            key = (stamp(d["time_ms"]), outcome, reason)
            batches.setdefault(key, []).append({"service": d["service"], "alert": d["title"],
                                                "value": round(d["value"], 1), "threshold": d["threshold"]})
            kind = outcome.split(" (")[0] if not outcome.startswith("Ticket") else "went to a Ticket"
            counts.setdefault(d["service"], {}).setdefault(kind, 0)
            counts[d["service"]][kind] += 1
        listed = list(batches.items())[-BATCHES:]
        return {"from": stamp(since), "to": stamp(now_ms), "alerts": len(fired), "counts_by_service": counts,
                "latest_batches": [{"time": k[0], "went": k[1]} | ({"reason": k[2]} if k[2] else {}) | {"alerts": v}
                                   for k, v in listed],
                "batches_not_listed": max(0, len(batches) - BATCHES)}
