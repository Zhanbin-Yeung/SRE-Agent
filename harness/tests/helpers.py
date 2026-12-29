"""What several test files share: the replayed event, a scripted Router and scripted clients."""
import json
from datetime import datetime, timezone

from oncall.core.engine import Engine
from oncall.core.model import Decision
from oncall.executors.oracle import OracleExecutor
from oncall.policy import Policy
from oncall.sources.alerts import AlertReplay


EVENT = "ev-20261021T073234Z-paymentFailure"     # injected 07:32:34-07:37:35 UTC; alerts 07:34:28-07:39:28


def utc_ms(h, m, s):
    return int(datetime(2026, 10, 21, h, m, s, tzinfo=timezone.utc).timestamp() * 1000)


class ScriptedAssessment:
    def __init__(self):
        self.batches = []

    def assess(self, batch, earlier, tickets, now_ms):
        self.batches.append(batch)
        handled = next((t for t in tickets if t.state == "ended" and t.agreed and not t.all_recovered), None)
        if handled:
            return Decision(now_ms, [t.id for t in batch], "ignore", f"handled by {handled.id}", by="assessment")
        return Decision(now_ms, [t.id for t in batch], "accept", "new", rule_id="new-incident", by="assessment")


class ScriptedReplies:
    def __init__(self):
        self.asks_seen, self.events = [], []

    def reply(self, ticket, event, now_ms, asks_due=()):
        self.asks_seen += [(ticket.id, event, a) for a in asks_due]
        self.events.append((ticket.id, event))
        if event == "agreed" and len(ticket.messages) == 0:
            return f"[{ticket.id}] agreed {ticket.diagnosis}"
        if event == "ended" and asks_due:
            return f"[{ticket.id}] recovered, as you asked"
        return None


class Staggered:
    """EVENT with the fraud-detection alerts 40 s after the accounting one (07:37:08 instead of 07:36:28): the fault's
    Ticket gets two batches of later alerts, so three runs on new information (opening, accounting, fraud-detection)."""

    def __init__(self):
        self.inner = AlertReplay(EVENT)

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def triggers(self):
        from dataclasses import replace
        late = lambda t: t.service == "fraud-detection" and t.status == "OCCURRED"            # noqa: E731
        return sorted((replace(t, time_ms=t.time_ms + 40_000) if late(t) else t for t in self.inner.triggers()),
                      key=lambda t: t.time_ms)


def engine(store=None, answer_from=1, source=None):
    assessment = ScriptedAssessment()
    e = Engine(source or AlertReplay(EVENT), Policy(), OracleExecutor(answer_from=answer_from), assessment,
               ScriptedReplies(), store=store, log=lambda s: None)
    return e, assessment


class FakeClient:
    """Answers from a script (or always "ignore") and keeps the messages it was sent."""

    def __init__(self, script=None):
        self.sent, self.script = [], list(script or [])

    def chat(self, messages, tools=None):
        self.sent.append(messages)
        message = self.script.pop(0) if self.script else {"content": json.dumps({"decision": "ignore", "reason": "scripted"})}
        return {"choices": [{"message": message}], "usage": {"total_tokens": 1}}


def said(text, *actions):
    """A scripted answer to a person's message: what is sent to them and the actions the Router took."""
    return {"text": text, "actions": list(actions)}


def act(action, ticket_id="", **more):
    return {"action": action} | ({"ticket_id": ticket_id} if ticket_id else {}) | more


class ScriptedDispatch:
    def __init__(self, routes):
        self.routes, self.seen = list(routes), []

    def route(self, triggers, tickets, now_ms, returned=None):
        self.seen.append([t.text for t in triggers] + ([returned["from_ticket"]] if returned else []))
        return self.routes.pop(0)


BEGAN = utc_ms(7, 32, 36)


class ToolClient:
    """A chat model that plays a script of tool calls and texts, and keeps what it was sent."""

    model, thinking = "fake", False

    def __init__(self, script):
        self.script, self.sent, self.tools = list(script), [], None

    def chat(self, messages, tools=None):
        self.sent.append([dict(m) for m in messages])
        self.tools = tools
        step = self.script.pop(0)
        if isinstance(step, str):
            return {"choices": [{"message": {"content": step}}], "usage": {"prompt_tokens": len(messages)}}
        name, args = step
        call = {"id": f"c{len(self.sent)}", "type": "function",
                "function": {"name": name, "arguments": json.dumps(args, ensure_ascii=False)}}
        return {"choices": [{"message": {"content": "", "tool_calls": [call]}}], "usage": {}}
