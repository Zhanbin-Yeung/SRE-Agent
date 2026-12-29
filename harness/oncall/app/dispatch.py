"""Dispatch: a person's message at the chat window (prompts/dispatch.md; the prototype's dispatch prompt), answered
as a chat (app/session.converse).

A person's message is explicit: it needs no rule, but it needs routing. The Router reads it after the chat window
so far, with a card of the open and recent Tickets, and uses tools: lookups for facts (app/lookups.py) and the
actions a person can ask for (ACTION_TOOLS): give the message to a Ticket's investigation (an Input: information, a
doubt, or a question about the incident only the telemetry answers; the session worker takes it,
core/tickets.owed), open an investigation (a Ticket under an explicit Mandate), stop a Ticket, run it again, mark
it as noise, approve the action proposed for it (the Mandate the mitigation Executor needs), take it over or hand
it back (a person's arrangement, kept on the Ticket), and be told when something happens (an ask on the Ticket).
One message may need several. It then answers in plain text, which is sent to the person.

An action is checked when the Router calls it (the Ticket is open, an action is waiting for approval, ...) and the
Router is told at once what it does or why it cannot; it is carried out only when the answer is complete, by the
Engine in the transaction that sends the answer (core/engine._apply_dispatch): a request that fails half way and
is retried does not open a second Ticket.

The chat window is the inbox and the outbox in time order, each line with its time; the oldest part is left out in
whole pages once it outgrows CHAT_CHARS, so the window the Router sees only grows between those cuts (the model's
prefix cache). Older messages stay in the Store. In their place one line says from when the window starts and
names the Tickets the left-out messages were about, each by what it opened on (it does not change, so the line
changes only at the next cut): the identifiers to look the rest up by, rather than a summary to trust.
"""
import re

from ..core.model import utc
from ..core.tickets import ASK_WHEN, _new_id
from .lookups import TOOLS, Lookups
from .prompts import ticket_card
from .session import Unreadable

CHAT_CHARS = 40_000     # the chat window shown, at most; cut in pages of half of it
STAMP = re.compile(r"^\[\d{4}-\d\d-\d\d \d\d:\d\d(:\d\d)? UTC\]\s*")   # the window's line prefix, copied
TICKET_ID = re.compile(r"\bt\d{3,}\b")
LEAD_ID = re.compile(r"^\s*[〔【\[(（]\s*(t\d{3,})\s*[〕】\])）]")    # the Ticket id an answer opens with, in any bracket


def _tool(name, description, properties=None, required=()):
    return {"type": "function", "function": {"name": name, "description": description,
                                             "parameters": {"type": "object", "properties": properties or {},
                                                            "required": list(required)}}}


TICKET = {"ticket_id": {"type": "string"}}
ACTION_TOOLS = [
    _tool("attach", "Give the person's message to an open Ticket's investigation: it adds something (information, "
                    "a doubt about the diagnosis, where to look) or asks what only the telemetry answers (what the "
                    "logs say, how many requests failed, since when). The session worker takes it and its answer "
                    "or finding is sent to the person when it comes; do not answer such a question yourself. A "
                    "Ticket whose last run found nothing or broke runs again.", TICKET, ["ticket_id"]),
    _tool("open", "Open an investigation on something no open Ticket covers (a service, a symptom, the last N "
                  "minutes), over the `minutes` before now (default 20).",
          {"minutes": {"type": "integer"}}),
    _tool("stop", "Close a Ticket the person wants closed or left alone for good.", TICKET, ["ticket_id"]),
    _tool("rerun", "Investigate a Ticket again with the data now available, adding nothing to it.", TICKET,
          ["ticket_id"]),
    _tool("noise", "Mark a Ticket's alerts as not an incident (a false alarm): an open one is stopped, an ended one "
                   "(false alarms often recover before anyone looks) is only marked. The judgement is kept for "
                   "whoever reviews the Policy.", TICKET, ["ticket_id"]),
    _tool("approve", "Approve the action proposed for a Ticket (`proposed_action` on the card, state `proposed`): "
                     "it then runs. A refusal needs no tool: the action stays unrun.", TICKET, ["ticket_id"]),
    _tool("takeover", "The person handles a Ticket themselves from now on: the harness runs and proposes nothing on "
                      "it, but still watches its alerts and reports the recovery. Not `stop`: a taken-over Ticket "
                      "is still an open incident in someone's hands.", TICKET, ["ticket_id"]),
    _tool("handback", "Give a Ticket the person took over back to the harness; it runs again if anything arrived "
                      "meanwhile.", TICKET, ["ticket_id"]),
    _tool("notify", "Tell the person when something happens on an open Ticket: its alerts have all recovered "
                    "(`recovered`) or two runs name the same root cause (`agreed`). Kept on the Ticket and sent "
                    "when it happens.", TICKET | {"when": {"type": "string", "enum": list(ASK_WHEN)}},
          ["ticket_id", "when"]),
]
ACTIONS = {t["function"]["name"] for t in ACTION_TOOLS}


def line(time_ms, author, text):
    """A message as the chat window shows it to the Router: its time, who wrote it (a person), the text."""
    return f"[{utc(time_ms)}] " + (f"{author}: " if author else "") + text


class Staged:
    """The actions of one request, checked against the Tickets as they would be after the earlier ones."""

    def __init__(self, tickets, policy):
        self.tickets, self.policy, self.actions = tickets, policy, []
        self.closed, self.handler, self.approved, self.opened = set(), {}, set(), 0

    def _open(self, ticket_id):
        t = next((t for t in self.tickets if t.id == ticket_id), None)
        if t is None or t.state != "open" or ticket_id in self.closed:
            return None
        return t

    def run(self, name, args):
        ticket_id = str(args.get("ticket_id", "") or "")
        if name == "open":
            minutes = int(args.get("minutes") or self.policy.request_window_ms // 60000)
            new_id = _new_id(self.tickets + [None] * self.opened)
            self.opened += 1
            self.actions.append({"action": "open", "minutes": minutes})
            return {"done": True, "result": f"investigation {new_id} opens on the last {minutes} minutes"}
        ended = next((t for t in self.tickets if t.id == ticket_id and t.alerts
                      and (t.state != "open" or t.id in self.closed)), None)
        if name == "noise" and ended is not None:
            self.actions.append({"action": "noise", "ticket_id": ended.id})
            return {"done": True, "result": f"{ended.id} has ended; it is marked as a false alarm"}
        t = self._open(ticket_id)
        if t is None:
            return {"done": False, "why": f"no open Ticket {ticket_id}"}
        handler = self.handler.get(t.id, t.handler)
        if name == "approve":
            if t.id in self.approved or not t.proposal or t.proposal.get("state") != "proposed":
                return {"done": False, "why": f"{t.id} has no action waiting for approval"}
            self.approved.add(t.id)
            result = ("approved; a run disagreed with the conclusion, so a third opinion decides first: the action "
                      "runs if the conclusion stands and is withdrawn if it changes" if t.dissent
                      else f"approved: {t.proposal['description']} runs now")
        elif name == "takeover":
            if handler:
                return {"done": False, "why": f"{t.id} is already handled by {handler}"}
            self.handler[t.id] = "the person"
            result = f"{t.id} is the person's from now on; its alerts are still watched"
        elif name == "handback":
            if not handler:
                return {"done": False, "why": f"{t.id} was not taken over"}
            self.handler[t.id] = ""
            result = f"{t.id} is the harness's again"
        elif name == "notify":
            if args.get("when") not in ASK_WHEN:
                return {"done": False, "why": f"`when` is one of {list(ASK_WHEN)}"}
            result = f"the person is told when {t.id} is {args['when']}"
        elif name in ("stop", "noise"):
            self.closed.add(t.id)
            result = f"{t.id} " + ("is stopped" if name == "stop" else "is marked as noise and stopped")
        elif name == "rerun":
            result = f"{t.id} runs again"
        else:                                         # attach
            result = f"the message goes to {t.id}'s investigation; its answer or finding follows"
        self.actions.append({"action": name, "ticket_id": t.id} | ({"when": args["when"]} if name == "notify" else {}))
        return {"done": True, "result": result}


class Dispatch:
    def __init__(self, session, store, policy):
        self.session, self.store, self.policy = session, store, policy

    def chat(self, triggers, tickets, now_ms):
        """The chat window before `triggers`, as messages: the person's lines and the harness's, in time order,
        after a line for what was left out, if anything was."""
        now = {t.id for t in triggers}
        rows = [(d["time_ms"], 0, i, "user", line(d["time_ms"], d.get("author", ""), d["text"]),
                 TICKET_ID.findall(d["text"]))
                for i, (id, d) in enumerate(self.store.rows("inbox"))
                if d.get("taken") and d.get("time_ms") is not None and f"chat/{id}" not in now
                and d["time_ms"] <= now_ms]
        rows += [(d["time_ms"], 1, i, "assistant", line(d["time_ms"], "", d["text"]),
                  [d["ticket_id"]] if d.get("ticket_id") else TICKET_ID.findall(d["text"])[:1])
                 for i, (_, d) in enumerate(self.store.rows("outbox")) if d.get("time_ms", 0) <= now_ms]
        rows.sort(key=lambda r: r[:3])
        page, size, pages = CHAT_CHARS // 2, 0, []
        for r in rows:                                # pages counted from the oldest: they never shift
            pages.append(size // page)
            size += len(r[4])
        keep = (pages[-1] - 1) if pages else 0
        kept = [{"role": r[3], "content": r[4]} for r, p in zip(rows, pages) if p >= keep]
        left = [r for r, p in zip(rows, pages) if p < keep]
        if not left:
            return kept
        by_id = {t.id: t for t in tickets}
        named = [i for i in dict.fromkeys(x for r in left for x in r[5]) if i in by_id]
        about = ", ".join(f"{i} (opened on " + (f"{by_id[i].alerts[0].service}: {by_id[i].alerts[0].title}"
                                                  if by_id[i].alerts else f"the request: {by_id[i].request}") + ")"
                          for i in named)
        start = next(r[0] for r, p in zip(rows, pages) if p >= keep)
        note = (f"[The chat window starts at {utc(start)}; the messages before it are left out"
                + (f". They were about {about}" if about else "") + ". Look them up with the tools.]")
        return [{"role": "user", "content": note}] + kept

    def route(self, triggers, tickets, now_ms, returned=None):
        """What the person is answered for the messages taken together and the actions to carry out:
        {"text", "actions", "tools"}."""
        lookups, staged = Lookups(self.store, tickets), Staged(tickets, self.policy)
        card = {"now": utc(now_ms),
                "open_tickets": [ticket_card(t, now_ms) | ({"proposed_action": t.proposal["description"],
                                                            "proposal_state": t.proposal["state"]} if t.proposal else {})
                                 for t in tickets if t.state == "open"],
                "recent_tickets": [ticket_card(t, now_ms) for t in tickets if t.state != "open"][-5:]}
        if returned:                                  # messages a Ticket ended without taking up (engine._return_unread)
            card["returned"] = returned

        def run_tool(name, args):
            return staged.run(name, args) if name in ACTIONS else lookups.run(name, args, now_ms)

        text, calls = self.session.converse(self.chat(triggers, tickets, now_ms),
                                            [line(t.time_ms, t.author, t.text) for t in triggers],
                                            card, TOOLS + ACTION_TOOLS, run_tool, at_ms=now_ms)
        if not text and not staged.actions:
            raise Unreadable("the Router answered the person with nothing")
        text = LEAD_ID.sub(r"[\1]", STAMP.sub("", text))   # "[t001]": how the answer is tied to its Ticket
        return {"text": text, "actions": staged.actions, "tools": calls}
