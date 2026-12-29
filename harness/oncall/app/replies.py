"""Replies: how a person is told what changed on a Ticket (prompts/replies.md). The Engine calls it only when
something did (core/tickets.receive: a first claim, two runs agreeing, a revision, a run that found nothing, the
session worker's answer to a question or the outcome of a check the person asked for), when the Ticket ends, and when
the review at its end replaced the conclusion (core/tickets.review), so whether to speak is the Ticket's state and how
to say it is the Router's. The Router sees the Ticket's Reports, its notes and what was already sent. It may find
that what it would say was already sent, except for the outcome of a person's own message (an answer, a check
they asked for): that always goes out.

A run on a person's message reports its words for them (the session worker's `report`, an Assignment's `answer` on
the card); the Router tells the person from it, as the prototype's main Session does with an Executor's report.
"""
from ..core.model import utc
from ..core.tickets import basis_zh
from .prompts import alerts_by_service, assignment_cards, notes_card
from .session import Unreadable


class Replies:
    def __init__(self, session):
        self.session = session

    def reply(self, ticket, event, now_ms, asks_due=()):
        card = {"now": utc(now_ms), "event": event, "asks_due": list(asks_due),
                "ticket": {"id": ticket.id, "opened": utc(ticket.opened_ms), "state": ticket.state,
                           "alerts": len(ticket.alerts), "alerts_by_service": alerts_by_service(ticket),
                           "alerts_recovered": "all" if ticket.all_recovered
                           else f"{len(ticket.recovered)}/{len(ticket.subscribed)}"},
                "assignments": assignment_cards(ticket),
                "sent": [{"time": utc(m["time_ms"]), "text": m["text"]} for m in ticket.messages],
                "person_said": [{"time": utc(m.time_ms), "author": m.author, "text": m.text}
                                for m in ticket.inputs],
                "notes": notes_card(ticket)}
        if ticket.request:
            card["ticket"]["request"] = ticket.request
        answer = self.session.ask("replies", card, ticket_id=ticket.id, at_ms=now_ms)
        if "send" not in answer:
            raise Unreadable(f"replies answer without `send`: {str(answer)[:120]}")
        text = str(answer.get("text", "")).strip()
        if answer.get("send") and text:
            return text
        if event in ("answer", "checked"):      # the person asked and is waiting: held back, the worker's words go
            return self._workers_words(ticket)
        return None

    @staticmethod
    def _workers_words(ticket):
        last = next((a.report for a in reversed(ticket.assignments)
                     if a.task == "person" and a.report is not None), None)
        if last is not None and last.text:
            return f"[{ticket.id}] {last.text}"
        if last is not None and last.component:
            return f"[{ticket.id}] 我按你说的核实了：指向 {last.component}（{last.root_causes[0]['reason'][:120]}）。"
        return None

    def fallback(self, ticket, event):
        """What the person is told when the Router cannot be asked (core/engine._gave_up): the event and the facts
        in a fixed form, marked as such (without naming the parts behind it). A message the Ticket owed is never
        dropped for want of wording."""
        note = "（简要通知，按固定格式生成）"
        if event in ("answer", "checked"):
            words = self._workers_words(ticket)
            if words:
                return f"{words}{note}"
        c = ticket.conclusion
        said = {"preliminary": "初步判断", "agreed": basis_zh(c), "revised": "结论有变", "stalled": "这次没有查出结果",
                "ended": "告警已全部恢复，工单结束", "reviewed": "工单结束前复核后结论有变"}.get(event, "工单有更新")
        claim = f"：{c['component']}（{c.get('fault_type', '')}，{basis_zh(c)}）" if c else ""
        recovered = "全部" if ticket.all_recovered else f"{len(ticket.recovered)}/{len(ticket.subscribed)}"
        return f"[{ticket.id}] {said}{claim}。告警 {len(ticket.alerts)} 条，已恢复 {recovered}。{note}"
