"""Records: the Router writes the summary of a Ticket's incident record when the Ticket ends (prompts/record.md).
The facts of the record are built in code (app/incidents.py); the Router adds the paragraph a person reads first,
from the same card the replies see.
"""
from ..core.model import utc
from .prompts import alerts_by_service, assignment_cards, notes_card
from .session import Unreadable


class Records:
    def __init__(self, session):
        self.session = session

    def summarize(self, ticket, now_ms):
        card = {"now": utc(now_ms),
                "ticket": {"id": ticket.id, "opened": utc(ticket.opened_ms),
                           "ended": utc(ticket.ended_ms) if ticket.ended_ms else "",
                           "alerts": len(ticket.alerts), "alerts_by_service": alerts_by_service(ticket)},
                "assignments": assignment_cards(ticket),
                "sent": [{"time": utc(m["time_ms"]), "text": m["text"]} for m in ticket.messages],
                "notes": notes_card(ticket)}
        answer = self.session.ask("record", card, ticket_id=ticket.id, at_ms=now_ms)
        if "summary" not in answer:
            raise Unreadable(f"record answer without a summary: {str(answer)[:120]}")
        return str(answer.get("summary", "")).strip()
