"""The cards: compact JSON the Engine's objects are summarised into for the Router, built here in code (the
prototype keeps cards in code, docs/004), and the prompt files' location. The Router never sees logs, traces or
telemetry, only these fields.
"""
import json
import re
from pathlib import Path

from ..core.model import utc
from ..core.tickets import notes

PROMPTS = Path(__file__).resolve().parent.parent.parent / "prompts"


def parse_json(text):
    """The first JSON object in a reply; models sometimes wrap it in a code fence."""
    m = re.search(r"\{.*\}", text, re.S)
    return json.loads(m.group(0)) if m else {}


def alert_card(trigger):
    """An alert as Assessment sees it. Not its id: the Router never refers to one, and a replayed id carries the
    recording's name, which names the injected fault."""
    return {"time": utc(trigger.time_ms), "service": trigger.service, "alert": trigger.title,
            "entity": trigger.entity_name, "value": round(trigger.value, 1), "threshold": trigger.threshold}


def assignment_cards(ticket):
    """Every Assignment that reported, for the Router: who ran it, what for, and what it said."""
    return [{"number": a.number, "dispatched": utc(a.dispatched_ms), "worker": a.worker, "task": a.task,
             "asked_about": next((f"{t.service}: {t.title}" for t in ticket.alerts if t.id == a.entry), ""),
             "status": a.report.status, "root_cause": a.report.component,
             "reason": (a.report.root_causes[0]["reason"] if a.report.root_causes else "")[:300],
             "fault_type": a.report.labels[0] if a.report.labels else "", "tool_calls": a.report.tool_calls}
            | ({"answer": a.report.text} if a.report.text else {})
            for a in ticket.assignments if a.report is not None]


def notes_card(ticket):
    """The Ticket's investigation notes (core/tickets.py) with times shown with their date and zone."""
    n = notes(ticket)
    n["person"] = [{"time": utc(m["time_ms"]), "author": m["author"], "text": m["text"]} for m in n["person"]]
    n["actions"] = [{k: v for k, v in a.items() if k != "time_ms"} | {"time": utc(a["time_ms"])} for a in n["actions"]]
    return n


def alerts_by_service(ticket):
    """A Ticket's alerts per service, in the order the services first alerted: when first and last, how many, and
    each rule's latest value against its threshold, as the monitoring reported it. What a person asks first is how
    bad it is and for whom; the alerts already say, so the first message can (an error rate is in percent, a
    response time in milliseconds, a count per minute). Not one by one: in a storm the list filled most of the
    card (107 alerts, 72 % of the largest), and in a long list what decides a judgement can sit anywhere."""
    by = {}
    for a in ticket.alerts:
        g = by.setdefault(a.service, {"service": a.service, "first": a.time_ms, "last": a.time_ms, "alerts": 0,
                                      "rules": {}})
        g["first"], g["last"], g["alerts"] = min(g["first"], a.time_ms), max(g["last"], a.time_ms), g["alerts"] + 1
        g["rules"][a.title.replace(a.service, "").strip()] = f"{round(a.value, 1)} (threshold {a.threshold:g})"
    return [g | {"first": utc(g["first"]), "last": utc(g["last"])} for g in sorted(by.values(), key=lambda g: g["first"])]


def ended_card(ticket, now_ms):
    """An ended Ticket as Assessment sees it, by how long ago it ended: what it held, what it concluded, what the
    harness did on that and what the alerts did after (a batch minutes after it may be its fault again or the
    action's own effect; one ended hours ago is history). Only actions that really ran: a rehearsal changed
    nothing."""
    by = {}
    for a in ticket.alerts:
        by.setdefault(a.service, [])
        if a.title not in by[a.service]:
            by[a.service].append(a.title)
    acted = [f"{a['kind']} on {a['service']}" for a in ticket.actions if a["ok"] and not a["rehearsal"]]
    return {"id": ticket.id, "ended_minutes_ago": round((now_ms - ticket.ended_ms) / 60000, 1),
            "end_reason": ticket.end_reason,
            "opened_on": (f"{ticket.alerts[0].service}: {ticket.alerts[0].title}" if ticket.alerts
                          else f"a request at the window: {ticket.request}"),
            "alerts_by_service": by, "diagnosis": ticket.diagnosis,
            "fault_type": ticket.conclusion.get("fault_type", ""), "agreed": ticket.agreed,
            "actions": acted, "outcome": ticket.conclusion.get("outcome", {}).get("state", "")}


def recently_ended(tickets, limit=3):
    """The Tickets that ended last, latest first."""
    ended = [t for t in tickets if t.state != "open" and t.ended_ms is not None]
    return sorted(ended, key=lambda t: t.ended_ms, reverse=True)[:limit]


def ticket_card(ticket, now_ms):
    report = ticket.reports[-1] if ticket.reports else None
    n = notes(ticket)
    return {"id": ticket.id, "state": ticket.state, "opened": utc(ticket.opened_ms),
            "opened_on": (f"{ticket.alerts[0].service}: {ticket.alerts[0].title}" if ticket.alerts
                          else f"a request at the window: {ticket.request}"),
            "claim_reason": n["claim"]["reason"][:200] if n["claim"] else "",
            "fault_type": n["claim"]["fault_type"] if n["claim"] else "",
            "examined": n["examined"], "owes": n["owes"], "handler": n["handler"],
            "asks": [f"tell {a['author']} when {a['when']}" for a in n["asks"] if not a["done"]],
            "ended": utc(ticket.ended_ms) if ticket.ended_ms else "",
            "services": sorted({a.service for a in ticket.alerts}), "alerts": len(ticket.alerts),
            "alerts_recovered": "all" if ticket.all_recovered else f"{len(ticket.recovered)}/{len(ticket.subscribed)}",
            "diagnosis": ticket.diagnosis, "conclusion": ticket.conclusion.get("state", "none"),
            "dissent": n["dissent"]["component"] if n["dissent"] else "",
            "related": n["related"],
            "latest_report": ("running" if ticket.running else report.status if report else "none"),
            "minutes_ago": round((now_ms - ticket.opened_ms) / 60000, 1)}
