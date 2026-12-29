"""The incident record a Ticket leaves when it ends: what a person on call writes up after an incident (the
timeline, the impact, the diagnosis and which runs agreed on it, the evidence, and what an action taken on that
diagnosis showed; Google SRE's postmortem, minus the action items, which a person decides). The prototype has no
such record, its work ends in a pull request; this is ours.

The facts come from the Ticket in code; only the summary is written by the Router (prompts/record.md), which may
say nothing the Reports did not. What happened (the alerts, when they recovered, the actions, what a person said) is
kept apart from what was judged: every root cause is a run's judgement, so the record gives the conclusion with how it
was reached (`basis`: one run, two runs with no disagreement, settled by one more look, or no conclusion when three
runs gave three answers, in which case no diagnosis is written and the claims are listed), every claim the runs
made, and what outside the runs verified it (`verified`), or nothing. Records live in the Store's `incident` table and are rendered as Markdown for
reading. The Router reads them through its lookups when a person asks about past incidents (app/lookups.py); at
admission it is shown the Tickets that ended last, by time (app/prompts.ended_card). A past incident's card says
whether its diagnosis was acted on and what the alerts did then (`outcome`): two runs agreeing is what the runs said, the alerts recovering after an action on it is the one check
from outside them, and an action that did not show is a reason to doubt the diagnosis.
"""
from ..core.model import clock, stamp, utc
from ..core.tickets import basis_zh, notes


def fingerprint(triggers):
    return sorted({f"{t.service}|{t.rule_id}" for t in triggers})


def incident_record(ticket, summary=""):
    """A Ticket's record as a document; the Ticket has ended."""
    alerts = ticket.alerts
    by_rule = {}
    for a in alerts:
        by_rule[a.title] = by_rule.get(a.title, 0) + 1
    opened = (f"opened on {len(ticket.mandate.trigger_ids)} alert(s) ({alerts[0].service}: {alerts[0].title})"
              if alerts else f"opened on a request: {ticket.request}")
    timeline = [{"time_ms": ticket.opened_ms, "what": opened}]
    for a in ticket.assignments:
        timeline.append({"time_ms": a.dispatched_ms,
                         "what": f"assignment {a.number} dispatched to the {a.worker} worker"
                                 f"{'' if a.task == 'diagnose' else ' (' + a.task + ')'}, {a.inputs} input(s)"})
        if a.report is not None and a.ended_ms is not None:
            claim = f": {a.report.component}" if a.report.component else ""
            timeline.append({"time_ms": a.ended_ms, "what": f"assignment {a.number} {a.report.status}{claim}"})
    for m in ticket.messages:
        timeline.append({"time_ms": m["time_ms"], "what": f"sent: {m['text']}"})
    for m in ticket.inputs:
        timeline.append({"time_ms": m.time_ms, "what": f"{m.author}: {m.text}"})
    for a in ticket.asks:
        timeline.append({"time_ms": a["time_ms"], "what": f"{a['author']} asked to be told when {a['when']}: {a['text']}"})
        if a["done_ms"]:
            timeline.append({"time_ms": a["done_ms"], "what": f"told {a['author']}: {a['when']}"})
    for p in ticket.withdrawn + ([ticket.proposal] if ticket.proposal else []):
        if p.get("standing"):
            continue                                  # ran unasked: the action's own line says so
        timeline.append({"time_ms": p["time_ms"], "what": f"proposed: {p['description']}"})
        if p.get("withdrawn_ms"):
            timeline.append({"time_ms": p["withdrawn_ms"], "what": "proposal withdrawn: diagnosis revised"})
    for a in ticket.actions:
        mandate = "the Policy's standing Mandate" if a.get("standing") else f"approved by {a['approved_by']}"
        timeline.append({"time_ms": a["time_ms"], "what": f"{'rehearsed' if a['rehearsal'] else 'ran'} "
                                                          f"{a['kind']} on {a['service']} ({mandate})"
                                                          + ("" if a["ok"] else ": FAILED")})
        if a.get("checked_ms"):
            timeline.append({"time_ms": a["checked_ms"], "what": f"action did not show: alerts not recovered "
                                                                 f"{round((a['checked_ms'] - a['time_ms']) / 60000)} min after it"})
        if a.get("undone_ms"):
            how = "undone" if a["undo"] == "done" else "could not be undone"
            timeline.append({"time_ms": a["undone_ms"],
                             "what": f"action on {a['service']} {how}: the diagnosis was revised"})
    if ticket.ended_ms is not None:
        timeline.append({"time_ms": ticket.ended_ms, "what": f"{ticket.state}: {ticket.end_reason}"})
    timeline.sort(key=lambda x: x["time_ms"])
    agreed_by = list(ticket.conclusion["by"]) if ticket.agreed else []     # the Assignments that named it
    labels = ticket.backing.labels if ticket.backing else []
    unsettled = ticket.conclusion.get("basis") == "unsettled"
    return {"id": ticket.id, "event_id": ticket.event_id, "opened_ms": ticket.opened_ms, "ended_ms": ticket.ended_ms,
            "state": ticket.state, "end_reason": ticket.end_reason, "request": ticket.request,
            "minutes": round((ticket.ended_ms - ticket.opened_ms) / 60000, 1) if ticket.ended_ms else None,
            "mandate": {"strength": ticket.mandate.strength,
                        "rule_id": ticket.mandate.rule_id},
            "services": ticket.services, "alerts": len(alerts), "alerts_by_rule": by_rule,
            "first_alert_ms": min((a.time_ms for a in alerts), default=None),
            "last_alert_ms": max((a.time_ms for a in alerts), default=None),
            "fingerprint": fingerprint(alerts),
            "diagnosis": "" if unsettled else ticket.diagnosis, "fault_type": "" if unsettled else
            (labels[0] if labels else ""), "agreed": ticket.agreed,
            "basis": basis_zh(ticket.conclusion) if ticket.conclusion else "", "verified": verified_by(ticket),
            "claims": [{"assignment": a.number, "worker": a.worker, "task": a.task, "component": a.report.component,
                        "fault_type": (a.report.labels or [""])[0]} for a in ticket.assignments
                       if a.report is not None and a.report.component],
            "agreed_by": agreed_by, "second_opinion": ticket.conclusion.get("second_opinion", {}),
            "replaced": [dict(c) for c in ticket.replaced], "began_ms": ticket.conclusion.get("began_ms"),
            "outcome": dict(ticket.conclusion.get("outcome", {})),
            "related": dict(ticket.related),
            "assignments": len(ticket.assignments),
            "tool_calls": sum(a.report.tool_calls for a in ticket.assignments if a.report is not None),
            "transcripts": [a.report.transcript for a in ticket.assignments
                            if a.report is not None and a.report.transcript],
            "messages": [dict(m) for m in ticket.messages], "timeline": timeline, "summary": summary,
            "investigation": notes(ticket), "handler": ticket.handler, "asks": [dict(a) for a in ticket.asks],
            "proposal": dict(ticket.proposal), "actions": [dict(a) for a in ticket.actions],
            "recovered_minutes_after_action": (round((ticket.ended_ms - ticket.actions[-1]["time_ms"]) / 60000, 1)
                                               if ticket.actions and ticket.end_reason == "alerts recovered" else None)}


def verified_by(ticket):
    """What outside the runs bears on the conclusion, or '' (未经验证): an action on it that showed or did not show
    within its settle time, a person's noise mark."""
    if ticket.end_reason.startswith("marked as noise"):
        return "a person marked it as noise"
    o = ticket.conclusion.get("outcome") or {}
    if o.get("state") == "recovered":
        return f"an action on it ({o['action']}) showed: the alerts recovered {o['minutes']} min after it"
    if o.get("state") == "not_recovered":
        return f"an action on it ({o['action']}) did not show"
    return ""


def render(record):
    """The record as Markdown, for a person."""
    r = record
    judged = (f"{r['diagnosis']}" + (f" ({r['fault_type']})" if r["fault_type"] else "") + f", {r.get('basis', '')}"
              if r["diagnosis"] else "no conclusion: " + "; ".join(
                  f"{c['component']} ({c['fault_type']})" for c in r.get("claims", [])) if r.get("claims")
              else "(no diagnosis)")
    lines = [f"# {r['id']}  {judged}", "",
             f"- verified: {r['verified']}" if r.get("verified") else "- judged by the runs, not verified",
             f"- opened {clock(r['opened_ms'])} UTC, ended {clock(r['ended_ms'])} UTC, {r['minutes']} min",
             f"- services: {', '.join(r['services'])}; {r['alerts']} alerts: "
             + ", ".join(f"{k} ×{v}" for k, v in r["alerts_by_rule"].items()),
             f"- mandate: {r['mandate']['strength']}, rule "
             f"{r['mandate']['rule_id'] or '-'}",
             f"- {r['assignments']} assignment(s), {r['tool_calls']} tool calls"
             + (f"; assignments {', '.join(map(str, r['agreed_by']))} agree" if r["agreed_by"] else "")]
    if r.get("outcome"):
        o = r["outcome"]
        lines.append(f"- action on the diagnosis ({o['action']}): alerts "
                     + (f"recovered {o['minutes']} min after it" if o["state"] == "recovered"
                        else f"not recovered {o['minutes']} min after it: the action did not show"))
    if r["summary"]:
        lines += ["", "## Summary", "", r["summary"]]
    lines += ["", "## Timeline", ""] + [f"- {clock(x['time_ms'])}  {x['what']}" for x in r["timeline"]]
    n = r.get("investigation") or {}
    if n.get("claim"):
        c = n["claim"]
        lines += ["", "## Investigation", "",
                  f"- conclusion ({c['state']}, assignments {', '.join(map(str, c['named_by_assignments']))}): {c['component']}"
                  + (f" ({c['fault_type']})" if c["fault_type"] else "") + f": {c['reason']}"]
        lines += [f"- evidence: {e}" for e in n["evidence"]]
        lines += [f"- earlier claim (assignment {x['assignment']}): {x['component']}"
                  + (f" ({x['fault_type']})" if x["fault_type"] else "") for x in n["earlier_claims"]]
        if n["examined"]:
            lines.append(f"- examined: {', '.join(n['examined'])}"
                         + (f"; nothing to name on {', '.join(n['examined_not_named'])}" if n["examined_not_named"] else ""))
        lines += [f"- {m['author']} said ({clock(m['time_ms'])}): {m['text']}" for m in n["person"]]
    if r["transcripts"]:
        lines += ["", "## Episodes", ""] + [f"- {p}" for p in r["transcripts"]]
    return "\n".join(lines) + "\n"


def action_card(a):
    """An action taken on a Ticket, as a person asks about it: what, when, on what Mandate, whether it ran for real,
    whether it showed (the alerts recovered within its settle time) and whether it was undone."""
    return {"action": f"{a['kind']} on {a['service']}", "time": utc(a["time_ms"]),
            "mandate": "standing" if a.get("standing") else f"approved by {a.get('approved_by', '')}",
            "ran": "rehearsal" if a["rehearsal"] else ("ok" if a["ok"] else "failed"),
            "showed": {True: "yes", False: "no"}.get(a.get("effective"), "not judged yet"),
            "undone": a.get("undo") == "done"}


def incident_card(record, now_ms):
    """A past incident for a person's question (app/lookups.py). Its end carries the date: a past incident may be
    days old, and a time of day alone was once read as minutes ago."""
    return {"id": record["id"], "ended": stamp(record["ended_ms"]) if record["ended_ms"] else "",
            "hours_ago": round((now_ms - (record["ended_ms"] or now_ms)) / 3600000, 1),
            "services": record["services"], "alerts": record["alerts"], "diagnosis": record["diagnosis"],
            "fault_type": record["fault_type"], "agreed": record["agreed"], "basis": record.get("basis", ""),
            "verified": record.get("verified", ""), "claims": record.get("claims", []),
            "outcome": (record.get("outcome") or {}).get("state", ""), "summary": record["summary"],
            "evidence": (record.get("investigation") or {}).get("evidence", [])[:3],
            "actions": [action_card(a) for a in record.get("actions", [])],
            "marked_noise": bool(record.get("marked_noise")) or record["end_reason"].startswith("marked as noise")}

