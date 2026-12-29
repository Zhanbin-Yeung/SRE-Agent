"""Scoring one replayed event against its injection record (the answer side; read nowhere else).

Per event:
    tickets_false       Tickets holding only alerts from before the injection (noise that should have been ignored)
    would_accept        in observe mode, how often Assessment would have opened a Ticket; before the injection these
                        are false alarms, at or after it the fault would have been caught
    ticket              the first Ticket holding an alert from the injection on: the fault's Ticket
    first_correct       its first claim named an injected root-cause service
    agreed_correct      the conclusion two runs agreed on (the Ticket's, at the end) did
    agreed_wrong_ever   at some point two runs agreed on a service that was not the root cause
    minutes_to_ticket   from the injection to a Ticket holding one of the fault's alerts: its opening, or that
                        alert's time when it reached a Ticket already open (one opened on noise before the injection)
    minutes_first       from the fault's first admitted alert to the first message a person received
    minutes_agreed      ... to the first time two runs agreed
    second_opinion      what the agreeing run looked at beyond the run it agreed with (core/tickets._added)
    third_opinions, revisions, session_runs   how often a run disagreed and a third was asked, how often the
                        conclusion was replaced, how many runs the session worker did
    fault_tickets       Tickets holding an alert from the injection on (more than one: the fault's alerts recovered
                        and fired again, or reached a Ticket opened on noise)
    runs                the Assignments of all its Tickets
    related             Tickets marked as an ended Ticket's continuation or as the same place failing again
                        (core/tickets.relation)
    roots_found         the injected root causes that some Ticket holds as its conclusion
    messages            what a person received for the whole event
Across events, summarize() gives: faults with a Ticket, false Tickets per event, how often an agreed conclusion is
right (agreement is two runs saying the same thing, so this is the number that says what it is worth), precision of
the first claim, median minutes to each, messages per event and per correct agreement, and whether the agreements
that were wrong are the ones whose second opinion looked at nothing new.
"""
import json
import statistics

from ..core.tickets import service_name
from ..sources.alerts import CASEGEN


class Answers:
    """event -> (root-cause services, fault types, injected_start_ms). The fault types are the injected ones first,
    then the other names rca_agent's answer card accepts for the same fault (a recipe with two true names, e.g.
    paymentFailure: httpError5xx or codeDefect), so the harness scores a type as rca_agent's rubric does."""

    def __init__(self, root=CASEGEN):
        from rca_agent import answers
        cards = answers.keys(root.name)
        self.by_event = {}
        for line in open(root / "manifest.jsonl"):
            m = json.loads(line)
            if m["event_id"] in self.by_event:
                continue
            causes = m["root_cause"] if isinstance(m["root_cause"], list) else [m["root_cause"]]
            types = m["fault_type_l3"] if isinstance(m["fault_type_l3"], list) else [m["fault_type_l3"]]
            card = cards.get(m["case_id"])
            also = sorted({t for r in (card.roots if card else []) for t in r.also_types or ()} - set(types))
            key = json.loads((root / "answer_key" / f"{m['case_id']}.gt.json").read_text())
            roots = [key["outcome"]] if "outcome" in key else key["root_causes"]
            injected = min(r["fault_time"]["injected_start_ms"] for r in roots)
            self.by_event[m["event_id"]] = ({service_name(c) for c in causes}, types + also, int(injected))


def score_event(record, answers):
    services, types, injected = answers.by_event[record["event_id"]]
    tickets = record["tickets"]
    false = [t for t in tickets if all(a["time_ms"] < injected for a in t["alerts"])]
    fault = [t for t in tickets if any(a["time_ms"] >= injected for a in t["alerts"])]
    would = [d for d in record["decisions"] if d["outcome"] == "would_accept"]
    out = {"event_id": record["event_id"], "roots": sorted(services), "types": types, "injected_ms": injected,
           "tickets": len(tickets), "tickets_false": len(false), "messages": record["messages"],
           "incidents": len(record.get("incidents", [])),
           "fault_tickets": len(fault), "runs": sum(len(t["assignments"]) for t in tickets),
           # each injected root cause that some Ticket holds as its conclusion
           "roots_found": sorted(services & {service_name(t["diagnosis"]) for t in tickets if t["diagnosis"]}),
           "related": sum(t.get("related", {}).get("relation") in ("continuation", "again", "same_place")
                          for t in tickets),
           "would_accept": len(would),
           "would_accept_before": sum(d["time_ms"] < injected for d in would),      # false alarms (observe mode)
           "would_accept_after": sum(d["time_ms"] >= injected for d in would),      # the fault would be caught
           "ignored": record["outcomes"].get("ignore", 0), "has_ticket": bool(fault)}
    if not fault:
        return out
    t = fault[0]
    first_alert = min(a["time_ms"] for a in t["alerts"] if a["time_ms"] >= injected)
    reports = [a["report"] for a in t["assignments"] if a["report"]]
    claims = [r for r in reports if r["root_causes"]]
    first = claims[0] if claims else None
    held = t.get("conclusion") or {}
    agreed = held if held.get("state") == "agreed" else {}
    ever = [c for c in t.get("replaced", []) + [held] if c.get("state") == "agreed"]
    agreed_at = min((c["since_ms"] for c in ever), default=None)             # when two runs first agreed
    backing = t["assignments"][held["by"][-1] - 1]["report"] if held else None
    reruns = claims[1:]
    echoed = sum(service_name(b["root_causes"][0]["component"]) == service_name(a["root_causes"][0]["component"])
                 for a, b in zip(claims, reruns))
    right = lambda r: bool(r) and service_name(r["root_causes"][0]["component"]) in services  # noqa: E731
    named = lambda c: bool(c) and service_name(c["component"]) in services  # noqa: E731
    minutes = lambda ms: round((ms - first_alert) / 60000, 1) if ms else None  # noqa: E731
    out |= {"ticket": t["id"], "state": t["state"], "diagnosis": t["diagnosis"],
            "minutes_to_ticket": round((max(t["opened_ms"], first_alert) - injected) / 60000, 1),
            "first": first["root_causes"][0]["component"] if first else "", "first_correct": right(first),
            "conclusion": held.get("state", ""), "conclusion_correct": named(held),
            "conclusion_type_correct": named(held) and held.get("fault_type") in types,
            "agreed": agreed.get("component", ""), "agreed_correct": named(agreed),
            "agreed_wrong_ever": any(not named(c) for c in ever),
            "type_correct": bool(agreed) and any(l in types for l in backing["labels"]),
            "second_opinion": agreed.get("second_opinion", {}),
            "assignments": len(t["assignments"]), "alerts": len(t["alerts"]),
            "third_opinions": sum(a.get("task") == "third_opinion" for a in t["assignments"]),
            "session_runs": sum(a.get("worker") == "session" for a in t["assignments"]),
            "dissents": sum(a.get("task") == "third_opinion" for a in t["assignments"]) + bool(t.get("dissent")),
            "revisions": len(t.get("replaced", [])),
            "minutes_first": minutes(t["messages"][0]["time_ms"]) if t["messages"] else None,
            "minutes_agreed": minutes(agreed_at),
            "ticket_messages": len(t["messages"]),
            "tool_calls_first": claims[0]["tool_calls"] if claims else None,
            "tool_calls_reruns": [r["tool_calls"] for r in reports[1:]],
            "reruns": len(reruns), "reruns_echoed": echoed}
    return out


def summarize(scores):
    n = max(len(scores), 1)
    with_ticket = [s for s in scores if s.get("has_ticket")]
    agreed = [s for s in with_ticket if s.get("agreed")]
    claimed = [s for s in with_ticket if s.get("first")]
    median = lambda xs: round(statistics.median(xs), 1) if xs else None  # noqa: E731
    agreed_right = sum(s["agreed_correct"] for s in agreed)
    first_wrong = [s for s in claimed if not s["first_correct"]]
    reruns = sum(s.get("reruns", 0) for s in with_ticket)
    new_checks = lambda s: bool(s["second_opinion"].get("examined_new") or s["second_opinion"].get("evidence_new"))  # noqa: E731
    wrong = [s for s in agreed if not s["agreed_correct"]]
    return {"events": len(scores), "faults_with_ticket": len(with_ticket),
            "tickets_per_event": round(sum(s["tickets"] for s in scores) / n, 2),
            "false_tickets": sum(s["tickets_false"] for s in scores),
            "false_tickets_per_event": round(sum(s["tickets_false"] for s in scores) / n, 2),
            "median_minutes_to_ticket": median([s["minutes_to_ticket"] for s in with_ticket]),
            "would_accept_per_event": round(sum(s["would_accept"] for s in scores) / n, 2),
            "false_alarms": sum(s.get("would_accept_before", 0) for s in scores),          # observe mode
            "faults_caught": sum(s.get("would_accept_after", 0) > 0 for s in scores),      # observe mode
            "ignored_per_event": round(sum(s["ignored"] for s in scores) / n, 2),
            "first_claims": len(claimed), "first_correct": sum(s["first_correct"] for s in claimed),
            # where each fault's Ticket ended up, whatever the state: the service, and the service with the fault type
            "conclusions_correct": sum(s.get("conclusion_correct", False) for s in with_ticket),
            "conclusions_type_correct": sum(s.get("conclusion_type_correct", False) for s in with_ticket),
            "agreed": len(agreed), "agreed_correct": agreed_right,
            "agreed_precision": round(agreed_right / len(agreed), 2) if agreed else None,
            "agreed_wrong_ever": sum(s.get("agreed_wrong_ever", False) for s in with_ticket),
            # what a second opinion adds: agreements whose second run looked at something the first had not, and
            # whether the wrong agreements are the ones that did not
            "agreed_with_new_checks": sum(new_checks(s) for s in agreed),
            "agreed_wrong_with_new_checks": sum(new_checks(s) for s in wrong),
            "median_minutes_first_message": median([s["minutes_first"] for s in with_ticket if s["minutes_first"]]),
            "median_minutes_agreed": median([s["minutes_agreed"] for s in agreed]),
            "median_assignments": median([s["assignments"] for s in with_ticket]),
            "third_opinions": sum(s.get("third_opinions", 0) for s in with_ticket),
            "revisions": sum(s.get("revisions", 0) for s in with_ticket),
            "session_runs": sum(s.get("session_runs", 0) for s in with_ticket),
            # what re-runs cost, and whether they check or echo: a wrong first claim corrected by a later run
            "median_tool_calls_first": median([s["tool_calls_first"] for s in claimed if s["tool_calls_first"]]),
            "median_tool_calls_rerun": median([x for s in with_ticket for x in s.get("tool_calls_reruns", []) if x]),
            "reruns_echoing_previous": round(sum(s.get("reruns_echoed", 0) for s in with_ticket) / reruns, 2) if reruns else None,
            "first_wrong": len(first_wrong),
            "first_wrong_agreed_right": sum(s["agreed_correct"] for s in first_wrong),
            "messages_per_event": round(sum(s["messages"] for s in scores) / n, 2),
            "incidents_recorded": sum(s.get("incidents", 0) for s in scores),
            "tickets_total": sum(s["tickets"] for s in scores),
            "fault_tickets_per_fault": round(sum(s.get("fault_tickets", 0) for s in with_ticket) / len(with_ticket), 2)
            if with_ticket else None,
            "runs_per_event": round(sum(s.get("runs", 0) for s in scores) / n, 2),
            "roots": sum(len(s["roots"]) for s in scores),
            "roots_found": sum(len(s.get("roots_found", [])) for s in scores),
            "tickets_related": sum(s.get("related", 0) for s in scores),
            "messages_per_correct_agreement": round(sum(s["messages"] for s in scores) / agreed_right, 2)
            if agreed_right else None}


def rescore(out, dataset="casegen"):
    """Score a finished replay's records again with this module as it is now: events.jsonl's scores and the score
    part of summary.json are rewritten, what the run recorded about itself is kept.

        python -m oncall.evaluation.score results/<run> [--dataset casegen]
    """
    from pathlib import Path
    from ..sources.alerts import DATASETS
    out, answers = Path(out), Answers(DATASETS[dataset])
    rows = [json.loads(line) for line in open(out / "events.jsonl")]
    scores = [score_event(r["record"], answers) for r in rows]
    with open(out / "events.jsonl", "w") as f:
        for r, s in zip(rows, scores):
            f.write(json.dumps({"record": r["record"], "score": s}, ensure_ascii=False) + "\n")
    summary = json.loads((out / "summary.json").read_text()) | summarize(scores)
    (out / "summary.json").write_text(json.dumps(summary, indent=2))
    return summary


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--dataset", default="casegen")
    args = ap.parse_args()
    print(json.dumps(rescore(args.out, args.dataset), indent=2))
