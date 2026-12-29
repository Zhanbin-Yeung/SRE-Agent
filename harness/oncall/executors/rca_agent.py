"""rca_agent's ReAct loop as the local worker, unchanged. The question is one of the two kinds its training used:

    alert       a Ticket opened on alerts: RCA100's wording (one alert, an alert window, "find the root cause");
                the alert is the one the Assignment is asked about (core/tickets._entry: the Ticket's first, the
                latest of the new alerts that brought the run, or one still firing after an action that did not
                show). The window starts LEAD_MS before the Ticket's first alert (a rule averages a minute and fires
                after two checks, so the fault began up to about that long before) and ends now: it only grows from one run to the
                next. When the alert asked about is not the first, one sentence says when the incident's first
                alert fired, so that the window starting before this alert is not read as this alert's own time
    described   a Ticket opened on a person's request: the AIOps2025 wording ("The system experienced an anomaly
                from ... to .... Please infer the possible cause.") over the window the request is about

One addition to the trained form: an alert question also says the alerts may be noise and how to answer then, and
the fault types gain `noise`. The student was trained only on cases with a fault, so on a Ticket opened on noise it
names some root cause; with the note it said noise on 4 of 23 such Tickets and on none of 23 fault Tickets (its
true roots 21 of 23, against 23 without the note; one run each). What it misses, its runs disagreeing on a Ticket
opened on noise, goes to the session worker, which reads the same question.

The telemetry the loop can read is cut at `now_ms`, so a run never sees what has not happened yet, and a later
Assignment on the same Ticket sees more. A re-run gets the same bare question, not the Ticket's notes: the trained
student saw only the two bare forms, and a run that only echoes the earlier claim would make the agreement
worthless. The notes (`notes_lines`) are what the session worker reads. The loop's full episode is written next to
the results. A Ticket whose
time no recording covers (a request between replayed events) cannot be investigated: the Report says so.
"""
import json
from datetime import datetime, timezone
from pathlib import Path

from ..core.model import NOISE, Report
from ..core.runs import Stoppable
from ..core.tickets import notes, service_name

MIN_MS = 60_000
LEAD_MS = 3 * MIN_MS        # a rule averages one minute and must hold on two checks: its first alert comes up
                            # to about three minutes after the fault began
MAX_EVIDENCE, MAX_EVIDENCE_CHARS = 8, 240      # what a Report keeps of the agent's evidence; the episode has it all
NOISE_NOTE = (" The alerts may also be noise: they fire here on their own, on short latency spikes that recover, with "
              "no component failing. When that is what you find, submit_answer with component \"noise\" and say why; "
              "its fault type is noise.")
NOISE_TYPE = ("The alerts fired on their own: a short latency spike or the like that recovers by itself, with no "
              "component failing.")


def described_question(start_ms, end_ms):
    iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")  # noqa: E731
    return (f"The system experienced an anomaly from {iso(start_ms)} to {iso(end_ms)}. "
            "Please infer the possible cause.")


class AgentExecutor:
    """`client`: "teacher" (DeepSeek, needs DEEPSEEK_API_KEY) or "student" (rca_agent's vLLM server)."""

    def __init__(self, client="teacher", out_dir=None, max_tool_calls=None):
        from rca_agent.agent.loop import ChatClient
        from rca_agent.agent.vllm_client import StudentClient
        self.client = StudentClient() if client == "student" else ChatClient()
        self.out_dir = Path(out_dir) if out_dir else None
        self.max_tool_calls = max_tool_calls
        self._readers = {}

    def _reader(self, event):
        from rca_agent.data.casegen.reader import Reader
        if event.event_id not in self._readers:
            self._readers[event.event_id] = Reader(event.data_dir)
        return self._readers[event.event_id]

    @staticmethod
    def question(ticket, now_ms, event=None):
        """(question text, window start, window end, meta) for the Ticket as it is now."""
        from rca_agent.data.casegen.fault_types import FAULT_TYPE_DESCRIPTIONS, FAULT_TYPES
        from rca_agent.data.rca100 import alert_question
        meta = {"fault_types": FAULT_TYPES, "fault_type_descriptions": FAULT_TYPE_DESCRIPTIONS, "n_faults": 1}
        if ticket.alerts:
            meta |= {"fault_types": list(FAULT_TYPES) + [NOISE],
                     "fault_type_descriptions": dict(FAULT_TYPE_DESCRIPTIONS) | {NOISE: NOISE_TYPE}}
            entry = ticket.assignments[-1].entry if ticket.assignments else ""
            a, first = next((x for x in ticket.alerts if x.id == entry), ticket.alerts[0]), ticket.alerts[0]
            start, end = first.time_ms - LEAD_MS, now_ms
            question = alert_question(a.title, a.entity_type, a.entity_name, a.time_ms, start, end)
            if a is not first:
                when = datetime.fromtimestamp(first.time_ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                head, sep, tail = question.partition(" The alert window is ")
                question = (f"{head} It is the latest alert of an incident whose first alert, \"{first.title}\" on "
                            f"{first.entity_type} {first.entity_name}, fired at {when}.{sep}{tail}")
            question += NOISE_NOTE
            meta |= {"question_type": "alert", "alert_entity": a.entity_name, "alert_entity_type": a.entity_type}
        else:
            start, end = ticket.window[0], max(ticket.window[1], now_ms)
            if event is not None:                     # the recording may end before the window does
                start, end = max(start, event.window_start_ms), min(end, event.window_end_ms)
            question = described_question(start, end)
            meta |= {"question_type": "described", "style": "aiops2025", "asked": ["component", "reason"]}
        return question, start, end, meta

    def run(self, source, ticket, now_ms):
        from rca_agent.agent.loop import run_episode
        from rca_agent.data.case_view import CaseView
        from rca_agent.data.schema import Case
        event = source.replay(ticket.event_id) if ticket.event_id else None
        if event is None:
            return Report(end_reason="error: no telemetry recorded for this time", seconds=1)
        if hasattr(event, "prepare"):                 # a live recording: export up to now
            event.prepare(now_ms)
        question, start, end, meta = self.question(ticket, now_ms, event)
        number = len(ticket.assignments)
        case = Case("casegen", f"{event.event_id}/{ticket.id}/a{number}", question, start, end, "harness", meta)
        view = CaseView(case, self._reader(event), event.window_start_ms, min(now_ms, event.window_end_ms))
        episode = run_episode(view, Stoppable(self.client), self.max_tool_calls)   # cut if no longer wanted
        transcript = ""
        if self.out_dir:
            path = self.out_dir / f"{event.event_id}.{ticket.id}.a{number}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(episode, ensure_ascii=False))
            transcript = str(path)
        return self.report(episode, transcript)

    @staticmethod
    def report(episode, transcript=""):
        """The episode's answer as a Report: the claim, its fault type, the evidence lines the agent cited, and the
        services its tool calls looked at (what the Ticket's notes call examined)."""
        answer = episode.get("answer") or {}
        causes = [{"component": str(r.get("component", "")), "reason": str(r.get("reason", "")),
                   "began_ms": began_ms(r.get("occurrence_time"))} for r in answer.get("root_causes") or []]
        labels = answer.get("labels") or []
        if isinstance(labels, dict):
            labels = list(labels.values())
        evidence = [str(x)[:MAX_EVIDENCE_CHARS] for x in (answer.get("evidence") or []) if str(x).strip()]
        return Report(root_causes=causes, labels=[str(x) for x in labels], end_reason=str(episode.get("end_reason", "")),
                      tool_calls=int(episode.get("tool_calls", 0)), max_tool_calls=int(episode.get("max_tool_calls", 0)),
                      seconds=float(episode.get("seconds", 0)), transcript=transcript,
                      evidence=evidence[:MAX_EVIDENCE], examined=examined_services(episode.get("tool_log") or []))


def notes_lines(ticket):
    """The Ticket's investigation notes as lines a worker reads: the conclusion and its evidence, a dissent, the
    other claims, what was examined, the alerts since the last run, what the person said."""
    n = notes(ticket)
    iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")  # noqa: E731
    lines = ["Investigation so far (earlier runs on this incident, with less data):"]
    c = n["claim"]
    if c:
        lines.append(f"- run {c['assignment']} claimed {c['component']}"
                     + (f" ({c['fault_type']})" if c["fault_type"] else "") + f": {c['reason']}"
                     + (f" (runs {', '.join(map(str, c['named_by_assignments']))} named it)"
                        if len(c["named_by_assignments"]) > 1 else ""))
        if n["evidence"]:
            lines.append("- its evidence: " + "; ".join(n["evidence"][:4]))
    d = n["dissent"]
    if d:
        lines.append(f"- run {d['assignment']} disagreed and claimed {d['component']}"
                     + (f" ({d['fault_type']})" if d["fault_type"] else "") + f": {d['reason']}")
    for x in n["earlier_claims"]:
        lines.append(f"- run {x['assignment']} had claimed {x['component']}" + (f" ({x['fault_type']})" if x["fault_type"] else ""))
    if n["examined"]:
        lines.append("- services examined: " + ", ".join(n["examined"])
                     + ("; nothing to name on " + ", ".join(n["examined_not_named"]) if n["examined_not_named"] else ""))
    last = ticket.assignments[-1]
    since = [a for a in ticket.alerts if a.time_ms > last.dispatched_ms]
    if since:
        lines.append("- alerts since then: " + "; ".join(f"{a.title} ({iso(a.time_ms)} UTC)" for a in since[:8])
                     + (f"; and {len(since) - 8} more" if len(since) > 8 else ""))
    for m in n["person"]:
        lines.append(f"- the on-call person said: {m['text']}")
    p = n["proposal"]
    if p:
        lines.append(f"- action proposed ({p['state']}): {p['description']}"
                     + (f" Why: {p['why']}" if p.get("why") else "") + f" Risk: {p['risk']}. Undo: {p['undo']}.")
    for a in n["actions"]:
        lines.append(f"- action {'rehearsed' if a['rehearsal'] else 'run'} at {iso(a['time_ms'])} UTC: {a['what']}"
                     + ("" if a["ok"] else " (failed)")
                     + (" The alerts recovered after it." if a["effective"] is True else "")
                     + (" The alerts did not recover in the time it should take: it did not show."
                        if a["effective"] is False and not a["undone"] else "")
                     + (" It was undone when the diagnosis was revised." if a["undone"] else ""))
    return lines


def began_ms(occurrence_time):
    """The answer's occurrence_time (ISO 8601; the agent gives it whether or not the question asks) as epoch ms."""
    try:
        t = datetime.fromisoformat(str(occurrence_time).replace("Z", "+00:00"))
    except ValueError:
        return None
    return int((t if t.tzinfo else t.replace(tzinfo=timezone.utc)).timestamp() * 1000)


def examined_services(tool_log):
    """The services the tool calls named (their `service` and `entity` arguments), as service names."""
    names = set()
    for call in tool_log:
        try:
            args = json.loads(call.get("arguments") or "{}")
        except (TypeError, ValueError):
            continue
        values = []
        for key in ("service", "entity", "services", "entities"):
            v = args.get(key)
            values += v if isinstance(v, list) else [v] if v else []
        for v in values:
            if isinstance(v, str) and not v.startswith("node:"):
                n = service_name(v)
                if n:
                    names.add(n)
    return sorted(names)
