"""The session worker: the same loop, tools and telemetry as the local worker (executors/rca_agent.py), on a model
that keeps a conversation, so what was found before is used instead of found again.

The local worker is trained on two bare question forms and starts from nothing on every run. That is the main
line, and it is what a fresh, unanchored look at more data is good for. It cannot take what a person says, and it
cannot be told what earlier runs found. The session worker is the fallback for those two things (core/tickets.owed):

    third_opinion   two runs disagree: it reads the Ticket's notes (both claims with their evidence, what was
                    examined), checks what tells them apart, and submits the root cause it finds. Its Report is one
                    more claim, counted like any other
    person          a person's messages the Router gave the Ticket: the task is what they ask. It is told the
                    goal, not how to answer each kind of message (no list of cases covers what people write), and
                    given what an investigator in its seat would have: the telemetry tools, `read` over its own
                    Ticket's records (app/lookups.py, scoped: the Ticket, every run and its steps, the person's
                    messages with the chat around each), and `report` for its words to the person, from which
                    the Router tells them (the prototype's Executor reports; the main Session relays). A
                    root cause other than the Ticket's conclusion goes through submit_answer, as any claim
    review          the Ticket ended because its alerts recovered, with a conclusion no second look settled (one
                    run named it, a disagreement awaited its third opinion, three runs gave three answers): it looks
                    once more with the data to the end, as a third opinion would, and may find the alerts were
                    noise. Noise Tickets end within minutes, before any other run comes, and their one run names
                    some small anomaly; the recovery itself says nothing about which claim was right
    mitigate        the Ticket has a conclusion to repair: it chooses what the harness does about it, one of the
                    runbook's actions on the diagnosed service or a person (`propose_action`), from the incident's
                    evidence. It reads the runbook as a reference (`read` runbook: what each action would do here,
                    its risk, its way back, how soon it should show, how the kind of fault is repaired by hand), what
                    was already done on this incident and what the alerts did after it, and the ended incidents
                    (`read` incidents, incident/<id>, their runs and steps): an earlier incident that looks like
                    this one may say which action did not show there and what did. Whether a past action applies
                    is its judgement on the evidence, not a rule; the runbook refuses only what cannot act on the
                    diagnosis, and whether the action runs at once or is put to the person is the Policy's. It may
                    choose no action (`none`, saying why): a prediction that the alerts recover on their own, which
                    the Engine checks (core/engine.py, expectations). And looking at the evidence to choose, it may
                    find the conclusion wrong: then it submits the root cause it finds instead, one more claim
                    counted like any other (once per conclusion, so a choice still follows)

It may also find the alerts are noise (`noise`: they fired on their own, nothing failing; the question says so, as
for the local worker, executors/rca_agent.py). The local worker rarely does (trained only on cases with a fault, it
names some root cause), so its runs on a Ticket opened on noise disagree and the dissent comes here.

What it cannot do is set by its tools, not by its prompt: it has none that act on the system (it proposes; the
mitigation Executor runs what the Policy or the person allows), talks to the person only through its report, and
reads other Tickets only once they have ended. A call to a tool the turn does not offer is answered with an error
and the tools it has, never run.

One conversation per Ticket, kept on disk next to the episodes and continued on the worker's next run on that
Ticket: the first turn is the local worker's own question and case overview, each later turn is the Ticket's notes
as they are then and the task, and a later run on an alert is told its own question too (the local worker's: the
alert it is asked about and the window it now has). The Ticket's notes are the record; the conversation is what makes
a follow-up question cheap. It only grows: no earlier message is rewritten, so each request reuses the model's
cache of everything before it (rewriting an earlier turn's tool outputs to make them shorter made each later run
recompute that turn at the uncached price, which cost more than the shorter text saved), and an earlier query's
output stays there to read. With tools, the model's reasoning of every earlier turn has to be sent back in any case.
The telemetry a turn can read is cut at its dispatch time, as for the local worker. A run that starts a Store
anew starts the conversations anew (`reset`): Ticket ids repeat from one replay to the next.

Experience (app/experience.py), when the worker keeps it: its `read` reaches the lessons of earlier incidents, which
it reads when it judges an earlier incident may be like this one; and after a Ticket whose runs went between root
causes ends with something outside the runs having shown which was right, one more turn without tools, in the same
conversation where there is one, writes that incident's lesson and may retire an earlier lesson the incident
contradicts (`learn`).
"""
import json
import shutil
import time
from pathlib import Path

from ..core.model import NO_ACTION, Report, clock
from ..core.runs import Stoppable
from .rca_agent import AgentExecutor, examined_services, notes_lines
from .runbook import CHOICES, NotApplicable, build


TASKS = {
    "third_opinion": "Two runs on this incident disagree (above). Check with the data now available what tells their "
                     "claims apart: what each explains and what it leaves unexplained. If an action already ran on "
                     "one of the claims (above), check whether that service's symptoms eased after it: that is "
                     "evidence for that claim. Then call submit_answer with the root cause you find; it may be "
                     "either of theirs or neither.",
    "person": "The on-call person wrote to this incident:\n{said}\nYou are its investigator: do what they ask. Read "
              "what you need (`read` over this incident's records, the telemetry tools), then give them your answer "
              "with `report`. A root cause other than the one the investigation holds now (above) goes through "
              "submit_answer, and only on evidence: it reopens the incident's conclusion.",
    "mitigate": "The investigation holds the conclusion above. Choose what the harness does about it now: one action "
                "of the runbook on the diagnosed service, or a person. `read` runbook says what each action would do "
                "here, its risk, how it is undone, how soon it should show, and how this kind of fault is repaired "
                "by hand. Choose from this incident's evidence: what the telemetry shows about the diagnosed service, "
                "the actions already taken on this incident and what the alerts did after them, and what was done on "
                "earlier incidents like this one and whether it showed (`read` incidents, incident/<id>). Then call "
                "propose_action.{claim}",
    "review": "The incident's alerts have all recovered and it is about to be closed, but its conclusion (above) was "
              "never settled by a second look: one run named it, or the runs disagreed. Check it with the data now "
              "available, as a third opinion would: whether the evidence shows a component failing and the alerts "
              "following from it, or the alerts fired on their own with nothing failing (noise). Then call "
              "submit_answer with the root cause you find: the conclusion, another one, or noise.",
    "diagnose": "Find the root cause with the data now available and call submit_answer.",
}
LEARN = ("The incident has ended ({ended}). Its notes as they stand at the end are above. {between} What showed "
         "which was right: {why}.\n{related}\n"
         "Write what the investigator of a later incident that goes between the same should know, as one JSON object "
         "and nothing else:\n"
         '{{"lesson": true or false, "symptoms": "<what alerted, one sentence>", '
         '"telling_apart": "<the check in the evidence that tells these apart (the root causes, or which repair '
         'fits) and what it showed here>", '
         '"retire": [{{"id": "<lesson id>", "reason": "<what in this incident contradicts it>"}}]}}\n'
         "Write no times, dates or ids in the text: the lesson is for other incidents. Set lesson to false when this "
         "incident teaches nothing a later one could use. Retire a lesson above only when this incident's evidence "
         "contradicts it, and say what does; leave the rest.")
LEARN_SYSTEM = ("You are the session worker of an on-call harness: you settle what investigation runs disagree on. "
                "Answer with one JSON object and nothing else.")
OUT_OF_CALLS = ("You have used all {max_tool_calls} tool calls of this turn. Finish now: `report`, or submit_answer "
                "with your best answer.")     # a person's task; a diagnosing one is told the local worker's
OUT_OF_CALLS_CHOOSE = ("You have used all {max_tool_calls} tool calls of this turn. Choose now: call propose_action.")
CHOOSE_NUDGE = "Continue with a tool call, or call propose_action with your choice."
CLAIM = (" If the evidence shows the conclusion is wrong, call submit_answer with the root cause you find instead of "
         "choosing: it counts as one more claim on the incident, and the choice follows the investigation.")
REPORT = {"type": "function", "function": {
    "name": "report",
    "description": "Your words to the on-call person: the answer to what they asked, what you checked and what it "
                   "showed, or one concrete question back when you cannot tell what they mean. The Router tells the "
                   "person from it. In their language, at most 200 words; give the numbers and lines you found. Actions "
                   "on the system are proposed in a step of their own (the proposal in the notes), which the person "
                   "approves: weigh that one rather than proposing another.",
    "parameters": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}}}


PROPOSE = {"type": "function", "function": {
    "name": "propose_action",
    "description": "What the harness does about the incident's conclusion: one action of the runbook, which acts on the "
                   "diagnosed service, or `escalate` to a person. Whether it runs at once or is put to the person is "
                   "the harness's Policy, not yours. The alerts recovering within the action's settle time is what "
                   "shows it worked; if they do not, the incident is looked at again and you choose again. `none`: "
                   "no action now, when the evidence says the alerts are going away on their own or nothing needs "
                   "repairing; the harness then expects them to recover on their own soon, and if they do not, "
                   "you choose again.",
    "parameters": {"type": "object", "properties": {
        "action": {"type": "string", "enum": list(CHOICES) + [NO_ACTION]},
        "why": {"type": "string", "description": "In Chinese, shown to the person with the proposal: what in this "
                                                 "incident's evidence, and in an earlier incident's if one was like "
                                                 "it, makes this the action to take; for escalate, what a person has "
                                                 "to do"},
        "evidence": {"type": "array", "items": {"type": "string"},
                     "description": "the observations it rests on, each with its numbers"}},
        "required": ["action", "why"]}}}


def may_claim(ticket):
    """Whether a choice of action may submit a root cause instead: not when an earlier choice on the present
    conclusion already did (it is a claim then, and a choice still has to follow)."""
    since = ticket.conclusion.get("since_ms", 0)
    return not any(a.task == "mitigate" and a.report is not None and a.report.root_causes
                   and a.dispatched_ms >= since for a in ticket.assignments[:-1])


def between(ticket):
    """What the ended Ticket went between, for its lesson: root causes its runs named, repairs its actions tried."""
    from ..app.experience import confused, repairs
    claims, tried = confused(ticket), repairs(ticket)
    said = {True: "showed", False: "did not show", None: "not judged"}
    return " ".join(x for x in (
        f"Its runs went between these root causes: {' vs '.join(f'{c} ({t})' for c, t in claims)}."
        if len(claims) >= 2 else "",
        f"Its actions went between repairs: {'; '.join(f'{k} on {sv} {said[ok]}' for k, sv, ok in tried)}."
        if any(ok is False for _, _, ok in tried) else "") if x)


class SessionWorker(AgentExecutor):
    chooses = True      # it chooses the action on a conclusion (task `mitigate`); the local worker does not
    reviews = True      # it reviews an ended Ticket's unchecked conclusion (task `review`)

    def __init__(self, client=None, out_dir=None, max_tool_calls=None):
        from rca_agent.agent.loop import ChatClient
        self.client = client or ChatClient()
        self.out_dir = Path(out_dir) if out_dir else None
        self.max_tool_calls = max_tool_calls     # per turn; None: the student's budget
        self._readers, self._kept = {}, {}
        self.learns = False               # keep experience (app/experience.py), in the Store `records` reads
        self.records = None               # ticket id -> its records, scoped (app/lookups.Lookups); runtime.build sets it

    def reset(self):
        """Forget the conversations: a run on a new Store numbers its Tickets from the start again."""
        self._kept = {}
        if self.out_dir and (self.out_dir / "sessions").exists():
            shutil.rmtree(self.out_dir / "sessions")
        return self

    def _path(self, event, ticket):
        return self.out_dir / "sessions" / f"{event.event_id}.{ticket.id}.json" if self.out_dir else None

    def _load(self, event, ticket):
        path = self._path(event, ticket)
        if path is None:
            return self._kept.get(ticket.id, {"messages": [], "turns": []})
        return json.loads(path.read_text()) if path.exists() else {"messages": [], "turns": []}

    def _save(self, event, ticket, session):
        path = self._path(event, ticket)
        if path is None:
            self._kept[ticket.id] = session
            return ""
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(session, ensure_ascii=False))
        return str(path)

    @staticmethod
    def turn_message(ticket, now_ms, question=""):
        """What a turn is told: the time the telemetry now reaches, this run's question when the conversation opened
        on another (`question`), the Ticket's notes, the task."""
        assignment = ticket.assignments[-1]
        seen = ticket.assignments[-2].messages if len(ticket.assignments) > 1 else 0    # by the run before this one
        said = "\n".join(f"«{m.text}»" for m in ticket.inputs[seen:])
        asked = ["This run's question (the local worker is asked the same):", question, ""] if question else []
        return "\n".join([f"[{clock(now_ms)} UTC: the telemetry now reaches this time]"] + asked + notes_lines(ticket)
                         + ["", TASKS.get(assignment.task, TASKS["diagnose"]).format(
                             said=said, claim=CLAIM if may_claim(ticket) else "")])

    def learn(self, source, ticket, related, why, now_ms):
        """After the Ticket ended: its lesson, as the worker answers it (a dict), or {"error": ...}. One turn without
        tools, continuing the Ticket's conversation when the worker had one."""
        from ..app.experience import Experience
        from ..app.prompts import parse_json
        event = (source.replay(ticket.event_id) if ticket.event_id else None) or type("E", (), {"event_id": "none"})
        session = self._load(event, ticket)
        messages = session["messages"]
        if not messages:
            messages.append({"role": "system", "content": LEARN_SYSTEM})
        ended = (f"{ticket.end_reason or ticket.state} at {clock(ticket.ended_ms)} UTC" if ticket.ended_ms
                 else ticket.end_reason or ticket.state)
        held = ticket.conclusion
        ended += (f"; the conclusion it ended with: {held['component']} ({held.get('fault_type', '')}, "
                  f"{ {'one': 'one run named it', 'agreed': 'two runs named it', 'reviewed': 'settled by one more look', 'unsettled': 'three runs gave three answers'}.get(held.get('basis'), held['state']) })" if held else
                  "; it ended without a conclusion")
        shown = (["Lessons kept from earlier incidents about the same root causes (ids for `retire`):"]
                 + [f"- {Experience.line(d)}" for d in related]) if related else ["No earlier lessons are near it."]
        messages.append({"role": "user", "content": "\n".join(
            [f"[{clock(now_ms)} UTC]"] + notes_lines(ticket)
            + ["", LEARN.format(why=why, ended=ended, related="\n".join(shown), between=between(ticket))])})
        started = time.time()
        try:
            response = self.client.chat(messages)
            msg = response["choices"][0]["message"]
            text = msg.get("content") or ""
            assistant = {"role": "assistant", "content": text}
            if msg.get("reasoning_content"):
                assistant["reasoning_content"] = msg["reasoning_content"]
            messages.append(assistant)
            answer = parse_json(text)
        except Exception as e:  # noqa: BLE001 - no lesson this time; the incident record stands as it is
            answer = {"error": f"{type(e).__name__}: {str(e)[:200]}"}
        session["turns"].append({"assignment": 0, "task": "learn", "at": clock(now_ms), "end_reason":
                                 answer.get("error", "answered"), "tool_calls": 0,
                                 "seconds": round(time.time() - started, 1)})
        self._save(event, ticket, session)
        return answer

    def run(self, source, ticket, now_ms):
        from rca_agent.agent import prompts
        from rca_agent.agent.loop import _label, budget
        from rca_agent.agent.tool_schemas import TOOL_SCHEMAS
        from rca_agent.agent.tools import Context
        from rca_agent.data.case_view import CaseView
        from rca_agent.data.schema import Case
        event = source.replay(ticket.event_id) if ticket.event_id else None
        if event is None:
            return Report(end_reason="error: no telemetry recorded for this time", seconds=1)
        if hasattr(event, "prepare"):                 # a live recording: export up to now
            event.prepare(now_ms)
        assignment = ticket.assignments[-1]
        question, start, end, meta = self.question(ticket, now_ms, event)
        case = Case("casegen", f"{event.event_id}/{ticket.id}/a{assignment.number}", question, start, end, "harness",
                    meta)
        limit = self.max_tool_calls or budget(case)    # the local worker's budget on the same question
        ctx = Context(CaseView(case, self._reader(event), event.window_start_ms, min(now_ms, event.window_end_ms)))
        session = self._load(event, ticket)
        messages = session["messages"]
        continued = bool(messages)
        if not continued:
            messages += [{"role": "system", "content": prompts.system_prompt()},
                         {"role": "user", "content": prompts.question_message(ctx.view, ctx)}]
        asked = question if continued and assignment.task in ("diagnose", "third_opinion", "review") else ""
        messages.append({"role": "user", "content": self.turn_message(ticket, now_ms, asked)})
        from ..app.lookups import WORKER_READ
        choosing = assignment.task == "mitigate"
        claims = not choosing or may_claim(ticket)
        tools = [{"type": "function", "function": s} for s in TOOL_SCHEMAS
                 if claims or s["name"] != "submit_answer"] + [WORKER_READ]
        if assignment.task == "person":
            tools += [REPORT]
        if choosing:
            tools += [PROPOSE]
        started, usage, log = time.time(), [], []
        chosen = {}
        try:
            client = Stoppable(self.client)              # cut if no longer wanted (core/runs.py)
            end_reason, text, chosen = self._turn(ctx, messages, tools, assignment.task, usage, log, limit,
                                                  ticket, now_ms, client)
            types = meta.get("fault_types")
            if types and ctx.answer is not None:
                _label(ctx, client, messages, types, usage, log, meta.get("fault_type_descriptions"))
        except Exception as e:  # noqa: BLE001 - the Report says the run broke; the conversation keeps what there is
            end_reason, text = f"error: {type(e).__name__}: {str(e)[:300]}", ""
        calls = sum(1 for x in log if x.get("phase") != "label")
        seconds = round(time.time() - started, 1)
        session["turns"].append({"assignment": assignment.number, "task": assignment.task, "at": clock(now_ms),
                                 "end_reason": end_reason, "tool_calls": calls, "seconds": seconds,
                                 "prompt_tokens": max((u.get("prompt_tokens", 0) for u in usage), default=0),
                                 "cache_hit_tokens": sum(u.get("prompt_cache_hit_tokens", 0) for u in usage),
                                 "cache_miss_tokens": sum(u.get("prompt_cache_miss_tokens", 0) for u in usage)})
        transcript = self._save(event, ticket, session)
        if choosing and ctx.answer is None:
            return Report(action=chosen, end_reason=end_reason, tool_calls=calls, max_tool_calls=limit,
                          seconds=seconds, transcript=transcript, examined=examined_services(log))
        if ctx.answer is not None:                    # a claim, with the words for the person when it reported too
            report = self.report({"answer": ctx.answer, "end_reason": end_reason, "tool_calls": calls,
                                  "max_tool_calls": limit, "seconds": seconds, "tool_log": log},
                                 transcript)
            report.text = text
            return report
        return Report(text=text, end_reason=end_reason, tool_calls=calls, max_tool_calls=limit,
                      seconds=seconds, transcript=transcript, examined=examined_services(log))

    def _turn(self, ctx, messages, tools, task, usage, log, limit, ticket=None, now_ms=None, client=None):
        """Model turns until an answer is submitted or, on a person's task, the worker reports to the person
        (`report`, or plain text), or, on a choice of action, it proposes one (`propose_action`, which the runbook
        must be able to build on the conclusion: one it cannot is answered with why, and the worker chooses again).
        The local worker's own loop (rca_agent.agent.loop._loop), so the same budget is spent the same way: a
        repeated call is answered from its earlier output, the last calls are counted down, the last forced answer is
        taken as it is. `read`, `report` and `propose_action`, the harness's own tools, run here. Returns (how the
        run ended, the words for the person, the chosen action)."""
        from rca_agent.agent.loop import _loop
        said = {"text": "", "action": {}}
        text_ends = task == "person"
        offered = [t["function"]["name"] for t in tools]

        def own_tool(name, arguments):
            if name not in offered:         # a tool of another task: the model's habit, not this turn's tools
                return f"ERROR: there is no tool {name} in this step. The tools here: {', '.join(offered)}."
            if name == "propose_action":
                args = json.loads(arguments or "{}") or {}
                held = ticket.conclusion if ticket is not None else {}
                choice = str(args.get("action", ""))
                if choice != NO_ACTION:
                    try:
                        build(choice, held.get("component", ""), held.get("fault_type", ""))
                    except NotApplicable as exc:
                        return f"ERROR: {exc}. Choose another."
                said["action"] = {"action": choice, "why": str(args.get("why", "")).strip(),
                                  "evidence": [str(e) for e in args.get("evidence") or []]}
                return "Proposed."
            if name == "report":
                said["text"] = str((json.loads(arguments or "{}") or {}).get("text", "")).strip()
                return "Sent to the person through the Router."
            if name == "read":
                resource = str((json.loads(arguments or "{}") or {}).get("resource", ""))
                rows = (self.records(ticket.id).read(resource, now_ms) if self.records and ticket is not None
                        else {"error": "no records here"})
                return json.dumps(rows, ensure_ascii=False)
            return None

        def ended(assistant):
            if said["action"]:
                return "proposed"
            if said["text"]:
                return "reported"
            if text_ends and not assistant.get("tool_calls") and assistant["content"].strip():
                said["text"] = assistant["content"].strip()
                return "answered"
            return None

        submit_only = [t for t in tools if t["function"]["name"] in ("submit_answer", "report", "propose_action")]
        choosing = task == "mitigate"
        end = _loop(ctx, client or self.client, messages, tools, submit_only, limit, usage, log, own_tool=own_tool,
                    ended=ended, limit_message=OUT_OF_CALLS_CHOOSE if choosing else OUT_OF_CALLS if text_ends else None,
                    nudge_message=CHOOSE_NUDGE if choosing else None)
        return end, said["text"], said["action"]
