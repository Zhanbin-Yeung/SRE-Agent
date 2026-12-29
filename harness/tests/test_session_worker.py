"""The session worker: one conversation per Ticket, its tasks (a person's message, third opinion, review),
and the experience it keeps across incidents.

    python -m pytest tests
"""
import json

from oncall.core.engine import Engine
from oncall.core.model import Mandate, Ticket
from oncall.core.store import MemoryStore
from oncall.executors.scripted import ScriptedExecutor
from oncall.policy import Policy
from oncall.sources.alerts import AlertReplay
from helpers import EVENT, ScriptedAssessment, ScriptedDispatch, ScriptedReplies, Staggered, ToolClient, act, said, utc_ms


def test_lesson_leak_screen():
    """A lesson that names an event, a clock time or a Ticket fits that incident only and is dropped."""
    from oncall.app.experience import leaks
    assert leaks("Ignore a batch at 07:28 on ev-20261021T073234Z") and leaks("as in t001") and not leaks(
        "A batch of only p99 alerts on frontend is noise.")


def test_session_worker_takes_the_persons_message_and_the_third_opinion():
    """The local worker is the main line; the session worker runs once for a person's message to the Ticket (its
    plain answer is relayed, the conclusion untouched) and once for a dissent (the third opinion), and the next
    alerts go to the local worker again. A dissent the third opinion does not uphold reaches nobody. An approval
    given while the dissent stands waits for the third opinion."""
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.sources.chat import ChatSource
    store = MemoryStore()
    chat = ChatSource(store)
    local = ScriptedExecutor([("frontend-proxy", "slowResource")] + [("payment", "httpError5xx")] * 2
                             + [("checkout", "httpError5xx")], seconds=20)
    session = ScriptedExecutor(["日志里是 card declined，07:33 起 41 次", ("payment", "httpError5xx")], seconds=20)
    dispatch = ScriptedDispatch([said("[t002] 收到，调查会接着查。", act("attach", "t002")),
                                 said("", act("approve", "t002"))])
    replies = ScriptedReplies()
    e = Engine(Staggered(), Policy(), local, ScriptedAssessment(), replies, dispatch=dispatch, chat=chat,
               mitigation=Mitigation(FakeCommands()), store=store, log=lambda s: None, session_worker=session)
    e.run(stop_ms=utc_ms(7, 35, 15))                          # t002: payment at 07:34:48, preliminary
    fault = e._ticket("t002")
    assert fault.conclusion["state"] == "preliminary" and not fault.running    # proposed on the preliminary one
    assert fault.proposal["state"] == "proposed" and "诊断是初步判断" in [d["text"] for _, d in store.rows("outbox")][-1]
    chat.post("me", "t002 的错误日志具体是什么", 0)
    e.receive(utc_ms(7, 35, 20))
    assert (fault.assignments[-1].worker, fault.assignments[-1].task) == ("session", "person")
    e.run(stop_ms=utc_ms(7, 36, 52))                          # the accounting alert's run names payment: agreed
    answered = next(a.report for a in fault.assignments if a.task == "person")
    assert answered.status == "answer" and answered.text.startswith("日志里是 card declined")
    assert fault.agreed and fault.proposal["state"] == "proposed"
    e.run(stop_ms=utc_ms(7, 37, 29))                          # the fraud-detection alerts' run: checkout
    assert fault.dissent["component"] == "checkout" and fault.diagnosis == "payment" and fault.running
    from oncall.app.dispatch import Staged                    # what the Router is told when it approves now
    assert "third opinion decides first" in Staged(e.tickets, Policy()).run("approve", {"ticket_id": "t002"})["result"]
    chat.post("me", "批准 t002", 0)
    e.receive(utc_ms(7, 37, 30))
    assert fault.proposal["state"] == "approved_waiting" and not fault.actions
    e.run()
    assert [(a.worker, a.task, a.report.status) for a in fault.assignments] == [
        ("local", "diagnose", "claim"), ("session", "mitigate", "proposal"), ("session", "person", "answer"),
        ("local", "diagnose", "claim"), ("local", "diagnose", "claim"), ("session", "third_opinion", "claim")]
    assert session.seen == [("person", "payment"), ("third_opinion", "payment")]   # its choice of action took no claim
    assert fault.agreed and fault.diagnosis == "payment" and fault.conclusion["by"] == [1, 4, 6]
    assert not fault.dissent and not fault.replaced
    assert [x[1] for x in replies.events if x[0] == "t002"] == ["preliminary", "answer", "agreed", "ended"]
    assert fault.proposal["state"] == "done" and fault.actions[0]["approved_by"] == "me"   # ran once the third agreed
    record = store.get("incident", "t002")
    assert record["investigation"]["answers"][0]["assignment"] == 3
    assert any(x["what"].startswith("assignment 6 dispatched to the session worker (third_opinion)")
               for x in record["timeline"])


def test_session_worker_keeps_one_conversation_per_ticket(tmp_path):
    """The session worker's first turn on a Ticket is the local worker's question; each turn adds the Ticket's
    notes and the task; a plain text ends a turn on a person's message, submit_answer ends a third opinion; the
    conversation continues on disk and only grows (no earlier message is rewritten); a later run on an alert is
    told its own question; within a run a repeated call is answered from its earlier output (the local worker's
    loop)."""
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report
    from oncall.executors.session_worker import SessionWorker
    source = AlertReplay(EVENT)
    alerts = [t for t in source.triggers() if t.status == "OCCURRED" and t.service == "payment"]
    t = Ticket(id="t9", mandate=Mandate("inferred", "r", ()), opened_ms=alerts[0].time_ms,
               event_id=EVENT, alerts=alerts)
    now = alerts[0].time_ms + 60000
    lifecycle.receive(t, lifecycle.dispatch(t, now), Report(root_causes=[{"component": "payment", "reason": "Invalid token"}],
                                                            labels=["codeDefect"], end_reason="agent",
                                                            evidence=["payment error_rate 0 -> 1"], examined=["payment"]),
                      now + 30000)
    lifecycle.deliver_message(t, source.triggers()[0].__class__(id="m1", lane="chat", time_ms=now + 40000,
                                                                kind="message", text="错误日志具体是什么", author="me"))
    lifecycle.dispatch(t, now + 60000, *lifecycle.owed(t))
    client = ToolClient([("search_logs", {"service": "payment", "level": "error"}), "日志：Invalid token，共 12 条"])
    worker = SessionWorker(client=client, out_dir=tmp_path)
    report = worker.run(source, t, now + 60000)
    assert report.text == "日志：Invalid token，共 12 条" and not report.root_causes and report.tool_calls == 1
    assert report.examined == ["payment"] and report.end_reason == "answered"
    first = client.sent[0]
    assert [m["role"] for m in first] == ["system", "user", "user"] and first[1]["content"].startswith("An alert fired:")
    assert "run 1 claimed payment (codeDefect): Invalid token" in first[2]["content"]
    assert "«错误日志具体是什么»" in first[2]["content"] and "do what they ask" in first[2]["content"]
    lifecycle.receive(t, t.assignments[-1], report, now + 90000)

    lifecycle.receive(t, lifecycle.dispatch(t, now + 90000), Report(root_causes=[{"component": "checkout", "reason": "x"}],
                                                                    labels=["codeDefect"], end_reason="agent"), now + 120000)
    assert lifecycle.owed(t) == ("session", "third_opinion")
    lifecycle.dispatch(t, now + 120000, *lifecycle.owed(t))
    kept = json.loads((tmp_path / "sessions" / f"{EVENT}.t9.json").read_text())["messages"]
    client.script = [("search_logs", {"service": "payment", "level": "error"}),
                     ("search_logs", {"level": "error", "service": "payment"}),
                     ("submit_answer", {"root_causes": [{"component": "payment", "reason": "token validation fails"}],
                                        "evidence": ["payment logs: Invalid token"]}),
                     ("choose_fault_type", {"fault_types": ["codeDefect"]})]
    report = worker.run(source, t, now + 120000)                   # a new worker object would read the same file
    assert report.component == "payment" and report.labels == ["codeDefect"] and report.end_reason == "submitted"
    assert report.evidence == ["payment logs: Invalid token"]
    second = client.sent[2]                                        # the first request of the second turn
    assert second[:len(kept)] == kept and len(second) == len(kept) + 1          # the first turn as it was, untouched
    assert "run 3 disagreed and claimed checkout" in second[-1]["content"] and "Two runs on this incident disagree" in second[-1]["content"]
    assert "This run's question" in second[-1]["content"] and "An alert fired:" in second[-1]["content"]
    assert client.sent[4][-1]["role"] == "tool" and client.sent[4][-1]["content"].startswith("Same call as call 1")
    saved = json.loads((tmp_path / "sessions" / f"{EVENT}.t9.json").read_text())
    assert [(x["task"], x["end_reason"]) for x in saved["turns"]] == [("person", "answered"), ("third_opinion", "submitted")]
    assert all("cache_hit_tokens" in x and "cache_miss_tokens" in x for x in saved["turns"])
    assert lifecycle.receive(t, t.assignments[-1], report, now + 150000) == "agreed" and t.conclusion["by"] == [1, 4]

    # two messages arrive during a run: the next turn is told both; a run on a new Store starts the conversations anew
    lifecycle.dispatch(t, now + 150000)
    for i, text in enumerate(["日志还在报吗", "是不是 checkout"]):
        lifecycle.deliver_message(t, alerts[0].__class__(id=f"m{i + 2}", lane="chat", time_ms=now + 160000,
                                                         kind="message", text=text, author="me"))
    lifecycle.receive(t, t.assignments[-1], Report(root_causes=[{"component": "payment", "reason": "x"}]), now + 170000)
    lifecycle.dispatch(t, now + 170000, *lifecycle.owed(t))
    told = SessionWorker.turn_message(t, now + 170000)
    assert "«日志还在报吗»\n«是不是 checkout»" in told and "«错误日志具体是什么»" not in told
    worker.reset()
    assert not (tmp_path / "sessions").exists()


class LearningWorker(ScriptedExecutor):
    """A scripted session worker that keeps experience: its lesson after a Ticket ended is scripted, and it notes
    which lessons it was shown then."""
    learns = True

    def __init__(self, claims, lessons, **kw):
        super().__init__(claims, **kw)
        self.lessons, self.learnt = list(lessons), []

    def learn(self, source, ticket, related, why, now_ms):
        self.learnt.append((ticket.id, why, [d["id"] for d in related]))
        return self.lessons.pop(0)


def test_experience_lessons_are_written_read_and_retired():
    """A Ticket whose runs went between root causes and whose conclusion something verified leaves a lesson when it
    ends; the next incident's session worker can read it (`read` lessons, lesson/<id>), the Router cannot; a later
    lesson may retire it with a reason, and a retired lesson is kept in the Store but no longer listed. A lesson naming
    a time is dropped; a Ticket whose runs named one root cause leaves none, and neither does one nothing verified."""
    from oncall.app.lookups import Lookups
    from oncall.app.experience import Experience, worth_learning
    confirmed = lambda ticket: "the on-call person confirmed its root cause"  # noqa: E731
    lesson = {"lesson": True, "symptoms": "checkout and payment error rates rise together.",
              "confused": ["payment", "checkout"], "telling_apart": "the earliest error span is in payment.",
              "retire": []}
    contradicts = lambda id: {"lesson": True, "symptoms": "checkout and payment errors again.",  # noqa: E731
                              "confused": ["payment", "checkout"], "telling_apart": "errors began in checkout's own "
                              "handler, payment received no calls.", "retire": [{"id": id, "reason": "the earliest "
                              "error span was in checkout this time"}, {"id": "x9999", "reason": "not shown"}]}

    def first_run(store, session, local_claims):
        local = ScriptedExecutor(local_claims, seconds=20)
        e = Engine(Staggered(), Policy(), local, ScriptedAssessment(), ScriptedReplies(), store=store,
                   log=lambda s: None, session_worker=session, experience_verify=confirmed)
        e.run()
        return e

    # the first incident: runs 3 and 4 disagree on the fraud-detection alert, the session worker relates them
    store1 = MemoryStore()
    worker1 = LearningWorker([("payment", "httpError5xx")], [lesson], seconds=20)
    e1 = first_run(store1, worker1, [("frontend-proxy", "slowResource")] + [("payment", "httpError5xx")] * 2
                   + [("checkout", "httpError5xx")])
    assert worth_learning(e1._ticket("t002")) == ""                         # recovered: nothing verified it
    assert worth_learning(e1._ticket("t002"), confirmed) == confirmed(None) and worth_learning(e1._ticket("t001"), confirmed) == ""
    assert worker1.learnt == [("t002", confirmed(None), [])]
    [(id1, x1)] = store1.rows("experience")
    assert x1["status"] == "active" and x1["confused"] == ["checkout", "payment"] and x1["ticket"] == "t002"
    assert x1["claims"] == [["payment", "httpError5xx"], ["checkout", "httpError5xx"]]
    assert x1["conclusion"] == {"component": "payment", "fault_type": "httpError5xx", "state": "agreed"}
    assert x1["services"] == ["accounting", "checkout", "fraud-detection", "payment"] and x1["action"] == ""

    # the next incident starts with that lesson: the session worker's turn is shown it, and its lesson retires it
    store2 = MemoryStore()
    worker2 = LearningWorker([("checkout", "httpError5xx")], [contradicts(id1)], seconds=20)
    local = ScriptedExecutor([("frontend-proxy", "slowResource")] + [("payment", "httpError5xx")] * 2
                             + [("checkout", "httpError5xx")], seconds=20)
    e2 = Engine(Staggered(), Policy(), local, ScriptedAssessment(), ScriptedReplies(), store=store2,
                log=lambda s: None, session_worker=worker2, experience_seed=store1, experience_verify=confirmed)
    listed = Lookups(store2, e2.tickets, scope="t002").read("lessons", 0)     # seeded: readable before the run
    assert [d["id"] for d in listed["lessons"]] == [id1] and listed["lessons"][0]["confused"] == (
        "payment (httpError5xx) vs checkout (httpError5xx)")
    full = Lookups(store2, e2.tickets, scope="t002").read(f"lesson/{id1}", 0)
    assert full["telling_apart"] == "the earliest error span is in payment." and "error" in Lookups(
        store2, e2.tickets).read("lessons", 0)                              # the Router does not read them
    e2.run()
    assert worker2.learnt[0][2] == [id1]                                    # the writer sees the lesson near it
    old, new = store2.get("experience", id1), store2.get("experience", "x0002")
    assert old["status"] == "retired" and old["retired"]["reason"].startswith("the earliest error span was in checkout")
    assert new["status"] == "active" and store1.get("experience", id1)["status"] == "active"   # the seed is a copy
    assert [d["id"] for d in Lookups(store2, e2.tickets, scope="t002").read("lessons", 0)["lessons"]] == ["x0002"]

    # a lesson that names a time, or says there is nothing to learn, is not kept
    x = Experience(MemoryStore())
    leaky = lesson | {"telling_apart": "payment errors from 07:33 on."}
    assert x.add(e2._ticket("t002"), leaky, "why", 0)[0] is None and x.add(e2._ticket("t002"), leaky, "why", 0)[2]
    assert x.add(e2._ticket("t002"), {"lesson": False}, "why", 0) == (None, [], "nothing to learn, as the session worker answered")


def test_experience_written_only_on_what_verified_a_conclusion():
    """Recovered alerts verify nothing, and neither does an action that did not show (it says which conclusion was
    wrong, not which was right); an action that ran on a conclusion and showed does, and so does a person's noise
    mark; a rehearsal does not. Lessons are found by the root causes at issue (the conclusion and the dissent), not
    by the services that alerted."""
    from oncall.app.experience import Experience, at_issue, verified
    from oncall.core.model import Trigger
    t = Ticket("t9", Mandate("inferred", "new-incident", ()), 0, alerts=[Trigger(
        id="a1", lane="", time_ms=0, status="OCCURRED", rule_id="error_rate", entity_id="e1", service="frontend")])
    t.conclusion = {"component": "cart", "fault_type": "redisUnavailable", "state": "agreed", "by": [1, 2]}
    t.end(60_000)
    assert verified(t) == ""
    t.conclusion["outcome"] = {"state": "not_recovered", "action": "restart", "time_ms": 1, "minutes": 5}
    assert verified(t) == ""
    t.conclusion.pop("outcome")
    t.replaced = [{"component": "frontend", "fault_type": "slowResource", "outcome": {"state": "recovered"}}]
    assert verified(t).startswith("an action on an earlier conclusion (frontend) showed")
    t.replaced, t.end_reason = [], "marked as noise by lin: 误报"
    assert verified(t) == "a person marked it as noise"

    t.dissent = {"component": "product-catalog", "fault_type": "podFailure"}
    assert at_issue(t) == {"cart", "product-catalog"}
    x = Experience(MemoryStore())
    x.lessons = [{"id": "x1", "status": "active", "time_ms": 1, "confused": ["cart", "frontend"]},
                 {"id": "x2", "status": "active", "time_ms": 2, "confused": ["cart", "product-catalog"]},
                 {"id": "x3", "status": "retired", "time_ms": 3, "confused": ["cart", "product-catalog"]}]
    assert [d["id"] for d in x.relevant(t)] == ["x2"]                       # frontend alerted, but is not at issue


def test_session_worker_learn_turn(tmp_path):
    """The learn turn continues the Ticket's conversation without tools, says how the incident ended and which
    lessons are near it, and returns the JSON the model answered; the turn is kept with the conversation."""
    from oncall.core.model import Report, Trigger
    from oncall.core import tickets as lifecycle
    from oncall.executors.session_worker import SessionWorker

    class Client:
        def __init__(self):
            self.sent = []

        def chat(self, messages, tools=None):
            self.sent.append((list(messages), tools))
            return {"choices": [{"message": {"content": '```json\n{"lesson": true, "symptoms": "s", '
                                                         '"confused": ["cart"], "telling_apart": "t"}\n```'}}]}

    t = Ticket("t9", Mandate("inferred", "new-incident", ()), 0, alerts=[Trigger(
        id="a1", lane="th01", time_ms=0, status="OCCURRED", rule_id="error_rate", entity_id="e1", service="cart")])
    lifecycle.receive(t, lifecycle.dispatch(t, 0), Report(root_causes=[{"component": "cart", "reason": "r"}],
                                                          labels=["codeDefect"], end_reason="x"), 1)
    t.end(60_000, "marked as noise by me: nothing failed")
    client = Client()
    worker = SessionWorker(client=client, out_dir=tmp_path)
    near = [{"id": "x0001", "symptoms": "S.", "confused": ["cart", "valkey-cart"], "telling_apart": "T.",
             "conclusion": {"component": "cart", "fault_type": "codeDefect", "state": "agreed"}, "action": "",
             "outcome": ""}]
    answer = worker.learn(type("S", (), {"replay": lambda self, e: None})(), t, near, "a person marked it as noise",
                          120_000)
    assert answer == {"lesson": True, "symptoms": "s", "confused": ["cart"], "telling_apart": "t"}
    messages, tools = client.sent[0]
    assert tools is None and messages[0]["role"] == "system"
    asked = messages[-1]["content"]
    assert "Its runs went between these root causes: cart (codeDefect) vs noise (noise)." in asked
    assert "Its actions went between repairs" not in asked                 # no action that did not show
    assert "What showed which was right: a person marked it as noise." in asked and "[x0001] S. Confused: cart vs valkey-cart" in asked
    saved = json.loads((tmp_path / "sessions" / "none.t9.json").read_text())
    assert saved["turns"][-1]["task"] == "learn" and saved["messages"][-1]["role"] == "assistant"


def test_session_worker_reads_its_own_ticket_and_reports():
    """On a person's message the session worker has `read` over its own Ticket's records only (the person's message
    with the chat around it, here) and `report` for its words, which end the turn and reach the Router on its card."""
    from oncall.app.lookups import Lookups
    from oncall.app.replies import Replies
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report, Trigger
    from oncall.executors.session_worker import SessionWorker
    source, store = AlertReplay(EVENT), MemoryStore()
    alerts = [t for t in source.triggers() if t.status == "OCCURRED" and t.service == "payment"]
    t = Ticket(id="t9", mandate=Mandate("inferred", "r", ()), opened_ms=alerts[0].time_ms, event_id=EVENT, alerts=alerts)
    now = alerts[0].time_ms + 60000
    lifecycle.receive(t, lifecycle.dispatch(t, now), Report(root_causes=[{"component": "payment", "reason": "x"}],
                                                            labels=["codeDefect"], end_reason="agent"), now + 30000)
    store.put("outbox", "o1", {"ticket_id": "t9", "text": "[t9] 初步判断：payment", "time_ms": now + 30000})
    store.insert("inbox", {"author": "me", "text": "它的日志呢", "taken": 1, "time_ms": now + 40000})
    lifecycle.deliver_message(t, Trigger("chat/1", "chat", now + 40000, kind="message", text="它的日志呢", author="me"))
    lifecycle.dispatch(t, now + 60000, *lifecycle.owed(t))
    client = ToolClient([("read", {"resource": "ticket/t9/messages"}), ("read", {"resource": "alerts"}),
                         ("report", {"text": "payment 的错误日志：Invalid token，共 12 条"})])
    worker = SessionWorker(client=client)
    worker.records = lambda ticket_id: Lookups(store, [t], scope=ticket_id)
    report = worker.run(source, t, now + 60000)
    assert report.text == "payment 的错误日志：Invalid token，共 12 条" and report.end_reason == "reported"
    tool_outputs = [m["content"] for m in client.sent[-1] if m["role"] == "tool"]
    assert "[t9] 初步判断：payment" in tool_outputs[0] and "outside what this worker reads" in tool_outputs[1]
    lifecycle.receive(t, t.assignments[-1], report, now + 90000)

    class Router:                                     # tells the person from the worker's report, on its card
        def ask(self, kind, card, **_):
            return {"send": True, "text": f"[t9] {card['assignments'][-1]['answer']}"}
    assert Replies(Router()).reply(t, "answer", now + 90000) == "[t9] payment 的错误日志：Invalid token，共 12 条"


def test_the_session_worker_can_judge_the_alerts_noise():
    """The session worker's fault types include noise (the local worker's do not), its tasks say when to use it, and
    a Ticket concluded as noise gets no proposal."""
    from oncall.core import tickets as lifecycle
    from oncall.core.model import NOISE, Report
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.executors.session_worker import SessionWorker
    from oncall.executors.rca_agent import AgentExecutor
    source = AlertReplay(EVENT)
    alerts = [t for t in source.triggers() if t.status == "OCCURRED"][:3]
    t = Ticket(id="t5", mandate=Mandate("inferred", "r", ()), opened_ms=alerts[0].time_ms, event_id=EVENT, alerts=alerts)
    now = alerts[0].time_ms + 60000
    for n, (comp, label) in enumerate([("cart", "networkDelay"), ("frontend", "slowResource")], 1):
        lifecycle.receive(t, lifecycle.dispatch(t, now + n), Report(root_causes=[{"component": comp, "reason": "r"}],
                                                                    labels=[label], end_reason="agent"), now + n)
    assert t.dissent and lifecycle.owed(t) == ("session", "third_opinion")
    question, _, _, meta = AgentExecutor.question(t, now)      # both workers read it: the note and the type
    assert 'component "noise"' in question and NOISE in meta["fault_types"] and NOISE in meta["fault_type_descriptions"]
    lifecycle.dispatch(t, now + 10, *lifecycle.owed(t))
    client = ToolClient([("submit_answer", {"root_causes": [{"component": "noise", "reason": "p99 spike that recovered"}]}),
                         ("choose_fault_type", {"fault_types": [NOISE]})])
    report = SessionWorker(client=client).run(source, t, now + 10)
    label_turn = next(m["content"] for m in client.sent[-1] if m["role"] == "user" and "choose_fault_type" in m["content"])
    assert f"- {NOISE}:" in label_turn and report.component == "noise" and report.labels == [NOISE]
    lifecycle.receive(t, t.assignments[-1], report, now + 20)
    assert t.diagnosis == "noise" and not Mitigation(FakeCommands()).wanted(t)
