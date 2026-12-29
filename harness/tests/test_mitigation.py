"""Mitigation: the runbook's choices, the standing Mandate, approval, the follow-up on whether an action
showed, undo on a revised conclusion, and the session worker's choice of action.

    python -m pytest tests
"""
from oncall.app.incidents import render
from oncall.core.engine import Engine
from oncall.core.model import Mandate, Ticket
from oncall.core.store import MemoryStore
from oncall.executors.oracle import OracleExecutor
from oncall.executors.scripted import ScriptedExecutor
from oncall.policy import Policy
from oncall.sources.alerts import AlertReplay
from helpers import BEGAN, EVENT, ScriptedAssessment, ScriptedDispatch, ScriptedReplies, ToolClient, act, said, utc_ms


def test_runbook_and_mitigation_flow():
    """The chosen action for a diagnosis, put to the person, run on approval (rehearsal), recorded."""
    from oncall.executors import runbook
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.sources.chat import ChatSource
    a = runbook.build("flag_off", "service:payment", "httpError5xx")
    assert a.kind == "flag_off" and "paymentFailure" in a.commands[0] and "--dry-run" not in a.rehearsal[0]
    assert "paymentFailure" not in a.description          # the Demo's switch names say what they inject
    assert runbook.build("unfault", "valkey-cart-6c87b7897d-kphs9", "redisUnavailable").kind == "unfault"
    assert runbook.build("flag_off", "frontend", "trafficSurge").kind == "flag_off"   # the load generator's switch
    assert runbook.build("flag_off", "load-generator", "trafficSurge").kind == "flag_off"  # read there
    assert runbook.build("scale_out", "currency", "cpuFullLoad").kind == "scale"
    assert all("--dry-run=client" in c for c in runbook.build("restart", "currency", "codeDefect").rehearsal)
    crash = runbook.build("config", "currency", "podCrashLoop")                 # a bad release: the declared one back
    assert crash.kind == "config" and crash.undo_commands and all(c.endswith("--dry-run") for c in crash.rehearsal)
    net = runbook.build("unfault", "currency", "networkLoss")                   # every kind on the service, undoable
    assert net.kind == "unfault" and "restore.py unfault currency --save" in net.commands[0] and net.undo_commands
    assert runbook.build("unfault", "currency", "networkDelay").commands == net.commands    # the type does not matter

    store, chat, commands = MemoryStore(), None, FakeCommands()
    chat = ChatSource(store)
    dispatch = ScriptedDispatch([said("[t002] 批准。", act("approve", "t002"))])
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               dispatch=dispatch, chat=chat, mitigation=Mitigation(commands, rehearsal=True), store=store,
               log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 37, 30))                          # the fault's second run confirmed payment at 07:37:28
    fault = e._ticket("t002")
    assert fault.agreed and fault.proposal["state"] == "proposed" and fault.proposal["kind"] == "flag_off"
    assert any("建议动作" in d["text"] for _, d in store.rows("outbox"))
    chat.post("me", "批准 t002", 0)
    now = utc_ms(7, 38, 0)
    with store.transaction():
        e._set_clock(now)
        for m in chat.take(now):
            e._triggers([m], now)
    e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
    assert fault.proposal["state"] == "done" and fault.actions[0]["rehearsal"] and fault.actions[0]["ok"]
    assert fault.actions[0]["approved_by"] == "me" and commands.ran == fault.proposal["rehearsal"]
    e.run()
    record = store.get("incident", "t002")
    assert record["recovered_minutes_after_action"] == 1.5 and "rehearsed flag_off on payment" in \
        " ".join(x["what"] for x in record["timeline"])


def _approved_run(settle_min, stop_after_ms):
    """The replayed event with the action really run (fake commands) and approved at 07:38:00; the alerts recover
    at 07:39:28. Returns the engine and the Store after running to the end."""
    from oncall.executors import runbook
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.sources.chat import ChatSource
    runbook.SETTLE_MIN["flag_off"] = settle_min
    try:
        store = MemoryStore()
        chat = ChatSource(store)
        dispatch = ScriptedDispatch([said("[t002] 批准。", act("approve", "t002"))])
        e = Engine(AlertReplay(EVENT), Policy(auto_actions=()), OracleExecutor(), ScriptedAssessment(),
                   ScriptedReplies(), dispatch=dispatch, chat=chat,
                   mitigation=Mitigation(FakeCommands(), rehearsal=False), store=store, log=lambda s: None)
        e.run(stop_ms=utc_ms(7, 37, 30))
        chat.post("me", "批准 t002", 0)
        now = utc_ms(7, 38, 0)
        with store.transaction():
            e._set_clock(now)
            for m in chat.take(now):
                e._triggers([m], now)
        e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
        e.run(stop_ms=stop_after_ms)
        return e, store
    finally:
        runbook.SETTLE_MIN["flag_off"] = 5


def test_action_follow_up():
    """After an action's settle time the harness checks whether it showed: recovered in time is effective; not
    recovered is told to the person and the Ticket is looked at again."""
    e, store = _approved_run(5, utc_ms(7, 45, 0))                   # recovery at 07:39:28, well within 5 min
    fault = e._ticket("t002")
    assert fault.state == "ended" and fault.actions[0]["effective"] is True and not fault.actions[0]["rehearsal"]
    assert not any("未见效" in d["text"] for _, d in store.rows("outbox"))
    assert store.get("incident", "t002")["recovered_minutes_after_action"] == 1.5

    e, store = _approved_run(0.5, utc_ms(7, 38, 45))                # checked at 07:38:30, before the recovery
    fault = e._ticket("t002")
    assert fault.state == "open" and fault.actions[0]["effective"] is False
    assert fault.proposal["state"] == "ineffective" and fault.conclusion["outcome"]["state"] == "not_recovered"
    texts = [d["text"] for _, d in store.rows("outbox")]
    assert any("未见效" in x and "重新调查" in x for x in texts)
    assert fault.running and fault.assignments[-1].dispatched_ms == utc_ms(7, 38, 30)      # the run it owed
    e.run()                                                         # the alerts recover anyway at 07:39:28
    fault = e._ticket("t002")
    record = store.get("incident", "t002")
    assert fault.state == "ended" and fault.actions[0]["effective"] is False
    assert any(x["what"].startswith("action did not show") for x in record["timeline"])


def test_approve_all_runs_every_proposed_action():
    """Measuring repair: under the Policy's approve_all every action the runbook proposes runs as a person's
    approval would make it run, a restart included, and the person is told nobody was asked."""
    from oncall.executors.mitigate import FakeCommands, Mitigation
    store, commands = MemoryStore(), FakeCommands()
    e = Engine(AlertReplay(EVENT), Policy(approve_all=True),
               ScriptedExecutor([("frontend-proxy", "slowResource")] + [("currency", "codeDefect")] * 3),
               ScriptedAssessment(), ScriptedReplies(), mitigation=Mitigation(commands, rehearsal=False), store=store,
               log=lambda s: None)
    e.run()
    fault = e._ticket("t002")
    assert fault.actions[0]["kind"] == "restart" and fault.actions[0]["approved_by"] == "approve_all"
    assert any("rollout restart deploy/currency" in c for c in commands.ran)
    assert any(d["text"].startswith("[t002]") and "评估模式" in d["text"] for _, d in store.rows("outbox"))


def test_runbook_builds_what_is_chosen_on_the_diagnosis():
    """The runbook decides no order: it builds the chosen action on the diagnosed service, refuses what cannot act on
    the diagnosis (and says why), tells a person how the fault is repaired by hand, and is read as a reference; only
    an action that can be undone exactly carries the commands for it, and a flag action names only the diagnosed
    service's switches."""
    from oncall.executors import runbook
    kind = lambda choice, c, f: runbook.build(choice, c, f).kind  # noqa: E731
    assert kind("flag_off", "payment", "httpError5xx") == "flag_off"
    assert kind("flag_off", "cart", "redisUnavailable") == "flag_off_restart"          # its process keeps the fault
    assert kind("replicas_back", "currency", "replicaScaleDown") == kind("scale_out", "frontend", "trafficSurge") == "scale"
    for choice, c, f, why in (("flag_off", "currency", "codeDefect", "no feature flags"),
                              ("restart", "rca-worker3", "nodeDown", "node"),
                              ("restart", "not-a-service", "codeDefect", "not a deployment"),
                              ("reboot", "currency", "codeDefect", "no action")):
        try:
            runbook.build(choice, c, f)
            raise AssertionError(choice)
        except runbook.NotApplicable as exc:
            assert why in str(exc)
    flag = runbook.build("flag_off", "payment", "httpError5xx")
    assert "paymentFailure" in flag.commands[0] and "cartFailure" not in flag.commands[0] and flag.undo_commands
    assert runbook.build("replicas_back", "currency", "replicaScaleDown").undo_commands
    assert not runbook.build("flag_off", "cart", "redisUnavailable").undo_commands     # a restart cannot be undone
    assert not runbook.build("restart", "currency", "codeDefect").undo_commands
    person = runbook.build("escalate", "currency", "networkLoss", why="已试过解除注入，告警仍未恢复。")
    assert person.kind == "escalate" and person.description.startswith("已试过解除注入")
    assert "手册里的修法" in person.description and "未在本环境验证" in person.description
    assert "在本环境恢复过" in runbook.build("escalate", "checkout", "resourceLimitMisconfig").description
    assert "手册里的修法" not in runbook.build("escalate", "currency", "someNewType").description
    ref = runbook.reference("currency", "podCrashLoop")
    rows = {r["action"]: r for r in ref["actions"]}
    assert set(rows) == set(runbook.CHOICES) and rows["config"]["applies"] and rows["config"]["undone_exactly"]
    assert rows["unfault"]["applies"]                    # whatever was injected on the service, of any kind
    assert rows["restart"]["settles_in_min"] == runbook.SETTLE_MIN["restart"] and ref["repaired_by_hand"]["seen_to_work_here"]


class NoiseInTwo:
    """EVENT with the 07:28:28 burst's frontend-proxy alert 20 s late: t001 gets a later batch, so a second run on
    new information."""

    def __init__(self):
        self.inner = AlertReplay(EVENT)

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def triggers(self):
        from dataclasses import replace
        late = lambda t: t.service == "frontend-proxy" and t.status == "OCCURRED" and t.time_ms < BEGAN  # noqa: E731
        return sorted((replace(t, time_ms=t.time_ms + 20_000) if late(t) else t for t in self.inner.triggers()),
                      key=lambda t: t.time_ms)


def _really_run(local, session=None, settle_min=5, stop_ms=None, source=None):
    """The replayed event with actions really run (fake commands) under the Policy as it is."""
    from oncall.executors import runbook
    from oncall.executors.mitigate import FakeCommands, Mitigation
    runbook.SETTLE_MIN["flag_off"] = settle_min
    try:
        store, commands = MemoryStore(), FakeCommands()
        e = Engine(source or AlertReplay(EVENT), Policy(), local, ScriptedAssessment(), ScriptedReplies(),
                   mitigation=Mitigation(commands, rehearsal=False), store=store, log=lambda s: None,
                   session_worker=session)
        e.run(stop_ms=stop_ms)
        return e, store, commands
    finally:
        runbook.SETTLE_MIN["flag_off"] = 5


def test_standing_mandate_runs_an_undoable_action_and_its_outcome_marks_the_conclusion():
    """An action that can be undone exactly runs under the Policy's standing Mandate on the first claim: nobody is
    asked, the person is told; the alerts recovering within its settle time is written on the conclusion and into
    the incident record, where the next admission's card of past incidents shows it."""
    from oncall.app.incidents import incident_card
    from oncall.core.tickets import notes
    from oncall.executors.rca_agent import notes_lines
    e, store, commands = _really_run(OracleExecutor())
    fault = e._ticket("t002")
    action = fault.actions[0]
    assert action["standing"] and action["approved_by"] == "" and not action["rehearsal"]
    assert action["effective"] is True
    assert action["rests_on"] == "payment" and "flags.py restore paymentFailure" in commands.ran[-1]
    texts = [d["text"] for _, d in store.rows("outbox")]
    assert any(x.startswith("[t002] 已自动执行") and "撤销：" in x for x in texts)
    assert not any(x.startswith("[t002] 建议动作") for x in texts)           # it was not put to the person first
    assert fault.conclusion["outcome"] == {"state": "recovered", "action": "flag_off", "minutes": 4.0,
                                           "time_ms": utc_ms(7, 39, 28)}
    assert notes(fault)["claim"]["outcome"] == "recovered"
    assert any("The alerts recovered after it." in x for x in notes_lines(fault))
    record = store.get("incident", "t002")
    whats = [x["what"] for x in record["timeline"]]
    assert "ran flag_off on payment (the Policy's standing Mandate)" in whats
    assert not any(w.startswith("proposed:") for w in whats)
    assert incident_card(record, utc_ms(8, 0, 0))["outcome"] == "recovered"
    assert "alerts recovered 4.0 min after it" in render(record)    # run on the preliminary diagnosis at 07:35:28

    # in rehearsal nothing runs unasked (a rehearsal changes nothing), and without the Mandate it is proposed
    from oncall.executors.mitigate import FakeCommands, Mitigation
    for pol, rehearsal in ((Policy(), True), (Policy(auto_actions=()), False)):
        e = Engine(AlertReplay(EVENT), pol, OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
                   mitigation=Mitigation(FakeCommands(), rehearsal=rehearsal), store=MemoryStore(), log=lambda s: None)
        e.run()
        fault = e._ticket("t002")
        assert fault.proposal["state"] == "proposed" and not fault.actions and "outcome" not in fault.conclusion


def test_an_action_that_does_not_show_is_looked_at_again_and_the_next_action_needs_approval():
    """The alerts not recovering within the action's settle time is written on the conclusion, the person is told,
    and the local worker looks at an alert still firing. When it names the conclusion again the session worker
    chooses again, knowing what did not show, and its choice goes to the person: one action per Ticket runs unasked,
    even when the next could be undone too."""
    from oncall.app.incidents import incident_card
    local = ScriptedExecutor([("frontend", "trafficSurge")], seconds=20, picks=("flag_off", "scale_out"))
    e, store, commands = _really_run(local, settle_min=0.5, stop_ms=utc_ms(7, 30, 20), source=NoiseInTwo())
    first = e._ticket("t001")   # preliminary 07:28:48: flag_off chosen and run; agreed 07:29:08; checked 07:29:18
    assert [(a.task, a.dispatched_ms) for a in first.assignments] == [
        ("diagnose", utc_ms(7, 28, 28)), ("mitigate", utc_ms(7, 28, 48)), ("diagnose", utc_ms(7, 28, 48)),
        ("diagnose", utc_ms(7, 29, 18)), ("mitigate", utc_ms(7, 29, 38))]
    assert first.actions[0]["time_ms"] == utc_ms(7, 28, 48)             # on the preliminary diagnosis
    assert first.actions[0]["standing"] and first.actions[0]["effective"] is False
    assert first.conclusion["outcome"]["state"] == "not_recovered" and first.agreed       # what the runs said stands
    firing = next(a for a in first.alerts if a.alert not in first.recovered)
    assert first.assignments[3].entry == firing.id and first.conclusion["by"] == [1, 3, 4]
    assert first.proposal["kind"] == "scale" and first.proposal["tried"] == ["flag_off"]
    assert first.proposal["undo_commands"] and first.proposal["state"] == "proposed" and len(first.actions) == 1
    texts = [d["text"] for _, d in store.rows("outbox") if d["ticket_id"] == "t001"]
    assert any("未见效" in x and "重新调查" in x and "动作暂时保留" in x for x in texts)
    assert texts[-1].startswith("[t001] 复查仍指向 frontend，此前的动作未见效。建议动作：把 frontend 扩到 2 个副本")
    assert len(commands.ran) == 1                                          # the scale-up waits for the person
    e.run()                                                                # the alerts recover by themselves
    record = store.get("incident", "t001")
    assert record["outcome"]["state"] == "not_recovered"
    assert incident_card(record, utc_ms(8, 0, 0))["outcome"] == "not_recovered"
    assert "the action did not show" in render(record)


def test_a_revised_conclusion_undoes_the_action_taken_on_the_old_one():
    """An action ran on a conclusion, did not show, and the runs then replaced the conclusion (the look after the
    action dissents, the session worker's third opinion sides with it): the action is undone with the commands it
    carries, the person is told, and the action chosen on the new conclusion is proposed, not run."""
    local = ScriptedExecutor([("payment", "httpError5xx")] * 2 + [("cart", "redisUnavailable")], seconds=20)
    session = ScriptedExecutor([("cart", "redisUnavailable")], seconds=20)
    e, store, commands = _really_run(local, session, settle_min=0.5, stop_ms=utc_ms(7, 30, 20), source=NoiseInTwo())
    first = e._ticket("t001")
    assert [(a.worker, a.task) for a in first.assignments] == [
        ("local", "diagnose"), ("session", "mitigate"), ("local", "diagnose"), ("local", "diagnose"),
        ("session", "third_opinion"), ("session", "mitigate")]
    assert first.diagnosis == "cart" and first.agreed and [c["component"] for c in first.replaced] == ["payment"]
    assert "outcome" not in first.conclusion                               # the outcome was the old conclusion's
    action = first.actions[0]
    assert action["rests_on"] == "payment" and action["undo"] == "done" and action["effective"] is False
    assert commands.ran == ["python3 ~/oncall/flags.py restore paymentFailure --save ~/oncall/undo/flags-payment.json",
                            "python3 ~/oncall/flags.py put ~/oncall/undo/flags-payment.json"]
    texts = [d["text"] for _, d in store.rows("outbox") if d["ticket_id"] == "t001"]
    assert any("此前按 payment 执行的动作" in x and "已撤销" in x for x in texts)
    assert first.proposal["kind"] == "flag_off_restart" and first.proposal["state"] == "proposed"
    assert first.withdrawn[-1]["state"] == "replaced"
    e.run()
    whats = [x["what"] for x in store.get("incident", "t001")["timeline"]]
    assert "action on payment undone: the diagnosis was revised" in whats


def test_a_revision_does_not_outvote_an_action_that_shows():
    """The runs replace the conclusion while the action taken on the old one is inside its settle time: the action
    is not undone at once. The alerts recovering within it keep it, the person is told this supports the old
    conclusion, and the outcome is written on the replaced conclusion; when they do not, it is undone then."""
    local = ScriptedExecutor([("frontend-proxy", "slowResource"), ("payment", "httpError5xx"),
                              ("checkout", "httpError5xx")], seconds=20)
    e, store, commands = _really_run(local, ScriptedExecutor([("checkout", "httpError5xx")], seconds=20))
    t = e._ticket("t002")                       # flag_off on payment at 07:34:48, revised to checkout at 07:37:08
    assert t.diagnosis == "checkout" and [c["component"] for c in t.replaced] == ["payment"]
    action = t.actions[0]
    assert action["rests_on"] == "payment" and action["effective"] is True and "undo" not in action
    assert t.replaced[0]["outcome"]["state"] == "recovered" and not any("put" in c for c in commands.ran)
    texts = [d["text"] for _, d in store.rows("outbox") if d["ticket_id"] == "t002"]
    assert any("支持原先对 payment 的判断" in x and "没有撤销" in x for x in texts)

    local = ScriptedExecutor([("frontend-proxy", "slowResource"), ("payment", "httpError5xx"),
                              ("checkout", "httpError5xx")], seconds=20)
    e, store, commands = _really_run(local, ScriptedExecutor([("checkout", "httpError5xx")], seconds=20),
                                     settle_min=2.5)
    t = e._ticket("t002")                       # its settle time ends at 07:37:18, before the alerts recover
    action = t.actions[0]
    assert action["effective"] is False and action["undo"] == "done" and action["undone_ms"] == utc_ms(7, 37, 18)
    assert t.replaced[0]["outcome"]["state"] == "not_recovered"
    assert commands.ran[-1] == "python3 ~/oncall/flags.py put ~/oncall/undo/flags-payment.json"


def test_session_worker_chooses_the_action_from_the_evidence():
    """On a conclusion to repair the session worker reads the runbook for it, and an ended incident like it, and
    proposes an action: one the runbook cannot build on the diagnosis is refused with why and it chooses again, a
    tool the task does not offer is refused, and its choice draws no conclusion. It may submit a root cause instead
    (once per conclusion)."""
    from oncall.app.lookups import Lookups
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report
    from oncall.executors.session_worker import SessionWorker
    source, store = AlertReplay(EVENT), MemoryStore()
    alerts = [t for t in source.triggers() if t.status == "OCCURRED" and t.service == "payment"]
    t = Ticket(id="t9", mandate=Mandate("inferred", "r", ()), opened_ms=alerts[0].time_ms, event_id=EVENT, alerts=alerts)
    old = Ticket(id="t3", mandate=Mandate("inferred", "r", ()), opened_ms=0, event_id=EVENT, alerts=alerts[:1])
    old.end(1000)
    store.put("incident", "t3", {"id": "t3", "ended_ms": 1000, "services": ["payment"], "alerts": 1, "diagnosis":
                                 "payment", "fault_type": "codeDefect", "agreed": True, "summary": "", "end_reason":
                                 "alerts recovered", "minutes": 5.0, "alerts_by_rule": {}, "timeline": [],
                                 "actions": [{"kind": "restart", "service": "payment", "time_ms": 500, "ok": True,
                                              "rehearsal": False, "effective": False}]})
    now = alerts[0].time_ms + 60000
    lifecycle.receive(t, lifecycle.dispatch(t, now), Report(root_causes=[{"component": "payment", "reason": "x"}],
                                                            labels=["codeDefect"], end_reason="agent"), now + 30000)
    lifecycle.dispatch(t, now + 30000, "session", "mitigate")
    client = ToolClient([("read", {"resource": "runbook"}), ("read", {"resource": "incident/t3"}),
                         ("read", {"resource": "ticket/t3"}),
                         ("propose_action", {"action": "reboot", "why": "x"}),
                         ("report", {"text": "x"}),
                         ("propose_action", {"action": "flag_off", "why": "上次重启没见效，这次先回滚开关",
                                             "evidence": ["payment error_rate 0 -> 1"]})])
    worker = SessionWorker(client=client)
    worker.records = lambda ticket_id: Lookups(store, [t, old], scope=ticket_id)
    report = worker.run(source, t, now + 30000)
    assert report.action == {"action": "flag_off", "why": "上次重启没见效，这次先回滚开关",
                             "evidence": ["payment error_rate 0 -> 1"]} and report.end_reason == "proposed"
    outputs = [m["content"] for m in client.sent[-1] if m["role"] == "tool"]
    assert '"diagnosis": "payment (codeDefect)"' in outputs[0] and '"restart on payment"' in outputs[1]
    assert outputs[2].startswith('{"id": "t3"')                         # an ended Ticket reads like its own
    assert outputs[3].startswith("ERROR: no action 'reboot'")
    assert outputs[4].startswith("ERROR: there is no tool report in this step")
    assert worker._kept["t9"]["messages"][-1]["content"].startswith("Proposed.")
    offered = {x["function"]["name"] for x in client.tools}
    assert "propose_action" in offered and "read" in offered and "submit_answer" in offered and "report" not in offered
    assert "call submit_answer with the root cause you find instead" in client.sent[0][-1]["content"]
    lifecycle.receive(t, t.assignments[-1], report, now + 40000)
    assert t.assignments[-1].report.status == "proposal" and t.conclusion["by"] == [1] and not t.dissent


def test_a_person_is_proposed_without_a_run_when_nothing_is_left_to_choose():
    """A conclusion no action of the runbook can act on (a node), and a Ticket that had the Policy's max_actions, go
    to a person at once; a choice that came back empty goes to a person too, saying so."""
    from oncall.executors.mitigate import FakeCommands, Mitigation
    node = ScriptedExecutor([("rca-worker2", "nodeDown")], seconds=20)
    e = Engine(AlertReplay(EVENT), Policy(), node, ScriptedAssessment(), ScriptedReplies(),
               mitigation=Mitigation(FakeCommands()), store=MemoryStore(), log=lambda s: None)
    e.run()
    fault = e._ticket("t002")
    assert "mitigate" not in [a.task for a in fault.assignments]
    assert fault.proposal["kind"] == "escalate" and "node" in fault.proposal["description"]

    local = ScriptedExecutor([("frontend", "trafficSurge")], seconds=20, picks=("flag_off", "scale_out"))
    from oncall.executors import runbook
    runbook.SETTLE_MIN["flag_off"] = 0.5
    try:
        e = Engine(NoiseInTwo(), Policy(max_actions=1), local, ScriptedAssessment(), ScriptedReplies(),
                   mitigation=Mitigation(FakeCommands(), rehearsal=False), store=MemoryStore(), log=lambda s: None)
        e.run(stop_ms=utc_ms(7, 30, 20))
    finally:
        runbook.SETTLE_MIN["flag_off"] = 5
    first = e._ticket("t001")
    assert [a.task for a in first.assignments].count("mitigate") == 1 and len(first.actions) == 1
    assert first.proposal["kind"] == "escalate" and "已经做过 1 个动作" in first.proposal["description"]

    class Silent(ScriptedExecutor):                   # a choice that broke: nothing chosen
        def choose(self, ticket):
            from oncall.core.model import Report
            return Report(end_reason="error: the model did not answer")
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               mitigation=Mitigation(FakeCommands()), store=MemoryStore(), log=lambda s: None,
               session_worker=Silent([("payment", "httpError5xx")]))
    e.run()
    fault = e._ticket("t002")
    assert fault.proposal["kind"] == "escalate" and "没能选出动作" in fault.proposal["description"]
    try:
        Engine(AlertReplay(EVENT), Policy(), type("Local", (), {"run": None})(), ScriptedAssessment(),
               ScriptedReplies(), mitigation=Mitigation(FakeCommands()), store=MemoryStore(), log=lambda s: None)
        raise AssertionError("an Engine whose workers cannot choose an action took mitigation")
    except ValueError:
        pass


def test_a_repair_that_did_not_show_then_one_that_did_is_a_lesson():
    """An action that did not show and a later one that did is worth a lesson even with one root cause: which repair
    fitted is known only then. The lesson keeps the repairs, the index and the lesson show them, and the writer is
    told what the actions went between."""
    from oncall.app.experience import Experience, repaired, worth_learning
    from oncall.app.lookups import Lookups
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report
    from oncall.executors.session_worker import between
    t = Ticket("t9", Mandate("inferred", "new-incident", ()), 0, alerts=[], event_id="ev")
    lifecycle.receive(t, lifecycle.dispatch(t, 0), Report(root_causes=[{"component": "cart", "reason": "r"}],
                                                          labels=["slowResource"], end_reason="x"), 1)
    act = lambda kind, showed: {"kind": kind, "service": "cart", "ok": True, "rehearsal": False,  # noqa: E731
                                "effective": showed, "description": kind, "time_ms": 2}
    t.actions = [act("flag_off_restart", False)]
    t.end(60_000)
    assert repaired(t) == "" and worth_learning(t) == ""                  # nothing showed yet: unresolved
    t.actions.append(act("restart", True))
    why = worth_learning(t)
    assert why.startswith("flag_off_restart on cart did not show; restart on cart after it did")
    assert between(t) == ("Its actions went between repairs: flag_off_restart on cart did not show; restart on cart "
                          "showed.")
    store = MemoryStore()
    lesson, _, dropped = Experience(store).add(t, {"lesson": True, "symptoms": "cart slow", "telling_apart": "look"},
                                               why, 70_000)
    assert not dropped and lesson["repairs"] == [{"kind": "flag_off_restart", "service": "cart", "showed": False},
                                                 {"kind": "restart", "service": "cart", "showed": True}]
    lk = Lookups(store, [], scope="t1")
    assert lk.read("lessons", 0)["lessons"][0]["repairs"] == ("flag_off_restart on cart did not show; restart on cart "
                                                              "showed")
    assert "restart on cart showed" in Experience.line(lesson)


def test_an_action_whose_alerts_recovered_in_time_showed_while_a_run_keeps_the_ticket_open():
    """The alerts recover within the action's settle time while a run is still going (the Ticket waits for it): at
    the settle time the action showed; it is not judged as not shown because the Ticket had not ended yet."""
    from types import SimpleNamespace
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report
    source = AlertReplay(EVENT)
    records = source.triggers()
    fired = next(t for t in records if t.status == "OCCURRED" and t.service == "payment")
    e = Engine(source, Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(), store=MemoryStore(),
               log=lambda s: None)
    t = Ticket(id="t1", mandate=Mandate("inferred", "r", ()), opened_ms=fired.time_ms, alerts=[fired])
    lifecycle.receive(t, lifecycle.dispatch(t, fired.time_ms), Report(
        root_causes=[{"component": "payment", "reason": "x"}], labels=["httpError5xx"], end_reason="x"), fired.time_ms)
    t.actions.append({"time_ms": fired.time_ms, "kind": "flag_off", "service": "payment", "description": "x",
                      "ok": True, "rehearsal": False, "rests_on": "payment", "undo_commands": []})
    t.recovered_ms[fired.alert] = fired.time_ms + 120_000
    lifecycle.dispatch(t, fired.time_ms + 180_000, "session", "third_opinion")      # a run still going
    e.tickets.append(t)
    e._apply_follow_up(SimpleNamespace(payload={"ticket_id": "t1", "action": 0}, id=1), None, fired.time_ms + 600_000)
    assert t.state == "open" and t.actions[0]["effective"] is True
