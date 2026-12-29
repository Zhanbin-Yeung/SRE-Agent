"""The core flow on a replayed event without any model: a scripted Router and the oracle Executor. The Gate,
admission, Tickets and their runs, conclusions and revisions, ending on recovery, predictions checked by
the alerts, the review of an unchecked conclusion, and a stopped Engine continuing from its Store.

    python -m pytest tests
"""
import json

from oncall.app.incidents import render
from oncall.app.session import RouterSession
from oncall.app.store import SqliteStore
from oncall.core.engine import Engine
from oncall.core.evals import batches
from oncall.core.model import Decision, Mandate, Ticket
from oncall.core.store import MemoryStore
from oncall.executors.oracle import OracleExecutor
from oncall.executors.scripted import ScriptedExecutor
from oncall.policy import Policy
from oncall.sources.alerts import AlertReplay, AlertStream
from helpers import BEGAN, EVENT, FakeClient, ScriptedAssessment, ScriptedDispatch, ScriptedReplies, Staggered, act, engine, said, utc_ms


def test_lanes():
    """A Source gives each record its lane only: one recording is "", a stream gives each recording its own."""
    triggers = AlertReplay(EVENT).triggers()
    assert len(triggers) == 36 and {t.lane for t in triggers} == {""}
    assert {t.lane for t in AlertStream([EVENT]).triggers()} == {f"{EVENT}/"}


def test_assessment_sees_the_alerts_admitted_just_before():
    """Beside a batch, Assessment is shown the alerts the Gate admitted in the five minutes before it, on its lane:
    not the ones it dropped, not older ones, not another recording's, not one a Ticket took (that Ticket shows it)."""
    from oncall.core.model import Trigger
    e, _ = engine()
    rec = lambda i, minute, lane="": Trigger(id=f"a{i}@{minute}", lane=lane, time_ms=minute * 60_000,  # noqa: E731
                                             status="OCCURRED", rule_id="r", entity_id=f"e{i}")
    old, kept, dropped, other, batch = rec(1, 0), rec(2, 6), rec(3, 7), rec(4, 7, "x/"), [rec(5, 10)]
    for t, outcome in ((old, "candidate"), (kept, "candidate"), (dropped, "drop"), (other, "candidate"),
                       (batch[0], "candidate")):
        e.triggers[t.id] = t
        e.decisions.append(Decision(t.time_ms, [t.id], outcome, ""))
    assert e._earlier(batch) == [kept]
    e.tickets.append(Ticket("t1", Mandate("inferred", "new-incident", ()), 6 * 60_000, alerts=[kept]))
    assert e._earlier(batch) == []


def test_gate_takes_a_still_firing_alert_again_when_it_got_worse():
    """An alert is judged when it fires; while no Ticket is open, a still-firing record of it is a candidate once
    when it got worse: past the known-noise bound it was under when it fired, or at twice its ratio then. Not while
    a Ticket is open, not for frontend's p99 (noise at any value under the rule), and again only after it recovered
    and fired anew; the state survives a restart."""
    from oncall.core.evals import Gate
    from oncall.core.model import Trigger
    rec = lambda status, minute, r, service="product-catalog", rule="rt_p99_500": Trigger(  # noqa: E731
        id=f"{service}{rule}#{status}@{minute}", lane="", time_ms=minute * 60_000, status=status, rule_id=rule,
        entity_id=f"operation:{service}::op", service=service, value=r * 500, threshold=500.0)
    out = lambda g, t, quiet=True, held=frozenset(): g.admit(t, quiet, held).outcome  # noqa: E731
    g = Gate(Policy())
    assert out(g, rec("OCCURRED", 0, 1.2)) == "candidate"                  # noise under known-noise (under 2x)
    assert out(g, rec("PERSISTENT", 1, 1.6)) == "drop"                      # still under the bound
    assert out(g, rec("PERSISTENT", 2, 2.3), quiet=False) == "drop"         # a Ticket is open: not this way
    assert out(g, rec("PERSISTENT", 3, 2.3)) == "candidate"                 # past the bound it fired under
    assert out(g, rec("PERSISTENT", 4, 2.9)) == "drop"                      # once per firing
    again = Gate(Policy())
    again.restore(g.state())
    assert again.fired == g.fired
    assert out(g, rec("RECOVERED", 5, float("nan"))) == "context" and rec("x", 0, 1).alert not in g.fired
    assert out(g, rec("OCCURRED", 6, 1.1)) == "drop"                        # fires on its own (seen quiet)
    assert out(g, rec("PERSISTENT", 7, 2.2)) == "candidate"                 # a new firing, worse again

    g = Gate(Policy())
    assert out(g, rec("OCCURRED", 0, 1.5, "frontend")) == "candidate"
    assert out(g, rec("PERSISTENT", 1, 6.0, "frontend")) == "drop"          # frontend's p99: noise at any value
    assert out(g, rec("OCCURRED", 0, 1.5, "checkout", "error_count")) == "candidate"   # not noise when it fired
    assert out(g, rec("PERSISTENT", 1, 2.5, "checkout", "error_count")) == "drop"      # under twice its ratio
    assert out(g, rec("PERSISTENT", 2, 3.1, "checkout", "error_count")) == "candidate"  # at twice its ratio
    assert out(g, rec("OCCURRED", 4, 1.2, "checkout")) == "candidate"
    held = frozenset({rec("x", 0, 1, "checkout").alert})                   # a Ticket holds it: it learns otherwise
    assert out(g, rec("PERSISTENT", 5, 3.0, "checkout"), held=held) == "drop"


def test_gate_rules():
    """A re-fire within quiet_ms is dropped unless at twice the ratio it was admitted at, or after three drops in a
    row; an alert that healed on its own twice is dropped while mild; a batch is dropped whole or not at all; an
    open Ticket's alert is never noise; the state survives a restart."""
    from oncall.core.evals import Gate
    from oncall.core.model import Trigger
    rec = lambda i, status, minute, r=1.2: Trigger(id=f"a{i}#{status}@{minute}", lane="",  # noqa: E731
                                                   time_ms=minute * 60_000, status=status, rule_id="rt_p99_500",
                                                   entity_id=f"e{i}", value=r * 100, threshold=100.0)
    out = lambda g, t, quiet=True, held=frozenset(), batch=(): g.admit(t, quiet, held, batch).outcome  # noqa: E731
    g = Gate(Policy())
    assert out(g, rec(1, "OCCURRED", 0)) == "candidate"                     # first seen
    assert out(g, rec(1, "OCCURRED", 5, r=1.5)) == "drop"                   # same strength: fires on its own
    assert out(g, rec(1, "OCCURRED", 6, r=2.5)) == "candidate"              # twice the admitted ratio
    assert [out(g, rec(1, "OCCURRED", m, r=2.6)) for m in (7, 8, 9, 10)] == ["drop"] * 3 + ["candidate"]

    g = Gate(Policy())
    for start in (0, 40):                                                   # admitted, healed within 2 min, twice
        assert out(g, rec(2, "OCCURRED", start)) == "candidate"
        assert out(g, rec(2, "RECOVERED", start + 1)) == "context"
    assert out(g, rec(2, "OCCURRED", 80, r=1.5)) == "drop"                  # a known flapper, mild
    assert out(g, rec(2, "OCCURRED", 120, r=2.5)) == "candidate"            # not mild

    g = Gate(Policy())
    assert out(g, rec(3, "OCCURRED", 0)) == "candidate"
    batch = [rec(3, "OCCURRED", 5), rec(4, "OCCURRED", 5)]                  # a re-fire with a new alert
    assert [out(g, t, batch=batch) for t in batch] == ["candidate", "candidate"]
    held = {rec(3, "OCCURRED", 6).alert}
    assert out(g, rec(3, "OCCURRED", 6), held=held) == "candidate"          # an open Ticket's alert
    assert rec(3, "OCCURRED", 6).alert not in g.seen_quiet

    again = Gate(Policy())
    again.restore(json.loads(json.dumps(g.state())))
    assert again.seen_quiet == g.seen_quiet and again.quiet_open == g.quiet_open


def test_an_alert_firing_again_owes_no_run():
    """A run is owed for alerts new to the Ticket, not for an alert it holds firing again."""
    from oncall.core.model import Assignment, Trigger
    from oncall.core.tickets import new_alerts
    alert = lambda i, minute: Trigger(id=f"a{i}@{minute}", lane="th01", time_ms=minute * 60_000,  # noqa: E731
                                      status="OCCURRED", rule_id="error_rate", entity_id=f"e{i}")
    t = Ticket("t1", Mandate("inferred", "new-incident", ()), 0, alerts=[alert(1, 0)])
    run = Assignment(1, 0, inputs=1)
    t.alerts += [alert(1, 3), alert(2, 4), alert(2, 5)]
    assert [a.id for a in new_alerts(t, run)] == ["a2@4", "a2@5"]
    assert new_alerts(t, Assignment(2, 0, inputs=3)) == []                      # a2 fired again after run 2


def test_flow():
    e, assessment = engine()
    record = e.run()
    tickets = e.tickets
    assert len(tickets) == 2                                  # the noise burst and the fault
    fault = tickets[1]
    assert [a.service for a in fault.alerts[:4]] == ["checkout", "checkout", "payment", "payment"]
    assert fault.alerts[0].title == "checkout 错误次数告警"
    assert len(fault.alerts) == 7                             # the later accounting / fraud-detection alerts fanned out
    assert len(assessment.batches) == 2                       # Assessment only while no alert Ticket was open
    # the first claim is preliminary; the run the later alerts bring names it again: agreed on new information
    assert [(a.report.status, a.worker, a.task, a.inputs) for a in fault.assignments] == \
        [("claim", "local", "diagnose", 4), ("claim", "local", "diagnose", 7)]
    assert fault.state == "ended" and fault.all_recovered and fault.diagnosis == "payment"
    assert fault.conclusion["state"] == "agreed" and fault.conclusion["by"] == [1, 2] and not fault.replaced
    assert fault.conclusion["second_opinion"] == {"by": [1, 2], "worker": "local", "examined_new": [],
                                                  "evidence_new": 0, "minutes_later": 2.0}
    assert e.tickets[0].conclusion["state"] == "preliminary"   # the noise burst brought no later alerts: one run
    assert fault.messages == [{"time_ms": fault.assignments[1].ended_ms, "text": "[t002] agreed payment"}]
    # the Router is asked when something changed for the person, not on every Report
    assert [x for x in e.replies.events if x[0] == "t002"] == [("t002", "preliminary"), ("t002", "agreed"),
                                                              ("t002", "ended")]
    assert record["outcomes"]["drop"] == 16                   # the PERSISTENT records
    assert record["outcomes"]["context"] == 10                # the RECOVERED records
    assert all(d["done"] for _, d in e.store.rows("effect"))  # all stored work done
    assert len(e.store.rows("outbox")) == 1                   # t002's agreement
    incidents = {id: d for id, d in e.store.rows("incident")}  # both Tickets ended, both recorded
    assert set(incidents) == {"t001", "t002"} and len(record["incidents"]) == 2
    r = incidents["t002"]
    assert r["diagnosis"] == "payment" and r["agreed"] and r["agreed_by"] == [1, 2]        # the runs that named it
    assert r["services"] == ["accounting", "checkout", "fraud-detection", "payment"] and r["alerts"] == 7
    assert [x["what"] for x in r["timeline"]][:2] == ["opened on 4 alert(s) (checkout: checkout 错误次数告警)",
                                                      "assignment 1 dispatched to the local worker, 4 input(s)"]
    assert r["timeline"][-1]["what"] == "ended: alerts recovered" and r["minutes"] == 5.0
    text = render(r)
    assert text.startswith("# t002  payment (httpError5xx), 复查一致\n\n- judged by the runs, not verified") \
        and "## Timeline" in text
    # a later batch is shown the Tickets that ended last, latest first, with how long ago
    from oncall.app.prompts import ended_card, recently_ended
    later = fault.ended_ms + 3 * 60000
    shown = [ended_card(t, later) for t in recently_ended(e.tickets)]
    assert [x["id"] for x in shown] == ["t002", "t001"] and shown[0]["ended_minutes_ago"] == 3.0
    assert shown[0]["diagnosis"] == "payment" and shown[0]["agreed"] and shown[0]["actions"] == []
    assert set(shown[0]["alerts_by_service"]) == {"accounting", "checkout", "fraud-detection", "payment"}


def test_a_local_third_opinion_is_not_asked_about_the_first_alert():
    """The fault reached a Ticket opened on noise: the opening run named the noise's cause, the run the fault's
    alerts brought names another (a dissent). With no session worker the local worker gives the third opinion,
    asked about the alert the dissenting run was asked about: asked about the first, it would repeat the opening
    run's question about the noise and outvote the run that saw the fault."""
    class NoiseStillFiring(AlertReplay):                         # the 07:28 noise recovers only at 07:40:28
        def triggers(self):
            from dataclasses import replace
            late = lambda t: t.status == "RECOVERED" and t.service in ("frontend", "frontend-proxy")  # noqa: E731
            return sorted((replace(t, time_ms=utc_ms(7, 40, 28)) if late(t) else t for t in super().triggers()),
                          key=lambda t: t.time_ms)

    local = ScriptedExecutor([("frontend-proxy", "slowResource"), ("payment", "httpError5xx"),
                              ("payment", "httpError5xx")])
    e = Engine(NoiseStillFiring(EVENT), Policy(), local, ScriptedAssessment(), ScriptedReplies(), log=lambda s: None)
    e.run()
    t = e.tickets[0]
    assert t.alerts[0].service == "frontend-proxy" and len(e.tickets) == 1     # the noise Ticket took the fault
    first, dissent, third = t.assignments[:3]
    assert third.task == "third_opinion" and third.worker == "session"         # the local worker stands in
    assert third.entry == dissent.entry != first.entry == t.alerts[0].id
    assert t.diagnosis == "payment" and t.agreed and t.replaced[0]["component"] == "frontend-proxy"


def test_a_recovery_and_a_new_alert_in_one_minute_stay_together():
    """The minute's records are all taken before a Ticket is judged recovered: the downstream alerts firing in the
    minute the fault's last alerts recover (07:39:28 here) go to its Ticket instead of opening a second one."""
    class RecoveriesFirst(LateDownstream):                       # within the minute, the RECOVERED records first
        def triggers(self):
            return sorted(super().triggers(), key=lambda t: (t.time_ms, t.status != "RECOVERED"))

    source = RecoveriesFirst(later_ms=3 * 60_000)
    minute = [(t.status, t.service) for t in source.triggers() if t.time_ms == utc_ms(7, 39, 28)]
    assert minute[:2] == [("RECOVERED", "checkout"), ("RECOVERED", "payment")] and minute[-1][0] == "OCCURRED"
    assessment = ScriptedAssessment()
    e = Engine(source, Policy(), OracleExecutor(), assessment, ScriptedReplies(), log=lambda s: None)
    e.run()
    assert [len(t.alerts) for t in e.tickets] == [3, 7] and len(assessment.batches) == 2
    assert e.tickets[1].ended_ms == utc_ms(7, 40, 28)              # when the late alerts recovered too


def test_conclusion_and_the_run_a_ticket_owes():
    """A first claim is preliminary and owes nothing by itself: a later run on new information is what checks it (here
    the runs are dispatched by hand); one run that disagrees moves nothing and owes a third opinion from the session
    worker; of the three, two
    that agree stand, and three different answers leave the latest as preliminary with nothing more owed. Once two
    runs agree, only an alert from a service the Ticket had no alert from owes another run. A person's message is
    the session worker's, and its plain answer leaves the conclusion alone."""
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report, Trigger
    def alert(i, service="payment"):
        return Trigger(id=f"a{i}", lane="th01", time_ms=i, kind="alert", status="OCCURRED", rule_id="error_rate",
                       entity_id=f"e{i}", entity_type="operation", entity_name="", service=service,
                       title=f"{service} 错误率告警", value=1.0, threshold=0.05, severity="CRITICAL")
    claim = lambda s: Report(root_causes=[{"component": s, "reason": ""}], end_reason="agent")  # noqa: E731

    def run(t, report, at):
        owed = lifecycle.owed(t) or ("local", "diagnose")
        return lifecycle.receive(t, lifecycle.dispatch(t, at, *owed), report, at + 1)

    def opened():
        return lifecycle.open_ticket([], [alert(1)], Policy(), Decision(0, ["a1"], "accept", "test"))

    t = opened()
    assert lifecycle.owed(t) is None                                    # nothing ran yet: the open launches
    assert run(t, claim("payment"), 1) == "preliminary" and lifecycle.owed(t) is None
    assert run(t, claim("checkout"), 3) is None                         # a dissent: nothing changed for the person
    assert t.diagnosis == "payment" and t.dissent["component"] == "checkout"
    assert lifecycle.owed(t) == ("session", "third_opinion") and lifecycle.notes(t)["owes"].startswith("a third")
    assert run(t, claim("payment"), 5) == "agreed"                      # the third opinion sides with the first
    assert t.agreed and t.conclusion["by"] == [1, 3] and not t.dissent and not t.replaced
    assert t.assignments[-1].worker == "session" and lifecycle.owed(t) is None
    lifecycle.deliver(t, [alert(2)])
    assert lifecycle.owed(t) is None                                    # agreed: more alerts from payment owe no run
    lifecycle.deliver(t, [alert(3, "checkout")])
    assert lifecycle.owed(t) == ("local", "diagnose")                   # a service new to it: the local worker again
    assert run(t, claim("payment"), 7) is None and lifecycle.owed(t) is None
    assert run(t, claim("cart"), 9) is None and lifecycle.owed(t) == ("session", "third_opinion")
    assert run(t, claim("cart"), 11) == "revised"                       # the third sides with the dissent
    assert t.agreed and t.diagnosis == "cart" and t.conclusion["by"] == [5, 6]
    assert [(c["component"], c["state"], c["by"]) for c in t.replaced] == [("payment", "agreed", [1, 3, 4])]

    t = opened()                                                        # three runs, three answers
    assert [run(t, claim(x), i) for i, x in enumerate(["payment", "checkout", "cart"])] == ["preliminary", None, "revised"]
    assert t.diagnosis == "cart" and t.conclusion["state"] == "preliminary" and t.conclusion["unsettled"]
    assert lifecycle.owed(t) is None and lifecycle.notes(t)["claim"]["unsettled"]
    lifecycle.deliver(t, [alert(2)])
    assert run(t, claim("cart"), 9) == "agreed" and "unsettled" not in t.conclusion

    t = opened()                                                        # a third opinion that finds nothing
    run(t, claim("payment"), 1)
    run(t, claim("checkout"), 3)
    assert run(t, Report(end_reason="agent"), 5) == "stalled" and t.dissent and lifecycle.owed(t) is None
    lifecycle.deliver(t, [alert(2)])                                    # ... is asked again only with new alerts
    assert lifecycle.owed(t) == ("session", "third_opinion")

    t = opened()                                                        # a person's message to the Ticket
    run(t, claim("payment"), 1)
    lifecycle.deliver_message(t, Trigger(id="m1", lane="chat", time_ms=2, kind="message", text="日志里是什么？",
                                         author="lin"))
    assert lifecycle.owed(t) == ("session", "person")
    assert run(t, Report(text="日志里是 card declined", end_reason="answered"), 3) == "answer"
    assert t.reports[-1].status == "answer" and t.diagnosis == "payment" and not t.agreed
    assert lifecycle.notes(t)["answers"] == [{"assignment": 2, "text": "日志里是 card declined"}]
    lifecycle.deliver_message(t, Trigger(id="m2", lane="chat", time_ms=4, kind="message", text="是不是 checkout？",
                                         author="lin"))
    assert run(t, claim("payment"), 4) == "agreed"                      # the person's doubt, checked: payment again
    lifecycle.deliver_message(t, Trigger(id="m3", lane="chat", time_ms=6, kind="message", text="再核实一下", author="lin"))
    assert run(t, claim("payment"), 6) == "checked"                     # nothing changed, but the person asked
    t.conclusion |= {"state": "preliminary", "by": [1]}                 # (as before the doubt, for the next line)
    assert lifecycle.owed(t) is None                                    # a preliminary claim alone owes nothing
    assert run(t, Report(end_reason="agent"), 5) == "stalled" and lifecycle.owed(t) is None   # found nothing: waits


def test_blocked_then_answer():
    e, _ = engine(answer_from=2)
    e.run()
    fault = e.tickets[1]
    assert [a.report.status for a in fault.assignments][:2] == ["blocked", "claim"]


def check_restart(store):
    """Stop while the fault Ticket's first Assignment runs (dispatched 07:34:28, due 07:35:28), start again."""
    first, _ = engine(store)
    first.run(stop_ms=utc_ms(7, 35, 0))
    fault = first.tickets[1]
    assert fault.running and store.kv_get("clock") == utc_ms(7, 34, 28)
    second, _ = engine(store)                                 # a new Engine on the same Store: the restart
    assert second.tickets[1].assignments[0].report.status == "dropped"
    record = second.run()
    fault = second.tickets[1]
    assert [a.report.status for a in fault.assignments] == ["dropped", "claim", "claim"]   # restarted, then the later alerts
    assert fault.assignments[0].report.end_reason == "host restarted"
    assert fault.state == "ended" and fault.diagnosis == "payment"
    assert fault.messages[0]["text"] == "[t002] agreed payment"
    assert record["outcomes"]["drop"] == 16 and record["outcomes"]["context"] == 10
    gate = [d for d in second.decisions if d.by == "gate"]
    assert len(gate) == 36 and len({d.trigger_ids[0] for d in gate}) == 36   # every record once, none twice
    assert sum(d.by == "assessment" for d in second.decisions) == 2


def test_restart_in_memory():
    check_restart(MemoryStore())


def test_restart_sqlite(tmp_path):
    store = SqliteStore(tmp_path)
    check_restart(store)
    store.close()
    again = SqliteStore(tmp_path)                             # the file holds everything the record holds
    assert {d["state"] for _, d in again.rows("ticket")} == {"ended"}
    assert again.kv_get("source-position") == len(batches(AlertReplay(EVENT).triggers()))   # every batch consumed
    again.close()


def test_stream_scores_per_event():
    e, _ = engine(source=AlertStream([EVENT]))
    e.run()
    record = e.record(EVENT)
    assert record["event_id"] == EVENT and len(record["tickets"]) == 2
    assert record["tickets"][1]["alerts"][0]["id"].startswith(f"{EVENT}/")
    assert record["outcomes"]["drop"] == 16


def test_confirmation_at_the_fault_type_and_revision():
    """Two runs agree only when service and fault type agree; a later run that disagrees revises a confirmed
    diagnosis, withdraws the proposal awaiting approval, and a re-confirmed diagnosis is proposed anew."""
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report
    from oncall.executors.mitigate import FakeCommands, Mitigation
    t = Ticket(id="t", mandate=Mandate("inferred", "r", ()), opened_ms=0)
    claim = lambda c, f: Report(root_causes=[{"component": c, "reason": ""}], labels=[f], end_reason="x")  # noqa: E731
    lifecycle.receive(t, lifecycle.dispatch(t, 1), claim("payment", "memoryPressure"), 2)
    lifecycle.receive(t, lifecycle.dispatch(t, 3), claim("payment", "cacheBreakdown"), 4)
    assert not t.agreed and t.dissent["fault_type"] == "cacheBreakdown"  # same service, another type: a dissent
    lifecycle.receive(t, lifecycle.dispatch(t, 5), claim("service:payment", "cacheBreakdown"), 6)
    assert t.agreed and t.conclusion["fault_type"] == "cacheBreakdown" and t.conclusion["by"] == [2, 3]
    assert t.replaced[0]["fault_type"] == "memoryPressure"

    # the replayed event, later alerts in two batches: the noise burst's Ticket takes one run; the fault's Ticket has
    # payment agreed (opening, accounting) and proposed, then the run fraud-detection's alerts bring (a service new to
    # the Ticket) says checkout, and the third opinion sides with it
    store = MemoryStore()
    e = Engine(Staggered(), Policy(), ScriptedExecutor([("frontend-proxy", "slowResource")]
                                                        + [("payment", "httpError5xx")] * 2
                                                              + [("checkout", "httpError5xx")] * 2),
               ScriptedAssessment(), ScriptedReplies(), mitigation=Mitigation(FakeCommands()), store=store,
               log=lambda s: None)
    e.run()
    fault = e._ticket("t002")
    assert [a.task for a in fault.assignments] == ["diagnose", "mitigate", "diagnose", "diagnose", "third_opinion",
                                                   "mitigate"]          # an action chosen on each conclusion
    assert fault.diagnosis == "checkout" and fault.agreed and fault.replaced[0]["component"] == "payment"
    assert fault.proposal["kind"] == "restart" and fault.proposal["service"] == "checkout"
    sent = [d["text"] for _, d in store.rows("outbox") if d["text"].startswith("[t002]")]
    assert any("结论有变" in x and "payment" in x for x in sent)
    assert sum("] 建议动作：" in x for x in sent) == 2                   # payment's (withdrawn) and checkout's
    record = store.get("incident", "t002")
    assert record["agreed_by"] == [4, 5] and record["fault_type"] == "httpError5xx"
    assert "proposal withdrawn: diagnosis revised" in [x["what"] for x in record["timeline"]]


def test_report_keeps_evidence_and_notes():
    """A Report keeps the agent's evidence and the services its tool calls looked at; the Ticket's notes, the
    proposal and the incident record are built from them."""
    from oncall.core import tickets as lifecycle
    from oncall.executors.rca_agent import AgentExecutor
    episode = {"answer": {"root_causes": [{"component": "payment", "reason": "charges rejected: Invalid token"}],
                          "labels": ["codeDefect"],
                          "evidence": ["payment error_rate 0 -> 1 since 23:38", "169 warn lines 'Invalid token'", ""]},
               "end_reason": "agent", "tool_calls": 3, "seconds": 20.0,
               "tool_log": [{"tool": "scan_anomalies", "arguments": "{\"start\": \"x\"}"},
                            {"tool": "query_traces", "arguments": "{\"service\": \"checkout\"}"},
                            {"tool": "query_metrics", "arguments": "{\"entity\": [\"service:payment\", "
                                                                  "\"pod:otel-demo/payment-5fc5c79fb4-cgqxv\", "
                                                                  "\"node:rca-worker2\"]}"},
                            {"tool": "search_logs", "arguments": "not json"}]}
    r = AgentExecutor.report(episode)
    assert r.evidence == ["payment error_rate 0 -> 1 since 23:38", "169 warn lines 'Invalid token'"]
    assert r.examined == ["checkout", "payment"]

    store = MemoryStore()
    from oncall.executors.mitigate import FakeCommands, Mitigation
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               mitigation=Mitigation(FakeCommands()), store=store, log=lambda s: None)
    e.run()
    fault = e._ticket("t002")
    n = lifecycle.notes(fault)
    assert n["claim"]["component"] == "payment" and n["evidence"] == ["manifest: httpError5xx injected on payment"]
    assert n["examined"] == ["payment"] and n["owes"] == ""     # ended
    assert any("依据：manifest" in d["text"] for _, d in store.rows("outbox"))
    record = store.get("incident", "t002")
    assert record["investigation"]["claim"]["state"] == "agreed"
    text = render(record)
    assert "## Investigation" in text and "- evidence: manifest: httpError5xx injected on payment" in text
    from oncall.app.incidents import incident_card
    assert incident_card(record, record["ended_ms"])["evidence"] == ["manifest: httpError5xx injected on payment"]


def test_notes_carry_the_investigation_and_a_rerun_question_does_not():
    """The Ticket's notes (what the session worker reads) carry the earlier claim, its evidence, what was examined
    and what arrived since; a re-run's question stays the bare trained form."""
    from oncall.executors.rca_agent import notes_lines
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report, Trigger
    from oncall.executors.rca_agent import AgentExecutor
    alert = lambda i, ms: Trigger(id=f"a{i}", lane="th", time_ms=ms, kind="alert", status="OCCURRED",  # noqa: E731
                                  rule_id="error_rate", entity_id=f"operation:payment::op{i}", entity_type="operation",
                                  entity_name=f"payment::op{i}", service="payment", title="payment 错误率告警",
                                  value=1.0, threshold=0.05, severity="CRITICAL")
    t0 = utc_ms(7, 34, 28)
    t = Ticket(id="t", mandate=Mandate("inferred", "r", ()), opened_ms=t0, alerts=[alert(1, t0)])
    lifecycle.receive(t, lifecycle.dispatch(t, t0), Report(root_causes=[{"component": "payment", "reason": "Invalid token"}],
                                                           labels=["codeDefect"], end_reason="agent",
                                                           evidence=["payment error_rate 0 -> 1"],
                                                           examined=["checkout", "payment"]), t0 + 30000)
    lifecycle.deliver(t, [alert(2, t0 + 45000)])
    lifecycle.deliver_message(t, Trigger(id="m1", lane="chat", time_ms=t0 + 50000, kind="message",
                                         text="刚才只改过 payment 的配置", author="me"))
    q = "\n".join(notes_lines(t))
    assert "run 1 claimed payment (codeDefect): Invalid token" in q and "payment error_rate 0 -> 1" in q
    assert "services examined: checkout, payment; nothing to name on checkout" in q
    assert "alerts since then: payment 错误率告警 (07:35:13 UTC)" in q and "刚才只改过 payment 的配置" in q
    plain, *_ = AgentExecutor.question(t, t0 + 60000)
    assert plain.startswith("An alert fired:") and "run 1 claimed" not in plain


def test_a_ticket_whose_alerts_recover_during_a_run_ends_when_the_run_returns():
    """The alerts recover while the session worker is on the person's question: the Ticket stays open until the
    answer arrives, the person is told it, then the Ticket ends and the incident record has the Report."""
    from oncall.sources.chat import ChatSource
    store = MemoryStore()
    chat = ChatSource(store)
    replies = ScriptedReplies()
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), replies, chat=chat, store=store,
               dispatch=ScriptedDispatch([said("[t002] 收到。", act("attach", "t002"))]),
               log=lambda s: None, session_worker=ScriptedExecutor(["日志里是 card declined"], seconds=300))
    e.run(stop_ms=utc_ms(7, 38, 0))
    chat.post("me", "t002 的错误日志是什么", 0)
    e.receive(utc_ms(7, 38, 5))
    e.run()
    fault = e._ticket("t002")
    assert fault.state == "ended" and fault.assignments[-1].ended_ms == fault.ended_ms
    assert fault.all_recovered and max(fault.recovered_ms.values()) < fault.ended_ms   # recovered during the run
    assert [x[1] for x in replies.events if x[0] == "t002"][-2:] == ["answer", "ended"]
    assert store.get("incident", "t002")["investigation"]["answers"][0]["text"] == "日志里是 card declined"


def test_an_answer_is_relayed_even_when_the_router_holds_it_back():
    from oncall.app.replies import Replies
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report

    class Silent:
        def ask(self, kind, card, **_):
            return {"send": False, "text": ""}

    t = Ticket(id="t7", mandate=Mandate("inferred", "r", ()), opened_ms=0)
    lifecycle.receive(t, lifecycle.dispatch(t, 1, "session", "person"), Report(text="日志里是 card declined"), 2)
    assert Replies(Silent()).reply(t, "answer", 3) == "[t7] 日志里是 card declined"
    assert Replies(Silent()).reply(t, "agreed", 3) is None
    lifecycle.receive(t, lifecycle.dispatch(t, 4, "session", "person"),
                      Report(root_causes=[{"component": "payment", "reason": "Invalid token"}]), 5)
    assert Replies(Silent()).reply(t, "checked", 6) == "[t7] 我按你说的核实了：指向 payment（Invalid token）。"


class LateDownstream:
    """EVENT's alerts with the downstream ones (accounting, fraud-detection) `later_ms` later, on `lane` (EVENT's own
    unless given: another lane is another recording)."""

    def __init__(self, later_ms=0, lane=""):
        self.inner, self.later_ms, self.lane = AlertReplay(EVENT), later_ms, lane

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def triggers(self):
        from dataclasses import replace
        late = lambda t: t.service in ("accounting", "fraud-detection")                      # noqa: E731
        return sorted((replace(t, id=t.id + "/late", lane=self.lane, time_ms=t.time_ms + self.later_ms)
                       if late(t) else t for t in self.inner.triggers()), key=lambda t: t.time_ms)


def test_relation_of_two_conclusions():
    from oncall.core.tickets import SAME_ONSET_MS, relation
    held = {"component": "payment", "fault_type": "codeDefect", "began_ms": BEGAN}
    assert relation(held, held | {"component": "service:payment", "began_ms": BEGAN + 90_000}) == "same_fault"
    assert relation(held, held | {"fault_type": "httpError5xx"}) == ""                      # another type
    assert relation(held, held | {"began_ms": BEGAN + SAME_ONSET_MS + 1}) == "again"
    assert relation(held, held | {"began_ms": None}) == "same_place"
    assert relation(held, held | {"component": "checkout"}) == "" and relation(held, {}) == ""


def test_alerts_while_an_alert_ticket_is_open_are_its():
    """One fault at a time: the downstream alerts that come while the fault's Ticket is open go to it without
    Assessment, and its runs keep asking about its first alert, on more data. A Ticket a person's request opened
    takes no alerts; another recording's alerts (a lane of a replayed stream) do not go to this one's Ticket."""
    from oncall.core.model import Trigger
    from oncall.core import tickets as lifecycle
    assessment = ScriptedAssessment()
    e = Engine(LateDownstream(), Policy(), ScriptedExecutor([("frontend-proxy", "slowResource")]
                                                            + [("payment", "httpError5xx", BEGAN)] * 2, seconds=20),
               assessment, ScriptedReplies(), log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 31, 0))                                     # the noise burst's Ticket has ended
    asked = Trigger(id="m1", lane="chat", time_ms=utc_ms(7, 31, 0), kind="message", text="看看 payment", author="me")
    request = lifecycle.open_request(e.tickets, asked, e.policy, (utc_ms(7, 21, 0), utc_ms(7, 31, 0)), asked.time_ms)
    e.run()
    fault = e._ticket("t003")
    assert len(e.tickets) == 3 and request.alerts == [] and fault.alerts[0].service == "checkout"
    assert [b[0].service for b in assessment.batches] == ["frontend-proxy", "checkout"]
    assert {"accounting", "fraud-detection"} <= set(fault.services)
    # the opening run asks about the first alert; the run the downstream alerts brought, about the latest of them,
    # its window still starting three minutes before the first alert and saying when that one fired
    from oncall.executors.rca_agent import AgentExecutor
    first, later = fault.assignments
    assert first.entry == fault.alerts[0].id and later.entry == fault.alerts[4].id
    assert fault.alerts[4].service == "accounting"
    question, start, end, _ = AgentExecutor.question(fault, later.dispatched_ms)
    assert question.startswith('An alert fired: "accounting 调用次数突降告警"')
    assert "whose first alert, \"checkout 错误次数告警\"" in question and "fired at 2026-10-21 07:34:28 UTC" in question
    assert (start, end) == (fault.alerts[0].time_ms - 180_000, later.dispatched_ms)
    assert fault.agreed and fault.state == "ended"

    other = ScriptedAssessment()                                        # the downstream alerts as another recording's
    e = Engine(LateDownstream(lane="other/"), Policy(), OracleExecutor(), other, ScriptedReplies(), log=lambda s: None)
    e.run()
    assert [b[0].service for b in other.batches] == ["frontend-proxy", "checkout", "accounting"]
    assert len(e.tickets) == 3 and {a.service for a in e.tickets[1].alerts} == {"checkout", "payment"}


def test_a_batch_judged_after_a_ticket_opened_goes_to_it():
    """Two batches wait for Assessment together (a paced Engine takes what arrived at once before working): the
    first opens the fault's Ticket, and the second goes to that Ticket without asking the Router."""
    e, assessment = engine()
    e.run(stop_ms=utc_ms(7, 34, 0))
    now = utc_ms(7, 36, 28)                                             # the fault's batch and the downstream one
    with e.store.transaction():
        e._set_clock(now)
        while e._batches[e.position][0].time_ms <= now:
            e._triggers(e._batches[e.position], e._batches[e.position][0].time_ms)
            e.position += 1
    e._work(now)
    e.run()
    fault = e.tickets[1]
    assert len(e.tickets) == 2 and len(assessment.batches) == 2         # the noise burst's and the fault's
    assert {"checkout", "payment", "accounting", "fraud-detection"} <= set(fault.services)
    waited = [d for d in e.decisions if d.outcome == "attach"]
    assert len(waited) == 1 and waited[0].ticket_id == fault.id and "waited" in waited[0].reason


def test_a_ticket_with_an_ended_tickets_fault_is_its_continuation():
    """The late alerts arrive after the first Ticket ended: an ended Ticket takes nothing, the new one stays its own
    and is marked as the continuation; with a later onset it would be the same place failing again."""
    store = MemoryStore()
    executor = ScriptedExecutor([("frontend-proxy", "slowResource")] + [("payment", "httpError5xx", BEGAN)],
                                seconds=20)
    e = Engine(LateDownstream(later_ms=6 * 60_000), Policy(), executor, ScriptedAssessment(), ScriptedReplies(),
               store=store, log=lambda s: None)
    e.run()
    first, second = e._ticket("t002"), e._ticket("t003")
    assert first.state == "ended" and first.ended_ms < second.opened_ms
    assert second.related == {"ticket": "t002", "relation": "continuation"}
    assert second.end_reason == "alerts recovered" and second.conclusion["state"] == "preliminary"   # one batch
    assert store.get("incident", "t003")["related"]["relation"] == "continuation"


def test_scenario_run_steps_one_tick_at_a_time():
    from oncall.evaluation.scenarios import PAYMENT, Run
    r = Run(AlertReplay(PAYMENT), OracleExecutor(), FakeClient(), Policy())
    assert r.until(lambda e: e.now_ms is not None)                 # the first tick: the clock starts
    first = r.engine.now_ms
    assert not r.until(lambda e: False, limit_ms=first + 60_000)   # a limit: stops before passing it
    assert r.engine.now_ms <= first + 60_000
    assert not r.until(lambda e: False)                            # no limit: the whole recording, then exhausted
    assert r.engine.position == len(r.engine._batches) and r.engine.effects.next_due_ms() is None


def test_paced_engine_answers_while_runs_go_on(tmp_path):
    """A paced Engine runs its Executors in the background: a person's question is answered while the Ticket's run
    is still going, a second Ticket's run goes on beside the first, the replay clock runs in real time meanwhile,
    and a run still going when its Ticket is stopped is cut (core/runs.py) and ends as dropped."""
    import threading
    import time
    from oncall.sources.chat import ChatSource
    store = SqliteStore(tmp_path)
    chat = ChatSource(store)
    dispatch = ScriptedDispatch([said("[t001] 还在查。"),
                                 said("[t002] 已开始排查。", act("open", minutes=10)),
                                 said("[t002] 已停止。", act("stop", "t002"))])
    e = Engine(AlertReplay(EVENT), Policy(), ScriptedExecutor([("payment", "httpError5xx")], wall_s=1.5),
               ScriptedAssessment(), ScriptedReplies(), dispatch=dispatch, chat=chat, store=store, pace=600,
               log=lambda s: None)
    cut, cancel = [], e.runs.cancel
    e.runs.cancel = lambda key, why: (cut.append((key, why)), cancel(key, why))
    worker = threading.Thread(target=e.run, daemon=True)
    worker.start()

    def wait(cond, seconds=5.0):
        end = time.time() + seconds
        while time.time() < end and not cond():
            time.sleep(0.02)
        return cond()

    try:
        assert wait(lambda: e.tickets and e.tickets[0].running and e.runs.in_flight == 1)
        t1 = e.tickets[0]                                     # opened on the first batch; its run takes 1.5 s
        chat.post("me", "t001 现在怎么样", 0)
        assert wait(lambda: len(store.rows("outbox")) == 1, 1.0)
        assert t1.running and store.rows("outbox")[0][1]["text"] == "[t001] 还在查。"   # answered meanwhile
        chat.post("me", "看一下 payment 最近 10 分钟", 0)
        assert wait(lambda: len(e.tickets) == 2 and e.runs.in_flight == 2, 1.0)        # two runs side by side
        chat.post("me", "t002 不用查了", 0)
        assert wait(lambda: e.tickets[1].state == "stopped", 1.0)
        assert wait(lambda: t1.assignments[0].report is not None and e.tickets[1].assignments[0].report is not None)
    finally:
        e.stop()
        worker.join(5)
        store.close()
    first = t1.assignments[0]
    assert first.report.status == "claim" and first.report.component == "payment"
    assert 1_000 <= first.ended_ms - first.dispatched_ms < 10_000      # real time while it ran, not 600x
    assert e.tickets[1].assignments[0].report.status == "dropped"      # stopped while its run was going
    assert not e.tickets[1].reports and cut == [(("t002", 1), "its Ticket was stopped")]


def test_a_run_is_cut_when_its_ticket_stops_or_it_runs_too_long(monkeypatch):
    """A run's client asks before each request whether to go on: a stopped Ticket's run ends at its next request,
    and so does one past the time limit; a client used outside a run is never cut."""
    import time as _time
    from oncall.core import runs as R
    from oncall.core.model import Report

    class Client:
        model, thinking = "m", False

        def chat(self, messages, tools=None):
            _time.sleep(0.01)
            return {}

    def run():
        client = R.Stoppable(Client())
        try:
            while True:
                client.chat([])
        except R.Stopped as e:
            return Report(end_reason=f"error: stopped: {e}")

    def ended(runs):
        for _ in range(300):
            got = runs.take()
            if got:
                return got[0][2].end_reason
            _time.sleep(0.01)

    runs = R.Runs(background=True)
    runs.start(("t1", 1), 0, run)
    _time.sleep(0.05)
    runs.cancel(("t1", 1), "its Ticket was stopped")
    assert ended(runs) == "error: stopped: its Ticket was stopped"
    monkeypatch.setattr(R, "LIMIT_S", 0)
    runs.start(("t1", 2), 0, run)
    assert ended(runs) == "error: stopped: the run took longer than 0 minutes"
    assert R.Stoppable(Client()).chat([]) == {} and R.Stoppable(Client()).model == "m"


class Flapping:
    """EVENT with the fault's first alert flapping: it recovers at 07:35:00 UTC, fires again at
    07:35:30 UTC, and its last recovery comes ten minutes after the recording's."""

    def __init__(self):
        self.inner = AlertReplay(EVENT)

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def triggers(self):
        from dataclasses import replace
        triggers = self.inner.triggers()
        first = next(t for t in triggers if t.time_ms >= utc_ms(7, 34, 28) and t.status == "OCCURRED")
        last = next(t for t in reversed(triggers) if t.alert == first.alert and t.status == "RECOVERED")
        flaps = [replace(last, id=first.id + "#flap-r", time_ms=utc_ms(7, 35, 0)),
                 replace(first, id=first.id + "#flap-o", time_ms=utc_ms(7, 35, 30))]
        late = replace(last, time_ms=last.time_ms + 10 * 60_000)
        return sorted([t for t in triggers if t is not last] + flaps + [late], key=lambda t: t.time_ms), late


def test_an_alert_that_fires_again_is_firing():
    """An alert that recovered and fired again while the Ticket is open keeps the Ticket open until it recovers again;
    the times survive the Store."""
    from oncall.core.store import ticket_doc, ticket_of
    source = Flapping()
    triggers, late = source.triggers()
    source.triggers = lambda: triggers
    e, _ = engine(source=source)
    e.run()
    fault = e.tickets[1]
    assert [a.id.endswith("#flap-o") for a in fault.alerts].count(True) == 1      # fanned out to the open Ticket
    assert fault.state == "ended" and fault.ended_ms == late.time_ms and fault.all_recovered
    assert ticket_of(json.loads(json.dumps(ticket_doc(fault)))).recovered_ms == fault.recovered_ms


def test_an_ended_ticket_can_be_marked_a_false_alarm():
    """False alarms often recover before anyone looks: a person can still mark the ended Ticket. Only the judgement is
    kept (feedback, the incident record), and the noise ledger shows it beside the same opening not marked."""
    from oncall.app.dispatch import Staged
    from oncall.app.ledger import noise_ledger
    from oncall.app.lookups import Lookups
    from oncall.core.store import ticket_doc
    from oncall.sources.chat import ChatSource
    store = MemoryStore()
    chat = ChatSource(store)
    dispatch = ScriptedDispatch([said("[t001] 记下了：误报。", act("noise", "t001"))])
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               dispatch=dispatch, chat=chat, store=store, log=lambda s: None)
    e.run()
    t1 = e._ticket("t001")
    assert t1.state == "ended" and Staged(e.tickets, Policy()).run("noise", {"ticket_id": "t001"})["done"]
    chat.post("me", "t001 其实是误报", 0)
    e.receive(e.now_ms + 1000)
    assert t1.state == "ended" and store.rows("feedback")[0][1]["ticket_id"] == "t001"
    assert store.get("incident", "t001")["marked_noise"]["by"] == "me"
    assert Lookups(store, e.tickets).read("ticket/t001", e.now_ms)["marked_noise"] is True
    store.put("ticket", "t009", ticket_doc(t1) | {"id": "t009"})          # the same opening, not marked
    rows = noise_ledger(store)
    assert len(rows) == 1 and rows[0]["marked_noise"] == ["t001"] and rows[0]["not_marked"] == ["t009"]
    assert rows[0]["opening"][0].startswith("frontend")


class BrokenClient:
    """A Router model that is down (`raises`) or answers what cannot be read."""

    def __init__(self, raises=True):
        self.raises, self.calls = raises, 0

    def chat(self, messages, tools=None):
        self.calls += 1
        if self.raises:
            raise ConnectionError("router API down")
        return {"choices": [{"message": {"content": "I cannot decide."}}], "usage": {}}


def test_when_the_router_cannot_be_asked_nothing_is_lost_and_nothing_is_done():
    """The Router's calls fail, or its answers cannot be read: after the retries the fault still opens a Ticket, the
    person still gets its messages (in a fixed form, marked as such), the record is written without a summary, and a
    person's message is told to try again with none of the actions done."""
    from oncall.app.runtime import build
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.sources.chat import ChatSource
    for raises in (True, False):
        store = MemoryStore()
        chat = ChatSource(store)
        e = build(AlertReplay(EVENT), Policy(), BrokenClient(raises), OracleExecutor(), store, chat=chat,
                  mitigation=Mitigation(FakeCommands(), rehearsal=False), log=lambda s: None)
        e.run(stop_ms=utc_ms(7, 37, 0))
        fault = next(t for t in e.tickets if any(a.time_ms >= utc_ms(7, 34, 0) for a in t.alerts))
        assert fault.mandate.rule_id == "router-unavailable"
        chat.post("me", f"{fault.id} 我接手", 0)
        e.receive(e.now_ms + 1000)
        e.run()
        sent = [d["text"] for _, d in store.rows("outbox")]
        assert any(x.startswith(f"[{fault.id}] 初步判断：payment") and "按固定格式生成" in x for x in sent)
        assert any("告警已全部恢复" in x for x in sent)
        # a person is answered in plain text, so a model that answers at all is read: only a failing one falls back
        assert any(x.startswith("我现在处理不了你的消息") for x in sent) == raises
        assert fault.handler == "" and store.get("incident", fault.id)["summary"] == ""


def test_known_noise_is_applied_in_code_before_the_router():
    """known-noise reads only alert values, so it is code: a batch of frontend p99 alerts with nothing worse before it
    is ignored without asking the Router; an error alert in the batch or before it, or a latency alert at twice its
    threshold on another service, goes to the Router; with the rule disabled, everything does."""
    from dataclasses import replace
    from oncall.app.assessment import Assessment
    from oncall.core.model import Trigger
    from oncall.policy import NOISE, known_noise
    def alert(service, rule, value, threshold, minute=30):
        return Trigger(f"{service}/{rule}@{minute}", "", utc_ms(7, minute, 0), status="OCCURRED", rule_id=rule,
                       service=service, title=f"{service} {rule}", value=value, threshold=threshold)
    fe = alert("frontend", "rt_p99_500", 4000, 500)
    cart_low, cart_high = alert("cart", "rt_p99_rise", 900, 500), alert("cart", "rt_p99_rise", 1100, 500)
    err = alert("checkout", "error_rate", 40, 5, minute=28)
    assert known_noise([fe, cart_low], [], NOISE) and not known_noise([fe, cart_high], [], NOISE)
    assert not known_noise([fe], [err], NOISE)
    client = FakeClient([{"content": json.dumps({"decision": "accept", "rule_id": "new-incident", "reason": "r"})}])
    a = Assessment(RouterSession(client, MemoryStore(), Policy()), Policy())
    assert a.assess([fe], [], [], utc_ms(7, 30, 0)).rule_id == "known-noise" and client.sent == []
    assert a.assess([fe, cart_high], [], [], utc_ms(7, 30, 0)).outcome == "accept" and len(client.sent) == 1
    off = replace(Policy(), rules=tuple(r for r in Policy().rules if r[0] != "known-noise"))
    client2 = FakeClient([{"content": json.dumps({"decision": "ignore", "rule_id": "", "reason": "r"})}])
    Assessment(RouterSession(client2, MemoryStore(), off), off).assess([fe], [], [], utc_ms(7, 30, 0))
    assert len(client2.sent) == 1


def test_messages_a_ticket_ends_without_taking_up_go_back_to_the_router():
    """A person's message given to a Ticket whose run never took it up before the Ticket ended is not left there: it
    goes back to the Router with why, which answers it (the person was told it would be)."""
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Trigger
    dispatch = ScriptedDispatch([said("[t002] t002 已结束，我来回答：……")])
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               dispatch=dispatch, store=MemoryStore(), log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 36, 0))
    t = e._ticket("t002")
    m = Trigger("chat/9", "chat", utc_ms(7, 36, 0), kind="message", text="它的日志呢", author="me")
    e.triggers[m.id] = m
    lifecycle.deliver_message(t, m)                   # taken by the Ticket, no run took it up yet
    with e.store.transaction():
        e._end_recovered(t, utc_ms(7, 36, 1))
    e.effects.run_due(utc_ms(7, 36, 2), e._prepare, e._apply, e._gave_up, e.log)
    assert dispatch.seen == [["它的日志呢", "t002"]]
    assert any(d["text"].startswith("[t002] t002 已结束") for _, d in e.store.rows("outbox"))


def test_an_unchecked_conclusion_is_reviewed_when_its_ticket_ends():
    """A Ticket that ends on recovery with a conclusion one run named is looked at once more by the session worker
    before its record is written: here the noise burst's Ticket, which the oracle's run blamed on payment, is found to
    be noise. The person is told of the change; the record says how the conclusion was reached, lists every claim
    and that nothing outside the runs verified it. A conclusion two runs agreed on is not reviewed."""
    from oncall.app.incidents import render
    session = ScriptedExecutor([("noise", "noise")], seconds=30)
    session.reviews = True
    replies, store = ScriptedReplies(), MemoryStore()
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), replies, store=store,
               log=lambda s: None, session_worker=session)
    e.run()
    noise, fault = e._ticket("t001"), e._ticket("t002")
    assert [(a.worker, a.task) for a in noise.assignments] == [("local", "diagnose"), ("session", "review")]
    assert noise.diagnosis == "noise" and noise.conclusion["basis"] == "reviewed"
    assert noise.replaced[0]["component"].endswith("payment") and ("t001", "reviewed") in replies.events
    record = store.get("incident", "t001")
    assert record["basis"] == "经复核" and record["diagnosis"] == "noise" and record["verified"] == ""
    assert [c["task"] for c in record["claims"]] == ["diagnose", "review"]
    assert "judged by the runs, not verified" in render(record)
    assert "review" not in [a.task for a in fault.assignments] and store.get("incident", "t002")["basis"] == "复查一致"


def test_the_review_settles_like_one_more_look_and_three_answers_are_no_conclusion():
    """The review names the conclusion (it stands, settled), the dissent (it stands), or something else (that is
    the conclusion now); three runs with three answers leave no conclusion in the record, only the claims."""
    from oncall.app.incidents import incident_record, render
    from oncall.core import tickets as lifecycle
    from oncall.core.model import Report

    def ticket(*claims):
        t = Ticket(id="t", mandate=Mandate("inferred", "r", ()), opened_ms=0)
        for i, (c, f) in enumerate(claims):
            lifecycle.receive(t, lifecycle.dispatch(t, i), Report(root_causes=[{"component": c, "reason": "r"}],
                                                                  labels=[f], end_reason="x"), i)
        return t

    def review(t, c, f):
        return lifecycle.review(t, lifecycle.dispatch(t, 9, "session", "review"),
                                Report(root_causes=[{"component": c, "reason": "r"}], labels=[f], end_reason="x"), 9)

    t = ticket(("payment", "codeDefect"))
    assert lifecycle.unchecked(t) and review(t, "payment", "codeDefect") is None
    assert t.conclusion["state"] == "agreed" and t.conclusion["basis"] == "reviewed" and not lifecycle.unchecked(t)
    t = ticket(("payment", "codeDefect"), ("checkout", "codeDefect"))
    assert t.dissent and review(t, "checkout", "codeDefect") == "revised"
    assert t.diagnosis == "checkout" and t.conclusion["state"] == "agreed" and t.conclusion["by"] == [2, 3]
    t = ticket(("payment", "codeDefect"))
    assert review(t, "noise", "noise") == "revised" and t.conclusion["basis"] == "reviewed"
    assert lifecycle.basis_zh(t.conclusion) == "经复核"
    t = ticket(("payment", "codeDefect"), ("checkout", "codeDefect"), ("cart", "codeDefect"))
    assert t.conclusion["basis"] == "unsettled" and lifecycle.unchecked(t)
    t.end(10)
    record = incident_record(t)
    assert record["diagnosis"] == "" and record["basis"] == "尚无定论" and len(record["claims"]) == 3
    assert "no conclusion: payment (codeDefect); checkout (codeDefect); cart (codeDefect)" in render(record)
    t = ticket(("payment", "codeDefect"))
    t.conclusion["outcome"] = {"state": "recovered", "action": "flag_off", "minutes": 2.0}
    assert not lifecycle.unchecked(t)                       # an action on it showed: that verifies it


class Chooser:
    """The session worker's stand-in with scripted choices on t002 (`picks`, in order: an action, `none`, or a claim
    `(component, fault_type)` instead of a choice, taking `seconds`); `restart` elsewhere; claims `claim` on any
    other task."""
    chooses, reviews = True, False

    def __init__(self, picks, claim=("payment", "httpError5xx"), seconds=20):
        self.picks, self.claim, self.seconds = list(picks), claim, seconds

    def run(self, source, ticket, now_ms):
        from oncall.core.model import Report
        pick = ("restart" if ticket.id != "t002" else self.picks.pop(0) if len(self.picks) > 1 else self.picks[0]) \
            if ticket.assignments[-1].task == "mitigate" else self.claim
        seconds = self.seconds if ticket.id == "t002" and ticket.assignments[-1].task == "mitigate" else 20
        if isinstance(pick, tuple):
            return Report(root_causes=[{"component": pick[0], "reason": "x"}], labels=[pick[1]], end_reason="agent",
                          seconds=seconds)
        return Report(action={"action": pick, "why": "告警在回落"}, end_reason="proposed", seconds=seconds)


def test_predictions_are_checked_by_what_the_alerts_do():
    """A choice of no action and a noise conclusion predict that the alerts recover on their own within the
    Policy's noise horizon: when they do not, the person is told and the Ticket takes the next look (the choice is
    made again; a diagnosing run, whose dissent goes to a third opinion). A choice that finds the conclusion wrong
    and submits a root cause instead is a claim like any other. A choice that arrives after the alerts have all
    recovered is not acted on: the Ticket ends."""
    from oncall.executors.mitigate import FakeCommands, Mitigation
    run = lambda local, chooser, **policy: Engine(  # noqa: E731
        AlertReplay(EVENT), Policy(**policy), ScriptedExecutor(local), ScriptedAssessment(), ScriptedReplies(),
        mitigation=Mitigation(FakeCommands()), store=MemoryStore(), log=lambda s: None, session_worker=chooser)
    e = run([("payment", "httpError5xx")], Chooser(["none", "restart"]), noise_horizon_ms=2 * 60_000)
    e.run()
    fault = e._ticket("t002")
    assert fault.withdrawn[0]["kind"] == "none" and fault.withdrawn[0]["state"] == "lapsed"
    assert fault.expect["state"] == "failed" and fault.proposal["kind"] == "restart"
    sent = [m["text"] for m in fault.messages]
    assert sent[0].startswith("[t002] 暂不动作：告警在回落") and "重新选择动作" in sent[1]

    e = run([("payment", "httpError5xx")], Chooser([("checkout", "httpError5xx"), "restart"]))
    e.run()
    fault = e._ticket("t002")
    assert [a.task for a in fault.assignments][:4] == ["diagnose", "mitigate", "third_opinion", "mitigate"]
    assert fault.assignments[1].report.status == "claim" and fault.conclusion["basis"] == "reviewed"
    assert fault.proposal["kind"] == "restart"

    e = run([("frontend-proxy", "slowResource"), ("noise", "noise"), ("payment", "httpError5xx")], Chooser(["restart"]),
            noise_horizon_ms=2 * 60_000)
    e.run()
    fault = e._ticket("t002")
    assert [a.task for a in fault.assignments][:3] == ["diagnose", "diagnose", "third_opinion"]
    assert fault.expect["what"] == "noise" and fault.diagnosis == "payment" and fault.conclusion["basis"] == "reviewed"
    assert any("判断为噪声时预期告警在 2 分钟内自行恢复" in m["text"] for m in fault.messages)

    e = run([("payment", "httpError5xx")], Chooser(["restart"], seconds=3600))
    e.run()
    fault = e._ticket("t002")
    assert fault.assignments[-1].task == "mitigate" and fault.state == "ended" and not fault.proposal
    assert fault.ended_ms == fault.assignments[-1].ended_ms and not fault.actions


def test_a_batch_judged_late_takes_the_recoveries_that_came_meanwhile():
    """The Router's judgement of a batch can come after the batch's alerts recovered (a stream started on a window's
    backlog sends both at once): the Ticket it opens holds those alerts as recovered, not as firing for good."""
    from types import SimpleNamespace
    source = AlertReplay(EVENT)
    records = source.triggers()
    fired = next(t for t in records if t.status == "OCCURRED"
                 and any(r.status == "RECOVERED" and r.alert == t.alert for r in records))
    back = next(r for r in records if r.status == "RECOVERED" and r.alert == fired.alert and r.time_ms > fired.time_ms)
    e = Engine(source, Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(), store=MemoryStore(),
               log=lambda s: None)
    e.triggers.update({fired.id: fired, back.id: back})
    accept = Decision(back.time_ms, [fired.id], "accept", "new", rule_id="new-incident", by="assessment")
    e._apply_admission(SimpleNamespace(payload={"trigger_ids": [fired.id]}), accept, back.time_ms + 60_000)
    assert e.tickets[-1].all_recovered
