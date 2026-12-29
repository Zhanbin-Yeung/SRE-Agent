"""The alert-noise skill and its evolution: the rule (clauses and signs) as the skill's data, the telemetry its signs
are read from, when a generation is due, the check of a draft on the evidence, the gate's verdict and the versions."""
import json
import pickle
import subprocess
import sys
from types import SimpleNamespace

import pandas as pd
import pytest
import requests

from oncall.evolution import versions
from oncall.evolution.evidence import apart, evidence, extreme
from oncall.evolution.propose import check, draft, parse, set_aside, still_opening
from oncall.evolution.trigger import BATCH, due
from oncall.evolution.verify import better, total, verdict
from oncall.policy import (LATENCY, NOISE, SIGNS, Noise, Policy, Sign, known_noise, noisy, read_rule, signs_holding,
                           with_noise, with_skill)
from oncall.skills import ALERT_NOISE, skill_md
from oncall.sources.signals import edges, signals

MIN = 60_000
CPU = Sign("node", "cpu_utilization", "rise", 3.0)
WIDE = (Noise(LATENCY, below=7.0),)


def alert(service, rule, ratio):
    return SimpleNamespace(service=service, rule_id=rule, value=ratio * 100, threshold=100, time_ms=0)


def cpu(rise):
    return {"node cpu_utilization": {"high": 0.2 * rise, "rise": rise, "fall": 1.0}}


def row(label, ticket, alerts, first=None, rise=1.1, **more):
    return {"label": label, "ticket": ticket, "event": ticket, "alerts": alerts, "first": first or alerts,
            "signals": cpu(rise), **more}


ROWS = [
    row("noise", "t001", {"frontend rt_p99_500": 3.0}),
    row("noise", "t002", {"frontend rt_p99_500": 6.0, "cart rt_p99_rise": 1.4}, {"frontend rt_p99_500": 1.2}),
    row("fault", "t003", {"frontend rt_p99_500": 2.0, "cart rt_p99_rise": 1.8}, {"frontend rt_p99_500": 2.0}, rise=4.5),
    row("fault", "t004", {"frontend rt_p99_500": 9.0, "checkout error_rate": 4.0}, {"frontend rt_p99_500": 1.5}),
    row("ignored", "", {"frontend rt_p99_500": 1.3}, followed=False),
    row("ignored", "", {"frontend-proxy rt_p99_500": 1.3}, followed=True),
]


def test_clauses_are_the_policy_s_data_in_code_and_in_words():
    """A clause covers its rules on its services under its bound; the Policy's statement is written from the same
    clauses, and with no clause there is no known-noise rule and nothing is noise."""
    assert noisy(alert("frontend", "rt_p99_500", 8), NOISE) and not noisy(alert("cart", "rt_p99_500", 2.0), NOISE)
    wide = (Noise(LATENCY, below=4.0),)
    assert noisy(alert("cart", "rt_p99_500", 3.9), wide) and not noisy(alert("cart", "error_rate", 1.1), wide)
    p = with_noise(Policy(), wide, (CPU,))
    said = dict(p.rules)["known-noise"]
    assert "under 4x its threshold" in said and "cpu_utilization at 3x its own level" in said
    assert p.noise == wide and p.signs == (CPU,)
    cart = [alert("cart", "rt_p99_500", 3)]
    assert known_noise(cart, [], p.noise) and not known_noise(cart, [], NOISE)
    none = with_noise(Policy(), ())
    assert "known-noise" not in dict(none.rules) and not known_noise([alert("frontend", "rt_p99_500", 1.1)], [], ())
    assert Policy().noise == NOISE and Policy().signs == SIGNS and "known-noise" in dict(Policy().rules)


def test_the_skill_s_script_words_and_data_say_the_same(tmp_path):
    """The shipped SKILL.md is written from the shipped rule.json; the script run on its own answers as the harness
    does with the same functions; a version of the skill is its folder; its classes survive a trip to a replay's
    process."""
    said = (ALERT_NOISE / "SKILL.md").read_text()
    assert said == skill_md((NOISE, SIGNS), said.split("## Why\n\n")[1])
    rule = (WIDE, (CPU,))
    versions.write(tmp_path, rule, "start", rationale="Because.")
    assert read_rule(tmp_path / "v0") == rule and "cpu_utilization at 3x" in (tmp_path / "v0" / "SKILL.md").read_text()
    assert with_skill(Policy(), tmp_path / "v0") == with_noise(Policy(), *rule)
    assert with_skill(Policy(), "none") == with_noise(Policy(), ())
    assert pickle.loads(pickle.dumps(rule)) == rule
    batch = [{"service": "frontend", "rule_id": "rt_p99_500", "value": 900, "threshold": 500}]

    def script(**card):
        out = subprocess.run([sys.executable, str(ALERT_NOISE / "scripts" / "check.py"), "--rule", str(tmp_path / "v0")],
                             input=json.dumps({"batch": batch} | card), capture_output=True, text=True, check=True)
        return json.loads(out.stdout)

    assert script(signals=cpu(1.1)) == {"noise": True, "signs": []}
    assert script(signals=cpu(4.5)) == {"noise": False, "signs": [CPU.words()]}
    assert not script(signals=None)["noise"]                                        # no telemetry: no telling
    error = {"service": "cart", "rule_id": "error_rate", "value": 9, "threshold": 5}
    assert not script(signals=cpu(1.1), earlier=[error])["noise"]


def test_a_generation_starts_when_the_mistakes_come_to_enough():
    """A missed incident counts as many false Tickets as the owner says; one no alert fired on does not count, since no
    rule could have found it."""
    noise = lambda n: [row("noise", f"n{i}", {}) for i in range(n)]  # noqa: E731
    miss = lambda n: [row("fault", f"missed:e{i}", {}, missed=True) for i in range(n)]  # noqa: E731
    assert not due(noise(BATCH - 1), 10)[0] and due(noise(BATCH), 10)[0]
    assert not due(noise(BATCH - 11) + miss(1), 10)[0] and due(noise(BATCH - 10) + miss(1), 10)[0]
    go, why = due(miss(4), 10)
    assert go and "0 false Tickets and 4 missed incidents" in why
    unseen = {"label": "unseen", "ticket": "", "event": "e9", "alerts": {}, "times": []}
    assert not due(miss(3) + [unseen] * 9 + [row("fault", f"f{i}", {}) for i in range(50)], 10)[0]


def test_signals_read_only_what_was_known_at_that_moment(tmp_path):
    """A minute's metrics count once the minute is over; each entity is compared with itself; one too small to matter
    has no rise. Without telemetry there are no signals, and then every sign is taken to hold."""
    minutes = range(20)
    frame = [{"ts_ms": m * MIN, "entity_type": "node", "entity_id": n, "metric": "cpu_utilization", "value": v}
             for m in minutes for n, v in (("a", 0.9 if m >= 18 else 0.2), ("b", 0.5), ("idle", 0.02 if m >= 18 else 0.001))]
    pd.DataFrame(frame).to_parquet(tmp_path / "metrics.parquet")
    early, late = signals(tmp_path, 18 * MIN + 59_000), signals(tmp_path, 19 * MIN)
    assert early["node cpu_utilization"] == {"high": 0.5, "rise": 1.0, "fall": 1.0}     # minute 18 is not over
    assert late["node cpu_utilization"] == {"high": 0.9, "rise": 4.5, "fall": 1.0}      # not the idle node's 20x
    assert signs_holding((CPU,), late) == (CPU,) and signs_holding((CPU,), early) == ()
    assert signals(tmp_path / "nowhere", 0) is None and signs_holding((CPU,), None) == (CPU,)
    assert extreme([early, late])["node cpu_utilization"]["rise"] == 4.5 and extreme([early, None]) is None


def test_the_traces_give_each_call_edge_its_latency_and_the_part_on_the_wire(tmp_path):
    """From the traces, per minute and edge: what the caller saw, and the caller's span less the callee's. A call to
    something without spans (a database) is an edge to the address it names, with the caller's side only; an edge
    with too few calls in a minute has no value for it."""
    spans, n = [], 0

    def call(minute, caller, callee, client_ms, server_ms=None):
        nonlocal n
        n += 1
        start = minute * MIN * 1_000_000 + n * 1_000
        spans.append({"span_id": f"c{n}", "parent_span_id": "", "service": caller, "kind": 3, "start_ns": start,
                      "duration_ns": int(client_ms * 1e6), "span_name": callee})
        if server_ms is not None:
            spans.append({"span_id": f"s{n}", "parent_span_id": f"c{n}", "service": callee, "kind": 2,
                          "start_ns": start, "duration_ns": int(server_ms * 1e6), "span_name": "op"})

    for m in range(20):
        slow = m >= 18
        for _ in range(25):
            call(m, "a", "b", 48 if slow else 10, 8)
            call(m, "b", "db:5432", 5)
        for _ in range(5):
            call(m, "c", "b", 1000, 8)
    pd.DataFrame(spans).to_parquet(tmp_path / "traces.parquet")
    pd.DataFrame([{"ts_ms": 0, "entity_type": "node", "entity_id": "n", "metric": "cpu_utilization",
                   "value": 0.1}]).to_parquet(tmp_path / "metrics.parquet")
    seen = signals(tmp_path, 19 * MIN)
    assert seen["edge network_latency_p50_ms"]["rise"] == 20.0                     # 40 ms on the wire, 2 before
    assert seen["edge client_latency_p50_ms"]["high"] == 48.0                      # not c>b's 1000: 5 calls a minute
    assert set(edges(tmp_path / "traces.parquet").entity_id) == {"a>b", "b>db:5432", "c>b"}


def test_a_sign_takes_a_batch_of_noisy_alerts_to_the_router(monkeypatch):
    """Alerts that a clause covers are ignored without asking; with a sign on the telemetry the Router is asked, and
    shown what the telemetry did. The telemetry is read only when the clauses would ignore the batch."""
    from oncall.app import assessment
    from oncall.core.model import Trigger
    asked, read = [], []
    session = SimpleNamespace(ask=lambda kind, card, at_ms: asked.append(card) or {"decision": "accept", "reason": "r"})
    t = lambda ratio: Trigger("x", "", MIN, status="OCCURRED", rule_id="rt_p99_500", service="frontend",  # noqa: E731
                              title="t", value=ratio * 500, threshold=500)
    now = {"rise": 1.1}
    monkeypatch.setattr(assessment, "signals_at", lambda source, ms: read.append(ms) or cpu(now["rise"]))
    a = assessment.Assessment(session, with_noise(Policy(), WIDE, (CPU,)), telemetry=object())
    assert a.assess([t(2)], [], [], MIN).rule_id == "known-noise" and asked == [] and read == [MIN]
    now["rise"] = 4.5
    assert a.assess([t(2)], [], [], MIN).outcome == "accept" and "now 4.5" in asked[0]["telemetry_signs"][0]
    a.assess([t(8)], [], [], MIN)
    assert "telemetry_signs" not in asked[1] and len(read) == 2


def test_a_draft_is_checked_on_the_evidence_before_any_replay():
    """Stopped: a noise Ticket whose every alert is covered at its worst with no sign on it. Lost: the same for an
    incident. Delayed: its first minute covered. Released: a batch the current rule ignored that the draft lets
    through; the quiet ones would open Tickets. The cost puts them in false Tickets."""
    frontend = ((Noise(("rt_p99_500",), ("frontend",), 4.0),), ())
    r = check(frontend, ROWS, 10)
    assert (r["noise_stopped"], r["lost"], r["delayed"], r["released"], r["released_quiet"]) == (1, [], 2, 1, 0)
    assert r["cost"] == 1                                                           # the noise Ticket still opening
    hides = check((WIDE, ()), ROWS, 10)
    assert [x["ticket"] for x in hides["lost"]] == ["t003"] and hides["cost"] == 10
    signed = check((WIDE, (CPU,)), ROWS, 10)                                        # the sign tells it from noise
    assert signed["noise_stopped"] == 2 and signed["lost"] == [] and signed["cost"] == 0
    nothing = check(((Noise(("rt_avg_300",)),), ()), ROWS, 10)
    assert nothing["noise_stopped"] == 0 and nothing["released_quiet"] == 1 and nothing["cost"] == 3
    assert still_opening(frontend, ROWS) == [{"alerts": {"cart rt_p99_rise": [1.4, 1.4], "frontend rt_p99_500": [6.0, 6.0]},
                                              "noise_tickets": 1, "opened_by_a_sign": 0}]


def test_a_missed_incident_is_evidence_for_the_next_rule():
    """An incident the current rule ignored altogether counts as lost until a draft finds it again; and the signals that set incidents apart from noise are listed with where noise ends."""
    rows = ROWS[:2] + [row("fault", "missed:e9", {"frontend rt_p99_500": 1.2}, rise=5.0, missed=True)]
    assert check((WIDE, ()), rows, 10)["found_again"] == 0 and check((WIDE, ()), rows, 10)["cost"] == 10
    assert check((WIDE, (CPU,)), rows, 10)["found_again"] == 1 and check((WIDE, (CPU,)), rows, 10)["cost"] == 0
    plain = row("fault", "t005", {"checkout rt_p99_500": 30.0}, rise=6.0)         # no noise raised its alert
    rise = next(x for x in apart(rows + [plain]) if x["measure"] == "rise")
    assert rise["signal"] == "node cpu_utilization" and rise["on_noise"]["extreme"] == 1.1
    assert rise["look_alikes_beyond_95%"] == {"missed:e9": 5.0} and rise["look_alikes_beyond_all_noise"] == 1
    assert rise["incidents_beyond_all_noise"] == 2 and rise["of"] == 2
    before = next(x for x in apart(ROWS[:2] + [plain]) if x["measure"] == "rise")   # the sign shows before any miss
    assert before["incidents_beyond_all_noise"] == 1 and before["look_alikes_beyond_all_noise"] == 0


class Model:
    def __init__(self, answers):
        self.answers, self.asked = list(answers), []

    def chat(self, messages):
        self.asked.append(list(messages))
        return {"choices": [{"message": {"content": json.dumps(self.answers.pop(0))}}]}


def drafted(model, read=ROWS, aside=(), current=((), ()), miss_cost=10):
    return draft(model, current, list(read), list(aside), {"tickets": {}}, miss_cost, log=lambda s: None)


def test_a_malformed_draft_is_refused_and_the_model_drafts_again():
    assert parse({"clauses": None}, ROWS) is None
    good = {"rules": ["rt_p99_500"], "services": ["frontend"], "below": 4}
    for bad in ({"rules": ["rt_p77"]}, {"rules": ["error_rate"]}, {"rules": ["rt_p99_500"], "services": ["nowhere"]},
                {"rules": ["rt_p99_500"], "below": -1}, {"rules": []}):
        with pytest.raises(ValueError):
            parse({"clauses": [bad]}, ROWS)
    for bad in ({"signal": "node moon_phase", "measure": "rise", "past": "extreme"},
                {"signal": "node cpu_utilization", "measure": "odd", "past": "extreme"},
                {"signal": "node cpu_utilization", "measure": "rise", "bound": 3},
                {"signal": "node cpu_utilization", "measure": "rise", "past": "50%"}):
        with pytest.raises(ValueError):
            parse({"clauses": [good], "signs": [bad]}, ROWS)
    sign = {"signal": "node cpu_utilization", "measure": "rise", "past": "extreme"}    # noise rose to 1.1 at most
    assert parse({"clauses": [good], "signs": [sign]}, ROWS)[1] == (Sign("node", "cpu_utilization", "rise", 1.11),)
    fell = {"signal": "node cpu_utilization", "measure": "fall", "past": "extreme"}       # and fell to 1.0
    assert parse({"clauses": [good], "signs": [fell]}, ROWS)[1][0].bound == 0.99

    narrow = {"clauses": [good], "rationale": "narrow"}
    signed = {"clauses": [{"rules": ["rt_p99_500", "rt_p99_rise"], "below": 7}], "signs": [sign], "rationale": "signed"}
    model = Model([{"clauses": [{"rules": ["rt_p99_500", "rt_p99_rise"], "below": 7}], "rationale": "wide"},
                   narrow, signed, {"clauses": None, "rationale": "done"}])
    rule, why, result, attempts = drafted(model)
    assert why == "signed" and result["noise_stopped"] == 2 and not result["lost"]  # the best of the passing drafts
    assert rule[1] == (Sign("node", "cpu_utilization", "rise", 1.11),) and len(attempts) == 4
    assert "t003" in model.asked[1][-1]["content"]                                  # told which Ticket it hid
    assert "noise_still_opening" in model.asked[2][-1]["content"]                   # and what a passing draft left
    assert result["held"] == 1 and result["incidents_with_signals"] == 2           # the sign holds on t003 only
    spare = {"signal": "node cpu_utilization", "measure": "high", "past": "extreme"}   # same noise, holds on t003 too
    both = Model([signed, signed | {"signs": [sign, spare], "rationale": "two"}, {"clauses": None, "rationale": "d"}])
    assert drafted(both)[1] == "signed"                                             # equal on all else: fewer signs
    bare = Model([signed | {"signs": [], "rationale": "bare"}, signed, {"clauses": None, "rationale": "d"}])
    plain = row("fault", "t006", {"checkout error_rate": 4.0}, rise=6.0)          # no clause covers it: found anyway
    assert drafted(bare, read=ROWS[:2] + ROWS[3:] + [plain])[1] == "signed"         # equal noise: holds on more
    again = Model([narrow, narrow])
    assert drafted(again)[1] == "narrow" and len(again.asked) == 2
    assert drafted(Model([{"clauses": None, "rationale": "the values do not separate"}]))[0] is None


def test_what_a_missed_incident_is_worth_decides_between_drafts():
    """Hiding t003 stops one more noise Ticket than the narrow rule: worth it only when a miss costs less than that. A
    draft is compared with the current rule on the same record, not with what the record cost under earlier rules."""
    wide = {"clauses": [{"rules": ["rt_p99_500", "rt_p99_rise"], "below": 7}], "rationale": "wide"}
    narrow = {"clauses": [{"rules": ["rt_p99_500"], "services": ["frontend"], "below": 4}], "rationale": "narrow"}
    done = {"clauses": None, "rationale": "d"}
    assert drafted(Model([wide, narrow, done]), miss_cost=10)[1] == "narrow"
    assert drafted(Model([wide, narrow, done]), miss_cost=0.5)[1] == "wide"
    already = ((Noise(("rt_p99_500",), ("frontend",), 4.0),), ())
    assert drafted(Model([narrow, done]), current=already)[0] is None


def test_a_lost_connection_does_not_end_a_generation():
    class Flaky(Model):
        def chat(self, messages):
            self.lost = getattr(self, "lost", 0) + 1
            if self.lost < 3:
                raise requests.exceptions.ChunkedEncodingError("Connection broken")
            return super().chat(messages)
    assert drafted(Flaky([{"clauses": None, "rationale": "read it"}]))[1] == "read it"


def test_a_draft_must_hold_on_the_events_set_aside_from_the_model():
    """Every third event is kept from the model, which is told only totals of it; a draft that hides an incident there
    is not kept, however well it does on what the model read."""
    read, aside = set_aside(ROWS[:4])
    assert len(read) + len(aside) == 4 and not {r["event"] for r in read} & {r["event"] for r in aside}
    other = row("fault", "secret-9", {"frontend rt_p99_500": 2.0})
    model = Model([{"clauses": [{"rules": ["rt_p99_500"], "services": ["frontend"], "below": 4}], "rationale": "r"},
                   {"clauses": None, "rationale": "done"}])
    assert drafted(model, aside=[other])[0] is None
    told = model.asked[1][-1]["content"]
    assert '"hidden": 1' in told and "secret-9" not in told


def test_the_gate_and_the_versions(tmp_path):
    """The gate refuses a draft that costs no less than the current rule or opens the Ticket later. A refused version is
    kept and cannot be used; going back is naming an earlier version."""
    now = {"events": 26, "faults_with_ticket": 26, "false_tickets": 11, "median_minutes_to_ticket": 1.6}
    assert verdict(now, now | {"false_tickets": 4}, 10)[0]
    assert not verdict(now, now | {"false_tickets": 4, "median_minutes_to_ticket": 2.6}, 10)[0]
    assert not verdict(now, now, 10)[0] and "costs 11 (0 of 26 incidents missed, 11 false Tickets)" in verdict(now, now, 10)[1][0]
    d = tmp_path / "versions"
    versions.use(d, versions.write(d, ((), ()), "start"))
    rule = ((Noise(("rt_p99_500",), ("frontend",), 4.0),), (CPU,))
    one = versions.write(d, rule, "adopted", parent=0)
    versions.use(d, one)
    two = versions.write(d, (WIDE, ()), "refused", parent=one)
    with pytest.raises(SystemExit):
        versions.use(d, two)
    assert versions.current(d) == (1, rule) and read_rule(versions.path(d, one)) == rule
    versions.use(d, 0)
    assert versions.current(d) == (0, ((), ()))
    assert versions.read_until(d, 0) == 0
    versions.mark_read(d, 0, 7)
    assert versions.read_until(d, 0) == 7 and versions.read_until(d, 1) == 0 and versions.numbers(d) == [0, 1, 2]


def test_the_gate_weighs_the_two_mistakes_against_each_other():
    """A rule may be loosened or tightened: what counts is the sum, by the owner's rate; at the same cost the one that
    misses fewer is better."""
    now = {"events": 100, "faults_with_ticket": 95, "false_tickets": 15, "median_minutes_to_ticket": 1.6}
    gate = lambda miss_cost=10, **draft: verdict(now, now | draft, miss_cost)[0]  # noqa: E731
    assert gate(faults_with_ticket=94, false_tickets=4) and not gate(faults_with_ticket=94, false_tickets=6)
    assert gate(faults_with_ticket=97, false_tickets=34) and not gate(faults_with_ticket=97, false_tickets=36)
    assert not gate(2, faults_with_ticket=97, false_tickets=34) and gate(2, faults_with_ticket=94, false_tickets=6)
    assert gate(faults_with_ticket=96, false_tickets=25) and not gate(faults_with_ticket=94, false_tickets=5)
    assert better(total([now, now | {"false_tickets": 1}]), total([now, now]), 10)


def test_a_replay_the_model_was_not_there_for_is_no_result(monkeypatch, tmp_path):
    from oncall.app.store import SqliteStore
    from oncall.evolution import verify

    def replayed(error):
        def replay(events, policy, client, executor, out, **k):
            store = SqliteStore(out / "state")
            store.insert("effect", {"kind": "admission", "payload": {}, "due_ms": 0, "attempts": 5, "last_error": error, "done": 1})
            store.close()
            return [], dict.fromkeys(verify.KEPT, 1)
        monkeypatch.setattr(verify, "replay", replay)
        return verify.run(["e"], ((), ()), tmp_path / (error[:4] or "fine"), None)

    assert replayed("")["events"] == 1
    with pytest.raises(RuntimeError, match="1 judgements were the fallback's"):
        replayed("RuntimeError: router API 402")


def test_the_version_a_draft_replaced_is_put_back_when_it_does_better(monkeypatch, tmp_path):
    """v1 passes on part 2; on part 3 it misses incidents v0 finds, so over the two parts v0 was cheaper: part 4 is
    worked under v0 again, on the replay that ran beside, and the next draft is told what became of v1."""
    from oncall.evolution import rolling
    result = lambda found, false: {"events": 10, "faults_with_ticket": found, "false_tickets": false,  # noqa: E731
                                   "median_minutes_to_ticket": 1.5, "tickets_total": found + false, "messages_per_event": 2}
    played = {(2, 0): result(10, 9), (2, 1): result(10, 0), (3, 0): result(10, 8), (3, 1): result(7, 0)}
    seen, ran = [], []

    class Pool:
        def __init__(self, *a, **k): pass
        def __enter__(self): return self
        def __exit__(self, *a): pass

        def submit(self, f, events, rule, where, dataset, router):
            part, number = (int(x[1:]) for x in where.name.replace("part", "p").split("-"))
            ran.append((part, number))
            return SimpleNamespace(result=lambda: played.get((part, number), result(10, 5)))

    new = ((Noise(("rt_p99_500",), ("frontend",), 4.0),), ())

    def fake_draft(client, rule, read, aside, view, miss_cost, log):
        seen.append(view["drafts_the_gate_refused"])
        return (new if len(seen) == 1 else None), "why", None, [{}]

    monkeypatch.setattr(rolling, "ProcessPoolExecutor", Pool)
    monkeypatch.setattr(rolling, "RouterClient", lambda **k: None)
    monkeypatch.setattr(rolling, "answer_key_incidents", lambda dataset: {f"e{i:02}": i for i in range(40)})
    monkeypatch.setattr(rolling, "events_of", lambda split, dataset: [f"e{i:02}" for i in range(40)])
    monkeypatch.setattr(rolling, "replayed_rows", lambda state, dataset: ([], [row("noise", f"t{i}", {}) for i in range(BATCH)]))
    monkeypatch.setattr(rolling, "draft", fake_draft)
    monkeypatch.setattr(sys, "argv", ["rolling", "--out", str(tmp_path), "--parts", "4", "--splits", "train"])
    rolling.main()
    assert versions.current(tmp_path / "versions")[0] == 0 and versions.read(tmp_path / "versions", 1)["status"] == "adopted"
    assert ran == [(1, 0), (2, 0), (2, 1), (3, 1), (3, 0), (4, 1), (4, 0)]
    assert seen[0] == [] and seen[1] == []                                          # v1 was still in use after part 2
    assert "v0" not in str(seen[2]) and "it cost 30 (3 of 20 incidents missed" in seen[2][0]["refused_for"][0]


def test_a_batch_taken_as_noise_is_looked_at_again(monkeypatch):
    """With signs, a batch known-noise ignored is looked at once more two minutes later, and one the Gate dropped as
    firing on its own at once as well: when a sign holds by then, it goes to admission with what was seen and the
    Ticket opens at that time; when none does, or the Policy has no sign, nothing happens."""
    from oncall.app.assessment import Assessment
    from oncall.core import engine as core
    from oncall.core.store import MemoryStore
    from oncall.sources.alerts import AlertReplay
    from tests.helpers import EVENT, OracleExecutor, ScriptedReplies, utc_ms
    start = utc_ms(7, 28, 28)

    class OnlyNoise(AlertReplay):                              # the 07:28 latency noise, then one of them again
        def triggers(self):
            from dataclasses import replace
            first = [t for t in super().triggers() if t.time_ms <= utc_ms(7, 30, 28)]
            fired = next(t for t in first if t.status == "OCCURRED" and t.service == "frontend")
            return first + [replace(fired, id="again", time_ms=utc_ms(7, 36, 0))]

    def run(rise_at, signs=(CPU,)):
        see = lambda source, ms: cpu(4.5 if ms >= rise_at else 1.1)  # noqa: E731
        monkeypatch.setattr(core, "signals_at", see)
        monkeypatch.setattr("oncall.app.assessment.signals_at", see)
        asked = []
        session = SimpleNamespace(ask=lambda kind, card, at_ms: asked.append(card) or {"decision": "accept", "reason": "r"})
        policy, source = with_noise(Policy(), (Noise(LATENCY),), signs), OnlyNoise(EVENT)
        e = core.Engine(source, policy, OracleExecutor(), Assessment(session, policy, source), ScriptedReplies(),
                        store=MemoryStore(), log=lambda s: None)
        e.run()
        return e, asked

    e, asked = run(start + MIN)                                # not yet when the alerts fired, but two minutes later
    assert e.tickets[0].opened_ms == start + 2 * MIN and "now 4.5" in asked[0]["telemetry_signs"][0]
    e, asked = run(utc_ms(7, 35, 0))                           # only when the Gate drops the repeat
    assert [t.opened_ms for t in e.tickets] == [utc_ms(7, 36, 0)] and len(asked) == 1
    assert run(utc_ms(9, 0, 0))[0].tickets == [] and run(start, signs=())[0].tickets == []


def test_noise_just_before_an_incident_is_not_recorded_as_doing_what_the_incident_did(monkeypatch):
    """The second look at noise that fired a minute before an incident falls into it: that reading is not noise's. A
    batch ignored while the incident went on counts for the incident, not for noise."""
    from oncall.core.store import MemoryStore, trigger_doc
    from oncall.core.model import Trigger
    from oncall.evolution import evidence as module
    start = 100 * MIN
    monkeypatch.setattr(module, "signals_at", lambda source, ms: cpu(6.0 if ms >= start else 1.1))
    store = MemoryStore()
    for id, at in (("a", start - MIN), ("b", start + MIN)):
        t = Trigger(id, "", at, status="OCCURRED", rule_id="rt_p99_500", entity_id="e", service="frontend", title="t",
                    value=600.0, threshold=500.0)
        store.put("trigger", id, trigger_doc(t))
        store.put("decision", id, {"time_ms": at, "trigger_ids": [id], "outcome": "ignore", "reason": "",
                                   "rule_id": "known-noise", "by": "assessment"})
    source = SimpleNamespace(event_at=lambda ms: SimpleNamespace(event_id="e1"))
    rows = {r["label"]: r for r in evidence(store, None, {"e1": start}, source)}
    assert rows["ignored"]["signals"] == cpu(1.1) and not rows["ignored"]["followed"]
    assert rows["fault"]["missed"] and rows["fault"]["signals"]["node cpu_utilization"]["rise"] == 6.0
