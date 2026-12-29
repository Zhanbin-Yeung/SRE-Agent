"""Tests for the answer side: the rubric (rca_agent/rubric.py), the answer cards (rca_agent/answers/), the trajectory
filter (sft/filter_trajectories.py) and the evaluation scores (eval/score.py)."""
import json
import re
import subprocess
import sys
from dataclasses import replace
from datetime import timezone
from pathlib import Path

import pandas as pd

from rca_agent import rubric as S
from rca_agent.answers import CaseKey, RootCause
from rca_agent.answers import rca100 as R
from rca_agent.answers.type_reader import Reading


def fake_read(table):
    """A stand-in for Jev in tests: the reading of a reason is the first table entry whose phrase it contains."""
    def read(text, words=None):
        return next((Reading(t, c) for phrase, (t, c) in table.items() if phrase in text.lower()), Reading("none", 0.9))
    return read

PKG = Path(S.__file__).resolve().parent
KEY = CaseKey("c1", [RootCause({"checkoutservice", "paymentservice"}, "network delay", ["latency spike"])],
              [{"type": "log", "keywords": ["timeout"], "metrics": [], "where": "", "subtype": []}])
TOOL = ("Changed:\n  pod:hipstershop/paymentservice-0 avg_latency_ms 1.48 -> 3117 since 20:11\n"
        "query_sql: memory_utilization 3.801214e-01\nerror logs: 'rpc error: code = Unavailable desc = timeout'\n")


def saved(answer):
    """Tests write a single root cause flat ({component, reason, label, evidence, explanation}); this is how the
    loop saves it."""
    if "component" not in answer:
        return answer
    return {"root_causes": [{"component": answer["component"], "reason": answer["reason"],
                             "occurrence_time": answer.get("time")}],
            "labels": [answer["label"]] if answer.get("label") else None, "evidence": answer["evidence"],
            "explanation": answer["explanation"]}


def episode(answer, tool=TOOL, forced=False, run=1, calls=None, case_id="c1"):
    msgs = [{"role": "system", "content": "s"}, {"role": "user", "content": "window 2025-06-05T20:10:09Z"},
            {"role": "tool", "content": tool}]
    if forced:
        msgs.append({"role": "user", "content": S.STEP_LIMIT_MARK + " 20 tool calls."})
    return {"case_id": case_id, "repeat": run, "answer": saved(answer), "messages": msgs,
            "tool_log": calls or [{"tool": "scan_anomalies", "arguments": "{}", "error": False}]}


GOOD = {"component": "paymentservice", "reason": "network delay on calls to payment", "label": "network delay",
        "evidence": ["pod:hipstershop/paymentservice-0 avg_latency_ms 1.48 -> 3117", "logs: 'Unavailable desc = timeout'"],
        "explanation": "the payment calls time out"}


def test_location_levels():
    root = KEY.roots[0]
    assert S.location("service:paymentservice", root) == "exact"
    assert S.location("pod:hipstershop/paymentservice-0", root) == "pod_of_service"
    pod_root = RootCause({"cartservice-1"}, "pod kill")
    assert S.location("cartservice", pod_root) == "service_of_pod" and S.location("frontend", root) == "wrong"
    # Deployment pods: the key lists them (our cases), the name alone does not tell
    svc = RootCause({"payment"}, "httperror5xx", pods={"payment-5fc5c79fb4-cgqxv"})
    assert S.location("payment-5fc5c79fb4-cgqxv", svc) == "pod_of_service"
    assert S.location("payment", RootCause({"payment-5fc5c79fb4-cgqxv"}, "x", services={"payment"})) == "service_of_pod"


def test_numbers_are_traced_with_rounding_ranges_and_scientific_notation():
    seen, words = S._numbers(TOOL), set(S.WORD.findall(TOOL.lower()))
    assert S.untraceable("latency 1.5 -> 3117 ms", TOOL, seen, words) == []          # 1.48 rounded
    assert S.untraceable("memory_utilization 0.38", TOOL, seen, words) == []         # 3.801214e-01
    assert S.untraceable("latency ~3000 ms", TOOL, seen, words) == []                # approximation
    assert S.untraceable("latency 2900-3200 ms", TOOL, seen, words) == []            # range around 3117
    assert S.untraceable("latency 4321 ms", TOOL, seen, words) == ["4321"]


def test_quotes_are_traced_by_their_words():
    seen, words = S._numbers(TOOL), set(S.WORD.findall(TOOL.lower()))
    assert S.untraceable("'rpc error ... desc = timeout'", TOOL, seen, words) == []
    assert S.untraceable("'connection refused by upstream host'", TOOL, seen, words) != []


def test_gates():
    assert S.judge(episode(GOOD), KEY)["passed"]
    pod = S.judge(episode({**GOOD, "component": "paymentservice-0"}), KEY)
    assert not pod["passed"] and pod["location"] == "pod_of_service"            # SFT keeps the labelled level only
    assert not S.judge(episode({**GOOD, "label": "network loss"}), KEY)["passed"]
    made_up = {**GOOD, "evidence": GOOD["evidence"] + ["paymentservice error_rate 0.93, 512 errors, p95 8888 ms"]}
    assert "untraceable" in S.judge(episode(made_up), KEY)["fail"][0]
    one_derived = {**GOOD, "evidence": GOOD["evidence"] + ["paymentservice: 4321 slow calls in total"]}
    assert S.judge(episode(one_derived), KEY)["passed"]                          # one derived number is allowed
    elsewhere = {**GOOD, "evidence": ["frontend errors rose"]}
    assert "no evidence on the answered component" in S.judge(episode(elsewhere), KEY)["fail"]


def test_a_right_label_fails_only_when_the_reason_plainly_names_another_type():
    read = fake_read({"network delay": ("network delay", 0.95), "packet loss": ("network loss", 0.95)})
    assert S.judge(episode(GOOD), KEY, read=read)["passed"]
    v = S.judge(episode({**GOOD, "reason": "packet loss on calls to payment"}), KEY, read=read)
    assert v["fail"] == ["type"] and v["type_read"] == "network loss"         # a right pick, a reason naming another
    unsure = fake_read({"network delay": ("network delay", 0.95), "packet loss": ("network loss", 0.6)})
    assert S.judge(episode({**GOOD, "reason": "packet loss on calls to payment"}), KEY, read=unsure)["passed"]


def test_rl_reward_splits_component_pick_and_reading():
    from rca_agent.rl.reward import answer_reward
    read = fake_read({"network delay": ("network delay", 0.95), "packet loss": ("network loss", 0.95)})
    reward = lambda answer, key=KEY: answer_reward(episode(answer), key, read=read)[0]   # noqa: E731
    assert reward(GOOD) == 1.0
    assert reward({**GOOD, "label": "network loss"}) == 0.5                      # reason and pick disagree: neither
    assert reward({**GOOD, "reason": "packet loss on calls to payment"}) == 0.5   # counts (tests/test_rl.py)
    assert reward({**GOOD, "label": "network loss", "reason": "packet loss"}) == 0.5
    assert reward({**GOOD, "component": "frontend", "evidence": ["frontend errors rose"]}) == 0
    made_up = {**GOOD, "evidence": GOOD["evidence"] + ["paymentservice error_rate 0.93, 512 errors, p95 8888 ms"]}
    assert reward(made_up) == 0.75                                               # a penalty, not a zero
    assert reward({**made_up, "label": "network loss", "reason": "packet loss"}) == 0.25
    assert answer_reward({**episode(GOOD), "answer": None}, KEY, read=read)[0] == 0   # no answer
    two = {"root_causes": [{"component": "paymentservice", "reason": GOOD["reason"]}, {"component": "frontend",
                                                                                     "reason": "x"}],
           "labels": ["network delay", "pod kill"], "evidence": GOOD["evidence"], "explanation": ""}
    assert reward(two) == 0.5                                                    # one right of two submitted


def test_rl_reward_counts_one_untraceable_number_once():
    from rca_agent.rl.reward import answer_reward
    read = fake_read({"network delay": ("network delay", 0.95)})
    once = {**GOOD, "reason": "network delay on calls to payment, 4321 slow calls",
            "evidence": GOOD["evidence"] + ["paymentservice: 4321 slow calls in total"]}
    assert "untraceable" in S.judge(episode(once), KEY, read=read)["fail"][0]    # the rubric counts it twice
    assert answer_reward(episode(once), KEY, read=read)[0] == 1.0
    two = {**once, "evidence": once["evidence"] + ["p95 8888 ms"]}
    assert answer_reward(episode(two), KEY, read=read)[0] == 0.75


def test_rl_reward_ignores_the_text_between_two_quotes():
    """A right answer that quotes twice on one line ("allAds" ... "allAds is null") is not penalised for the span
    rubric.QUOTE reads between the quotes (c069cb0cc4c9.r2 of the SFT student)."""
    from rca_agent import answers
    from rca_agent.rl.reward import answer_reward
    path = PKG.parent / "data/trajectories/casegen_student/sft-epoch1/c069cb0cc4c9.r2.json"
    ep = json.loads(path.read_text())
    key = answers.keys("casegen")["c069cb0cc4c9"]
    read = fake_read({"nullpointerexception": ("nullPointerException", 0.95)})
    assert "untraceable" in " ".join(S.judge(ep, key, read=read)["fail"])
    r, parts = answer_reward(ep, key, read=read)
    assert parts["earned"] and r == 1.0


def test_rl_reward_takes_a_quarter_for_a_wrong_time_when_asked():
    from rca_agent.rl.reward import answer_reward
    read = fake_read({"network delay": ("network delay", 0.95)})
    timed = replace(KEY, asked=("component", "reason", "time"),
                    roots=[replace(KEY.roots[0], times_ms=[S._ms("2025-06-05T20:11:00Z")])])
    reward = lambda t, key=timed: answer_reward(episode({**GOOD, "time": t}), key, read=read)[0]  # noqa
    assert reward("2025-06-05T20:11:30Z") == 1.0                                 # within the rubric's minute
    assert reward("2025-06-05T20:20:00Z") == 0.75
    assert reward("2025-06-05T20:20:00Z", KEY) == 1.0                            # not asked: not checked
    assert answer_reward(episode({**GOOD, "component": "frontend", "evidence": ["frontend errors rose"],
                                  "time": "2025-06-05T20:20:00Z"}), timed, read=read)[0] == 0


def test_both_true_names_of_a_recipe_count():
    from rca_agent.answers.rca100 import _also_types
    from rca_agent.rl.reward import answer_reward
    key = CaseKey("c2", [RootCause({"payment"}, "httpError5xx", also_types={"codeDefect"})])
    tool = "payment error_rate 0 -> 0.486 'Payment request failed. Invalid token.'"
    ep = lambda label, reason: episode({"component": "payment", "reason": reason, "label": label,    # noqa: E731
                                        "evidence": ["payment error_rate 0.486"], "explanation": ""}, tool=tool)
    read = fake_read({"code": ("codeDefect", 0.95), "5xx": ("httpError5xx", 0.95), "cpu": ("cpuFullLoad", 0.95)})
    assert answer_reward(ep("codeDefect", "codeDefect: Charge throws"), key, read=read)[0] == 1.0
    assert answer_reward(ep("httpError5xx", "5xx from Charge"), key, read=read)[0] == 1.0
    assert answer_reward(ep("cpuFullLoad", "cpu saturation"), key, read=read)[0] == 0.5
    assert S.judge(ep("codeDefect", "codeDefect: Charge throws"), key, read=read)["type_ok"] is True
    assert S.judge(ep("codeDefect", "5xx from Charge"), key, read=read)["specific"] is True   # both names agree
    assert S.judge(ep("cpuFullLoad", "cpu saturation"), key, read=read)["type_ok"] is False
    one = CaseKey("c3", [RootCause({"payment"}, "httpError5xx")])                               # a card without
    assert answer_reward(ep("codeDefect", "codeDefect"), one, read=read)[0] == 0.5               # a second name
    assert _also_types({"product-catalog"}, set(), "codeDefect") == {"httpError5xx"}
    assert _also_types({"valkey-cart"}, set(), "redisUnavailable") == {"podFailure"}
    assert _also_types({"recommendation"}, set(), "cacheBreakdown") == {"memoryPressure"}
    assert _also_types({"cart"}, set(), "redisUnavailable") == set()                           # another recipe


def test_quality_ranks_and_the_summary_flags_single_passes():
    from rca_agent.sft.filter_trajectories import quality, summary
    good = S.judge(episode(GOOD), KEY)
    vague = S.judge(episode({**GOOD, "reason": "network problem", "evidence": GOOD["evidence"][:1]},
                            forced=True, run=2), KEY)
    assert good["key_hits"] == 1 and vague["key_hits"] == 0 and quality(good) > quality(vague)
    assert quality(pd.DataFrame([good]).iloc[0]) == quality(good)             # a row of rubric.csv ranks the same
    wrong = S.judge(episode({**GOOD, "label": "pod failure"}, run=3), KEY)
    assert summary([good, vague, wrong])["c1"] == {"samples": 3, "passed": 2, "lucky_risk": False}
    assert summary([good, wrong, {**wrong, "run": 4}])["c1"]["lucky_risk"]


def test_multi_root_cause_answers_are_counted():
    two = {"root_causes": [{"component": "paymentservice", "reason": GOOD["reason"]}, {"component": "frontend",
                                                                                     "reason": "x"}],
           "labels": ["network delay", "pod kill"], "evidence": GOOD["evidence"], "explanation": ""}
    assert "submitted 2 root causes for 1" in S.judge(episode(two), KEY)["fail"]


def test_two_root_causes_match_in_either_order_and_the_time_is_checked_when_asked():
    key = CaseKey("c2", [RootCause({"payment"}, "httperror5xx", times_ms=[1_000_000]),
                         RootCause({"cart"}, "networkloss", times_ms=[3_000_000])],
                  asked=("time", "component", "reason"))
    read = fake_read({"5xx": ("httperror5xx", 0.95), "packet loss": ("networkloss", 0.95)})
    tool = "payment error_rate 0.0 -> 0.49\ncart spans 120 -> 40/min, packet loss\n"
    t = lambda ms: pd.Timestamp(ms, unit="ms", tz=timezone.utc).isoformat()          # noqa: E731
    ans = {"root_causes": [{"component": "cart", "reason": "packet loss on cart", "occurrence_time": t(3_030_000)},
                           {"component": "payment", "reason": "HTTP 5xx from payment", "occurrence_time": t(990_000)}],
           "evidence": ["payment error_rate 0.0 -> 0.49", "cart spans 120 -> 40/min"], "explanation": ""}
    ep = episode(ans, tool=tool, case_id="c2")
    v = S.judge(ep, key, read=read)
    assert v["passed"] and v["type_ok"] and v["time_ok"] and v["specific"], v["fail"]
    late = {**ans, "root_causes": [{**ans["root_causes"][0], "occurrence_time": t(3_200_000)}, ans["root_causes"][1]]}
    assert "time" in S.judge(episode(late, tool=tool, case_id="c2"), key, read=read)["fail"]
    no_time = replace(key, asked=("component", "reason"))
    assert S.judge(episode(late, tool=tool, case_id="c2"), no_time, read=read)["passed"]


def test_a_pod_of_the_labelled_service_passes_only_when_the_data_check_accepts_it():
    pod = {**GOOD, "component": "paymentservice-0"}
    ok = S.judge(episode(pod), KEY, level_ok=lambda p: (True, "only this pod changed"))
    assert ok["passed"] and ok["location"] == "pod_by_data"
    no = S.judge(episode(pod), KEY, level_ok=lambda p: (False, "others changed too"))
    assert not no["passed"] and "location pod_of_service" in no["fail"]
    # a benchmark that scores the labelled instance only (AIOps2025) takes no pod for it, whatever the data shows
    strict = S.judge(episode(pod), replace(KEY, pod_by_data=False), level_ok=lambda p: (True, "only this pod changed"))
    assert not strict["passed"] and "location pod_of_service" in strict["fail"]


def test_the_reason_and_the_trace_are_traced_like_the_evidence():
    seen = S.judge(episode({**GOOD, "reason": "network delay: avg_latency_ms 1.48 -> 3117 on payment's calls"}), KEY)
    assert seen["passed"]                                               # the apostrophe of "payment's" is no quote
    made_up = S.judge(episode({**GOOD, "reason": "network delay: avg_latency_ms 1.48 -> 9999 on payment calls"}), KEY)
    assert "reason 1" in made_up["untraceable"]
    asked = lambda ep: {**ep, "messages": [{"role": "system", "content": "... reasoning_trace: the key steps"},  # noqa
                                           *ep["messages"][1:]]}
    step = lambda action, obs="avg_latency_ms 1.48 -> 3117": {"action": action, "observation": obs}  # noqa: E731
    calls = [{"tool": "query_sql", "arguments": "{}", "error": False}]
    ep = episode(GOOD, calls=calls)
    assert not S.judge(asked(ep), KEY)["passed"] and "no reasoning trace" in S.judge(asked(ep), KEY)["fail"]
    with_trace = lambda *steps: {**ep, "answer": {**ep["answer"], "reasoning_trace": list(steps)}}  # noqa: E731
    assert S.judge(asked(with_trace(step("SQL over the payment spans"))), KEY)["passed"]        # named by its data
    invented = S.judge(asked(with_trace(step("SQL over spans"), step("profiled the JVM heap"))), KEY)
    assert "trace steps [2] name no call made" in invented["fail"] and not invented["earned"]
    assert S.judge(with_trace(step("profiled the JVM heap")), KEY)["passed"]         # not asked for: not judged
    assert "step 1" in S.judge(asked(with_trace(step("SQL", "avg_latency_ms 4242"))), KEY)["untraceable"]


def test_level_check_on_real_cases():
    from rca_agent.answers.aiops2025 import keys
    k = keys()
    assert S.level_check("aiops2025", "2272a5ff-138", k["2272a5ff-138"], "adservice-0")[0]   # only adservice-0 logs
    ok, why = S.level_check("aiops2025", "14cf33ba-256", k["14cf33ba-256"], "currencyservice-2")  # every currency pod
    assert not ok and "symptom too" in why


# ---- answer cards --------------------------------------------------------------------------------------------------

def test_answer_cards_of_our_cases_and_rca100():
    from rca_agent import answers
    ours, theirs = answers.keys("casegen"), answers.keys("rca100")
    assert len(theirs) == 103 and all(len(k.roots) == 1 for k in theirs.values())
    assert {len(k.roots) for k in ours.values()} == {1, 2}
    tax = R.taxonomy()
    assert all(r.rca100 in tax and r.l2 for k in list(ours.values()) + list(theirs.values()) for r in k.roots)
    assert all(r.times_ms for k in ours.values() for r in k.roots)


def test_rca100_types_are_credited_by_the_taxonomy():
    assert R.type_credit("httpError5xx", "httperror5xx") == 1.0
    assert R.type_credit("cpufullload", "memorypressure") == 0.5        # both 1.2 performance bottleneck
    assert R.type_credit("codedefect", "memorypressure") == 0.25        # both L1 application
    assert R.type_credit("nodedown", "memorypressure") == 0.0


# ---- the trajectory filter's feedback checks -----------------------------------------------------------------------

def test_hindsight_flags_names_used_before_they_were_seen():
    from rca_agent.sft.filter_trajectories import hindsight
    key = CaseKey("c1", [RootCause({"service:paymentservice"}, "network delay")])
    msgs = [{"role": "system", "content": "s"}, {"role": "user", "content": "Find the root cause."},
            {"role": "assistant", "content": "I suspect paymentservice.", "tool_calls": []},
            {"role": "tool", "tool_call_id": "1", "content": "pod:hipstershop/paymentservice-0 latency up"},
            {"role": "assistant", "content": "paymentservice is slow.", "tool_calls": []}]
    assert hindsight(msgs, key) == [(1, ["paymentservice"])]
    msgs[2]["content"] = "Let me scan."
    assert hindsight(msgs, key) == []                                     # a pod name reveals the service


def test_key_evidence_is_matched_like_the_rubric():
    """TiDB evidence names its entity with labels (service:tidb-tikv{instance=...}) and some items have no entity: the
    match must work on the output line, as the rubric's does, not on the raw `where` string."""
    from rca_agent.sft.filter_trajectories import evidence_hits
    tikv = {"type": "metric", "keywords": ["io_util"], "metrics": ["io_util", "region_pending"],
            "where": "service:tidb-tikv{instance=10.233.85.101:20180}", "subtype": []}
    no_where = {"type": "metric", "keywords": ["cpu_usage"], "metrics": ["cpu_usage"], "where": "", "subtype": []}
    key = CaseKey("c9", [RootCause({"tidb-tikv"}, "io fault")], [tikv, no_where])
    ep = {"case_id": "c9", "answer": None, "messages": [
        {"role": "tool", "content": "Changed:\n  service:tidb-tikv io_util 0.02 -> 0.91 since 07:11\n"}]}
    hits, total, details = evidence_hits(ep, key)
    assert (hits, total) == (1, 2) and details[0][1] and not details[1][1]
    ep["messages"][0]["content"] += "  service:tidb-tikv cpu_usage 0.4 -> 3.1\n"
    assert evidence_hits(ep, key)[0] == 2
    assert evidence_hits(ep, replace(key, key_evidence=[]))[:2] == (0, 0)


# ---- evaluation scores ---------------------------------------------------------------------------------------------

def test_rca100_protocol_scores_entity_and_fault():
    """Entity by level, Fault by the taxonomy on the type read from the reason; a label is not used (RCA100 gives the
    agent no list)."""
    from rca_agent.eval.score import protocol
    key = CaseKey("t1", [RootCause({"payment"}, "httperror5xx", rca100="httperror5xx")])
    read = fake_read({"5xx": ("httpError5xx", 0.9), "redis": ("redisUnavailable", 0.9), "node down": ("nodeDown", 0.9)})
    ans = lambda comp, reason, label=None: {"answer": {"root_causes": [{"component": comp, "reason": reason}],   # noqa: E731
                                                       "labels": [label] if label else None}}
    assert protocol(ans("payment", "HTTP 5xx errors"), key, read) == (1.0, 1.0)
    assert protocol(ans("payment-5fc5c79fb4-cgqxv", "redis unavailable"), key, read) == (0.5, 0.5)   # pod; same L2
    assert protocol(ans("cart", "node down"), key, read) == (0.0, 0.0)
    assert protocol(ans("payment", "something broke", label="httpError5xx"), key, read) == (1.0, 0.0)  # text only
    two = {"answer": {"root_causes": [{"component": "payment", "reason": "5xx"}, {"component": "cart", "reason": ""}]}}
    assert protocol(two, key, read) == (0.0, 0.0)                                              # wrong count


def test_rca100_process_nodes_and_numeric_checkpoints():
    """Process: the reference steps' targets the trace names, and their checkpoints: the signal named in the answer's
    own words with a number right after it that meets the condition (within CHECK_TOL, units converted)."""
    from rca_agent.eval.score import process
    cpu = {"signal": "node_cpu_usage_rate", "comparator": ">=", "value": 90, "unit": "%"}
    lat = {"signal": "avg_request_latency_seconds", "comparator": ">=", "value": 0.05, "unit": "s"}
    key = CaseKey("t1", [RootCause({"node-1"}, "nodecpuhigh")],
                  steps=[{"names": ["node-1"], "checks": [cpu]},
                         {"names": ["cart::POST /CartService/AddItem", "POST /CartService/AddItem"], "checks": [lat]}])
    ep = lambda *steps, evidence=(): {"messages": [], "answer": {  # noqa: E731
        "root_causes": [{"component": "node-1", "reason": "x"}], "evidence": list(evidence),
        "reasoning_trace": [{"action": a, "observation": o} for a, o in steps]}}
    good = ep(("scan node-1", "cart and frontend on node-1 at 15:31: node_cpu_usage_rate 2 -> 99"),
              ("traces of POST /CartService/AddItem", "avg_request_latency_seconds 4 ms -> 45 ms (x11)"))
    assert process(good, key) == (1.0, 1.0)                     # anywhere; ms read as s; within 20% of 0.05 s
    named = ep(("scan node-1", "node_cpu_usage_rate is flat; memory_usage 99"), ("traces of cart", "slow"))
    assert process(named, key) == (0.5, 0.0)                    # a name without its number; no operation
    cited = ep(("scan node-1", "cpu high"), evidence=["node_cpu_usage_rate 97.5% on node-1"])
    assert process(cited, key) == (0.5, 0.5)                    # the evidence counts
    assert process({"messages": [], "answer": None}, key) == (0.0, 0.0)


def test_the_challenge_formula():
    from rca_agent.eval.score import table_aiops2025
    df = pd.DataFrame({"LA": [True, True, False, True], "TA": [True, False, False, True], "calls": [5, 5, 3, 5],
                       "points_seen": [2, 1, 0, 1], "points": [2, 2, 2, 2], "TA_jev": [True, False, False, False],
                       "label_ok": [True, True, False, True], "out_tokens": [900, 1000, 500, 1100]})
    t = table_aiops2025(df).iloc[0]
    assert t.APL == 5.0 and t.Efficiency == 1.0 and t.Explainability == 0.5      # APL over the LA-correct answers
    assert t.Final == round((0.4 * 0.75 + 0.4 * 0.5 + 0.1 + 0.05) * 100, 1)
    assert t.calls == 4.5 and t["out tokens"] == 875                      # cost, over every answer
    traced = table_aiops2025(df.assign(calls=[20, 20, 20, 20], trace_steps=[5, 0, 5, 5])).iloc[0]
    assert traced.APL == round((5 + 20 + 5) / 3, 1)            # a trace's steps, else the answer's tool calls


def test_specific_wording_needs_a_confident_reading_of_the_labelled_type():
    plain = fake_read({"network delay": ("network delay", 0.95)})
    vague = fake_read({"network delay": ("network delay", 0.6)})
    assert S.judge(episode(GOOD), KEY, read=plain)["specific"]
    assert not S.judge(episode(GOOD), KEY, read=vague)["specific"]
    assert not S.judge(episode({**GOOD, "reason": "calls are slow"}), KEY, read=plain)["specific"]   # reads as none


def test_type_readings_come_from_the_cache_without_the_api(monkeypatch):
    from rca_agent.answers.type_reader import Reader
    monkeypatch.delenv("TYPESAFE_API_KEY", raising=False)
    r = Reader("aiops2025")
    cached = next(iter(r.cache))
    assert r.read(cached) == r.cache[cached] and r.read("") == Reading("none", 1.0)
    import pytest
    with pytest.raises(RuntimeError, match="TYPESAFE_API_KEY"):
        r.read("a reason never read before 7f3a9c")


def test_our_fault_type_list_covers_every_answer_key():
    from rca_agent import answers
    from rca_agent.data.casegen.fault_types import FAULT_TYPES
    assert {r.fault_type for k in answers.keys("casegen").values() for r in k.roots} <= set(FAULT_TYPES)


# ---- what the agent can reach --------------------------------------------------------------------------------------

def test_what_runs_in_an_episode_never_loads_answers():
    """Loading every dataset's questions and a case, and running the tools on it, imports nothing of the answer side
    (answers/, rubric.py). data/filter.py reads answers but runs offline; nothing in an episode imports it."""
    code = ("import sys\nfrom rca_agent import data\nfrom rca_agent.agent import loop, tools\n"
            "for n in data.DATASETS: data.dataset(n).cases()\n"
            "ctx = tools.Context(data.dataset('aiops2025').load_case('345fbe93-80'))\n"
            "tools.call_tool(ctx, 'scan_anomalies', {})\n"
            "print(sorted(m for m in sys.modules if m.startswith(('rca_agent.answers', 'rca_agent.rubric', "
            "'rca_agent.data.filter'))))")
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, cwd=PKG.parent, check=True)
    assert out.stdout.strip() == "[]", out.stdout
    for path in list((PKG / "data").rglob("*.py")) + list((PKG / "agent").rglob("*.py")):
        if path.name == "filter.py":
            continue
        src = path.read_text()
        assert not re.search(r"(?:from|import)\s+[\w.]*(?:answers|rubric)\b|import\s+(?:answers|rubric)\b", src), path
        for word in ("groundtruth", "answer_key", "record.csv", "scoring_points"):
            assert word not in src, (path, word)


def test_hindsight_flags_fault_type_words_used_after_a_pruned_feedback():
    from rca_agent.sft.filter_trajectories import hindsight
    key = CaseKey("c1", [RootCause({"ad"}, "nullPointerException", ["null pointer exception"])])
    msgs = [{"role": "system", "content": "s"}, {"role": "user", "content": "An alert fired on ad. Find the root cause."},
            {"role": "assistant", "content": "ad fails every call.", "tool_calls": []},
            {"role": "tool", "tool_call_id": "1", "content": "ad errors: Exception while executing runnable"},
            # the private feedback was pruned here (message 4)
            {"role": "assistant", "content": "Let me search the logs for NullPointer.", "tool_calls": []},
            {"role": "tool", "tool_call_id": "2", "content": "java.lang.NullPointerException at AdService"},
            {"role": "assistant", "content": "nullPointerException in ad", "tool_calls": [
                {"id": "3", "function": {"name": "submit_answer", "arguments": "{}"}}]}]
    assert hindsight(msgs, key) == []                        # no root-cause name too early
    assert hindsight(msgs, key, after=4) == [(2, ["pointer"])]   # the type word before any output showed it
    msgs[4]["content"] = "Let me read the full exception text."
    assert hindsight(msgs, key, after=4) == []               # naming it in the submission is the conclusion


def test_a_fault_in_the_only_pod_of_a_service_is_answered_as_the_service():
    """The level rule all three benchmarks label by: the service when all of its pods are affected. Our keys name the
    pod for pod-injected faults, but those pods are their services' only replicas."""
    from rca_agent import answers
    root = answers.keys("casegen")["c006f88211ef"].roots[0]           # podRestartFlapping on currency's only pod
    assert root.names == {"currency"} and root.pods == {"currency-7cdb88f75-7fn84"}
    assert S.location("currency", root) == "exact" and S.location("currency-7cdb88f75-7fn84", root) == "pod_of_service"


def test_the_tool_budget_grows_with_the_stated_number_of_failures():
    from rca_agent import data
    from rca_agent.agent.loop import MAX_TOOL_CALLS, budget
    two = next(c for c in data.dataset("openrca").cases() if "two failures" in c.question)
    one = data.dataset("aiops2025").cases()[0]
    assert budget(one) == MAX_TOOL_CALLS and budget(two) > MAX_TOOL_CALLS


def test_the_teachers_hidden_reasoning_never_becomes_training_data():
    from rca_agent.sft.build_dataset import to_record
    call = {"id": "c1", "type": "function", "function": {"name": "scan_anomalies", "arguments": "{}"}}
    ep = {"messages": [{"role": "system", "content": "x"}, {"role": "user", "content": "question"},
                       {"role": "assistant", "content": "I scan first.", "reasoning_content": "hidden thoughts",
                        "tool_calls": [call]},
                       {"role": "tool", "tool_call_id": "c1", "content": "rows"}]}
    rec = to_record(ep, ["networkDelay"])
    assert "hidden thoughts" not in json.dumps(rec) and rec["messages"][2]["content"] == "I scan first."


def test_our_openrca_style_questions_list_candidates_that_hold_every_answer():
    """As OpenRCA's questions do; no pods, since no answer of ours is one and a fault's new pod would show."""
    from rca_agent import answers, data
    keys = answers.keys("casegen")
    cases = [c for c in data.dataset("casegen").cases() if c.meta.get("style") == "openrca"]
    assert cases and all("The root-cause reason is one of: " in c.question for c in cases)
    for c in cases:
        listed = set(re.search(r"component is one of: (.*?)\. ", c.question).group(1).split(", "))
        assert not any(re.search(r"-[0-9a-f]{8,10}-[0-9a-z]{5}$", n) for n in listed)       # no pod names
        assert all({S.norm(n) for n in r.names} & listed for r in keys[c.case_id].roots), c.case_id
    other = [c for c in data.dataset("casegen").cases() if c.meta.get("style") != "openrca"]
    assert not any("is one of:" in c.question for c in other)


def test_the_feedback_length_limit_is_the_trainers():
    from rca_agent.sft import filter_trajectories as F
    src = (Path(__file__).resolve().parents[1] / "rca_agent/sft/train.py").read_text()
    assert int(re.search(r"^MAX_LEN = (\d+)", src, re.M).group(1)) == F.MAX_LEN
