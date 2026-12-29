"""Tests for the agent: tools, prompts, and replay of collected trajectories."""
import json
import random
from pathlib import Path

import numpy as np
import pytest

from rca_agent import data
from rca_agent.agent import loop, prompts
from rca_agent.agent import tools as T
from rca_agent.data import aiops2025 as A

EXAMPLE = "27956295-84"   # checkout -> payment packet corruption


@pytest.fixture(scope="module")
def ctx():
    return T.Context(A.load_case(EXAMPLE))


CALLS = [("get_topology", {"entity": "paymentservice"}), ("scan_anomalies", {}),
         ("query_metrics", {"entity": "service:checkoutservice"}),
         ("query_metrics", {"entity": "checkoutservice", "metrics": ["rrt", "error_ratio"]}),
         ("search_logs", {}), ("search_logs", {"level": "error", "mode": "raw"}), ("query_traces", {}),
         ("query_traces", {"service": "paymentservice"}), ("describe_metrics", {"entity_type": "pod"}),
         ("query_sql", {"sql": "select metric, count(*) from metrics group by 1"})]


def test_every_output_is_bounded_and_deterministic(ctx):
    for name, args in CALLS:
        a, b = T.call_tool(ctx, name, args), T.call_tool(ctx, name, args)
        assert a == b and 0 < len(a) <= T.MAX_CHARS and not a.startswith("ERROR"), (name, a[:200])


def test_scan_surfaces_the_example_fault(ctx):
    out = T.call_tool(ctx, "scan_anomalies", {"limit": 10})
    assert "paymentservice" in out and "checkoutservice" in out and "root causes" in out   # says it is no ranking


def test_traces_show_the_caller_side_of_a_service_without_spans(ctx):
    out = T.call_tool(ctx, "query_traces", {"service": "paymentservice"})
    assert "checkoutservice -> paymentservice" in out and "timed out waiting for server handshake" in out


def test_the_question_comes_with_an_overview_of_the_data(ctx):
    msg = prompts.question_message(ctx.view, ctx)
    assert msg.startswith(ctx.view.case.question) and "Case overview" in msg
    assert "Services (14):" in msg and "checkoutservice -> " in msg and "aiops-k8s-0" in msg
    assert "Kubernetes events: none recorded in this dataset" in msg and ", rrt, rrt_max," in msg
    assert "(unreliable)" in msg                                          # the dataset dictionary's caveat, kept


def test_overviews_are_left_to_the_case_overview(ctx):
    assert "case overview" in T.call_tool(ctx, "get_topology", {})
    assert "case overview" in T.call_tool(ctx, "describe_metrics", {})


def test_metric_families_collapse_long_name_lists():
    names = [f"java_lang_Memory_{i}" for i in range(5)] + ["mrt", "rr"]
    assert T.metric_families(names) == ["java_lang_* (5)", "mrt", "rr"]


def test_traces_compare_rates_and_order_onsets_from_callee_to_caller(ctx):
    out = T.call_tool(ctx, "query_traces", {})
    assert "/min_base" in out and "/min" in out
    first = out.split("First abnormal span per service")[1].split("\n")[0]
    assert first.index("paymentservice") < first.index("checkoutservice")


def test_errors_come_back_as_text_with_hints(ctx):
    assert "Did you mean" in T.call_tool(ctx, "query_metrics", {"entity": "checkout"})
    assert "it is service:checkoutservice" in T.call_tool(ctx, "search_logs", {"pod": "checkoutservice"})
    assert "outside the visible data" in T.call_tool(ctx, "query_metrics", {"entity": "paymentservice",
                                                                            "start": "2025-06-05T10:00:00Z"})
    assert "has no parameter" in T.call_tool(ctx, "scan_anomalies", {"foo": 1})
    assert T.call_tool(ctx, "no_such_tool", {}).startswith("ERROR: unknown tool")
    assert T.call_tool(ctx, "search_logs", "{not json").startswith("ERROR: arguments are not valid JSON")


def test_internal_failures_are_not_reported_as_bad_arguments(ctx, monkeypatch):
    assert "bad arguments" in T.call_tool(ctx, "query_metrics", {})              # a missing parameter is
    def broken(ctx, entity):
        return None + 1
    monkeypatch.setitem(T.TOOLS, "get_topology", broken)
    out = T.call_tool(ctx, "get_topology", {"entity": "paymentservice"})
    assert "get_topology failed (TypeError" in out and "bad arguments" not in out


def test_lists_written_as_json_strings_are_read_as_lists(ctx):
    as_list = T.call_tool(ctx, "query_metrics", {"entity": ["paymentservice", "checkoutservice"]})
    as_text = T.call_tool(ctx, "query_metrics", {"entity": '["paymentservice", "checkoutservice"]'})
    assert as_list == as_text and not as_text.startswith("ERROR")


def test_sql_has_utc_times_and_says_what_an_empty_result_missed(ctx):
    t = T.parse_time("2025-06-05T19:50:00Z") * 1_000_000
    by_text = T.call_tool(ctx, "query_sql", {"sql": "select count(*) n from traces where time_utc >= '2025-06-05 19:50'"})
    by_epoch = T.call_tool(ctx, "query_sql", {"sql": f"select count(*) n from traces where start_ns >= {t}"})
    assert by_text == by_epoch and "\n 0" not in by_text
    assert "+00:00" in T.call_tool(ctx, "query_sql", {"sql": "select min(time_utc) t from logs"})
    empty = T.call_tool(ctx, "query_sql", {"sql": "select * from metrics where ts_ms < 1000"})
    assert empty.startswith("0 rows") and "ts_ms 1749" in empty and "'pod:hipstershop/" in empty
    assert "traces:" not in empty                                                  # only the tables queried


def test_level_filters_say_how_the_same_lines_split_by_level(ctx):
    out = T.call_tool(ctx, "search_logs", {"level": "error"})
    assert "matches the dataset's own level labels" in out and "info " in out


def test_log_templates_mask_product_ids_and_object_addresses_but_not_error_codes():
    t = T.log_template
    assert t("product_ids=['OLJCESPC7Z', '66VCHSJNUP']") == t("product_ids=['LS4PSXUNUM', '9SIQT8TOJO']")
    assert t("Listener$1HalfClosed@62125193") == t("Listener$1HalfClosed@6e3c1f")
    assert t("detailInfo=WQBMEXKIPDNOGUZBARD") == t("detailInfo=ZZCAJYGJVABLQBIAUIG")
    assert "UNAVAILABLE" in t("code = UNAVAILABLE desc = connection refused")
    assert t("ParNew: 2010112K->1024K") == t("ParNew: 96K->12K")


def test_one_log_template_stays_one_pattern(ctx):
    out = T.call_tool(ctx, "search_logs", {"service": "recommendationservice"})
    assert int(out.split("distinct patterns")[0].split("\n")[-1]) < 20      # product lists made it thousands


def test_logs_without_a_body_or_a_namespace_are_searchable():
    from rca_agent.data import openrca
    m = T.Context(openrca.load_case("market2-028"))        # some log bodies are missing; pods have no namespace
    assert not m.view.logs().body.isna().any()            # the data layer (schema.conform) leaves no gaps
    out = T.call_tool(m, "search_logs", {"pod": "adservice-0"})
    assert not out.startswith("ERROR") and "No matching" not in out and "adservice-0:" in out


def test_the_health_check_passes_on_the_example_case(ctx):
    from rca_agent.agent import check_tools
    assert check_tools.check_case(ctx) == []


def test_sql_is_read_only_and_cannot_reach_files(ctx):
    gt = str(A.DATA / "groundtruth.jsonl")
    assert "disabled by configuration" in T.call_tool(ctx, "query_sql", {"sql": f"select * from read_json_auto('{gt}')"})
    assert "disabled by configuration" in T.call_tool(ctx, "query_sql", {"sql": "select * from read_csv('/etc/passwd')"})
    assert T.call_tool(ctx, "query_sql", {"sql": "drop table metrics"}).startswith("ERROR")
    assert T.call_tool(ctx, "query_sql", {"sql": "select 1; select 2"}).startswith("ERROR")


def test_tools_never_raise_on_garbage(ctx):
    rnd = random.Random(0)
    junk = [None, "", "x", -5, 10**9, [], {}, ["a"], "2025-13-40", "service:nope", 3.5]
    for _ in range(200):
        schema = rnd.choice(T.TOOL_SCHEMAS)
        args = {k: rnd.choice(junk) for k in schema["parameters"]["properties"] if rnd.random() < 0.6}
        assert isinstance(T.call_tool(ctx, schema["name"], args), str)


def test_submit_takes_one_or_more_root_causes_and_checks_them():
    c = T.Context(A.load_case(EXAMPLE))
    submit = lambda rcs, **kw: T.call_tool(c, "submit_answer", {"root_causes": rcs, **kw})
    assert submit([{"component": "paymentservice"}]).startswith("ERROR")                 # reason missing
    assert submit({"component": "paymentservice"}).startswith("ERROR")                   # not a list
    assert "unknown field" in submit([{"component": "paymentservice", "reason": "x", "pod": "y"}])
    submit([{"component": "pod:hipstershop/checkoutservice-2", "reason": "Network Corrupt"},
            {"component": "service:paymentservice", "reason": "network delay", "occurrence_time": "2025-06-05T20:11Z"}],
           evidence=["x"])
    assert [r["component"] for r in c.answer["root_causes"]] == ["checkoutservice-2", "paymentservice"]
    assert c.answer["evidence"] == ["x"]


def test_a_component_outside_the_listed_candidates_is_rejected():
    from rca_agent import data
    c = T.Context(data.dataset("openrca").load_case("bank-000"))
    bad = {"root_causes": [{"component": "Tomcat", "reason": "high CPU usage"}]}
    assert "not one of the candidate components" in T.call_tool(c, "submit_answer", bad)
    good = {"root_causes": [{"component": "Tomcat01", "reason": "high CPU usage"}]}
    assert T.call_tool(c, "submit_answer", good).startswith("Answer submitted")


def test_the_last_forced_submission_is_not_rejected_over_its_form():
    """Out of tool calls, the first forced submission is still told what is wrong with its form; the last one counts
    as submitted (a name outside the candidates kept, a malformed trace dropped), not lost."""
    from rca_agent import data
    view = data.dataset("openrca").load_case("bank-000")
    bad = {"root_causes": [{"component": "Tomcat", "reason": "high CPU usage"}], "reasoning_trace": "[{not json"}
    script = [[("scan_anomalies", {})], [("submit_answer", bad)], [("submit_answer", bad)],
              [("choose_fault_type", {"fault_types": ["high CPU usage"]})]]

    class Scripted:
        model, thinking = "scripted", False

        def chat(self, messages, tools=None):
            calls = [{"id": f"c{len(messages)}{i}", "function": {"name": n, "arguments": json.dumps(a)}}
                     for i, (n, a) in enumerate(script.pop(0))]
            return {"choices": [{"message": {"content": "", "tool_calls": calls}}], "usage": {}}

    ep = loop.run_episode(view, Scripted(), max_tool_calls=1)
    errors = [m["content"] for m in ep["messages"] if m["role"] == "tool" and m["content"].startswith("ERROR")]
    assert len(errors) == 1 and "candidate components" in errors[0]
    assert ep["end_reason"] == "submitted" and ep["answer"]["root_causes"][0]["component"] == "Tomcat"
    assert ep["answer"]["reasoning_trace"] == [] and ep["answer"]["labels"] == ["high CPU usage"]


def test_the_label_step_maps_each_root_cause_in_order():
    c = T.Context(A.load_case(EXAMPLE))
    T.call_tool(c, "submit_answer", {"root_causes": [{"component": "paymentservice", "reason": "packets corrupted"}]})
    assert "one fault type per submitted root cause" in T.call_tool(c, "choose_fault_type",
                                                                    {"fault_types": ["network loss", "pod kill"]})
    assert T.call_tool(c, "choose_fault_type", {"fault_types": ["Network Corrupt"]}) == "Recorded."
    assert c.answer["labels"] == ["network corrupt"]


def test_events_tool_says_when_a_dataset_has_none(ctx):
    assert "records no Kubernetes events" in T.call_tool(ctx, "search_events", {})


def test_floors_come_from_the_dataset_dictionary_or_the_data(ctx):
    assert ctx.floors["rrt"] == 1.0 and ctx.floors["error"] == 3                    # AIOps2025 dictionary
    assert all(v > 0 for v in ctx.floors.values())


def test_query_metrics_compares_several_entities(ctx):
    out = T.call_tool(ctx, "query_metrics", {"entity": ["paymentservice-0", "paymentservice-1", "paymentservice-2"]})
    assert out.count("Unchanged on pod:hipstershop/paymentservice-") + out.count("pod:hipstershop/paymentservice-") >= 3
    assert "(unreliable)" in out


def test_logs_and_traces_say_which_pods_and_when(ctx):
    out = T.call_tool(ctx, "search_logs", {"level": "error"})
    assert "frontend-" in out and "first" in out
    out = T.call_tool(ctx, "query_traces", {"service": "paymentservice"})
    assert "checkoutservice-2:" in out and "onset" in out


def test_short_question_windows_are_widened_with_a_note():
    c = T.Context(A.load_case("f066e1dd-145"))     # pod kill: the question window is one second long
    assert "shorter than 5 minutes" in T.call_tool(c, "scan_anomalies", {})


def _series(values, start=0):
    """Per-minute series starting `start` minutes after t=0; NaN marks a missing minute."""
    t = (np.arange(len(values)) + start) * T.MIN
    v = np.asarray(values, float)
    return v[~np.isnan(v)], t[~np.isnan(v)]


def test_change_stats_sees_a_series_that_stops_but_not_a_collection_gap():
    b, w = [2.0, 3.0, 2.5] * 10, [2.4, 2.6] + [np.nan] * 13     # 30 baseline minutes, then 13 of 15 missing
    v, t = _series(b + w)
    live = np.arange(45) * T.MIN                                  # other entities reported every minute
    st = T.change_stats(v, t, 0, 30 * T.MIN, 30 * T.MIN, 44 * T.MIN, 5, live)
    assert st["stopped"] == 32 * T.MIN and st["resumed"] is None
    gap = np.arange(32) * T.MIN                                   # nobody reported after minute 31: a gap
    st = T.change_stats(v, t, 0, 30 * T.MIN, 30 * T.MIN, 44 * T.MIN, 5, gap)
    assert st["stopped"] is None


def test_change_stats_sees_a_drop_to_zero_below_the_unit_floor():
    v, t = _series([2.0, 3.0, 2.5] * 10 + [0.0] * 15)            # 2-3 packets/s -> 0: below the 5/s floor
    st = T.change_stats(v, t, 0, 30 * T.MIN, 30 * T.MIN, 44 * T.MIN, 5)
    assert st["onset"] == 30 * T.MIN and st["score"] >= T.Z_MIN
    v, t = _series([0.0, 3.0, 2.5] * 10 + [0.0] * 15)            # a baseline that touches zero: not a change
    assert T.change_stats(v, t, 0, 30 * T.MIN, 30 * T.MIN, 44 * T.MIN, 5)["onset"] is None


def test_one_minute_spikes_are_reported_but_not_as_changes():
    v, t = _series([0.21, 0.212, 0.214] * 10 + [0.21, 0.68] + [0.22] * 13)   # node memory stress
    st = T.change_stats(v, t, 0, 30 * T.MIN, 30 * T.MIN, 44 * T.MIN, 0.02)
    assert st["onset"] is None and st["spike"]["t"] == 31 * T.MIN and st["spike"]["value"] == 0.68


def test_a_failed_pod_shows_as_stopped_reporting():
    c = T.Context(A.load_case("7e03b07d-188"))     # pod failure of shippingservice-1
    out = T.call_tool(c, "scan_anomalies", {})
    assert "Stopped reporting" in out and "pod:hipstershop/shippingservice-1 since" in out
    out = T.call_tool(c, "query_metrics", {"entity": "shippingservice-1"})
    assert "Stopped reporting" in out and "cpu_usage" in out.split("Stopped reporting")[1].split("\n")[1]


def test_label_message_lists_each_type_with_its_description():
    c = A.load_case(EXAMPLE).case
    msg = prompts.label_message(c.meta["fault_types"], c.meta["fault_type_descriptions"])
    assert "- pod kill: The pod is killed." in msg and msg.count("\n- ") == len(c.meta["fault_types"])
    assert prompts.label_message(["a", "b"]).endswith("Fault types: a, b.")


TRAJECTORIES = Path(__file__).resolve().parents[1] / "data/trajectories/casegen"


# between them every tool but describe_metrics (rarely called), tool errors with their hints, a repeated call, the step
# limit and the labelling turn
@pytest.mark.parametrize("name", ["ca67a5220193.r4.json", "c43515f941f2.r4.json", "c09a1ff446cc.r4.json"])
def test_collected_trajectories_replay_exactly(name):
    """The teacher's trajectories were collected with this agent: every prompt and every tool output in them is
    reproduced character for character. A change to anything the agent sees fails here."""
    path = TRAJECTORIES / name
    if not path.exists():
        pytest.skip("teacher trajectories not collected")
    ep = json.loads(path.read_text())
    view = data.dataset(ep["dataset"]).load_case(ep["case_id"])
    msgs, limit = ep["messages"], ep["max_tool_calls"]
    ctx = T.Context(view)
    assert msgs[0]["content"] == prompts.system_prompt() and msgs[1]["content"] == prompts.question_message(view, ctx)
    users = {prompts.STEP_LIMIT_MESSAGE.format(max_tool_calls=limit), prompts.NO_TOOL_MESSAGE,
             prompts.label_message(view.case.meta["fault_types"], view.case.meta["fault_type_descriptions"])}
    calls, pending, seen = 0, {}, {}
    for m in msgs[2:]:
        if m["role"] == "assistant":
            pending.update({c["id"]: c["function"] for c in m.get("tool_calls") or []})
        elif m["role"] == "user":
            assert m["content"] in users
        else:
            fn = pending.pop(m["tool_call_id"])
            key = loop._call_key(fn["name"], fn["arguments"])
            if fn["name"] != "choose_fault_type":
                calls += 1
            if key in seen and fn["name"] not in loop.ANSWER_TOOLS:
                out = prompts.REPEAT_MESSAGE.format(call=seen[key])
            else:
                out = T.call_tool(ctx, fn["name"], fn["arguments"])
                seen.setdefault(key, calls)
            if fn["name"] != "choose_fault_type":
                if fn["name"] != "submit_answer":
                    out += prompts.budget_note(calls, limit)
            assert out == m["content"], (fn["name"], fn["arguments"])
    assert ctx.answer == ep["answer"]


def test_a_repeated_call_points_to_the_earlier_output_and_still_counts(ctx):
    script = [[("query_metrics", {"entity": "paymentservice"})],
              [("query_metrics", {"entity": "paymentservice"}), ("scan_anomalies", {})],
              [("submit_answer", {"root_causes": [{"component": "paymentservice", "reason": "x"}]})]]

    class Scripted:
        def chat(self, messages, tools=None):
            calls = [{"id": f"c{len(messages)}{i}", "function": {"name": n, "arguments": json.dumps(a)}}
                     for i, (n, a) in enumerate(script.pop(0))]
            return {"choices": [{"message": {"content": "", "tool_calls": calls}}], "usage": {}}

    c, messages, log = T.Context(ctx.view), [], []
    assert loop._loop(c, Scripted(), messages, [], [], 20, [], log) == "submitted"
    outs = [m["content"] for m in messages if m["role"] == "tool"]
    assert outs[1].startswith("Same call as call 1") and not outs[2].startswith("Same call")
    assert [x["call"] for x in log] == [1, 2, 3, 4] and log[1]["repeat_of"] == 1


# ---- vllm_client.py ------------------------------------------------------------------------------------------------

def test_parse_listish_accepts_json_python_and_slightly_broken_lists():
    from rca_agent.agent import vllm_client as V
    assert V._parse_listish('["a", "b"]') == ["a", "b"]
    assert V._parse_listish("['a', 'b']") == ["a", "b"]
    assert V._parse_listish('["a", "b"],') == ["a", "b"]                  # trailing comma: a tuple round the list
    assert V._parse_listish('["say "hi"", "b"]') == ['say "hi"', "b"]     # unescaped quote inside an item
    assert V._parse_listish('[{"component": "x"}]', "object") == [{"component": "x"}]
    assert V._parse_listish('[{"component": "x"}]', "string") == ['{"component": "x"}']
    assert V._parse_listish("just a sentence") is None


def test_normalize_arguments_parses_list_parameters_given_as_strings():
    from rca_agent.agent import vllm_client as V
    resp = {"choices": [{"message": {"tool_calls": [
        {"id": "1", "type": "function", "function": {"name": "submit_answer", "arguments": json.dumps(
            {"root_causes": '[{"component": "a", "reason": "b"}]', "evidence": '["e1", "e2"]', "explanation": "x"})}},
        {"id": "2", "type": "function", "function": {"name": "query_metrics", "arguments": '{"entity": "[1, 2]"}'}}]}}]}
    calls = V.normalize_arguments(resp)["choices"][0]["message"]["tool_calls"]
    a = json.loads(calls[0]["function"]["arguments"])
    assert a["root_causes"] == [{"component": "a", "reason": "b"}] and a["evidence"] == ["e1", "e2"]
    assert a["explanation"] == "x"
    assert V._PARAM_TYPES["submit_answer"]["root_causes"] == ("array", "object")
    assert V._PARAM_TYPES["submit_answer"]["evidence"] == ("array", "string")
    if V._PARAM_TYPES["query_metrics"].get("entity", (None, None))[0] not in ("array", "object"):
        assert json.loads(calls[1]["function"]["arguments"])["entity"] == "[1, 2]"


def test_pod_inventory_shows_why_a_pod_ended_and_whether_that_was_in_the_window():
    """Our cases' inventory records an OOM kill that no event shows; its time is unknown, so the restarts series says
    whether it falls in the visible range. The Kubernetes state left out of metrics.parquet is read from the raw
    metrics (a CPU limit appears only on a container that has one)."""
    view = data.dataset("casegen").load_case("c1331d79458a")
    ctx = T.Context(view)
    email = T.call_tool(ctx, "get_topology", {"entity": "pod:otel-demo/email-5f6cd6fcbf-r5qzp"})
    assert "last container exit: OOMKilled (the restarts series rises in the visible range)" in email
    db = T.call_tool(ctx, "get_topology", {"entity": "pod:otel-demo/astronomy-db-699cf49ff6-8w9t6"})
    assert "OOMKilled (no restart in the visible range, so that exit is older)" in db
    limits = data.dataset("casegen").load_case("c3c90a4832c3").metrics(metrics=["cpu_limit_cores"])
    assert set(limits.entity_name) == {"frontend-6f5fc5c8f7-d569d"} and set(limits.value) == {0.1}
