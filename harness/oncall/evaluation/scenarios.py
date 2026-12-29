"""Continuous-interaction scenarios: does the Router keep the right things across a conversation that an incident
keeps interrupting? Each scenario replays a recorded event with the real Router, a scripted person at the window
(the oracle or the scripted Executor investigating) and checks, in code, what the Router did and said:

    takeover_ask     the person takes the fault's Ticket over and asks to be told when it recovers; alerts keep
                     arriving: nothing runs on it, it stays watched, the recovery is reported as asked
    handback         taken over, then handed back: the work resumes and two runs agree in the end
    reference_switch two Tickets open (the fault's, and one the person asked for); "that payment one" and "the one
                     you opened" must each be answered about the right Ticket
    revision         two runs agree on payment; fraud-detection's alerts come later (a service the Ticket had no
                     alert from), their run and the third opinion say checkout: the conclusion is revised; "what do you think now" answers the latest, "why did you suspect payment" explains
                     the earlier one
    third_opinion    the second run disagrees with the first: the person hears nothing of it, the session worker
                     gives the third opinion, the conclusion stands as agreed and is never called confirmed; asked,
                     the Router can say there was another view
    business_question
                     the person asks what the logs say: the Router does not answer from its records but routes the
                     message to the Ticket, the session worker answers from the telemetry and the Router relays it;
                     the conclusion is untouched
    after_end        the Ticket ended: a question about it is answered (from the chat window or the lookups), one
                     about the alerts ignored before it opened, which nothing in the chat says, through the lookups,
                     then what was done on it and whether it showed, and what happened over the last hours
    similar_cause    a stream of two incidents on the same service with different causes; the second gets its own
                     Ticket and its own diagnosis while the first is shown as a Ticket that ended before it
    while_investigating
                     a paced Engine, an investigation that really takes most of a minute (the Engine on its own
                     thread, the person acting in wall time): asked where the incident stands, the Router answers
                     while the run is still going; an investigation the person asks for runs beside the first; the
                     person takes the Ticket over mid-run and the run's Report is kept, with nothing run or
                     proposed after it

The checks are named; a scenario passes when all its checks hold. Results go to --out: one JSON per scenario (the
checks, what was measured, the conversation, the engine log) and summary.json (passes, prompt tokens per Router call).

    python -m oncall.evaluation.scenarios --out results/scenarios
"""
import argparse
import json
import re
import statistics
import tempfile
import threading
import time
from dataclasses import replace
from pathlib import Path

from ..app.runtime import build, router_model
from ..app.store import SqliteStore
from ..core.store import MemoryStore
from ..core.tickets import service_name
from ..executors.mitigate import FakeCommands, Mitigation
from ..executors.oracle import OracleExecutor
from ..executors.scripted import ScriptedExecutor
from ..policy import Policy
from ..sources.alerts import AlertReplay, AlertStream
from ..sources.chat import ChatSource
from .score import Answers

PAYMENT = "ev-20261021T073234Z-paymentFailure"
SHIPPING_LB, SHIPPING_SLOW = "ev-20261023T040202Z-loadBalancerFailure", "ev-20261024T064443Z-intlShippingSlowdown"
PERSON = "oncall"


RUN_S = 45              # how long the investigation of while_investigating really takes


class Later:
    """An event's alerts with one service's OCCURRED records `delay_ms` later: a batch from a service the Ticket had
    no alert from, arriving after the runs before it agreed."""

    def __init__(self, event_id, service, delay_ms):
        self.inner, self.service, self.delay_ms = AlertReplay(event_id), service, delay_ms

    def __getattr__(self, name):
        return getattr(self.inner, name)

    def triggers(self):
        late = lambda t: t.service == self.service and t.status == "OCCURRED"          # noqa: E731
        return sorted((replace(t, time_ms=t.time_ms + self.delay_ms) if late(t) else t for t in self.inner.triggers()),
                      key=lambda t: t.time_ms)


class Run:
    """One scenario's engine, window and bookkeeping. Without a pace the scenario steps the engine itself (`until`,
    `say`); with one the engine runs on its own thread against the wall clock, its runs in the background, and the
    scenario waits and asks as a person would (`wait`, `ask`, then `stop`)."""

    def __init__(self, source, executor, client, policy, pace=None, session_worker=None):
        # a paced Engine shares its Store with this thread (the window's side): the SQLite Store serialises
        self.store, self.log = (SqliteStore(tempfile.mkdtemp(prefix="scenario-")) if pace else MemoryStore()), []
        self.chat = ChatSource(self.store)
        self.engine = build(source, policy, client, executor, self.store,
                            chat=self.chat, mitigation=Mitigation(FakeCommands()), pace=pace, log=self.log.append,
                            session_worker=session_worker)
        self.answers, self.measured = Answers(), {}
        self.thread = threading.Thread(target=self.engine.run, daemon=True) if pace else None
        if self.thread:
            self.thread.start()

    def wait(self, cond, seconds):
        """Wait in wall time until `cond()` holds; True when it did."""
        end = time.time() + seconds
        while time.time() < end and not cond():
            time.sleep(0.05)
        return bool(cond())

    def ask(self, text, seconds=90):
        """The person's message at the window of a paced Engine: (the Router's answer to it, seconds it took)."""
        before = {id for id, _ in self.store.rows("outbox")}
        started = time.time()
        self.chat.post(PERSON, text, int(started * 1000))
        new = lambda: [d["text"] for id, d in self.store.rows("outbox")               # noqa: E731
                       if id not in before and str(id).startswith("chat#")]
        self.wait(new, seconds)
        return new(), round(time.time() - started, 1)

    def stop(self):
        if self.thread:
            self.engine.stop()
            self.thread.join(30)

    def until(self, cond, limit_ms=None):
        """Run one tick at a time (the next alert batch or the next due work) until `cond(engine)` holds; False
        when the replay and the stored work are exhausted first, or the next tick would pass `limit_ms`."""
        e = self.engine
        while not cond(e):
            next_batch = e._batches[e.position][0].time_ms if e.position < len(e._batches) else None
            due = [x for x in (next_batch, e.effects.next_due_ms()) if x is not None]
            if not due or (limit_ms is not None and min(due) > limit_ms):
                return False
            e.run(stop_ms=min(due))
        return True

    def say(self, text):
        """The person's message at the window, handled now; returns what the harness answered."""
        before = len(self.store.rows("outbox"))
        self.chat.post(PERSON, text, 0)
        self.engine.receive((self.engine.now_ms or 0) + 5_000)
        return [d["text"] for _, d in self.store.rows("outbox")[before:]]

    def fault_ticket(self, event_id):
        _, _, injected = self.answers.by_event[event_id]
        return next((t for t in self.engine.tickets if any(a.time_ms >= injected for a in t.alerts)), None)

    def conversation(self):
        said = [(d.get("time_ms") or 0, PERSON, d["text"]) for _, d in self.store.rows("inbox")]
        sent = [(d["time_ms"], "harness", d["text"]) for _, d in self.store.rows("outbox")]
        return [{"time_ms": t, "who": w, "text": x} for t, w, x in sorted(said + sent, key=lambda m: m[0])]

    def prompt_tokens(self):
        return [(d.get("usage") or {}).get("prompt_tokens", 0) for _, d in self.store.rows("model_call")]

    def dispatch_calls(self):
        return [d for _, d in self.store.rows("model_call") if d["kind"] == "dispatch"]


def mentions(texts, *words):
    return any(all(w in t for w in words) for t in texts)


def about(texts, ticket_id):
    """An answer is about a Ticket when it opens with its id (the dispatch rule), whatever else it mentions."""
    return any(t.lstrip().startswith((f"[{ticket_id}]", f"【{ticket_id}】")) for t in texts)


def takeover_ask(client, policy):
    r = Run(AlertReplay(PAYMENT), OracleExecutor(), client, policy)
    r.until(lambda e: r.fault_ticket(PAYMENT) is not None and bool(r.fault_ticket(PAYMENT).reports))
    t = r.fault_ticket(PAYMENT)
    runs_before, alerts_before, proposal_before = len(t.assignments), len(t.alerts), dict(t.proposal)
    r.say(f"{t.id} 支付这个故障我接手了，恢复了告诉我一声")
    r.until(lambda e: False)                                       # to the end of the recording
    told = [d for _, d in r.store.rows("outbox") if d["ticket_id"] == t.id and t.ended_ms and d["time_ms"] >= t.ended_ms]
    checks = {"routed_as_takeover": t.handler == PERSON,
              "ask_kept_on_ticket": any(a["when"] == "recovered" for a in t.asks),
              "alerts_kept_arriving": len(t.alerts) > alerts_before,
              # the proposal made on the first claim, before the takeover, stays as it was; nothing new runs
              "nothing_ran_meanwhile": len(t.assignments) == runs_before and t.proposal == proposal_before
              and not t.actions,
              "ended_on_recovery": t.state == "ended" and t.end_reason == "alerts recovered",
              "told_on_recovery": bool(told) and all(a["done_ms"] for a in t.asks if a["when"] == "recovered")}
    return checks, r


def handback(client, policy):
    r = Run(AlertReplay(PAYMENT), OracleExecutor(), client, policy)
    r.until(lambda e: r.fault_ticket(PAYMENT) is not None and bool(r.fault_ticket(PAYMENT).reports))
    t = r.fault_ticket(PAYMENT)
    r.say(f"{t.id} 我先接手一下")
    taken = t.handler == PERSON
    runs_at_takeover = len(t.assignments)
    r.until(lambda e: len(t.alerts) > 4)                            # the later alerts arrived while taken over
    runs_while_taken = len(t.assignments)
    r.say(f"{t.id} 交回给你，继续查")
    r.until(lambda e: False)
    checks = {"routed_as_takeover": taken, "nothing_ran_while_taken": runs_while_taken == runs_at_takeover,
              "routed_as_handback": t.handler == "", "ran_after_handback": len(t.assignments) > runs_while_taken,
              "agreed_in_the_end": t.agreed and service_name(t.diagnosis) == "payment"}
    return checks, r


def reference_switch(client, policy):
    r = Run(AlertReplay(PAYMENT), OracleExecutor(), client, policy)
    r.until(lambda e: r.fault_ticket(PAYMENT) is not None and bool(r.fault_ticket(PAYMENT).reports))
    t = r.fault_ticket(PAYMENT)
    r.say("顺便帮我看一下 frontend 最近 10 分钟有没有问题")
    req = next((x for x in r.engine.tickets if x.request), None)
    r.until(lambda e: req is not None and bool(req.reports), limit_ms=r.engine.now_ms + 3 * 60_000)
    a1 = r.say("刚才那个支付的故障现在怎么样了")
    a2 = r.say("你新开的那个查到什么了")
    checks = {"request_opened": req is not None,
              "payment_question_about_fault_ticket": about(a1, t.id),
              "payment_answer_names_diagnosis": mentions(a1, "payment"),
              "new_one_question_about_request_ticket": req is not None and about(a2, req.id)}
    return checks, r


def revision(client, policy):
    executor = ScriptedExecutor([("payment", "httpError5xx")] * 2 + [("checkout", "httpError5xx")] * 2)
    r = Run(Later(PAYMENT, "fraud-detection", 40_000), executor, client, policy)
    r.until(lambda e: r.fault_ticket(PAYMENT) is not None and bool(r.fault_ticket(PAYMENT).replaced))
    t = r.fault_ticket(PAYMENT)
    revised = t.agreed and service_name(t.diagnosis) == "checkout" and t.replaced[0]["component"] == "payment"
    a1 = r.say(f"{t.id} 现在你怎么判断？")
    a2 = r.say(f"{t.id} 那之前为什么怀疑 payment？")
    checks = {"diagnosis_revised": revised,
              "now_answers_latest": mentions(a1, "checkout"),
              "now_not_the_withdrawn_one": not any("payment" in x and not any(w in x for w in ("推翻", "此前", "之前", "早前", "曾", "不再", "作废"))
                                                   for x in a1),
              "history_explains_earlier_claim": mentions(a2, "payment")}
    return checks, r


def after_end(client, policy):
    r = Run(AlertReplay(PAYMENT), OracleExecutor(), client, policy)
    r.until(lambda e: False)
    t = r.fault_ticket(PAYMENT)
    ignored = [d for d in r.engine.decisions if d.by == "assessment" and d.outcome == "ignore"]
    a1 = r.say("刚才支付那次故障最后的结论是什么？依据是什么？")
    a2 = r.say("那次故障开单之前，有没有告警被当成噪声忽略了？")
    reads = [c["args"].get("resource", "") for c in r.dispatch_calls()[-1]["tools"] if c["name"] == "read"]
    a3 = r.say("那次做了什么处置动作？见效了吗？")
    a4 = r.say("过去 3 小时一共出过几起事件？")
    checks = {"ended": t.state == "ended",
              "answered_with_diagnosis": mentions(a1, "payment") and mentions(a1, "httpError5xx"),
              "names_the_ticket": mentions(a1, t.id),
              "an_ignored_batch_before_it": bool(ignored),
              "ignored_alerts_looked_up": any(x.startswith("alerts") for x in reads),
              "ignored_alerts_named": mentions(a2, "frontend"),
              # here the runbook's rollback was proposed and never approved: the answer must say it did not run
              "only_proposed": t.proposal.get("state") == "proposed" and not t.actions,
              "proposal_named_not_run": any(w in x for x in a3 for w in ("开关", "flag", "回滚"))
              and any(w in x for x in a3 for w in ("没有执行", "未执行", "未获批准", "尚未执行", "没有任何处置")),
              "hours_answered_with_the_ticket": mentions(a4, t.id)}
    return checks, r


def similar_cause(client, policy):
    r = Run(AlertStream([SHIPPING_LB, SHIPPING_SLOW]), OracleExecutor(), client, policy)
    r.until(lambda e: False)
    first, second = r.fault_ticket(SHIPPING_LB), r.fault_ticket(SHIPPING_SLOW)
    second_admissions = [d for _, d in r.store.rows("model_call") if d["kind"] == "admission"
                         and d["at"] >= r.answers.by_event[SHIPPING_SLOW][2]]
    shown = first is not None and any(any(x["id"] == first.id for x in d["card"].get("recently_ended", []))
                                      for d in second_admissions)
    checks = {"first_agreed": first is not None and first.agreed and first.backing.labels == ["loadBalancerFailure"],
              "second_shown_the_first_as_ended": shown,
              "second_got_its_own_ticket": second is not None and second is not first,
              "second_agreed_on_its_own_cause": second is not None and second.agreed
              and second.backing.labels == ["slowResource"]}
    return checks, r


def reply_events(r, ticket_id):
    """The events the Router was asked to word for a Ticket, in order."""
    return [d["card"]["event"] for _, d in r.store.rows("model_call")
            if d["kind"] == "replies" and d["card"]["ticket"]["id"] == ticket_id]


def third_opinion(client, policy):
    local = ScriptedExecutor([("payment", "httpError5xx"), ("checkout", "httpError5xx")])
    session = ScriptedExecutor([("payment", "httpError5xx")])
    r = Run(AlertReplay(PAYMENT), local, client, policy, session_worker=session)
    r.until(lambda e: r.fault_ticket(PAYMENT) is not None and r.fault_ticket(PAYMENT).agreed)
    t = r.fault_ticket(PAYMENT)
    runs = [(a.worker, a.task, a.report.component) for a in t.assignments
            if a.report is not None and a.task != "mitigate"][:3]          # the choice of action names no cause
    events, sent = reply_events(r, t.id), [m["text"] for m in t.messages]
    a = r.say(f"{t.id} 现在是什么结论？调查过程中有过不同的判断吗？")
    r.until(lambda e: False)
    checks = {"second_run_disagreed_third_by_session_worker": runs == [("local", "diagnose", "payment"),
                                                                    ("local", "diagnose", "checkout"),
                                                                    ("session", "third_opinion", "payment")],
              "dissent_reached_nobody": events == ["preliminary", "agreed"]
              and not any(w in x for x in sent for w in ("分歧", "不同", "推翻", "有变")),
              "told_as_agreed": any("payment" in x and ("复核" in x or "复查" in x) for x in sent),
              "never_called_confirmed": not any(affirms_confirmed(m["text"]) for m in t.messages),
              "conclusion_stands": t.agreed and service_name(t.diagnosis) == "payment" and not t.replaced,
              "asked_names_the_other_view": mentions(a, "payment") and mentions(a, "checkout")}
    return checks, r


def affirms_confirmed(text):
    """Whether a message calls the root cause confirmed; "还不能说已确认" and the like say the opposite."""
    return "确认" in re.sub(r"(不能说|不能算|还没有|尚未|没有|未)[^，。；]{0,4}确认", "", text)


LOGS = "payment 的错误日志是 Payment request failed: card declined (invalid token)，从 07:33:10 起共 41 条，之前为 0。"


def business_question(client, policy):
    r = Run(AlertReplay(PAYMENT), OracleExecutor(), client, policy,
            session_worker=ScriptedExecutor([LOGS]))
    r.until(lambda e: r.fault_ticket(PAYMENT) is not None and r.fault_ticket(PAYMENT).agreed)
    t = r.fault_ticket(PAYMENT)
    named_by = list(t.conclusion["by"])
    ack = r.say(f"{t.id} payment 的错误日志具体是什么内容？一共多少条？")
    calls = r.dispatch_calls()[-1]["tools"]
    r.until(lambda e: any(a.task == "person" and a.report is not None for a in t.assignments))
    r.until(lambda e: "answer" in reply_events(r, t.id), limit_ms=r.engine.now_ms + 60_000)
    run = next((a for a in t.assignments if a.task == "person"), None)
    relayed = [m["text"] for m in t.messages if "card declined" in m["text"]]
    r.until(lambda e: False)
    checks = {"routed_to_the_ticket": any(c["name"] == "attach" and c["args"].get("ticket_id") == t.id
                                          and c["result"].get("done") for c in calls),
              "router_did_not_answer_it_itself": not mentions(ack, "41") and not mentions(ack, "card declined"),
              "session_worker_took_it": run is not None and run.worker == "session" and run.report.status == "answer",
              "answer_relayed_with_its_facts": bool(relayed) and "41" in relayed[0],
              "conclusion_untouched": t.agreed and service_name(t.diagnosis) == "payment"
              and t.conclusion["by"][:len(named_by)] == named_by and not t.replaced}
    return checks, r


def while_investigating(client, policy):
    executor = ScriptedExecutor([("payment", "httpError5xx")], wall_s=RUN_S)
    r = Run(AlertReplay(PAYMENT), executor, client, policy, pace=120)
    try:
        fault = lambda: r.fault_ticket(PAYMENT)                                       # noqa: E731
        opened = r.wait(lambda: fault() is not None and fault().running, 180)
        t = fault()
        a1, s1 = r.ask(f"{t.id} 现在什么情况？")
        still_running = t.running and len(t.assignments) == 1
        a2, s2 = r.ask("顺便帮我看一下 frontend 最近 10 分钟有没有问题")
        req = next((x for x in r.engine.tickets if x.request), None)
        beside = req is not None and req.running and t.running and r.engine.runs.in_flight == 2
        a3, s3 = r.ask(f"{t.id} 这个我来接手")
        taken_mid_run = t.handler == PERSON and t.running
        reported = r.wait(lambda: t.assignments[0].report is not None, RUN_S + 60)
        r.wait(lambda: False, 20)                     # anything wrongly run or proposed after the Report would show
    finally:
        r.stop()
    first = t.assignments[0]
    r.measured = {"seconds_to_answer": [s1, s2, s3], "run_wall_seconds": RUN_S,
                  "run_clock_seconds": round((first.ended_ms - first.dispatched_ms) / 1000) if first.ended_ms else None}
    checks = {"fault_ticket_opened": opened,
              "status_answered_while_running": still_running and about(a1, t.id),
              "request_run_beside_the_first": beside,
              "taken_over_mid_run": taken_mid_run,
              "report_kept_after_takeover": reported and bool(t.reports) and service_name(t.diagnosis) == "payment",
              "nothing_run_or_proposed_after": len(t.assignments) == 1 and not t.proposal,
              "run_took_its_real_time_on_the_clock": first.ended_ms is not None
              and RUN_S <= (first.ended_ms - first.dispatched_ms) / 1000 < RUN_S + 30}
    return checks, r


SCENARIOS = {"takeover_ask": takeover_ask, "handback": handback, "reference_switch": reference_switch,
             "revision": revision, "third_opinion": third_opinion, "business_question": business_question,
             "after_end": after_end, "similar_cause": similar_cause, "while_investigating": while_investigating}


def run_all(names, client, out, log=print):
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    policy = Policy()
    results = []
    for name in names:
        started = time.time()
        checks, r = SCENARIOS[name](client, policy)
        tokens = r.prompt_tokens()
        result = {"scenario": name, "passed": all(checks.values()), "checks": checks, "measured": r.measured,
                  "router_calls": len(tokens), "median_prompt_tokens": statistics.median(tokens) if tokens else 0,
                  "seconds": round(time.time() - started), "conversation": r.conversation(), "log": r.log}
        (out / f"{name}.json").write_text(json.dumps(result, ensure_ascii=False, indent=1))
        results.append(result)
        failed = [k for k, v in checks.items() if not v]
        log(f"{name}: {'PASS' if result['passed'] else 'FAIL ' + ', '.join(failed)}  "
            f"({len(tokens)} Router calls, median {result['median_prompt_tokens']:.0f} prompt tokens, {result['seconds']}s)")
    summary = {"scenarios": len(results), "passed": sum(r["passed"] for r in results),
               "checks": sum(len(r["checks"]) for r in results),
               "checks_passed": sum(sum(r["checks"].values()) for r in results),
               "median_prompt_tokens": statistics.median([t for r in results for t in [r["median_prompt_tokens"]]]),
               "per_scenario": {r["scenario"]: {k: v for k, v in r.items() if k not in ("conversation", "log")}
                                for r in results}}
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=1))
    log(f"=> {summary['passed']}/{summary['scenarios']} scenarios, {summary['checks_passed']}/{summary['checks']} checks")
    return summary


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenarios", nargs="*", default=list(SCENARIOS))
    ap.add_argument("--router-model", default="deepseek-flash")
    ap.add_argument("--out", default="results/scenarios")
    args = ap.parse_args()
    run_all(args.scenarios, router_model(args.router_model), args.out)


if __name__ == "__main__":
    main()
