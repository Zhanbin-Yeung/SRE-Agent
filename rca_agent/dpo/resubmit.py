"""Resubmission: from the state just before a failed run's submit_answer turn (all its evidence gathered), the same
student redoes only that turn and the labelling turn, N times. Whether some redos are right tells a wrong decision on
sufficient evidence (a decision pair, pairs.py) from evidence that does not support the answer (left to RL).

    python -m rca_agent.dpo.resubmit casegen --url http://127.0.0.1:8002/v1      # -> <student runs>-resubmit/
    python -m rca_agent.dpo.resubmit aiops2025 --url http://127.0.0.1:8002/v1

The student's runs on the training cases (eval/evaluate.py --split train --samples 4, judged by the rubric) are in
data/trajectories/<dataset>_student/<STUDENT>/. States (states()): its failed runs, on the cases it solves only
sometimes, whose failure includes the type gate and not the location: the component is right and the conclusion is
not. On cases it never solves the evidence itself is usually missing, which a redo of the submission cannot fix.
Category, kept with each state: "label" when no type it picked is right, "veto" when one is (the reason read as
another type, or in a two-fault case the other root cause's type is wrong).
A redo that makes another tool call instead of submitting is recorded as "investigated" and not continued.
Resumable: a state whose summary.json exists is skipped.
"""
import argparse
import ast
import copy
import json
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from pathlib import Path

import pandas as pd

from .. import answers, data
from ..agent import prompts
from ..agent.loop import _label
from ..agent.tools import TOOL_SCHEMAS, Context, call_tool
from ..agent.vllm_client import StudentClient
from ..rubric import STEP_LIMIT_MARK, judge, level_check

ROOT = Path(__file__).resolve().parents[2]
STUDENT = "sft-epoch1"                       # the SFT model the pairs are sampled from (served under this name)
ANSWER_TOOLS = ("submit_answer", "choose_fault_type")


def student_dir(dataset):
    """The student's runs on the training cases, with their rubric.csv."""
    return ROOT / f"data/trajectories/{dataset}_student/{STUDENT}"


def resubmit_dir(dataset):
    return ROOT / f"data/trajectories/{dataset}_student/{STUDENT}-resubmit"


def submit_index(ep):
    """Message index of the first assistant turn that calls submit_answer."""
    for i, m in enumerate(ep["messages"]):
        if m["role"] == "assistant" and any(c["function"]["name"] == "submit_answer" for c in m.get("tool_calls") or []):
            return i
    return None


def _gates(fail):
    """The gate names of a rubric.csv `fail` cell ("['type', 'untraceable evidence [...]']" -> ['type', 'untraceable'])."""
    return [f.split()[0] for f in ast.literal_eval(fail)] if isinstance(fail, str) else []


def states(dataset):
    """[(case, run, category)] to resubmit."""
    r = pd.read_csv(student_dir(dataset) / "rubric.csv")
    split = {c.case_id: c.split for c in data.dataset(dataset).cases()}
    sometimes = r.groupby("case_id").passed.agg(lambda x: 0 < x.sum() < len(x))
    gates = r.fail.map(_gates)
    pick = r[(r.case_id.map(split) == "train") & r.case_id.map(sometimes)
             & gates.map(lambda g: "type" in g and "location" not in g and "submitted" not in g)]
    cat = lambda x: "veto" if set(str(x.label).split(" + ")) & set(x.fault_type.split(" + ")) else "label"  # noqa: E731
    return [(x.case_id, int(x.run), cat(x)) for x in pick.itertuples()]


def redo(view, key, ep, idx, url, tag):
    """One redo of the submission from message idx: (passed or None when it did not submit, the episode)."""
    ctx = Context(view)
    tools = [{"type": "function", "function": s} for s in TOOL_SCHEMAS]
    submit_only = [t for t in tools if t["function"]["name"] == "submit_answer"]
    messages = copy.deepcopy(ep["messages"][:idx])
    forced = messages[-1]["role"] == "user" and str(messages[-1].get("content", "")).startswith(STEP_LIMIT_MARK)
    names = {c["id"]: c["function"]["name"] for m in messages for c in m.get("tool_calls") or []}
    calls = sum(1 for m in messages if m["role"] == "tool" and names.get(m["tool_call_id"]) not in ANSWER_TOOLS)
    log = [x for x in ep["tool_log"] if x.get("phase") != "label" and x["call"] <= calls]
    usage, client = [], StudentClient(model=STUDENT, base_url=url)
    out = {**{k: ep[k] for k in ("case_id", "dataset", "split", "max_tool_calls")}, "repeat": tag,
           "prefix_messages": idx, "forced_prefix": forced}
    try:
        t = time.time()
        resp = client.chat(messages, tools=submit_only if forced else tools)
        msg = resp["choices"][0]["message"]
        usage.append({**resp.get("usage", {}), "seconds": round(time.time() - t, 2)})
        a = {"role": "assistant", "content": msg.get("content") or ""}
        if msg.get("tool_calls"):
            a["tool_calls"] = [{"id": c["id"], "type": "function", "function": {"name": c["function"]["name"],
                               "arguments": c["function"]["arguments"]}} for c in msg["tool_calls"]]
        messages.append(a)
        called = [c["function"]["name"] for c in a.get("tool_calls") or []]
        if "submit_answer" not in called:
            end = "investigated" if called else "no_tool_call"
        else:
            for c in a["tool_calls"]:
                o = call_tool(ctx, c["function"]["name"], c["function"]["arguments"])
                if c["function"]["name"] != "submit_answer":
                    calls += 1
                    o += prompts.budget_note(calls, ep["max_tool_calls"])
                log.append({"call": calls, "turn": len(usage), "tool": c["function"]["name"],
                            "arguments": c["function"]["arguments"], "chars": len(o), "seconds": 0,
                            "error": o.startswith("ERROR")})
                messages.append({"role": "tool", "tool_call_id": c["id"], "content": o})
            if ctx.answer is None:
                end = "rejected"
            else:
                end = "submitted"
                if view.case.meta.get("fault_types"):
                    _label(ctx, client, messages, view.case.meta["fault_types"], usage, log,
                           view.case.meta.get("fault_type_descriptions"))
    except Exception as e:  # noqa: BLE001
        end = f"error: {type(e).__name__}: {e}"
    out.update({"end_reason": end, "answer": ctx.answer, "tool_log": log, "messages": messages, "usage": usage})
    if end != "submitted":
        return None, out
    v = judge(out, key, level_ok=lambda pod: level_check(ep["dataset"], ep["case_id"], key, pod))
    out["verdict"] = {k: v.get(k) for k in ("passed", "fail", "label", "type_read")}
    return bool(v["passed"]), out


def one(arg):
    """All N redos of one state -> <out>/<case>.r<run>/s<i>.json and summary.json."""
    dataset, cid, run, cat, url, n = arg
    t0 = time.time()
    d = resubmit_dir(dataset) / f"{cid}.r{run}"
    d.mkdir(parents=True, exist_ok=True)
    view = data.dataset(dataset).load_case(cid)
    key = answers.keys(dataset)[cid]
    ep = json.loads((student_dir(dataset) / f"{cid}.r{run}.json").read_text())
    idx = submit_index(ep)
    res = {"case_id": cid, "run": run, "category": cat, "submit_message": idx}
    if idx is None:
        res["skip"] = "no submit_answer turn"
    else:
        with ThreadPoolExecutor(n) as ex:
            got = list(ex.map(lambda i: redo(view, key, ep, idx, url, f"s{i}"), range(n)))
        for i, (_, e) in enumerate(got):
            (d / f"s{i}.json").write_text(json.dumps(e, ensure_ascii=False))
        res.update({"passed": sum(p is True for p, _ in got), "failed": sum(p is False for p, _ in got),
                    "not_submitted": sum(p is None for p, _ in got),
                    "ends": [e["end_reason"][:40] for _, e in got], "seconds": round(time.time() - t0)})
    (d / "summary.json").write_text(json.dumps(res, ensure_ascii=False))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dataset", choices=("casegen", "aiops2025"))
    ap.add_argument("--url", required=True, help=f"the vLLM endpoint serving {STUDENT}")
    ap.add_argument("--n", type=int, default=16, help="redos per state")
    ap.add_argument("--workers", type=int, default=4, help="states in parallel (each runs its N redos at once)")
    a = ap.parse_args()
    todo = [(a.dataset, c, r, cat, a.url, a.n) for c, r, cat in states(a.dataset)
            if not (resubmit_dir(a.dataset) / f"{c}.r{r}" / "summary.json").exists()]
    print(f"{len(todo)} states to resubmit -> {resubmit_dir(a.dataset)}", flush=True)
    with ProcessPoolExecutor(a.workers, max_tasks_per_child=1) as ex:
        for r in ex.map(one, todo):
            print(json.dumps({k: r.get(k) for k in ("case_id", "run", "category", "passed", "failed", "not_submitted",
                                                     "skip", "seconds")}), flush=True)


if __name__ == "__main__":
    main()
