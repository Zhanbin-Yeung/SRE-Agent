"""Collect teacher trajectories: every case of the training split, N samples each. The teacher is DeepSeek Flash in
thinking mode (agent.loop.ChatClient): its terms allow training other models on its outputs (Anthropic's do not). The
small model learns only the visible part, the short notes the prompt asks for and the tool calls (build_dataset.py);
the hidden reasoning is kept in the trajectory, since the API needs it back on later turns, but never trained on.

    source ~/.deepseek_env        # sets DEEPSEEK_API_KEY
    nohup python -m rca_agent.sft.collect_teacher --samples 4 --workers 36 > collect.log 2>&1 &   # -> data/trajectories/aiops2025/

Each worker process runs one episode and is replaced: a long-lived worker keeps growing with every case it loads
and would eventually fill the machine's memory.

Resumable: a sample whose file <case>.r<k>.json exists is skipped, so a rerun fills only what is missing, and
`--samples 6` later adds samples 5-6 to every case (or pass --cases to add them to some). Only the training split of
the dataset (`--dataset`, a name in rca_agent.data.DATASETS; its cases() carry the split) is collected; evaluation
cases never become training data.

--feedback (any dataset with answer cards: AIOps2025, our cases), for the training cases on
which no teacher trajectory passes (which SFT would otherwise never show):
when a submission fails the teacher's gates, the teacher is told the recorded answer in private and continues once.
The feedback turns are dropped before training (filter_trajectories.prune), so the sample
reads as one investigation that double-checked before concluding. Judging each submission reads its reason with Jev
(answers.type_reader), so this mode also needs `source ~/.typesafe_env`.

    python -m rca_agent.sft.collect_teacher data/trajectories/aiops2025_feedback --feedback --samples 1 --cases <ids>
"""
import argparse
import json
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from concurrent.futures.process import BrokenProcessPool
from datetime import datetime, timezone
from pathlib import Path

from ..agent import prompts
from ..agent.loop import ChatClient, _label, _loop, budget, relabel, run_episode
from ..agent.tools import TOOL_SCHEMAS, Context
from .. import data
from .. import answers
from ..rubric import STEP_LIMIT_MARK, judge, level_check
from .filter_trajectories import accept_feedback, blind_label, leaked, prune

ROOT = Path(__file__).resolve().parents[2]
EXTRA_CALLS = 10            # tool calls kept back for the continuation after a rejected submission: the first round
                            # has the budget less these, so the demonstration needs no more calls than the agent has
PRIVATE = ("This message and your submission will be removed from the record, so your next turns must read as your "
           "own continuation of the investigation, as if you had decided by yourself to double-check before "
           "concluding: start from what the tool outputs so far leave unexplained. Never refer to a check, feedback, a "
           "hint, an expected answer, a submission, or to a previous, revised or corrected answer, and never say that "
           "something was right or wrong.")
RETRIES = 2                 # reruns of a round whose turns after the feedback leak it (filter_trajectories.leaked)


def feedback_message(key, descriptions):
    """The private feedback after a rejected submission: the recorded answer, to be shown from the telemetry. Telling
    only which part is wrong does not help: the teacher's errors are systematic, and "the type is wrong" made it pick
    another wrong type and investigate that instead. Two root causes are given in order of occurrence; the time when
    the question asks for it."""
    parts = []
    for r in key.roots:
        when = (f", beginning about {datetime.fromtimestamp(min(r.times_ms) / 1000, timezone.utc):%Y-%m-%d %H:%M} UTC"
                if "time" in key.asked and r.times_ms else "")
        parts.append(f"{' / '.join(sorted(r.names))}, fault type '{r.fault_type}' "
                     f"({descriptions.get(r.fault_type, '')}){when}")
    what = ("The recorded root cause is " + parts[0] if len(parts) == 1 else
            "The recorded root causes are, in order: " + "; ".join(f"({i}) {x}" for i, x in enumerate(parts, 1)))
    return (f"[Private check] The answer does not match the recorded incident. {what}. Find the telemetry that shows "
            f"it, and submit again with evidence quoted only from tool outputs you obtain; do not name the component "
            f"before a tool output has shown it. If the data does not show it, submit what the data does show. "
            + PRIVATE)


def run_with_feedback(view, client):
    """One teacher episode in which a rejected submission (scored by the teacher's gates) gets the recorded answer as
    private feedback and the teacher continues once. For training cases the teacher never solves: the trajectory starts
    as the teacher's own investigation, and the feedback turns are dropped when it becomes SFT data
    (filter_trajectories.prune). Both rounds together stay within the question's budget (EXTRA_CALLS), so the
    demonstration never needs more calls than the agent will have. The episode lists them in "feedback_turns";
    "feedback" holds each submission's score, the blind label of a passing or final one, and for the one after the
    feedback whether it leaked the feedback."""
    key, cid = answers.keys(view.case.dataset)[view.case.case_id], view.case.case_id
    ctx, limit = Context(view), budget(view.case) - EXTRA_CALLS
    tools = [{"type": "function", "function": s} for s in TOOL_SCHEMAS]
    submit_only = [t for t in tools if t["function"]["name"] == "submit_answer"]
    messages = [{"role": "system", "content": prompts.system_prompt()},
                {"role": "user", "content": prompts.question_message(view, ctx)}]
    usage, log, drop, scored = [], [], [], []
    t_start = time.time()
    ep = {"case_id": cid, "dataset": view.case.dataset, "split": view.case.split, "model": client.model,
          "thinking": client.thinking}
    n_calls = lambda: sum(1 for x in log if x.get("phase") != "label")    # noqa: E731
    try:
        for r in range(2):
            mark, reruns = (len(messages), len(log)), 0
            while True:
                end_reason = _loop(ctx, client, messages, tools, submit_only, limit, usage, log, n_calls())
                if r == 0 or reruns >= RETRIES or not leaked(messages[mark[0]:]):
                    break
                reruns += 1                      # drop this round's turns and run it again from the feedback
                del messages[mark[0]:], log[mark[1]:]
                ctx.answer = None
            if ctx.answer is None:
                break
            _label(ctx, client, messages, view.case.meta["fault_types"], usage, log,
                   view.case.meta.get("fault_type_descriptions"))
            s = judge({**ep, "messages": prune({**ep, "messages": messages, "feedback_turns": drop,
                                                "max_tool_calls": limit}),
                       "answer": ctx.answer, "tool_log": log}, key,
                      level_ok=lambda pod: level_check(view.case.dataset, cid, key, pod))
            scored.append({k: s.get(k) for k in ("answer", "label", "passed", "fail", "location", "type_ok")}
                          | {"tool_calls": n_calls()})
            if r == 1:
                scored[-1] |= {"reruns": reruns, "leaked": leaked(messages[mark[0]:])}
            if s["passed"] or r == 1:
                scored[-1]["blind_label"] = blind_label(ctx.answer, key)
            if s["passed"] or r == 1:
                break
            start = max(i for i, m in enumerate(messages)
                        if any(c["function"]["name"] == "submit_answer" for c in m.get("tool_calls") or []))
            if messages[start - 1]["role"] == "user" and messages[start - 1]["content"].startswith(STEP_LIMIT_MARK):
                start -= 1
            messages.append({"role": "user", "content": feedback_message(key, view.case.meta["fault_type_descriptions"])})
            drop += range(start, len(messages))
            ctx.answer = None
            limit = budget(view.case)
    except Exception as e:  # noqa: BLE001 - keep what we have; the transcript shows where it stopped
        end_reason = f"error: {type(e).__name__}: {str(e)[:300]}"
    return {**ep, "max_tool_calls": budget(view.case), "created_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "end_reason": end_reason, "answer": ctx.answer, "tool_calls": n_calls(), "turns": len(usage),
            "seconds": round(time.time() - t_start, 1), "usage": usage, "tool_log": log, "messages": messages,
            "feedback_turns": drop, "feedback": scored}


def _relabel_one(dataset, path):
    ep = json.loads(path.read_text())
    new = relabel(ep, data.dataset(dataset).load_case(ep["case_id"]), ChatClient())
    path.write_text(json.dumps(new, ensure_ascii=False, indent=1))
    return path.name, (ep.get("answer") or {}).get("labels"), (new.get("answer") or {}).get("labels")


def relabel_dir(dataset, out_dir, workers, cases=None):
    """--relabel: the labelling turn of every trajectory in out_dir done again with the dataset's current fault-type
    list (agent.loop.relabel); the turn comes after the submission, so nothing else changes. Feedback trajectories are
    not relabelled (their labelling turns are part of how they were judged)."""
    paths = [p for p in sorted(out_dir.glob("*.r*.json")) if not cases or p.name.split(".r")[0] in cases]
    with ProcessPoolExecutor(workers, max_tasks_per_child=1) as ex:
        for i, (name, old, new) in enumerate(ex.map(_relabel_one, [dataset] * len(paths), paths), 1):
            print(f"[{i}/{len(paths)}] {name}: {old} -> {new}", flush=True)


def _one(dataset, case_id, rep, out_dir, feedback=False):
    t = time.time()
    try:
        ep = (run_with_feedback if feedback else run_episode)(data.dataset(dataset).load_case(case_id), ChatClient())
        if feedback:
            ep["verdict"] = accept_feedback(ep)
    except Exception as e:  # noqa: BLE001 - a failed sample is retried by the next run, not fatal to the batch
        return case_id, rep, f"failed: {type(e).__name__}: {str(e)[:200]}", 0, round(time.time() - t)
    ep["repeat"] = rep
    (out_dir / f"{case_id}.r{rep}.json").write_text(json.dumps(ep, ensure_ascii=False, indent=1))
    return case_id, rep, ep.get("verdict", ep["end_reason"]), ep["tool_calls"], ep["seconds"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out_dir", nargs="?", help="default: data/trajectories/<dataset>")
    ap.add_argument("--dataset", default="aiops2025", choices=data.DATASETS)
    ap.add_argument("--samples", type=int, default=4)
    ap.add_argument("--workers", type=int, default=36)
    ap.add_argument("--cases", nargs="*", help="only these case ids (default: the whole training split)")
    ap.add_argument("--feedback", action="store_true",
                    help="the answer as private feedback after a rejected submission (run_with_feedback); for unsolved cases")
    ap.add_argument("--relabel", action="store_true",
                    help="redo the labelling turn of the trajectories in out_dir with the current fault-type list")
    a = ap.parse_args()
    if a.relabel:
        return relabel_dir(a.dataset, Path(a.out_dir or ROOT / "data/trajectories" / a.dataset), a.workers, a.cases)
    ids = a.cases or sorted(c.case_id for c in data.dataset(a.dataset).cases() if c.split == "train")
    out = Path(a.out_dir or ROOT / "data/trajectories" / a.dataset)
    out.mkdir(parents=True, exist_ok=True)
    todo = [(c, r) for c in ids for r in range(1, a.samples + 1) if not (out / f"{c}.r{r}.json").exists()]
    print(f"{len(ids)} cases x {a.samples} samples, {len(todo)} to run, "
          f"{a.workers} workers", flush=True)
    t0, failed = time.time(), 0
    with ProcessPoolExecutor(a.workers, max_tasks_per_child=1) as ex:
        futs = [ex.submit(_one, a.dataset, c, r, out, a.feedback) for c, r in todo]
        for i, f in enumerate(as_completed(futs), 1):
            try:
                cid, rep, end, calls, secs = f.result()
            except BrokenProcessPool as e:
                sys.exit(f"worker pool broke ({e}); rerun to fill in the missing samples")
            failed += end.startswith("failed") or end.startswith("error")
            print(f"[{i}/{len(todo)}] {cid}.r{rep}: {end}, {calls} calls, {secs}s "
                  f"(elapsed {time.time() - t0:.0f}s, failed {failed})", flush=True)


if __name__ == "__main__":
    main()
