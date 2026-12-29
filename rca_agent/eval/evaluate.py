"""Evaluate a model: it solves the cases of a registered dataset (rca_agent.data.DATASETS) as the agent, served by vLLM
(scripts/serve_qwen.sh), and its trajectories are scored (eval/score.py: each evaluation set by its own rules, our
validation cases by the rubric and RCA100's protocol).

    python -m rca_agent.eval.evaluate --dataset casegen --name sft-epoch1 --url http://127.0.0.1:8002/v1 --model sft-epoch1
    python -m rca_agent.eval.evaluate --dataset openrca --samples 1 --name base --model qwen3.5-9b [--systems bank]
    python -m rca_agent.eval.evaluate --dataset aiops2025 --name base --rescore       # score again, run nothing
    python -m rca_agent.eval.evaluate --dataset casegen_eval --name sft-epoch1 --model sft-epoch1

The split defaults to val for our own cases (choose epochs and settings there) and eval for the others.
Trajectories go to results/eval/<dataset>/<name>/, one <case>.r<k>.json per sample, the scores to scores.csv next to
them. They are results, not data: nothing is trained on them. On the training split (--split train) the samples are
data instead: they go to data/trajectories/<dataset>_student/<name>/ with the rubric's verdicts in rubric.csv, which
says per case how often the model solves it: the DPO pairs (dpo/) and RL's cases (rl/cases.py) come from them.
Sampling follows Qwen's non-thinking recommendation (temperature 0.7), as in use; two samples per case halve the noise
of a single draw, four on our validation cases, where epochs and settings are chosen. Resumable: a sample whose file
exists is not run again.
"""
import argparse
import json
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

from .. import data
from ..rubric import judge_dir
from ..agent.loop import run_episode
from ..agent.vllm_client import StudentClient
from .score import score

ROOT = Path(__file__).resolve().parents[2]


def _one(case_id, rep, out_dir, url, model, dataset):
    t = time.time()
    try:
        ep = run_episode(data.dataset(dataset).load_case(case_id), StudentClient(model=model, base_url=url))
    except Exception as e:  # noqa: BLE001 - a failed sample is retried by the next run
        return case_id, rep, f"failed: {type(e).__name__}: {str(e)[:200]}", 0, round(time.time() - t)
    ep["repeat"] = rep
    (out_dir / f"{case_id}.r{rep}.json").write_text(json.dumps(ep, ensure_ascii=False, indent=1))
    return case_id, rep, ep["end_reason"], ep["tool_calls"], ep["seconds"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--name", required=True, help="run name, e.g. base or sft-epoch2")
    ap.add_argument("--url", default="http://127.0.0.1:8001/v1")
    ap.add_argument("--model", default="qwen3.5-9b", help="served model name")
    ap.add_argument("--split", help="default: val for casegen, eval for the others")
    ap.add_argument("--samples", type=int, help="default: 4 on our validation cases (epochs and settings are chosen "
                    "there), 2 elsewhere")
    ap.add_argument("--workers", type=int, default=16)
    ap.add_argument("--dataset", default="aiops2025", choices=data.DATASETS)
    ap.add_argument("--systems", nargs="*", help="only cases of these systems, e.g. OpenRCA's bank (default: all)")
    ap.add_argument("--cases", nargs="*", help="only these case ids (smoke tests)")
    ap.add_argument("--rescore", action="store_true", help="only score the run's saved trajectories again")
    a = ap.parse_args()
    a.split = a.split or ("val" if a.dataset == "casegen" else "eval")
    a.samples = a.samples or (4 if a.split == "val" else 2)
    train = a.split == "train"
    out = ROOT / ("data/trajectories" if train else "results/eval") / (f"{a.dataset}_student" if train else a.dataset) / a.name
    if a.rescore:
        print(report(a.dataset, out, train))
        return
    ids = [c.case_id for c in data.dataset(a.dataset).cases() if c.split == a.split
           and (not a.systems or c.meta.get("system") in a.systems) and (not a.cases or c.case_id in a.cases)]
    out.mkdir(parents=True, exist_ok=True)
    todo = [(c, r) for c in ids for r in range(1, a.samples + 1) if not (out / f"{c}.r{r}.json").exists()]
    print(f"{a.name}: {len(ids)} {a.dataset} cases x {a.samples} samples, {len(todo)} to run", flush=True)
    t0 = time.time()
    with ProcessPoolExecutor(a.workers, max_tasks_per_child=1) as ex:
        futs = [ex.submit(_one, c, r, out, a.url, a.model, a.dataset) for c, r in todo]
        for i, f in enumerate(as_completed(futs), 1):
            cid, rep, end, calls, secs = f.result()
            print(f"[{i}/{len(todo)}] {cid}.r{rep}: {end}, {calls} calls, {secs}s (elapsed {time.time() - t0:.0f}s)",
                  flush=True)
    print(report(a.dataset, out, train), flush=True)


def report(dataset, out, train):
    """Scores of an evaluation run (score.py); on the training split the rubric's verdicts, written to rubric.csv."""
    if not train:
        return score(dataset, out).to_string(index=False)
    import pandas as pd
    df = pd.DataFrame(judge_dir(dataset, out))
    df.to_csv(out / "rubric.csv", index=False)
    per_case = df.groupby("case_id").passed.mean()
    return (f"{len(df)} samples, {df.passed.mean():.0%} pass; cases always / sometimes / never solved: "
            f"{(per_case == 1).sum()} / {((per_case > 0) & (per_case < 1)).sum()} / {(per_case == 0).sum()}")


if __name__ == "__main__":
    main()
