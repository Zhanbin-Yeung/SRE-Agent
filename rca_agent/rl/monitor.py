"""Per-step statistics of an RL run's saved rollouts (rl/rollout.py), next to veRL's own metrics in TensorBoard:

    python -m rca_agent.rl.monitor runs/rl/grpo        # -> runs/rl/grpo/curves.csv

Step k holds the rollouts sampled by the policy after k updates, the ones update k + 1 trains on.
  reward, answer     mean reward, and its answer part before the penalties (rl/reward.py)
  group_std          mean within-case std of the reward; flat_groups: share of cases whose rollouts all got the same
                     reward (no gradient from them)
  forced, repeats    share made to submit; mean repeated calls
  calls, tokens      mean tool calls and sequence length
  untrained          rollouts left out of the update for outgrowing the sequence length; mismatched: rollouts with a
                     reply that renders back to other text (should stay 0); belief_failed: no turn term
"""
import json
import sys
from pathlib import Path

import pandas as pd

from .reward import forced, repeats


def load(run):
    rows = []
    for f in Path(run, "rollouts").glob("step*/*.json"):
        ep = json.loads(f.read_text())
        parts, seq = ep["reward_parts"], ep["sequence"]
        rows.append({"step": int(f.parent.name.removeprefix("step")), "case_id": ep["case_id"], "reward": ep["reward"],
                     "answer": parts["answer_reward"], "forced": forced(ep), "repeats": repeats(ep),
                     "calls": ep["tool_calls"], "tokens": seq["tokens"], "untrained": not seq["trained"],
                     "mismatched": seq["mismatches"] > 0,
                     "belief_failed": bool((seq.get("turn_credit") or {}).get("failed"))})
    return pd.DataFrame(rows)


def curves(df):
    g = df.groupby("step")
    out = g[["reward", "answer"]].mean()
    out.insert(0, "n", g.size())
    by_case = df.groupby(["step", "case_id"]).reward
    out["group_std"] = by_case.std(ddof=0).groupby("step").mean()
    out["flat_groups"] = by_case.nunique().eq(1).groupby("step").mean()
    out[["forced", "repeats", "calls", "tokens"]] = g[["forced", "repeats", "calls", "tokens"]].mean()
    out[["untrained", "mismatched", "belief_failed"]] = g[["untrained", "mismatched", "belief_failed"]].sum()
    return out.round(3)


def main():
    run = Path(sys.argv[1])
    table = curves(load(run))
    table.to_csv(run / "curves.csv")
    print(table.to_string())


if __name__ == "__main__":
    main()
