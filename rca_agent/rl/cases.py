"""The RL case list in veRL's dataset format: data/rl/train.parquet (one row per case, in step order; the trainer
reads it once, data.shuffle=False) and data/rl/val.parquet (veRL's in-training validation).

    python -m rca_agent.rl.reward casegen data/trajectories/casegen_student/sft-epoch1 data/rl/sft_rewards/casegen.csv
    python -m rca_agent.rl.reward aiops2025 data/trajectories/aiops2025_student/sft-epoch1 data/rl/sft_rewards/aiops2025.csv
    python -m rca_agent.rl.cases                  # 32 steps of 16 cases -> train.parquet, val.parquet

The candidates are the training cases (ours and AIOps2025's training days) that the SFT student did not solve in
all four of its samples (rl/reward.py's rewards, data/rl/sft_rewards/): those it sometimes solves and those it never
solves. A case it always solves teaches little, since a GRPO group learns only from rollouts that differ. From the
candidates, the fault types take turns (two-fault cases count as one type), so every type is covered and no type
dominates; random within a type. The list is shuffled, so every step mixes the types.
"""
import random
from collections import defaultdict
from pathlib import Path

import pandas as pd

from .. import answers, data

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data/rl"
SFT_REWARDS = OUT / "sft_rewards"
SEED = 0
STEPS, CASES_PER_STEP = 32, 16


def row(dataset, case_id, val=False):
    """A veRL row. The agent loop (rl/rollout.py) builds the conversation from extra_info itself; the prompt is a
    placeholder that veRL tokenizes and nothing reads."""
    return {"data_source": dataset, "agent_name": "rca_agent", "prompt": [{"role": "user", "content": case_id}],
            "extra_info": {"dataset": dataset, "case_id": case_id, "val": val}}


def fault_type(key):
    return "two faults" if len(key.roots) > 1 else key.roots[0].fault_type


def candidates():
    """{fault type: [(dataset, case_id)]} of the training cases the SFT student did not always solve."""
    out = defaultdict(list)
    for ds in ("casegen", "aiops2025"):
        train = {c.case_id for c in data.dataset(ds).cases() if c.split == "train"}
        keys = answers.keys(ds)
        s = pd.read_csv(SFT_REWARDS / f"{ds}.csv")
        solved = s[s.case_id.isin(train)].groupby("case_id").answer_reward.min() >= 1.0
        for c in sorted(solved.index[~solved]):
            out[fault_type(keys[c])].append((ds, c))
    return out


def train_cases(n=STEPS * CASES_PER_STEP):
    """n candidates, the fault types taking turns, shuffled."""
    rng = random.Random(SEED)
    pools = candidates()
    for p in pools.values():
        rng.shuffle(p)
    picked = []
    while len(picked) < n and any(pools.values()):
        for t in sorted(pools):
            if pools[t] and len(picked) < n:
                picked.append(pools[t].pop())
    rng.shuffle(picked)
    return picked


def val_cases():
    """veRL's validation: one case of each fault type of our validation split (two-fault cases as one type), for
    watching the behaviour change during training; the validation that chooses a checkpoint is eval/evaluate.py's."""
    rng = random.Random(SEED)
    keys = answers.keys("casegen")
    by_type = defaultdict(list)
    for c in sorted(c.case_id for c in data.dataset("casegen").cases() if c.split == "val"):
        by_type[fault_type(keys[c])].append(c)
    return [rng.choice(by_type[t]) for t in sorted(by_type)]


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    train = train_cases()
    pd.DataFrame([row(*c) for c in train]).to_parquet(OUT / "train.parquet")
    val = val_cases()
    pd.DataFrame([row("casegen", c, val=True) for c in val]).to_parquet(OUT / "val.parquet")
    print(f"{len(train)} training cases ({STEPS} steps of {CASES_PER_STEP}), {len(val)} validation cases -> {OUT}")


if __name__ == "__main__":
    main()
