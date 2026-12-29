"""An RL run's checkpoints as LoRA adapters, and one adapter merged into a full model for evaluation.

    python -m rca_agent.rl.export runs/rl/grpo               # every global_step_<k> -> adapter-step<k>/
    python -m rca_agent.rl.export runs/rl/grpo --merge 37    # adapter-step37 + the starting model -> merged/

Run in veRL's environment (the checkpoints hold FSDP2 DTensor shards). The checkpoints hold only the LoRA weights
(checkpoint.save_lora_only, scripts/train_rl.sh); the starting model, rank and alpha come from the run's config.
"""
import argparse
import json
from pathlib import Path

import torch
import yaml
from safetensors.torch import save_file

from ..sft.train import TARGETS, merge_adapter

ROOT = Path(__file__).resolve().parents[2]


def model_config(run):
    """The run's actor model settings: path (the starting model), lora_rank, lora_alpha."""
    return yaml.safe_load((run / "hydra/.hydra/config.yaml").read_text())["actor_rollout_ref"]["model"]


def export(step_dir, out, model):
    """The checkpoint's LoRA weights -> out/ as a PEFT adapter on the starting model."""
    shards = sorted((step_dir / "actor").glob("model_world_size_*_rank_*.pt"), key=lambda p: int(p.stem.split("_")[-1]))
    states = [torch.load(p, map_location="cpu", mmap=True, weights_only=False) for p in shards]
    lora = {k.replace(".default.", "."): torch.cat([s[k].to_local() for s in states]).float()   # FSDP2 shards dim 0
            for k in states[0] if ".lora_" in k}
    out.mkdir(parents=True, exist_ok=True)
    save_file(lora, out / "adapter_model.safetensors")
    (out / "adapter_config.json").write_text(json.dumps({
        "peft_type": "LORA", "task_type": "CAUSAL_LM", "r": model["lora_rank"], "lora_alpha": model["lora_alpha"],
        "lora_dropout": 0.0, "bias": "none", "target_modules": TARGETS,
        "base_model_name_or_path": str(ROOT / model["path"])}, indent=1))
    return len(lora)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("run", type=Path)
    ap.add_argument("--merge", type=int, metavar="K", help="merge adapter-step<K> into the starting model -> merged/")
    a = ap.parse_args()
    model = model_config(a.run)
    if a.merge is not None:
        merge_adapter(ROOT / model["path"], a.run / f"adapter-step{a.merge}", a.run / "merged")
        return
    for step_dir in sorted(a.run.glob("global_step_*"), key=lambda p: int(p.name.removeprefix("global_step_"))):
        out = a.run / f"adapter-step{step_dir.name.removeprefix('global_step_')}"
        if not out.exists():
            print(f"{step_dir.name}: {export(step_dir, out, model)} LoRA tensors -> {out.name}")


if __name__ == "__main__":
    main()
