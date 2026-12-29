"""LoRA SFT of the student (Qwen3.5-9B) on the SFT set. Runs in the vLLM environment on one GPU.

    CUDA_VISIBLE_DEVICES=1 ~/venv-vllm/bin/python -m rca_agent.sft.train --out runs/sft
    ~/venv-vllm/bin/python -m rca_agent.sft.train --out runs/sft --merge 1  # epoch-1 adapter -> full model

A small loop on transformers + peft rather than a training framework (LLaMA-Factory and the like), because three things
must hold that their Qwen3.5 templates do not give:
- a trajectory is rendered exactly as the agent sees it at inference (configs/qwen3_5_chat_template.jinja: an empty
  think block before every reply, all tool results of one turn in one user message), so training on the whole
  trajectory teaches each reply in the context it will really have;
- a reply whose tool call came back as an error ("loss": false in train.jsonl) stays in the context, so the model sees
  the mistake, the hint and the correction, but is not a target;
- trajectories run to 55k tokens and the vocabulary has 248k entries, so the output head runs only on target positions,
  in chunks, instead of producing a 55k x 248k logit matrix.
Targets are the model's own text: each reply after its header and empty think block, through <|im_end|> (the think
block is part of the generation prompt at inference, so the model never writes it). Tool outputs, the question and
the system prompt are context only.
"""
import argparse
import json
import math
import random
import time
from pathlib import Path

import torch
import torch.nn.functional as F
from torch.utils.checkpoint import checkpoint

from .. import BASE_MODEL

ROOT = Path(__file__).resolve().parents[2]
MODEL = BASE_MODEL
DATA = ROOT / "data/sft/train.jsonl"
TEMPLATE = ROOT / "configs/qwen3_5_chat_template.jinja"
MAX_LEN = 61440              # room for the trajectories collected with feedback, which run past 32k (one GPU of 80+ GB)
HDR, THINK, END = "<|im_start|>assistant\n", "<think>\n\n</think>\n\n", "<|im_end|>"
# every linear layer of the language model: full attention, linear attention (Gated DeltaNet) and MLP; not the vision
# tower, which text-only data cannot train
TARGETS = (r"model\.language_model\.layers\.\d+\.(self_attn\.(q|k|v|o)_proj|"
           r"linear_attn\.(in_proj_qkv|in_proj_z|in_proj_a|in_proj_b|out_proj)|mlp\.(gate|up|down)_proj)")


def tokenizer():
    from transformers import AutoTokenizer
    tok = AutoTokenizer.from_pretrained(MODEL)
    tok.chat_template = TEMPLATE.read_text()
    return tok


def encode(rec, tok):
    """(input_ids, labels): labels are -100 outside the target replies."""
    text = tok.apply_chat_template(rec["messages"], tools=rec["tools"], tokenize=False, enable_thinking=False)
    replies = [m for m in rec["messages"] if m["role"] == "assistant"]
    spans, pos = [], 0
    while (h := text.find(HDR, pos)) >= 0:
        s = h + len(HDR)
        s += len(THINK) if text.startswith(THINK, s) else 0
        e = text.index(END, s) + len(END)
        spans.append((s, e))
        pos = e
    if len(spans) != len(replies):
        raise ValueError(f"{rec['id']}: {len(spans)} reply spans for {len(replies)} assistant messages")
    targets = [sp for sp, m in zip(spans, replies) if m.get("loss", True)]
    enc = tok(text, return_offsets_mapping=True, add_special_tokens=False)
    ids = enc["input_ids"]
    if len(ids) > MAX_LEN:
        raise ValueError(f"{rec['id']}: {len(ids)} tokens > {MAX_LEN}")
    labels = [t if any(s <= a and b <= e for s, e in targets) else -100 for t, (a, b) in zip(ids, enc["offset_mapping"])]
    return ids, labels


def load_model(lora_r, lora_alpha, lora_dropout, base=MODEL):
    from peft import LoraConfig, get_peft_model
    from transformers import Qwen3_5ForConditionalGeneration
    model = Qwen3_5ForConditionalGeneration.from_pretrained(base, dtype=torch.bfloat16, attn_implementation="sdpa")
    model.config.use_cache = False
    model.gradient_checkpointing_enable(gradient_checkpointing_kwargs={"use_reentrant": False})
    model.enable_input_require_grads()
    model = get_peft_model(model, LoraConfig(r=lora_r, lora_alpha=lora_alpha, lora_dropout=lora_dropout,
                                             target_modules=TARGETS, bias="none"))
    for p in model.parameters():            # LoRA weights in fp32 for stable updates; the frozen base stays bf16
        if p.requires_grad:
            p.data = p.data.float()
    return model.cuda()


def _chunk_loss(h, y, head):
    return F.cross_entropy(head(h).float(), y, reduction="sum")


def target_loss(model, ids, labels, chunk=2048):
    """Summed cross-entropy over the target tokens; the output head sees only the positions that predict them."""
    base = model.base_model.model
    hidden = base.model(input_ids=ids, use_cache=False).last_hidden_state[0]     # (T, d)
    nxt = labels[0, 1:]
    pos = (nxt != -100).nonzero(as_tuple=True)[0]
    h, y = hidden[pos], nxt[pos]
    total = hidden.new_zeros((), dtype=torch.float32)
    for i in range(0, len(pos), chunk):
        total = total + checkpoint(_chunk_loss, h[i:i + chunk], y[i:i + chunk], base.lm_head, use_reentrant=False)
    return total, len(pos)


def train(a):
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    tok = tokenizer()
    recs = [json.loads(line) for line in open(a.data)]
    data = [encode(r, tok) for r in recs]
    n_tok = sum(len(i) for i, _ in data)
    n_tgt = sum(sum(t != -100 for t in lab) for _, lab in data)
    print(f"{len(data)} trajectories, {n_tok / 1e6:.2f}M tokens, {n_tgt / 1e6:.2f}M target tokens "
          f"({n_tgt / n_tok:.0%}), longest {max(len(i) for i, _ in data)}", flush=True)

    torch.manual_seed(a.seed)
    model = load_model(a.lora_r, a.lora_alpha, a.lora_dropout, a.base)
    params = [p for p in model.parameters() if p.requires_grad]
    print(f"trainable {sum(p.numel() for p in params) / 1e6:.1f}M parameters", flush=True)
    opt = torch.optim.AdamW(params, lr=a.lr, betas=(0.9, 0.999), weight_decay=0.0)
    steps = math.ceil(len(data) / a.batch) * a.epochs if not a.max_steps else a.max_steps
    warm = max(1, round(steps * a.warmup))

    def lr_at(step):                         # linear warmup, cosine down to 10% of the peak
        if step < warm:
            return a.lr * (step + 1) / warm
        return a.lr * (0.1 + 0.9 * 0.5 * (1 + math.cos(math.pi * (step - warm) / max(1, steps - warm))))

    (out / "args.json").write_text(json.dumps(vars(a), indent=1))
    log = open(out / "log.jsonl", "a")
    rng, step, t0 = random.Random(a.seed), 0, time.time()
    model.train()
    for epoch in range(a.epochs):
        order = list(range(len(data)))
        rng.shuffle(order)
        for b in range(0, len(order), a.batch):
            if step >= steps:
                break
            batch = [data[i] for i in order[b:b + a.batch]]
            denom = sum(sum(t != -100 for t in lab) for _, lab in batch)   # mean over every target token of the batch
            ts, loss_sum, ntok = time.time(), 0.0, 0
            for ids, lab in batch:
                ids_t = torch.tensor([ids], device="cuda")
                lab_t = torch.tensor([lab], device="cuda")
                with torch.autocast("cuda", dtype=torch.bfloat16):
                    loss, _ = target_loss(model, ids_t, lab_t)
                (loss / denom).backward()
                loss_sum += loss.item()
                ntok += len(ids)
            for g in opt.param_groups:
                g["lr"] = lr_at(step)
            gnorm = torch.nn.utils.clip_grad_norm_(params, a.clip).item()
            opt.step()
            opt.zero_grad(set_to_none=True)
            step += 1
            rec = {"step": step, "epoch": epoch + 1, "loss": round(loss_sum / denom, 4), "lr": lr_at(step - 1),
                   "grad_norm": round(gnorm, 3), "tokens_per_s": round(ntok / (time.time() - ts)),
                   "max_mem_gb": round(torch.cuda.max_memory_allocated() / 2**30, 1),
                   "elapsed_min": round((time.time() - t0) / 60, 1)}
            log.write(json.dumps(rec) + "\n")
            log.flush()
            print(json.dumps(rec), flush=True)
        # one adapter per epoch: how many epochs is best is decided by evaluating each on the validation cases
        # (held-out events of our own cases), not by the training loss
        model.save_pretrained(out / f"adapter-epoch{epoch + 1}")
        if step >= steps:
            break
    print(f"done: {step} steps in {(time.time() - t0) / 60:.0f} min -> {out}/adapter-epoch*", flush=True)


def merge(a):
    """Fold the adapter into the weights it was trained on (--base): vLLM then serves the result like the base model."""
    merge_adapter(a.base, Path(a.out) / f"adapter-epoch{a.merge}", Path(a.out) / f"merged-epoch{a.merge}")


def merge_adapter(base_dir, adapter, dst):
    from peft import PeftModel
    from transformers import Qwen3_5ForConditionalGeneration
    a = argparse.Namespace(base=str(base_dir))
    base = Qwen3_5ForConditionalGeneration.from_pretrained(a.base, dtype=torch.bfloat16)
    model = PeftModel.from_pretrained(base, adapter).merge_and_unload()
    model.save_pretrained(dst, safe_serialization=True)
    tokenizer().save_pretrained(dst)
    # the base model's own config and processor files, so vLLM sees exactly what it sees for the base model, and its
    # multi-token-prediction weights, which transformers does not load and therefore does not save
    for f in ("config.json", "generation_config.json", "preprocessor_config.json", "video_preprocessor_config.json"):
        src = Path(a.base) / f
        if src.exists():
            (dst / f).write_text(src.read_text())
    from safetensors import safe_open
    from safetensors.torch import save_file
    mtp = {}
    for shard in sorted(Path(a.base).glob("*.safetensors")):
        with safe_open(shard, "pt") as fh:
            mtp.update({k: fh.get_tensor(k) for k in fh.keys() if k.startswith("mtp.")})
    if mtp:
        save_file(mtp, dst / "model-mtp.safetensors", metadata={"format": "pt"})
    print(f"merged -> {dst} (+{len(mtp)} mtp tensors)")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(DATA), help="SFT records ({messages, tools}), e.g. the student's rewrites")
    ap.add_argument("--out", default=str(ROOT / "runs/sft"))
    ap.add_argument("--base", default=MODEL, help="weights to train on: the base model, or a merged model")
    ap.add_argument("--epochs", type=int, default=3)
    ap.add_argument("--batch", type=int, default=8, help="trajectories per optimizer step (one at a time on the GPU)")
    ap.add_argument("--lr", type=float, default=1e-4)
    ap.add_argument("--warmup", type=float, default=0.05)
    ap.add_argument("--clip", type=float, default=1.0)
    ap.add_argument("--lora-r", type=int, default=64)
    ap.add_argument("--lora-alpha", type=int, default=128)
    ap.add_argument("--lora-dropout", type=float, default=0.05)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--max-steps", type=int, default=0, help="stop early (smoke tests)")
    ap.add_argument("--merge", type=int, default=0, help="merge the adapter of this epoch into the base weights")
    args = ap.parse_args()
    merge(args) if args.merge else train(args)
