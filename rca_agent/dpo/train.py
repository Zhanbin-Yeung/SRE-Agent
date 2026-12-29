"""DPO of the SFT student on the pairs of pairs.py, with a fresh LoRA on the merged SFT model; the model with the
adapter switched off is the reference. Runs in the vLLM environment on one GPU; the defaults are the settings used.

    CUDA_VISIBLE_DEVICES=0 ~/venv-vllm/bin/python -m rca_agent.dpo.train          # -> runs/dpo/adapter-step<N>
    ~/venv-vllm/bin/python -m rca_agent.dpo.train --merge 40                      # adapter-step40 -> runs/dpo/merged

Loss per pair: -log sigmoid(beta * ((c - c_ref) - (r - r_ref))), c and r the weighted sums of the log-probabilities of
the chosen and rejected continuation's reply tokens given the shared prefix (sft.train.encode: only those replies are
targets), plus --nll times the chosen reply's mean token NLL over all its tokens (Pang et al., NeurIPS 2024: keeps the
chosen likelihood from falling). --replay: --replay-per-step of the student's own passing runs join that NLL term at
every step (rehearsal against forgetting, pairs.replay).
--weights gives each target token its weight in c and r (a torch file {pair id: (chosen weights, rejected weights)} in
target-token order, focus.py; without it every token weighs 1). --pair-scale scales a training pair's whole loss, its
DPO and its NLL term (pairs.scales caps the one-sided directions that dominate the set instead of dropping pairs).
Reference log-probabilities are kept per target token and per pair, keyed by the pair's text and the base
(--ref-cache): any weighting, and any set that shares pairs with an earlier one, reuses them.
A pair's two sequences run to 60k tokens, so they are not kept in memory together: both log-probabilities are first
computed without gradients, which gives the loss's derivative with respect to each (a scalar); each sequence is then
run again with gradients and back-propagated with that weight. The gradient is exactly DPO's; it costs two extra
forward passes per pair. LoRA dropout is off, so the passes with and without gradients see the same model.

Logged every step (train) and every --eval-every steps on the held-out pairs (cases never trained on), to log.jsonl:
  rewards/chosen    beta * (c - c_ref). Configurations whose held-out chosen reward stayed positive improved; where it
                    turned negative the model forgot what it could do, at higher margins and accuracies (arXiv
                    2606.23112, Table 1, on the same model)
  rewards/rejected, margins, accuracy
  logps/chosen_delta  (c - c_ref) per weighted token: below 0 is likelihood displacement (Razin et al., ICLR 2025)
  logps/chosen_delta_all  the same over all the chosen side's tokens, weighted or not
An adapter is saved every --save-every steps. The one kept is chosen among those with a positive held-out chosen
reward by the validation cases (eval/evaluate.py on the served merged model), not by these numbers.
"""
import argparse
import hashlib
import json
import math
import random
import time
from pathlib import Path

import torch
import torch.nn.functional as F
from torch.utils.checkpoint import checkpoint

from ..sft.train import encode, load_model, merge_adapter, tokenizer

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / "runs/sft/merged-epoch1"


def pair_encodings(p, tok):
    """(chosen ids, labels), (rejected ids, labels): the prefix as context, the continuation's replies the targets
    (a reply whose tool call failed stays context, as in SFT)."""
    out = []
    for side in ("chosen", "rejected"):
        cont = p[side] if isinstance(p[side], list) else [p[side]]
        msgs = [dict(m, loss=False) if m["role"] == "assistant" else m for m in p["prompt"]] + cont
        out.append(encode({"id": p["id"], "messages": msgs, "tools": p["tools"]}, tok))
    return out


def pair_key(p):
    """A pair's reference-cache key: its text (prefix, both continuations, tools), not its id or position."""
    return hashlib.sha1(json.dumps([p["tools"], p["prompt"], p["chosen"], p["rejected"]], sort_keys=True,
                                   ensure_ascii=False).encode()).hexdigest()


def _chunk_logp(h, y, head):
    return -F.cross_entropy(head(h).float(), y, reduction="none")


def token_logps(model, enc, grad=False, chunk=2048):
    """Log-probability of every target token, in target order (as sft.train.target_loss, per token)."""
    ids = torch.tensor([enc[0]], device="cuda")
    nxt = torch.tensor(enc[1][1:], device="cuda")
    with torch.set_grad_enabled(grad), torch.autocast("cuda", dtype=torch.bfloat16):
        base = model.base_model.model
        hidden = base.model(input_ids=ids, use_cache=False).last_hidden_state[0]
        pos = (nxt != -100).nonzero(as_tuple=True)[0]
        h, y = hidden[pos], nxt[pos]
        parts = [checkpoint(_chunk_logp, h[i:i + chunk], y[i:i + chunk], base.lm_head, use_reentrant=False)
                 if grad else _chunk_logp(h[i:i + chunk], y[i:i + chunk], base.lm_head) for i in range(0, len(pos), chunk)]
    return torch.cat(parts)


def reference(model, data):
    """Per-token reference log-probabilities (adapter off) of every pair: [(chosen, rejected)] as float32 CPU tensors."""
    out = []
    with model.disable_adapter():
        for c, r in data:
            out.append((token_logps(model, c).float().cpu(), token_logps(model, r).float().cpu()))
    return out


def stats(beta, rows):
    """rows: (c, c_ref, r, r_ref, counted chosen tokens, chosen delta over all its tokens per token). Batch means."""
    rc = [beta * (c - cr) for c, cr, *_ in rows]
    rr = [beta * (r - rf) for _, _, r, rf, *_ in rows]
    z = [a - b for a, b in zip(rc, rr)]
    n = len(rows)
    return {"loss": sum(-math.log(1 / (1 + math.exp(-x))) if x > -30 else -x for x in z) / n,
            "rewards/chosen": sum(rc) / n, "rewards/rejected": sum(rr) / n, "rewards/margins": sum(z) / n,
            "rewards/accuracy": sum(x > 0 for x in z) / n,
            "logps/chosen_delta": sum((c - cr) / max(nc, 1e-9) for c, cr, _, _, nc, _ in rows) / n,
            "logps/chosen_delta_all": sum(d for *_, d in rows) / n}


def row(lc, lr, rc, rr, wc, wr):
    """The logged quantities of one pair from its per-token log-probabilities (policy, reference) and weights."""
    return ((lc * wc).sum().item(), (rc * wc).sum().item(), (lr * wr).sum().item(), (rr * wr).sum().item(),
            wc.sum().item(), (lc - rc).mean().item())


def evaluate(model, beta, data, ref, wts):
    model.eval()
    rows = []
    for (c, r), (rc, rr), (wc, wr) in zip(data, ref, wts):
        rows.append(row(token_logps(model, c).float().cpu(), token_logps(model, r).float().cpu(), rc, rr, wc, wr))
    model.train()
    return stats(beta, rows)


def weights(path, pairs, data):
    """Per-pair (chosen, rejected) token weights, aligned with the target tokens; all ones without a file."""
    w = torch.load(path) if path else {}
    out = []
    for p, (c, r) in zip(pairs, data):
        n = (sum(t != -100 for t in c[1][1:]), sum(t != -100 for t in r[1][1:]))
        wc, wr = w.get(p["id"], (torch.ones(n[0]), torch.ones(n[1])))
        if (len(wc), len(wr)) != n:
            raise ValueError(f"{p['id']}: weights for {len(wc)}/{len(wr)} tokens, the pair has {n[0]}/{n[1]}")
        out.append((torch.as_tensor(wc, dtype=torch.float32), torch.as_tensor(wr, dtype=torch.float32)))
    return out


def train(a):
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    tok = tokenizer()
    tr = [json.loads(line) for line in open(a.pairs)]
    ho = [json.loads(line) for line in open(a.heldout)]
    def fit(ps):                       # a pair longer than the trainer's MAX_LEN is skipped (its prefix runs long)
        kept, out = [], []
        for p in ps:
            try:
                out.append(pair_encodings(p, tok))
                kept.append(p)
            except ValueError as e:
                print(f"skipped: {e}", flush=True)
        return kept, out
    (tr, data), (ho, held) = fit(tr), fit(ho)
    wts, wts_held = weights(a.weights, tr, data), weights(a.weights, ho, held)
    if a.weights:
        share = sum(wc.sum().item() + wr.sum().item() for wc, wr in wts) / sum(len(wc) + len(wr) for wc, wr in wts)
        print(f"weights from {a.weights}: {share:.1%} of the training pairs' target-token weight", flush=True)
    rep = [encode(json.loads(line), tok) for line in open(a.replay)] if a.replay else []
    scale = json.loads(Path(a.pair_scale).read_text()) if a.pair_scale else {}
    pair_scale = [scale.get(p["id"], 1.0) for p in tr]   # a pair's share of the loss (DPO and NLL), training only
    if scale:
        print(f"pair scales from {a.pair_scale}: {sum(x != 1.0 for x in pair_scale)} training pairs scaled", flush=True)
    if rep:
        print(f"replay: {len(rep)} SFT records, {a.replay_per_step} per step in the NLL term", flush=True)
    print(f"{len(data)} training pairs, {len(held)} held out; longest {max(len(c[0]) for c, _ in data + held)} tokens",
          flush=True)
    torch.manual_seed(a.seed)
    model = load_model(a.lora_r, a.lora_alpha, 0.0, a.base)
    params = [p for p in model.parameters() if p.requires_grad]
    t0 = time.time()
    # the reference of a pair depends on the base and the pair's text only: kept per pair, so a set that adds pairs
    # to an earlier one scores only the new ones (a pair takes ~10 s)
    cache = Path(a.ref_cache)
    store = torch.load(cache) if cache.exists() else {}
    if store.get("base") != str(a.base):
        store = {"base": str(a.base), "refs": {}}
    keys = [pair_key(p) for p in tr], [pair_key(p) for p in ho]
    missing = [(k, d) for ks, ds in zip(keys, (data, held)) for k, d in zip(ks, ds) if k not in store["refs"]]
    if missing:
        print(f"reference log-probabilities: {len(missing)} of {len(data) + len(held)} pairs to score", flush=True)
        for k, r in zip([k for k, _ in missing], reference(model, [d for _, d in missing])):
            store["refs"][k] = r
        torch.save(store, cache)
        print(f"reference log-probabilities in {(time.time() - t0) / 60:.0f} min -> {cache}", flush=True)
    else:
        print(f"reference log-probabilities from {cache}", flush=True)
    ref, ref_held = [store["refs"][k] for k in keys[0]], [store["refs"][k] for k in keys[1]]
    opt = torch.optim.AdamW(params, lr=a.lr, betas=(0.9, 0.999), weight_decay=0.0)
    steps = math.ceil(len(data) / a.batch) * a.epochs
    warm = max(1, round(steps * a.warmup))

    def lr_at(step):                         # linear warmup, then linear decay to 0 (TRL's default)
        if step < warm:
            return a.lr * (step + 1) / warm
        return a.lr * max(0.0, (steps - step) / max(1, steps - warm))

    (out / "args.json").write_text(json.dumps(vars(a), indent=1))
    log = open(out / "log.jsonl", "a")

    def write(rec):
        log.write(json.dumps(rec) + "\n")
        log.flush()
        print(json.dumps(rec), flush=True)

    write({"step": 0, "split": "heldout",
           **{k: round(v, 4) for k, v in evaluate(model, a.beta, held, ref_held, wts_held).items()}})
    rng, step = random.Random(a.seed), 0
    model.train()
    for epoch in range(a.epochs):
        order = list(range(len(data)))
        rng.shuffle(order)
        for b in range(0, len(order), a.batch):
            batch = order[b:b + a.batch]
            ts, rows = time.time(), []
            for i in batch:
                (c, r), (rc, rr), (wc, wr), s = data[i], ref[i], wts[i], pair_scale[i]
                lc, lr = token_logps(model, c).float().cpu(), token_logps(model, r).float().cpu()
                rw = row(lc, lr, rc, rr, wc, wr)
                z = a.beta * ((rw[0] - rw[1]) - (rw[2] - rw[3]))
                w = a.beta / (1 + math.exp(z))          # -dloss/dc = dloss/dr = beta * sigmoid(-z)
                # chosen: DPO's weight on the weighted tokens plus the NLL's 1/n on every token, in one pass
                gc = token_logps(model, c, grad=True)
                (-(gc * (s * (w * wc + a.nll / len(wc))).to(gc.device)).sum() / len(batch)).backward()
                gr = token_logps(model, r, grad=True)
                ((gr * (s * w * wr).to(gr.device)).sum() / len(batch)).backward()
                rows.append(rw)
            for k in rng.sample(range(len(rep)), min(a.replay_per_step, len(rep))) if rep else []:
                gl = token_logps(model, rep[k], grad=True)        # what the student already does right, as SFT
                (a.nll * (-gl.mean()) / len(batch)).backward()
            for g in opt.param_groups:
                g["lr"] = lr_at(step)
            gnorm = torch.nn.utils.clip_grad_norm_(params, a.clip).item()
            opt.step()
            opt.zero_grad(set_to_none=True)
            step += 1
            write({"step": step, "split": "train", **{k: round(v, 4) for k, v in stats(a.beta, rows).items()},
                   "lr": lr_at(step - 1), "grad_norm": round(gnorm, 3), "sec": round(time.time() - ts),
                   "max_mem_gb": round(torch.cuda.max_memory_allocated() / 2**30, 1),
                   "elapsed_min": round((time.time() - t0) / 60, 1)})
            if step % a.eval_every == 0 or step == steps:
                write({"step": step, "split": "heldout",
                       **{k: round(v, 4) for k, v in evaluate(model, a.beta, held, ref_held, wts_held).items()}})
            if step % a.save_every == 0 or step == steps:
                model.save_pretrained(out / f"adapter-step{step}")
    print(f"done: {step} steps in {(time.time() - t0) / 60:.0f} min -> {out}", flush=True)


if __name__ == "__main__":
    PAIRS = ROOT / "data/dpo/pairs"
    ap = argparse.ArgumentParser()
    ap.add_argument("--pairs", default=str(PAIRS / "train.jsonl"))
    ap.add_argument("--heldout", default=str(PAIRS / "heldout.jsonl"))
    ap.add_argument("--weights", default=str(PAIRS / "focus.pt"), help="per-token weights of the pairs (focus.py); "
                    "'' for all ones")
    ap.add_argument("--pair-scale", default=str(PAIRS / "scale.json"), help="json {pair id: scale}: a training pair's "
                    "DPO and NLL terms times the scale; held-out metrics are unscaled; '' for none")
    ap.add_argument("--replay", default=str(PAIRS / "replay.jsonl"), help="SFT records trained with the --nll weight "
                    "beside the pairs, against forgetting; '' for none")
    ap.add_argument("--replay-per-step", type=int, default=1)
    ap.add_argument("--base", default=str(BASE), help="the SFT model the pairs were sampled from (also the reference)")
    ap.add_argument("--out", default=str(ROOT / "runs/dpo"))
    ap.add_argument("--ref-cache", default=str(ROOT / "runs/dpo/reference.pt"))
    ap.add_argument("--beta", type=float, default=0.1)
    ap.add_argument("--nll", type=float, default=1.0, help="weight of the chosen reply's mean NLL (0: plain DPO)")
    ap.add_argument("--lr", type=float, default=1e-5)
    ap.add_argument("--epochs", type=int, default=3, help="sets the learning-rate schedule; the checkpoint kept "
                    "came early in the second epoch, later ones were worse on the validation cases")
    ap.add_argument("--batch", type=int, default=8, help="pairs per optimizer step")
    ap.add_argument("--warmup", type=float, default=0.1)
    ap.add_argument("--clip", type=float, default=1.0)
    ap.add_argument("--lora-r", type=int, default=16)
    ap.add_argument("--lora-alpha", type=int, default=32)
    ap.add_argument("--eval-every", type=int, default=10)
    ap.add_argument("--save-every", type=int, default=5)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--merge", type=int, default=0, help="merge adapter-step<N> into --base -> <out>/merged")
    args = ap.parse_args()
    if args.merge:
        merge_adapter(args.base, Path(args.out) / f"adapter-step{args.merge}", Path(args.out) / "merged")
    else:
        train(args)
