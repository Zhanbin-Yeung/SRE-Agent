"""Token lengths of SFT records with the base model's tokenizer and the project's chat template
(configs/qwen3_5_chat_template.jinja, non-thinking mode), i.e. exactly as they will be trained. Runs in the vLLM environment.

    ~/venv-vllm/bin/python -m rca_agent.sft.count_tokens data/sft [model_dir]   # adds `tokens` to manifest.csv
"""
import csv
import json
import sys
from pathlib import Path

from transformers import AutoTokenizer

from .. import BASE_MODEL
from .train import MAX_LEN

TEMPLATE = Path(__file__).resolve().parents[2] / "configs/qwen3_5_chat_template.jinja"


def main():
    d = Path(sys.argv[1])
    model = sys.argv[2] if len(sys.argv) > 2 else BASE_MODEL
    tok = AutoTokenizer.from_pretrained(model)
    template = TEMPLATE.read_text()
    lengths = {}
    for line in open(d / "train.jsonl"):
        r = json.loads(line)
        text = tok.apply_chat_template(r["messages"], tools=r["tools"], tokenize=False, enable_thinking=False,
                                       chat_template=template)
        lengths[r["id"]] = len(tok(text, add_special_tokens=False)["input_ids"])
    rows = list(csv.DictReader(open(d / "manifest.csv")))
    for row in rows:
        row["tokens"] = lengths[row["id"]]
    with open(d / "manifest.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    v = sorted(lengths.values())
    print(f"{len(v)} records: median {v[len(v) // 2]}, p90 {v[int(len(v) * .9)]}, max {v[-1]}, "
          f"total {sum(v) / 1e6:.2f}M tokens")
    over = sorted(i for i, n in lengths.items() if n > MAX_LEN)
    if over:
        sys.exit(f"{len(over)} records exceed the trainer's {MAX_LEN} tokens: {', '.join(over)}")


if __name__ == "__main__":
    main()
