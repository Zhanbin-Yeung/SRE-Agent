"""Assemble the SFT data from the teacher's trajectories that filter_trajectories.sft_picks() picks, on our own cases
and the AIOps2025 training days.

    python -m rca_agent.sft.filter_trajectories casegen                           # judge -> rubric.csv (each dataset)
    python -m rca_agent.sft.build_dataset                                        # -> data/sft/{train.jsonl, manifest.csv}
    ~/venv-vllm/bin/python -m rca_agent.sft.count_tokens data/sft                 # lengths with the chat template

The picks: one trajectory per case, every case with a valid one up to 40 cases per fault type (80 for the cases with
several failures), spread over the faulty services, the question forms and the teacher's difficulty
(filter_trajectories.sft_picks); a case without a passing trajectory of its own brings one collected with feedback
(its feedback turns dropped by prune).

Output: one record per trajectory in the standard tool-calling chat format ({"messages", "tools"}), framework-neutral:
tool-call arguments are JSON objects (chat templates such as Qwen3.5's iterate over them), and nothing beyond what the
agent saw and wrote. The system prompt is the current one (prompts.system_prompt()), so trajectories collected under an
earlier wording teach the reply to the prompt the student will be given. An assistant turn whose tool call came back as
"ERROR: ..." carries "loss": false: it stays in the context, so the model sees the mistake, the hint and the correction,
but it is not a target (most often a list of entities passed as one string, or a failed SQL query).
Labels and verdicts go only to manifest.csv, never into train.jsonl.
"""
import json
from pathlib import Path

import pandas as pd

from .. import data
from ..agent import prompts
from ..agent.tool_schemas import TOOL_SCHEMAS, label_schema
from .filter_trajectories import ANSWER_WORDS, MAX_LEN, TEMPLATE_TOKENS, TRAJECTORIES, prune, sft_picks, tokens

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "data/sft"
DATASETS = ("casegen", "aiops2025")
# answer-side words (answer files and their fields, review files) and the injector, which no record may contain


def to_record(ep, types):
    msgs = []
    messages = prune(ep)
    failed = {m["tool_call_id"] for m in messages if m["role"] == "tool" and m["content"].startswith("ERROR")}
    for m in messages:
        x = {"role": m["role"], "content": (prompts.system_prompt() if m["role"] == "system" else m.get("content")) or ""}
        if m.get("tool_calls"):
            x["tool_calls"] = [{"id": c["id"], "type": "function",
                                "function": {"name": c["function"]["name"],
                                             "arguments": json.loads(c["function"]["arguments"] or "{}")}}
                               for c in m["tool_calls"]]
            if any(c["id"] in failed for c in m["tool_calls"]):
                x["loss"] = False
        if m["role"] == "tool":
            x["tool_call_id"] = m["tool_call_id"]
        msgs.append(x)
    tools = [{"type": "function", "function": s} for s in TOOL_SCHEMAS + [label_schema(types)]]
    return {"messages": msgs, "tools": tools}


def check(rec, case_id, splits):
    assert splits[case_id] == "train", f"{case_id} is not a training case"
    text = json.dumps(rec, ensure_ascii=False)
    leaked = [w for w in ANSWER_WORDS if w in text]
    assert not leaked, f"{case_id}: answer-side words in the record: {leaked}"
    assert rec["messages"][0]["role"] == "system" and rec["messages"][1]["role"] == "user"
    roles = [m["role"] for m in rec["messages"]]
    assert roles[-1] == "tool" and any("choose_fault_type" in str(m.get("tool_calls")) for m in rec["messages"]), \
        f"{case_id}: does not end with the labelling call"


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    rows = []
    with open(OUT / "train.jsonl", "w") as f:
        for ds in DATASETS:
            cases = {c.case_id: c for c in data.dataset(ds).cases()}
            splits = {c: x.split for c, x in cases.items()}
            src = {"teacher": TRAJECTORIES / ds, "teacher+feedback": TRAJECTORIES / f"{ds}_feedback"}
            for p in sft_picks(ds).itertuples():
                ep = json.loads((src[p.source] / f"{p.case_id}.r{p.run}.json").read_text())
                rec = to_record(ep, cases[p.case_id].meta["fault_types"])
                if tokens(ep["messages"]) + TEMPLATE_TOKENS > MAX_LEN:      # longer than the trainer takes
                    print(f"skipped {p.case_id}.r{p.run}: over MAX_LEN", flush=True)
                    continue
                check(rec, p.case_id, splits)
                rec_id = f"{ds}/{p.case_id}.r{p.run}" + ("f" if p.source == "teacher+feedback" else "")
                f.write(json.dumps({"id": rec_id, **rec}, ensure_ascii=False) + "\n")
                rows.append({"id": rec_id, "dataset": ds, "case_id": p.case_id, "run": p.run, "group": p.group,
                             "difficulty": p.difficulty, "question_type": p.question_type,
                             "quality": p.quality, "source": p.source,
                             "assistant_turns": sum(m["role"] == "assistant" for m in rec["messages"]),
                             "masked_turns": sum(m.get("loss") is False for m in rec["messages"])})
    man = pd.DataFrame(rows)
    man.to_csv(OUT / "manifest.csv", index=False)
    print(f"{len(man)} trajectories from {man.case_id.nunique()} cases, {man.assistant_turns.sum()} assistant turns, "
          f"{man.masked_turns.sum()} of them masked (a tool call came back as an error) -> {OUT}")
    print(pd.crosstab([man.dataset, man.group], man.difficulty, margins=True).to_string())


if __name__ == "__main__":
    main()
