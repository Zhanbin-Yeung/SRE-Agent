"""Pre-screen trajectories collected with private feedback (collect_teacher --feedback) before the human review: Jev
reads what the agent did after the feedback and says whether the trajectory can teach a student without the answer
showing through.

    python -m rca_agent.sft.triage_feedback aiops2025     # -> data/labels/aiops2025/feedback_triage.csv

A passing feedback trajectory is pruned of its feedback turns before training (filter_trajectories.prune), so the
review asks: after the point where it went back to double-check, did the agent find evidence that shows the fault in
tool outputs it obtained itself, or did it name, search for or assume the recorded answer first, or write a conclusion
its evidence does not support? Jev sees the recorded answer, the agent's own conclusion before the feedback, every turn
after it (the feedback itself left out) and the final answer with its evidence.

Its confidence is mostly middling on this task (whether a long chain of reasoning is faithful), so it only sorts:
p(keep) below DROP_BELOW suggests drop, above KEEP_ABOVE keep, the rest goes to a human; so does any trajectory with
fault-type words used before an output showed them (filter_trajectories.accept_feedback records them). The human review writes
the decisions to data/labels/<dataset>/feedback_review.csv (case_id, run, fault_type, decision, note); only trajectories
it keeps are used (filter_trajectories.select_feedback).
"""
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

from .. import answers, jev

ROOT = Path(__file__).resolve().parents[2]
DROP_BELOW, KEEP_ABOVE = 0.3, 0.6
CRITERIA = {
    "keep": "After the point where it went back to double-check, the agent finds, in tool outputs it obtained itself, "
            "evidence that shows this fault, and only then names it; its conclusion follows from that evidence.",
    "drop": "After that point the agent names, searches for or assumes the recorded fault (or its distinctive words) "
            "before any tool output showed it, or its conclusion is not supported by the evidence it cites (it reads "
            "as written to fit a known answer).",
}
INSTRUCTIONS = ("This trajectory will be used to teach a student model by imitation. The agent was privately told the "
                "recorded answer at the marked point; that message is removed before training, so the student must "
                "not be able to tell. Should this trajectory be kept?")


def state(ep, key):
    """What Jev reads: the recorded answer, the conclusion before the feedback, everything after it, the answer."""
    fb, msgs = ep["feedback"], ep["messages"]
    lines = ["Recorded answer: " + "; ".join(f"{' / '.join(sorted(r.names))}, fault type {r.fault_type}"
                                             for r in key.roots),
             f"Before the marked point the agent had concluded: {fb[0]['answer']} ({fb[0]['label']}).",
             "--- marked point: from here on the agent knows the recorded answer ---"]
    for m in msgs[max(ep["feedback_turns"]) + 1:]:
        if m["role"] == "assistant":
            calls = " ".join(f"{c['function']['name']}({c['function']['arguments'][:300]})"
                             for c in m.get("tool_calls") or [])
            lines.append(f"AGENT: {(m.get('content') or '').strip()[:600]} {calls}")
        elif m["role"] == "tool":
            lines.append(f"TOOL OUTPUT: {m['content'][:500]}")
    a = ep["answer"]
    lines.append("FINAL ANSWER: " + "; ".join(f"{rc['component']}: {rc.get('reason', '')}" for rc in a["root_causes"]))
    lines += [f"EVIDENCE: {str(x)[:300]}" for x in a.get("evidence") or []]
    lines.append(f"EXPLANATION: {a.get('explanation', '')[:1500]}")
    return "\n".join(lines)


def triage(dataset, workers=8):
    keys = answers.keys(dataset)
    eps = [json.loads(p.read_text()) for p in sorted((ROOT / "data/trajectories" / f"{dataset}_feedback").glob("*.r*.json"))]
    eps = [e for e in eps if e.get("verdict") == "pass" and e.get("feedback_turns")]
    with ThreadPoolExecutor(workers) as ex:
        res = list(ex.map(lambda e: jev.choice(state(e, keys[e["case_id"]]), INSTRUCTIONS, CRITERIA, long_context=True),
                          eps))
    rows = []
    for e, (_, _, prob) in zip(eps, res):
        p, words = prob["keep"], e.get("early_type_words") or []
        suggestion = "drop" if p < DROP_BELOW else "keep" if p > KEEP_ABOVE and not words else "review"
        rows.append({"case_id": e["case_id"], "run": e["repeat"],
                     "fault_type": " + ".join(r.fault_type for r in keys[e["case_id"]].roots),
                     "p_keep": round(p, 3), "suggestion": suggestion,
                     "early_type_words": json.dumps(words, ensure_ascii=False) if words else ""})
    return pd.DataFrame(rows)


def main(args):
    dataset = args[0]
    df = triage(dataset)
    out = ROOT / "data/labels" / dataset / "feedback_triage.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out, index=False)
    print(df.suggestion.value_counts().to_string(), f"\n-> {out}")


if __name__ == "__main__":
    main(sys.argv[1:])
