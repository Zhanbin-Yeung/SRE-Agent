"""Relabel pairs: failed runs on the AIOps2025 training days where only the label was wrong. The submission as written
describes the recorded fault type, and the labelling turn picked a look-alike. Chosen: the run with the recorded label;
rejected: the run as it was. Both sides share everything up to the submission.

    source ~/.deepseek_env
    python -m rca_agent.dpo.relabel review    # the teacher's blind review of every candidate -> <student runs>-review/
    python -m rca_agent.dpo.relabel list      # class-1 candidates whose relabelled run passes the rubric, to read

A pair goes into the training set (pairs.py) only after a person has read its reason and listed it in CHECKED: the
reason must support the recorded type. A reason that fits both types, or reads as the student's pick, would teach
opposite labels for the same wording. Our own cases get no relabel pairs: there the decision pairs cover the same
errors, and the few relabels per direction moved none of the validation cases. The AIOps2025 ones are kept because
the validation cases have none of their types.

Candidates: the student's runs on the training days that failed the type gate alone, not forced to submit, with exactly
one root cause labelled wrong. Jev reads that root cause's whole reason against the two types
(answers.type_reader.read_between). A reason that names the picked type, or that Jev reads as it with the recorded
type at most P_LOOKALIKE, cannot be a slip of the label (excluded), though the teacher still reviews it.
Review (blind): the picked label and the recorded type are two candidates in a random order, not named as such. Q1:
does the submission as written (reason, evidence, explanation, trace) describe each? Q2: which do the tool outputs
support? Told the answer, a reviewer finds reasons for it. Q1 alone cannot tell a slip of the label from evidence the
student read wrongly, nor either from a case whose data look like the student's pick. Class 1, a slip of the label:
not excluded, the submission "fits" the recorded type and the data support it.
"""
import copy
import json
import random
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

from .. import answers, data
from ..agent.loop import ChatClient
from ..answers.type_reader import read_between, vocabulary
from ..rubric import judge, level_check
from ..sft.build_dataset import to_record
from ..sft.filter_trajectories import ANSWER_WORDS
from .resubmit import STUDENT, student_dir, submit_index

ROOT = Path(__file__).resolve().parents[2]
DATASET = "aiops2025"
CHECKED = ROOT / "data/dpo/relabel_checked.txt"
REVIEW_DIR = ROOT / f"data/trajectories/{DATASET}_student/{STUDENT}-review"
P_LOOKALIKE = 0.10


def _args(c):
    a = c["function"]["arguments"]
    return json.loads(a) if isinstance(a, str) else a


def submission(messages):
    """(root causes, labels) of an episode's submit_answer and choose_fault_type turns."""
    rcs = labels = None
    for m in messages:
        for c in m.get("tool_calls") or []:
            if c["function"]["name"] == "submit_answer":
                rcs = _args(c).get("root_causes") or []
            if c["function"]["name"] == "choose_fault_type":
                labels = _args(c).get("fault_types") or []
    return rcs, labels


def episode(case, run):
    return json.loads((student_dir(DATASET) / f"{case}.r{run}.json").read_text())


def wrong_cause(rcs, labels, true):
    """(component, reason, label picked, recorded type) of the one root cause labelled wrong, or None."""
    T = true.split(" + ")
    if not rcs or not labels or len(rcs) != len(labels) or len(labels) != len(T):
        return None
    miss_l, miss_t = [i for i, l in enumerate(labels) if l not in T], [t for t in T if t not in labels]
    if len(miss_l) != 1 or len(miss_t) != 1:
        return None
    rc = rcs[miss_l[0]]
    return rc.get("component"), rc.get("reason") or "", labels[miss_l[0]], miss_t[0]


def candidates():
    """[{case_id, run, comp, reason, wrong, true, excluded}]."""
    r = pd.read_csv(student_dir(DATASET) / "rubric.csv")
    typ = r[(r.fail == "['type']") & ~r.forced & (r.label != r.fault_type)]
    rows = []
    for x in typ.itertuples():
        w = wrong_cause(*submission(episode(x.case_id, x.run)["messages"]), x.fault_type)
        if w:
            rows.append(dict(case_id=x.case_id, run=int(x.run), comp=w[0], reason=w[1], wrong=w[2], true=w[3]))
    reads = read_between(DATASET, [(f"{i['comp']}: {i['reason']}", i["wrong"], i["true"]) for i in rows])
    for i, (choice, _, probs) in zip(rows, reads):
        i["excluded"] = (i["wrong"].lower() in i["reason"].lower()
                         or (choice == i["wrong"] and probs.get(i["true"], 0) < P_LOOKALIKE))
    return rows


# --- the teacher's blind review ---------------------------------------------------------------------------------------

REVIEW_SYSTEM = ("You review investigations by a root-cause-analysis agent on a microservice system on Kubernetes. You "
                 "read the agent's whole trajectory: the question, each of its tool calls with the tool's output, its "
                 "notes, and its final submission (submit_answer: root causes with a reason each, evidence, "
                 "explanation, reasoning trace). You judge carefully and only from what is in the trajectory.")
REVIEW = """Above is the agent's trajectory up to and including its submission. Consider the root cause it submitted on component `{comp}`.

Two candidate fault types for that root cause:
- {a}: {da}
- {b}: {db}

Answer two separate questions.

Q1, the submission. Using only what the agent itself wrote in its submission (that root cause's reason, its evidence list, its explanation and reasoning trace; you may check that the evidence is true against the tool outputs, but do not add facts the agent did not write), is each candidate a reasonable reading of what the agent concluded? For each candidate answer one of:
  "fits": the submission describes this fault type; a reader of the submission alone could label it so
  "partly": parts fit, but the submission leans elsewhere or leaves out what this type needs
  "contradicts": the submission says something that rules this type out, or describes another mechanism
Quote the words of the submission that decide it.

Q2, the data. Using all tool outputs in the trajectory, including ones the agent did not mention, which candidate does the data support? One of "{a}", "{b}", "both", "neither", with the outputs that decide it.

Reply with JSON only:
{{"q1": {{"{a}": {{"verdict": "...", "quote": "...", "why": "..."}}, "{b}": {{"verdict": "...", "quote": "...", "why": "..."}}}},
 "q2": {{"supports": "...", "key_outputs": "...", "why": "..."}}}}"""


def render(ep):
    """The trajectory as text, without the system prompt and from the labelling turn on (it names the label picked)."""
    out = []
    for m in ep["messages"][1:]:
        if m["role"] == "user" and "choose_fault_type" in (m.get("content") or ""):
            break
        if m["role"] == "user":
            out.append(f"[QUESTION]\n{m['content']}")
        elif m["role"] == "assistant":
            calls = [(c["function"]["name"], c["function"]["arguments"]) for c in m.get("tool_calls") or []]
            calls = [(n, a if isinstance(a, str) else json.dumps(a, ensure_ascii=False)) for n, a in calls]
            txt = (m.get("content") or "").strip()
            out.append("[AGENT]" + (f"\n{txt}" if txt else "") + "".join(f"\n-> {n}({a})" for n, a in calls))
        elif m["role"] == "tool":
            out.append(f"[TOOL OUTPUT]\n{m.get('content')}")
    return "\n\n".join(out)


def _json(raw):
    s = re.search(r"\{.*\}", raw or "", re.S)
    try:
        return json.loads(s.group(0)) if s else None
    except json.JSONDecodeError:
        return None


def review_one(item, client, desc):
    path = REVIEW_DIR / f"{item['case_id']}.r{item['run']}.json"
    if path.exists():
        return json.loads(path.read_text())
    a, b = sorted([item["wrong"], item["true"]],
                  key=lambda t: random.Random(f"{item['case_id']}{item['run']}{t}").random())
    question = REVIEW.format(comp=item["comp"], a=a, da=desc[a], b=b, db=desc[b])
    j = client.chat([{"role": "system", "content": REVIEW_SYSTEM},
                     {"role": "user", "content": render(episode(item["case_id"], item["run"])) + "\n\n" + question}])
    m = j["choices"][0]["message"]
    rec = {**{k: item[k] for k in ("case_id", "run", "comp", "true", "wrong")}, "answer": _json(m.get("content")),
           "order": [a, b], "raw": m.get("content"), "reasoning": m.get("reasoning_content"), "usage": j.get("usage")}
    path.write_text(json.dumps(rec, ensure_ascii=False, indent=1))
    return rec


def review_all(items):
    """The teacher (DeepSeek in thinking mode) reviews every candidate, one call each, all at once; resumable."""
    REVIEW_DIR.mkdir(parents=True, exist_ok=True)
    todo = [i for i in items if not (REVIEW_DIR / f"{i['case_id']}.r{i['run']}.json").exists()]
    print(f"review: {len(items)} candidates, {len(todo)} to ask -> {REVIEW_DIR}", flush=True)
    if todo:
        desc, client = vocabulary(DATASET), ChatClient(thinking=True)
        with ThreadPoolExecutor(len(todo)) as ex:
            for r in ex.map(lambda i: review_one(i, client, desc), todo):
                print(r["case_id"], r["run"], "ok" if r["answer"] else "UNPARSED", flush=True)


def class1(item):
    """A slip of the label: not excluded, the submission fits the recorded type and the data support it."""
    p = REVIEW_DIR / f"{item['case_id']}.r{item['run']}.json"
    a = (json.loads(p.read_text()).get("answer") if p.exists() else None) or {}
    fits = ((a.get("q1") or {}).get(item["true"]) or {}).get("verdict") == "fits"
    return not item["excluded"] and fits and (a.get("q2") or {}).get("supports") == item["true"]


# --- pairs ------------------------------------------------------------------------------------------------------------

def relabelled(ep, wrong, true):
    """The episode with the wrong label replaced by the recorded type (in the labelling call and in the answer)."""
    ep, labs = copy.deepcopy(ep), None
    for m in ep["messages"]:
        for c in m.get("tool_calls") or []:
            if c["function"]["name"] == "choose_fault_type":
                a, s = _args(c), isinstance(c["function"]["arguments"], str)
                a["fault_types"] = labs = [true if x == wrong else x for x in a["fault_types"]]
                c["function"]["arguments"] = json.dumps(a, ensure_ascii=False) if s else a
    ep["answer"]["labels"] = labs
    return ep


def passes(ep):
    key = answers.keys(DATASET)[ep["case_id"]]
    return judge(ep, key, level_ok=lambda pod: level_check(DATASET, ep["case_id"], key, pod))["passed"]


def pair(case, run):
    """The relabel pair of a checked run."""
    ep = episode(case, run)
    _, _, wrong, true = wrong_cause(*submission(ep["messages"]), answers.keys(DATASET)[case].fault_type)
    chosen = relabelled(ep, wrong, true)
    types = data.dataset(DATASET).load_case(case).case.meta["fault_types"]
    rec = lambda e: to_record({"case_id": case, "messages": e["messages"]}, types)  # noqa: E731
    prompt = rec({"messages": ep["messages"][:submit_index(ep)]})
    n = len(prompt["messages"])
    p = {"id": f"relabel:{case}.r{run}", "dataset": DATASET, "kind": "relabel", "case_id": case, "run": int(run),
         "tools": prompt["tools"], "prompt": prompt["messages"],
         "chosen": rec(chosen)["messages"][n:], "rejected": rec(ep)["messages"][n:]}
    leaked = [w for w in ANSWER_WORDS if w in json.dumps(p, ensure_ascii=False)]
    assert not leaked, (p["id"], leaked)
    return p


def checked():
    """[(case, run)] listed in CHECKED."""
    lines = [l.strip() for l in open(CHECKED) if l.strip() and not l.startswith("#")]
    return [(c, int(r)) for c, r in (l.rsplit(".r", 1) for l in lines)]


def main(stage):
    items = candidates()
    if stage == "review":
        review_all(items)
        return
    for i in items:
        if class1(i) and passes(relabelled(episode(i["case_id"], i["run"]), i["wrong"], i["true"])):
            print(f"{i['case_id']}.r{i['run']}  picked {i['wrong']}, recorded {i['true']}\n  {i['comp']}: {i['reason']}")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "list")
