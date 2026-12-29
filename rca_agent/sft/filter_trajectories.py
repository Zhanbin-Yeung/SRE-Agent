"""Which of the teacher's trajectories become SFT data: every rule is here, on top of the rubric's verdict
(rca_agent/rubric.py), and build_dataset.py only formats what sft_picks() returns.

    python -m rca_agent.sft.filter_trajectories aiops2025          # data/trajectories/aiops2025/ -> rubric.csv there
    python -m rca_agent.sft.filter_trajectories aiops2025 --fails  # also lists every failed gate
    python -m rca_agent.sft.filter_trajectories casegen

1. Judge: each trajectory in data/trajectories/<dataset>/ gets the rubric's verdict (rubric.judge_dir) and, when it
   passes, its quality (quality(): how the passing trajectories of a case are ranked), written to rubric.csv in that
   directory.
2. Pick (select()): trajectories that pass every gate, are well formed (every tool call's arguments valid JSON: such
   a call cannot be rendered by the chat template and must never be a training target) and were not dropped by a
   human review (data/labels/<dataset>/evidence_review.csv, where there is one). Per fault type a target of about 30,
   taken in turns: every case's best trajectory first (no case is dropped), then each case's second best, and so on,
   at most 3 per case. Best: the quality, then fewer wasted calls.
3. Trajectories collected with private feedback (collect_teacher --feedback, for cases the teacher never passed):
   with the feedback turns dropped (prune) they read as one investigation. accept_feedback() says whether one may
   become SFT data: the gates, and that the answer was earned rather than known (evidence_hits, hindsight,
   blind_label, leaked); collect_teacher.py stamps it on each episode. triage_feedback.py pre-sorts the accepted ones
   for the human review, and select_feedback() takes one the review kept per case that step 2 leaves without a
   trajectory.
4. The SFT set (sft_picks()): one trajectory per case, spread over fault types, services, question forms and the
   teacher's difficulty.
"""
import collections
import itertools
import json
import re
import sys
from dataclasses import replace
from pathlib import Path

import pandas as pd

from .. import BASE_MODEL, answers, data
from ..agent import prompts
from ..answers.type_reader import reader
from ..rubric import STEP_LIMIT_MARK, judge_dir, key_evidence_hits, norm, root_causes

ROOT = Path(__file__).resolve().parents[2]
TRAJECTORIES = ROOT / "data/trajectories"
LABELS = ROOT / "data/labels"
TARGET_PER_TYPE, MAX_PER_CASE = 30, 3
MIN_TYPE_CHARS = 5
MAX_LEN = 61440            # sft/train.py's MAX_LEN (not imported: the trainer needs the GPU environment)
TEMPLATE_TOKENS = 6000     # what the chat template adds around the messages' own text: system prompt, tool schemas,
                           # role tags (measured 4.1k-4.8k); feedback trajectories run longer than the teacher's, so
                           # they are measured in tokens, as the trainer counts them (count_tokens checks the result)


# --- 2. pick ----------------------------------------------------------------------------------------------------------

# words of the answer side (answer files, reviews, injection tooling); a record that contains one is never trained on
# (build_dataset.check), so a trajectory whose own text uses one (the teacher calling the prompt's rules "the rubric")
# is not picked
ANSWER_WORDS = ["groundtruth", "key_observations", "fault_description", "key_metrics", "rubric", "evidence_review",
                "feedback_review", "answer_key", "expected_conclusion", "injected_start", "byteman"]


def quality(v):
    """How a case's passing trajectories are ranked, from the rubric's verdict v (rubric.judge's dict, or a row of a
    rubric.csv): 0.5 x key evidence hit rate + 0.2 x specific wording + 0.2 x not forced to submit + 0.1 x
    (1 - waste / 3); a case without countable key evidence, or a reason nothing read, counts half there. It never
    makes up for a failed gate: SFT copies a trajectory word for word. The evaluation sets judge the reason text, so
    specific wording is what makes a trajectory worth copying."""
    hit = v["key_hits"] / v["key_countable"] if v["key_countable"] else 0.5
    specific = 0.5 if pd.isna(v["specific"]) else bool(v["specific"])
    return round(0.5 * hit + 0.2 * specific + 0.2 * (not v["forced"]) + 0.1 * (1 - min(1, v["waste"] / 3)), 3)


def well_formed(ep):
    """Every tool call's arguments are valid JSON, and the agent's own text uses no answer-side word."""
    try:
        for m in ep["messages"]:
            for c in m.get("tool_calls") or []:
                json.loads(c["function"]["arguments"] or "{}")
    except json.JSONDecodeError:
        return False
    own = " ".join((m.get("content") or "") + " ".join(c["function"]["arguments"] for c in m.get("tool_calls") or [])
                   for m in prune(ep) if m["role"] == "assistant")
    return not any(w in own for w in ANSWER_WORDS)


def _reviewed(dataset, name, decision):
    """(case_id, run) pairs a human review gave `decision` (data/labels/<dataset>/<name>; empty without the file)."""
    p = LABELS / dataset / name
    if not p.exists():
        return set()
    rv = pd.read_csv(p)
    return set(zip(rv[rv.decision == decision].case_id, rv[rv.decision == decision].run))


def select(dataset):
    """The picked trajectories (rows of rubric.csv with their rank in the case), by fault type."""
    d = TRAJECTORIES / dataset
    sc = pd.read_csv(d / "rubric.csv")
    drop = _reviewed(dataset, "evidence_review.csv", "drop")
    ok = sc[sc.passed & ~sc.apply(lambda r: (r.case_id, r.run) in drop, axis=1)].copy()
    ok = ok[[well_formed(json.loads((d / f"{c}.r{r}.json").read_text())) for c, r in zip(ok.case_id, ok.run)]]
    ok = ok.sort_values(["case_id", "quality", "waste", "run"], ascending=[True, False, True, True])
    ok["rank"] = ok.groupby("case_id").cumcount() + 1
    ok = ok[ok["rank"] <= MAX_PER_CASE]
    picked = []
    for _, g in ok.groupby("fault_type"):
        g = g.sort_values(["rank", "quality", "case_id"], ascending=[True, False, True])
        picked.append(g.head(max(TARGET_PER_TYPE, g.case_id.nunique())))     # every case keeps its best one
    return pd.concat(picked).sort_values(["fault_type", "case_id", "rank"])


def summary(rows):
    """Per case: samples, how many passed, and lucky_risk (only one pass in three or more samples: possibly luck)."""
    by_case = collections.defaultdict(list)
    for r in rows:
        by_case[r["case_id"]].append(r["passed"])
    return {c: {"samples": len(p), "passed": sum(p), "lucky_risk": sum(p) == 1 and len(p) >= 3}
            for c, p in by_case.items()}


# --- 3. trajectories collected with feedback --------------------------------------------------------------------------

BUDGET_NOTE = re.compile(r"\n\[\d+ tool calls left\]$")


def prune(ep):
    """The messages of an episode collected with feedback (collect_teacher.py --feedback) as a plain trajectory: the turns
    marked in ep["feedback_turns"] (each rejected submission, its labelling turn and the private feedback) are dropped,
    and the budget notes are recomputed against the final budget, so the counts read as one uninterrupted run. That
    holds as well for a --feedback episode solved before any feedback, whose first round ran with less than the
    budget. Other episodes come back unchanged."""
    drop = set(ep.get("feedback_turns") or [])
    if not drop and "feedback" not in ep:
        return ep["messages"]
    msgs = [dict(m) for i, m in enumerate(ep["messages"]) if i not in drop]
    names = {c["id"]: c["function"]["name"] for m in msgs for c in m.get("tool_calls") or []}
    calls = 0
    for m in msgs:
        if m["role"] == "tool" and names.get(m["tool_call_id"]) not in ("submit_answer", "choose_fault_type"):
            calls += 1
            m["content"] = BUDGET_NOTE.sub("", m["content"]) + prompts.budget_note(calls, ep["max_tool_calls"])
    return msgs


def evidence_hits(ep, key):
    """Of the case's countable key evidence, how many items appear in tool outputs the agent itself obtained, matched
    the way the rubric matches them (rubric.key_evidence_hits: a metric item needs one of its metrics and a root-cause
    name, or the entity its label names, on one output line; a log item all its keywords in one output; a trace item
    its services with a cue word). Returns (hits, countable, [(item, seen), ...])."""
    tool_texts = [m["content"] for m in ep["messages"] if m["role"] == "tool"]
    tokens = {norm(n) for n in key.names}
    if ep.get("answer"):
        tokens |= {norm(rc["component"]) for rc in root_causes(ep["answer"])[0]}
    details = []
    for item in key.key_evidence:
        h, _ = key_evidence_hits(replace(key, key_evidence=[item]), tool_texts, tool_texts, tokens)
        what = f"{item['type']} {' | '.join(item['metrics'] or item['keywords'])}" + \
            (f" @ {item['where']}" if item.get("where") else "")
        details.append((what, bool(h)))
    return sum(h for _, h in details), len(details), details


def _squash(text):
    return re.sub(r"[^a-z0-9]", "", str(text).lower())


def _type_terms(key):
    """Words that give a root cause's fault type away: its name, the key's own wording (synonyms) and the distinctive
    words of the name (nullPointerException -> pointer, exception), spacing and case ignored."""
    terms = set()
    for r in key.roots:
        for t in [r.fault_type, *r.synonyms]:
            terms.add(_squash(t))
        terms |= {w.lower() for w in re.findall(r"[A-Z]?[a-z]+", r.fault_type)}
    return {t for t in terms if len(t) >= MIN_TYPE_CHARS}


def hindsight(messages, key, after=None):
    """Assistant turns (1-based, excluding the label turn) that use what only the answer could tell: a root-cause name
    before a user or tool message showed it, and, from message `after` on (where a private feedback was pruned) up to
    the submission, a word of its fault type before a tool output showed it (searching for 'NullPointer' before any
    output mentioned one). Naming the type in the submission itself is the conclusion, not a leak; before the
    feedback the agent had no answer to leak, so the words it used then count as its own. Words under MIN_TYPE_CHARS letters (oom, npe, 5xx) are too common."""
    names = {norm(n) for n in key.names}
    # a name counts as visible once it appears with a left word boundary; a suffix such as "-0" (one of the service's
    # pods) still reveals the service, so no right boundary is required
    pats = {n: re.compile(r"(?<![\w-])" + re.escape(n), re.I) for n in names}
    types = _type_terms(key) if after is not None else set()
    seen = set()
    leaks, turn = [], 0
    for i, m in enumerate(messages):
        if m["role"] in ("user", "tool"):
            seen |= {n for n, p in pats.items() if p.search(m["content"])}
            seen |= {t for t in types if t in _squash(m["content"])}
        elif m["role"] == "assistant":
            calls = [c["function"]["name"] for c in m.get("tool_calls") or []]
            if "choose_fault_type" in calls:
                continue
            turn += 1
            text = (m.get("content") or "") + " ".join(c["function"]["arguments"] for c in m.get("tool_calls", []))
            early = [n for n, p in pats.items() if n not in seen and p.search(text)]
            if after is not None and i < after:          # its own words before the feedback are its own
                seen |= {t for t in types if t in _squash(text)}
            if after is not None and i >= after and "submit_answer" not in calls:
                early += [t for t in types if t not in seen and t in _squash(text)]
            if early:
                leaks.append((turn, early))
    return leaks


# what a turn written after the private feedback must never say (it has to read as the teacher's own double-check)
LEAK = re.compile(r"\b(feedback|hint|private|check(ed)? (said|says|showed)|re-?submi\w*|submission|submitted|"
                  r"(previous|earlier|first|initial|original|old) (answer|diagnosis|conclusion|fault type)|"
                  r"(component|fault type|type|location|answer|diagnosis) (was|is) (right|correct|wrong|incorrect)|"
                  r"revis\w*|correct(ed)? (answer|fault type)|corrected|correction|expected answer|recorded (incident|answer|root cause)|"
                  r"does not match)\b", re.I)


def leaked(messages):
    """True if an assistant turn talks about the feedback (it must read as the teacher's own double-check)."""
    return any(m["role"] == "assistant" and LEAK.search((m.get("content") or "") + " ".join(
        c["function"]["arguments"] for c in m.get("tool_calls") or []))
        for m in messages)


def blind_label(answer, key):
    """The fault type Jev reads from the submitted diagnosis alone (reason and explanation, no feedback;
    answers.type_reader): after being told the answer, the teacher's own labelling turn can pick it even when its
    diagnosis argues otherwise."""
    rc = answer["root_causes"][0]
    return reader(key.vocabulary).read(f"Reason: {rc.get('reason', '')} Explanation: {answer.get('explanation', '')}",
                                       words=None).type


def accept_feedback(ep):
    """Whether a --feedback episode may become SFT data: "pass" or the first reason it may not. On top of the rubric's
    gates (judged by collect_teacher.py on the trajectory with the feedback turns dropped), the checks that the answer
    was earned (evidence_hits and hindsight: a piece of key evidence in its own tool outputs, no root-cause name before
    a tool output showed it), a diagnosis that on its own (blind_label) maps to the recorded fault type, and after
    feedback two more: tool calls between the feedback and the new submission, and no mention of the feedback. Fault-type words used after
    the feedback before a tool output showed them are recorded (ep["early_type_words"]) for the human review. Not
    caught: a diagnosis written to fit the answer from evidence that does not single it out; that is what the review
    (data/labels/<dataset>/feedback_review.csv) is for."""
    fb = ep["feedback"]
    if not fb or not fb[-1]["passed"]:
        return "gates: " + "; ".join(fb[-1]["fail"]) if fb else "no answer"
    if not ep["feedback_turns"] and any(m["role"] == "user" and m["content"].startswith(STEP_LIMIT_MARK)
                                        for m in ep["messages"]):
        return "made to submit at the first round's limit, which is below the question's budget"
    key = answers.keys(ep["dataset"])[ep["case_id"]]
    plain = {**ep, "messages": prune(ep), "feedback_turns": []}
    hits, total, _ = evidence_hits(plain, key)
    if total and not hits:
        return "no key evidence in its own tool outputs"
    if hindsight(plain["messages"], key):
        return "names the root cause before a tool output showed it"
    # Fault-type words used after the feedback before any output showed them flag a search steered by the answer
    # ('NullPointer'), but also catch fair paraphrases of what was just read (FailedScheduling -> unschedulable):
    # recorded for the review, not a rejection.
    if ep["feedback_turns"]:
        ep["early_type_words"] = hindsight(plain["messages"], key, min(ep["feedback_turns"]))
    if len(fb) > 1:
        if fb[-1]["tool_calls"] <= fb[0]["tool_calls"]:
            return "no tool call after the feedback"
        if fb[-1]["leaked"]:
            return "mentions the feedback"
    if fb[-1]["blind_label"] != key.fault_type:
        return f"diagnosis reads as {fb[-1]['blind_label']!r}"
    return "pass"


def tokens(messages):
    """Tokens of the messages' own text (contents and tool-call arguments) with the base model's tokenizer."""
    from tokenizers import Tokenizer
    global _TOK
    if "_TOK" not in globals():
        local = Path(BASE_MODEL) / "tokenizer.json"
        _TOK = Tokenizer.from_file(str(local)) if local.exists() else Tokenizer.from_pretrained(BASE_MODEL)
    text = "\n".join((m.get("content") or "") + " ".join(c["function"]["arguments"] for c in m.get("tool_calls") or [])
                     for m in messages)
    return len(_TOK.encode(text).ids)


def select_feedback(dataset, covered):
    """(case_id, run, verdict of its last submission) of one passing feedback trajectory per case not in `covered`: one
    solved without feedback first, then the shortest, none longer than the trainer's MAX_LEN, and only those a human
    review kept (data/labels/<dataset>/feedback_review.csv: the verdict cannot tell a diagnosis written to fit the
    answer from one the evidence supports; triage_feedback.py pre-sorts them): an unreviewed one is never used."""
    keep = _reviewed(dataset, "feedback_review.csv", "keep")
    eps = [json.loads(p.read_text()) for p in sorted((TRAJECTORIES / f"{dataset}_feedback").glob("*.r*.json"))]
    ok = [e for e in eps if e.get("verdict") == "pass" and e["case_id"] not in covered and well_formed(e)
          and (e["case_id"], e["repeat"]) in keep]
    size = {id(e): tokens(prune(e)) for e in ok}
    best = {}
    for e in sorted(ok, key=lambda e: (len(e["feedback"]), size[id(e)], e["repeat"])):
        if size[id(e)] + TEMPLATE_TOKENS <= MAX_LEN:
            best.setdefault(e["case_id"], e)
    return [(c, e["repeat"], e["feedback"][-1]) for c, e in sorted(best.items())]


# --- 4. the SFT set ---------------------------------------------------------------------------------------------------

PER_TYPE, PER_MULTI = 40, 80   # cases per fault type; the cases with several failures form one group of their own.
                               # Most types have fewer valid cases than this: it trims only the few with the most
MIX = {"hard": 1, "medium": 6, "easy": 3}   # within a type, by how the teacher fared (see sft_picks)


def _facets(key):
    """What a type's picks should spread over: the faulty services (a pod counts as its service, a node as itself),
    or, for a case with several failures, its fault types."""
    if len(key.roots) > 1:
        return {r.fault_type for r in key.roots}
    r = key.roots[0]
    return set(r.services) if len(r.services) == 1 else set(r.names)


def _group(key):
    """The group a case is picked in: its fault type, or one group for all the cases with several failures."""
    return "several failures" if len(key.roots) > 1 else key.fault_type


def _quota(n):
    """MIX scaled to n cases (largest remainder)."""
    total = sum(MIX.values())
    q = {d: n * w // total for d, w in MIX.items()}
    for d in sorted(MIX, key=lambda d: -(n * MIX[d] % total))[:n - sum(q.values())]:
        q[d] += 1
    return q


def sft_picks(dataset):
    """One trajectory per case, for at most PER_TYPE cases per fault type (PER_MULTI for the cases with several
    failures). Each case brings its best trajectory from
    select(), or, when it has none, its select_feedback() one. Within a type the picks cover, in this order: every
    faulty service (or, for several failures, every fault type), both question forms (an alert, or a description of the
    symptoms, where the dataset has both), then the teacher's difficulty in the proportions of MIX: easy (every sample
    passed), medium (some did), hard (solved only with feedback). The difficulty is the teacher's, not the student's;
    a type without enough of one kind fills up from the others.
    Returns rows: case_id, run, source ("teacher" or "teacher+feedback"), group, difficulty, question_type, quality."""
    keys = answers.keys(dataset)
    meta = {c.case_id: c.meta for c in data.dataset(dataset).cases()}
    sc = pd.read_csv(TRAJECTORIES / dataset / "rubric.csv")
    rate = sc.groupby("case_id").passed.agg(["sum", "size"])
    own = select(dataset)
    own = own[own["rank"] == 1]
    cands = [{"case_id": r.case_id, "run": r.run, "source": "teacher", "quality": r.quality,
              "difficulty": "easy" if rate.loc[r.case_id, "sum"] == rate.loc[r.case_id, "size"] else "medium"}
             for r in own.itertuples()]
    for c, run, _ in select_feedback(dataset, set(own.case_id)):
        ep = json.loads((TRAJECTORIES / f"{dataset}_feedback" / f"{c}.r{run}.json").read_text())
        cands.append({"case_id": c, "run": run, "source": "teacher+feedback", "quality": 0.0,
                      "difficulty": "hard" if ep["feedback_turns"] else "medium"})
    for x in cands:
        k = keys[x["case_id"]]
        x["group"] = _group(k)
        x["facets"] = _facets(k)
        x["question_type"] = meta[x["case_id"]].get("question_type", "")
    picks = []
    for group, g in itertools.groupby(sorted(cands, key=lambda x: (x["group"], x["case_id"])), key=lambda x: x["group"]):
        g = list(g)
        n = min(PER_MULTI if group == "several failures" else PER_TYPE, len(g))
        quota, chosen = _quota(n), []
        forms = {x["question_type"] for x in g}

        def take(pool, score):
            best = max(pool, key=lambda x: (score(x), x["quality"], x["case_id"]))
            chosen.append(best)
            g.remove(best)

        def need(x):                 # the difficulty still short of its quota, then the question form seen least
            left = quota[x["difficulty"]] - sum(c["difficulty"] == x["difficulty"] for c in chosen)
            return left > 0, -sum(c["question_type"] == x["question_type"] for c in chosen)
        while len(chosen) < n and (new := [x for x in g if x["facets"] - set().union(*(c["facets"] for c in chosen))]):
            take(new, lambda x: (len(x["facets"] - set().union(*(c["facets"] for c in chosen))), need(x)[1], need(x)[0]))
        for form in sorted(forms - {c["question_type"] for c in chosen}):
            if len(chosen) < n:
                take([x for x in g if x["question_type"] == form], lambda x: need(x)[0])
        while len(chosen) < n:
            take(g, need)
        picks += chosen
    return pd.DataFrame([{k: v for k, v in x.items() if k != "facets"} for x in picks])


def main(args):
    pd.set_option("display.width", 220)
    dataset = args[0]
    d = TRAJECTORIES / dataset
    rows = judge_dir(dataset, d)
    df = pd.DataFrame(rows)
    df["quality"] = [quality(r) if r["passed"] else None for r in rows]
    df.to_csv(d / "rubric.csv", index=False)
    reasons = collections.Counter(f.split(" [")[0].split(" '")[0] for r in rows for f in r["fail"])
    print(f"== {d}: {len(df)} trajectories, {int(df.passed.sum())} pass all gates ({df.passed.mean():.0%})")
    print("failed gates (a trajectory can fail several):", dict(reasons.most_common()))
    ok = df[df.passed]
    if len(ok):
        print(f"passing: quality median {ok.quality.median():.2f}; key evidence hit {ok.key_hits.sum():.0f}/"
              f"{ok.key_countable.sum():.0f}; specific wording {ok.specific.mean():.0%}; forced {int(ok.forced.sum())}")
    cases = summary(rows)
    print(f"cases: {len(cases)}, with a passing trajectory: {sum(c['passed'] > 0 for c in cases.values())}, "
          f"lucky_risk (1 pass in >=3 samples): {sum(c['lucky_risk'] for c in cases.values())}")
    if "--fails" in args:
        cols = ["case_id", "run", "fault_type", "answer", "label", "fail"]
        print(df[~df.passed][cols].to_string(index=False, max_colwidth=90))


if __name__ == "__main__":
    main(sys.argv[1:])
