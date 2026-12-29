"""Tests for RL (rca_agent/rl/): the token client gives the agent loop what `vllm serve` gives it and keeps one token
sequence that is exactly what the model saw; the reward's penalties; the belief and the turn terms. Needs veRL's
environment; skipped elsewhere."""
import json
from pathlib import Path

import pytest

pytest.importorskip("vllm")

from rca_agent import data                                     # noqa: E402
from rca_agent.agent.loop import run_episode                   # noqa: E402
from rca_agent.rl import reward as R                           # noqa: E402
from rca_agent.rl.rollout import TokenClient, all_tools, as_served  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
RUNS = sorted((ROOT / "data/trajectories/casegen_student/sft-epoch1").glob("*.json"))[:3]


@pytest.fixture(scope="module")
def tok():
    from rca_agent.sft.train import tokenizer
    return tokenizer()


def render_ids(tok, messages, tools, generation):
    return tok.apply_chat_template(as_served(messages), tools=tools, tokenize=True, add_generation_prompt=generation,
                                   enable_thinking=False, return_dict=False)


def replies(ep, tok, tools):
    """The token ids of each saved reply as the model generated it: what the rendered conversation adds after the
    prompt that asked for it, through its <|im_end|>."""
    end = tok.convert_tokens_to_ids("<|im_end|>")
    out = []
    for i, m in enumerate(ep["messages"]):
        if m["role"] == "assistant":
            before = render_ids(tok, ep["messages"][:i], tools, generation=True)
            upto = render_ids(tok, ep["messages"][:i + 1], tools, generation=False)
            assert upto[:len(before)] == before
            rest = upto[len(before):]
            out.append(rest[:rest.index(end) + 1])
    return out


@pytest.mark.parametrize("path", RUNS, ids=[p.name for p in RUNS])
def test_replayed_episode_is_one_token_sequence(path, tok):
    """Feeding a collected episode's replies back as generated tokens reproduces the episode; the sequence is the
    conversation's own rendering, and the mask covers exactly the replies."""
    saved = json.loads(path.read_text())
    view = data.dataset(saved["dataset"]).load_case(saved["case_id"])
    tools = all_tools(view.case)
    queue = replies(saved, tok, tools)

    def replay(ids, max_tokens):
        reply = queue.pop(0)
        return reply, [0.0] * len(reply)

    client = TokenClient(view.case, tok, replay, max_len=10 ** 6)
    ep = run_episode(view, client)
    assert client.mismatches == client.truncated == 0 and not client.full and not queue
    assert [(m["role"], m.get("content") or "") for m in ep["messages"]] == \
           [(m["role"], m.get("content") or "") for m in saved["messages"]]
    assert ep["answer"] == saved["answer"]
    sequence = client.prompt_ids + client.ids
    assert sequence == render_ids(tok, ep["messages"], tools, generation=False)[:len(sequence)]
    assert [t for t, k in zip(client.ids, client.mask) if k] == [t for r in replies(saved, tok, tools) for t in r]


def test_episode_past_the_length_limit_stops_and_is_marked(tok):
    view = data.dataset("casegen").load_case(json.loads(RUNS[0].read_text())["case_id"])
    client = TokenClient(view.case, tok, lambda ids, n: pytest.fail("generated past the limit"), max_len=1000)
    ep = run_episode(view, client)
    assert client.full and ep["end_reason"].startswith("error: ContextFull")


def test_only_exact_repeats_are_penalised():
    tool = lambda c: {"role": "tool", "tool_call_id": "x", "content": c}     # noqa: E731
    repeat = R.prompts.REPEAT_MESSAGE.format(call=1)
    ep = {"messages": [tool("0 rows"), tool("0 rows"), tool(repeat), tool(repeat + "\n[2 tool calls left]")]}
    assert R.repeats(ep) == 2


def test_every_repeat_costs_without_a_cap():
    """An answer pays REPEAT_PENALTY per repeat however many there are, a wrong one too, down to FLOOR."""
    assert R.total(1.0, 0, False) == 1.0
    assert R.total(1.0, 3, False) == pytest.approx(0.7) and R.total(1.0, 8, False) == pytest.approx(0.2)
    assert R.total(1.0, 12, False) == pytest.approx(-0.2) and R.total(0.0, 3, False) == pytest.approx(-0.3)
    assert R.total(0.0, 20, True) == R.FLOOR == -0.5


def test_only_a_forced_submission_costs_the_budget_penalty():
    """The forced submission (after the whole budget) costs FORCED_PENALTY once, on top of repeats; the low-budget
    warning before it does not."""
    tool = lambda c: {"role": "tool", "tool_call_id": "x", "content": c}     # noqa: E731
    calls = [tool("rows" + R.prompts.budget_note(k, 30)) for k in range(1, 31)]
    force = {"role": "user", "content": R.prompts.STEP_LIMIT_MESSAGE.format(max_tool_calls=30)}
    assert not R.forced({"messages": calls}) and R.forced({"messages": calls + [force]})
    assert R.total(1.0, 0, True) == pytest.approx(0.8) and R.total(1.0, 2, True) == pytest.approx(0.6)
    assert R.total(0.25, 1, True) == pytest.approx(-0.05)
    assert R.total(0.0, 0, True) == pytest.approx(-0.2)      # a wrong answer pays it too


def test_a_reason_and_a_pick_that_disagree_earn_no_type():
    """A root cause whose reason reads as one type and whose pick names another keeps only its component's half,
    whichever of the two is right; two true names of one fault agree; an unread reason, or one read below the rubric's
    CONTRADICTS_CONF, leaves the pick to itself;
    the roots of a two-fault case are judged one by one."""
    from dataclasses import replace

    from test_rubric import GOOD, KEY, episode, fake_read

    from rca_agent.answers import CaseKey, RootCause
    read = fake_read({"network delay": ("network delay", 0.95), "packet loss": ("network loss", 0.95),
                      "5xx": ("httpError5xx", 0.95), "throws": ("codeDefect", 0.95)})
    reward = lambda answer, key=KEY: R.answer_reward(episode(answer), key, read=read)[0]  # noqa: E731
    assert reward(GOOD) == 1.0
    assert reward({**GOOD, "label": "network loss"}) == 0.5                      # right reason, wrong pick
    assert reward({**GOOD, "reason": "packet loss on calls to payment"}) == 0.5   # right pick, wrong reason
    assert reward({**GOOD, "reason": "payment calls are slow"}) == 0.75           # unread: the pick keeps its quarter
    assert reward({**GOOD, "reason": "payment calls are slow", "label": "network loss"}) == 0.5    # ... or not
    unsure = fake_read({"network delay": ("network delay", 0.95), "packet loss": ("network loss", 0.6)})
    assert R.answer_reward(episode({**GOOD, "reason": "packet loss on calls to payment"}), KEY,
                           read=unsure)[0] == 0.75                               # a reading the rubric does not trust
    key = CaseKey("c2", [RootCause({"payment"}, "httpError5xx", also_types={"codeDefect"})])
    flag = {"component": "payment", "evidence": ["payment error_rate 0.486"], "explanation": ""}
    tool = "payment error_rate 0 -> 0.486"
    agree = R.answer_reward(episode({**flag, "reason": "Charge throws", "label": "httpError5xx"}, tool=tool), key,
                            read=read)[0]
    assert agree == 1.0                                                          # two true names of one recipe
    two_key = replace(KEY, roots=KEY.roots + [RootCause({"frontend"}, "pod kill")])
    two = {"root_causes": [{"component": "paymentservice", "reason": GOOD["reason"]},
                           {"component": "frontend", "reason": "packet loss at frontend"}],
           "labels": ["network delay", "pod kill"], "evidence": GOOD["evidence"] + ["frontend restarts 0 -> 2"],
           "explanation": ""}
    r, parts = R.answer_reward(episode(two, tool=TOOL2), two_key, read=read)
    assert (parts["located"], parts["pick"], parts["read"]) == (1.0, 0.5, 0.5)   # the second root alone loses


TOOL2 = ("Changed:\n  pod:hipstershop/paymentservice-0 avg_latency_ms 1.48 -> 3117 since 20:11\n"
         "frontend restarts 0 -> 2\nerror logs: 'rpc error: code = Unavailable desc = timeout'\n")


# ---- turn-level credit from the policy's belief (rl/rollout.py, rl/train.py)

def test_belief_answers_are_written_as_the_agent_submits():
    from rca_agent import answers
    from rca_agent.rl import rollout as B
    assert B.words("podRestartFlapping") == "pod restart flapping"
    assert B.words("httpError5xx") == "http error 5xx" and B.words("cpu stress") == "cpu stress"
    keys = answers.keys("casegen")
    two = next(k for k in keys.values() if len(k.roots[0].types) == 2 and len(k.roots[0].names) == 1)
    texts = B.true_answers(two)
    assert len(texts) == 2 and all(t.endswith(tuple(B.words(x) for x in two.roots[0].types))
                                   for t in texts)


@pytest.mark.parametrize("path", RUNS[:1], ids=[p.name for p in RUNS[:1]])
def test_belief_reading_leaves_the_sequence_alone(path, tok):
    """The true answer and the beliefs never enter what the policy reads: the same replies give the same sequence
    and mask with and without the belief, the belief is read once per reply from exactly the sequence the reply was
    sampled from, and the scoring requests carry the answer only after that sequence."""
    from rca_agent import answers
    from rca_agent.rl.rollout import Belief, submit_turn
    saved = json.loads(path.read_text())
    view = data.dataset(saved["dataset"]).load_case(saved["case_id"])
    tools = all_tools(view.case)

    def episode(with_belief):
        queue, seen, scored = replies(saved, tok, tools), [], []

        def replay(ids, max_tokens):
            seen.append(list(ids))
            reply = queue.pop(0)
            return reply, [0.0] * len(reply)

        def score(ids, start):
            from concurrent.futures import Future
            scored.append((ids, start))
            f = Future()
            f.set_result([-0.5] * (len(ids) - start))
            return f

        belief = Belief(tok, answers.keys("casegen")[saved["case_id"]], score) if with_belief else None
        client = TokenClient(view.case, tok, replay, max_len=10 ** 6, belief=belief)
        ep = run_episode(view, client)
        return client, ep, seen, scored

    plain, ep, _, _ = episode(False)
    client, ep2, seen, scored = episode(True)
    assert (client.prompt_ids, client.ids, client.mask) == (plain.prompt_ids, plain.ids, plain.mask)
    assert len(client.beliefs) == len(client.spans) == len(seen)
    n = len(Belief(tok, answers.keys("casegen")[saved["case_id"]], None).answers)
    assert len(scored) == n * len(seen) and all(b() < 0 for b in client.beliefs)
    for k, prefix in enumerate(seen):           # each reply's requests: its own sequence, then the answer
        assert all(ids[:len(prefix)] == prefix and i > len(prefix) for ids, i in scored[k * n:(k + 1) * n])
    assert all(sum(client.mask[s:e]) == e - s for s, e in client.spans)
    assert sum(e - s for s, e in client.spans) == sum(client.mask)
    assert 1 <= submit_turn(ep2) <= len(client.spans)


def _credit(beliefs, spans):
    return {"beliefs": beliefs, "spans": spans, "scored": len(spans)}


def test_turn_terms_telescope_and_never_flip_the_outcome():
    import random
    from rca_agent.rl.train import RHO, turn_scores, turn_terms
    rnd = random.Random(0)
    for _ in range(2000):
        n = rnd.randint(1, 20)
        b = [rnd.gauss(-8, 3) for _ in range(n + 1)]
        assert abs(sum(turn_scores(b, n)) - (b[-1] - b[0])) < 1e-9          # raw differences telescope
        a = rnd.choice([0.0, rnd.uniform(-0.6, 0.6)])
        free = turn_terms(a, b, n, 0.05, float("inf"))
        if a == 0:
            assert abs(sum(free)) < 1e-9                                       # centring: a rollout's terms sum to 0
        cap = 0.17
        for x in turn_terms(a, b, n, 0.05, cap):
            assert abs(x) <= max(cap, RHO * abs(a)) + 1e-12
            if a != 0:
                assert (a + x) * a > 0                                         # the sign of A is kept


def test_weight_zero_is_plain_dr_grpo(monkeypatch):
    """W = 0: the advantages are veRL's Dr. GRPO ones bit for bit, and the trainer does not touch them."""
    import torch
    from verl.trainer.ppo import core_algos
    from rca_agent.rl import train as TC
    torch.manual_seed(0)
    scores = torch.tensor([1.0, 0.5, 0.0, 0.75, 0.25, 0.25])
    mask = (torch.rand(6, 40) > 0.3).long()
    rewards = torch.zeros(6, 40)
    rewards[:, -1] = scores
    index = __import__("numpy").array(["a", "a", "a", "b", "b", "b"], dtype=object)
    adv, _ = core_algos.compute_grpo_outcome_advantage(rewards, mask, index, norm_adv_by_std_in_grpo=False)
    credits = [_credit([-9.0, -7.0, -8.0, -3.0], [(0, 8), (10, 20), (22, 30)])] * 6
    same, stats = TC.add_turn_terms(adv, mask, credits, 0.0, 0.17)
    assert torch.equal(same, adv) and stats["turn_credit/term_abs_mean"] == 0
    moved, _ = TC.add_turn_terms(adv, mask, credits, 0.05, 0.17)
    assert not torch.equal(moved, adv) and torch.equal(moved * (1 - mask), adv * (1 - mask))
    assert torch.equal(moved[:, 30:], adv[:, 30:])                             # the submitting turn: outcome only

    class Fake(TC.TurnCreditTrainer):
        def __init__(self):
            from omegaconf import OmegaConf
            self.config = OmegaConf.create({"algorithm": {"turn_credit": {"weight": 0.0, "cap": 0.17}}})
    calls = []
    monkeypatch.setattr(TC.PPOTrainerSync, "_compute_advantage", lambda self, batch, metrics: calls.append(batch) or batch)
    monkeypatch.setattr(TC.tq, "kv_batch_get", lambda **kw: pytest.fail("W = 0 must not read the batch again"))
    assert Fake()._compute_advantage("batch", {}) == "batch" and calls == ["batch"]
