"""A rollout: one episode of agent/loop.py on a training case, exactly as in evaluation, with the policy answering
through a token-level client; registered with veRL as the agent loop "rca_agent" (configs/rl_agent_loop.yaml).

The client (TokenClient) keeps the episode as one token sequence, exactly what the model read, with the mask of the
tokens it wrote. For every model turn it renders the conversation as `vllm serve` does (the project's chat template,
thinking off, scripts/serve_qwen.sh), appends what the rendering adds after the model's last reply (tool results, the
loop's notes; mask 0), samples the reply (mask 1) and parses it as evaluation does (vLLM's qwen3_coder tool parser,
then StudentClient's argument repair). Evaluation re-renders the parsed messages every turn; here the model reads its
replies as generated. The two agree when a parsed reply renders back to its own text (tests/test_rl.py checks it on
the SFT student's episodes); a reply that does not is counted in `mismatches`. Every turn lists all tools and the
labelling tool, as the SFT data did; the loop still enforces what each turn allows.

The belief (for the turn-level credit, rl/train.py): before every reply, log P(the true answer | the conversation so
far) under the policy, read as the probability of the start of a submit_answer call with the true component and a
reason that opens with the true type in words:

    <tool_call>\\n<function=submit_answer>\\n<parameter=root_causes>\\n[{"component": "|cart", "reason": "pod failure|

Only the part between the bars is scored, so the belief does not rise merely because the agent is ready to submit,
nor with how it would go on phrasing the reason. With several true answers (two components, two type names, two root
causes) it is the log of their summed probability. It is read in separate requests to the rollout's vLLM server:
nothing of the true answer enters the sequence the policy continues from or is trained on.

Each finished rollout is saved, as an evaluation trajectory plus its reward and sequence statistics, to
<trainer.default_local_dir>/rollouts/step<k>/ (sampled by the policy after k updates; val_step<k> for veRL's
validation rows). A rollout that outgrew the sequence length (ContextFull) is not trained on (its mask is all 0), but
its reward still counts in its group's mean.
"""
import asyncio
import itertools
import json
import math
import re
import threading
import time
import uuid
from functools import cache
from pathlib import Path

from verl.experimental.agent_loop.agent_loop import AgentLoopBase, AgentLoopMetrics, AgentLoopOutput
from vllm.entrypoints.openai.chat_completion.protocol import ChatCompletionRequest
from vllm.tool_parsers import ToolParserManager

from .. import answers, data, rubric
from ..agent.loop import run_episode
from ..agent.tools import TOOL_SCHEMAS, label_schema
from ..agent.vllm_client import normalize_arguments
from ..sft.train import tokenizer
from .reward import faulty_end, reward

MAX_REPLY_TOKENS = 2048          # per turn, as StudentClient
END = "<|im_end|>"
ANSWER_HEAD = '<tool_call>\n<function=submit_answer>\n<parameter=root_causes>\n[{"component": "'


# ---- the token-level client

class ContextFull(RuntimeError):
    """The next reply would not fit in the sequence length that is trained on."""


def all_tools(case):
    types = case.meta.get("fault_types")
    schemas = TOOL_SCHEMAS + ([label_schema(types)] if types else [])
    return [{"type": "function", "function": s} for s in schemas]


def as_served(messages):
    """The messages as vLLM's chat endpoint hands them to the template: tool-call arguments parsed into objects."""
    out = []
    for m in messages:
        x = {"role": m["role"], "content": m.get("content") or ""}
        if m.get("tool_calls"):
            x["tool_calls"] = [{"id": c["id"], "type": "function",
                                "function": {"name": c["function"]["name"],
                                             "arguments": json.loads(c["function"]["arguments"])}}
                               for c in m["tool_calls"]]
        if m["role"] == "tool":
            x["tool_call_id"] = m["tool_call_id"]
        out.append(x)
    return out


class TokenClient:
    """One episode's chat client. `generate(token_ids, max_tokens) -> (token_ids, log_probs)` samples from the policy;
    `max_len` is the longest sequence that is trained on; `belief` (a Belief) is read before every reply.

    After the episode: `prompt_ids` (the first prompt), `ids`, `mask` and `logprobs` (everything after it), `spans`
    (each reply's [start, end) in `ids`), `beliefs` (functions that wait for each reply's belief), `full` (stopped at
    max_len), `mismatches` and `truncated` (replies cut at MAX_REPLY_TOKENS)."""
    model, thinking = "policy", False          # recorded by run_episode

    def __init__(self, case, tok, generate, max_len, belief=None):
        self.tok, self.generate, self.max_len, self.belief = tok, generate, max_len, belief
        self.tools = all_tools(case)
        self.parser = ToolParserManager.get_tool_parser("qwen3_coder")(tok)   # keeps state: one per episode
        self.request = ChatCompletionRequest(model=self.model, messages=[], tools=self.tools)   # the parser reads it
        self.end = tok.convert_tokens_to_ids(END)
        self.prompt_ids = None
        self.ids, self.mask, self.logprobs, self.spans, self.beliefs = [], [], [], [], []
        self.full = False
        self.mismatches = self.truncated = 0

    def render(self, messages, generation=True):
        return self.tok.apply_chat_template(as_served(messages), tools=self.tools, tokenize=False,
                                            add_generation_prompt=generation, enable_thinking=False)

    def encode(self, text):
        return self.tok.encode(text, add_special_tokens=False)

    def chat(self, messages, tools=None):
        """The next reply, in the form `vllm serve` returns it."""
        if self.prompt_ids is None:
            self.prompt_ids = self.encode(self.render(messages))
        else:
            self._append_context(messages)
        sequence = self.prompt_ids + self.ids
        if len(sequence) + MAX_REPLY_TOKENS > self.max_len:
            self.full = True
            raise ContextFull(f"{len(sequence)} tokens")
        reply, logprobs = self.generate(sequence, MAX_REPLY_TOKENS)
        if self.belief is not None:            # after sampling: the sequence is now in vLLM's prefix cache
            self.beliefs.append(self.belief(sequence))
        self.spans.append((len(self.ids), len(self.ids) + len(reply)))
        self._append(reply, 1, logprobs)
        self.truncated += reply[-1] != self.end
        return normalize_arguments({"choices": [{"message": self._parse(reply)}],
                                    "usage": {"prompt_tokens": len(sequence), "completion_tokens": len(reply)}})

    def _append(self, ids, mask, logprobs=None):
        self.ids += ids
        self.mask += [mask] * len(ids)
        self.logprobs += logprobs or [0.0] * len(ids)

    def _append_context(self, messages):
        """Append what the rendering adds after the model's last reply; count that reply as a mismatch when it
        renders back to other text than the tokens it was generated as."""
        last = max(i for i, m in enumerate(messages) if m["role"] == "assistant")
        upto = self.render(messages[:last + 1], generation=False)
        upto = upto[:upto.rindex(END) + len(END)]          # through the last reply's end marker
        if self.ids[-1] != self.end:                       # a reply cut at MAX_REPLY_TOKENS: the template closes it
            self._append([self.end], 0)
        self.mismatches += self.tok.decode(self.prompt_ids + self.ids) != upto
        self._append(self.encode(self.render(messages)[len(upto):]), 0)

    def _parse(self, reply):
        text = self.tok.decode(reply, skip_special_tokens=True)
        parsed = self.parser.extract_tool_calls(text, self.request)
        if not parsed.tools_called:
            return {"content": text}
        return {"content": parsed.content,
                "tool_calls": [{"id": f"call_{len(self.ids)}_{i}", "type": "function",
                                "function": {"name": c.function.name, "arguments": c.function.arguments}}
                               for i, c in enumerate(parsed.tool_calls)]}


# ---- the belief

def words(fault_type):
    """A type as the agent names it in a reason: podRestartFlapping -> pod restart flapping; AIOps2025's types are
    already words."""
    return re.sub(r"(?<=[a-z])(?=[A-Z0-9])|(?<=[0-9])(?=[A-Z])", " ", fault_type).lower()


def true_answers(key):
    """Every true answer as the text after ANSWER_HEAD: one per root cause, component name and true type."""
    return [f'{name}", "reason": "{words(t)}' for root in key.roots
            for name in sorted({rubric.norm(n) for n in root.names}) for t in sorted(root.types)]


class Belief:
    """The belief of one rollout. `score(ids, start)` starts reading [log P(ids[i] | ids[:i]) for i >= start] under
    the current policy and returns a future of that list, or of None when it could not be read."""

    def __init__(self, tok, key, score):
        self.score = score
        self.answers = []                 # (token ids after the conversation, index of the first scored token)
        for text in true_answers(key):
            ids = tok.encode(ANSWER_HEAD + text, add_special_tokens=False)
            ends = list(itertools.accumulate(len(tok.decode([t])) for t in ids))
            # the first token reaching past the head (it may join the opening quote and the name's first letters)
            self.answers.append((ids, next(i for i, e in enumerate(ends) if e > len(ANSWER_HEAD))))

    def __call__(self, prefix_ids):
        """Start reading log P(true answer | prefix_ids); returns a function that waits for it."""
        pending = [self.score(prefix_ids + ids, len(prefix_ids) + first) for ids, first in self.answers]

        def value():
            lps = [f.result() for f in pending]
            if any(x is None for x in lps):
                return None
            sums = [sum(x) for x in lps]
            m = max(sums)
            return m + math.log(sum(math.exp(s - m) for s in sums))
        return value


def submit_turn(ep):
    """The model turn (1-based) that submitted: the last one calling submit_answer (a rejected call is followed by
    another), or the number of turns when none did."""
    turns = [m for m in ep["messages"] if m["role"] == "assistant"]
    calls = [k for k, m in enumerate(turns, 1)
             if any(c["function"]["name"] == "submit_answer" for c in m.get("tool_calls") or [])]
    return calls[-1] if calls else len(turns)


# ---- veRL's agent loop

_tokenizer = cache(tokenizer)
_views, _views_lock = {}, threading.Lock()


def shared_view(dataset, case_id):
    """The case's data, shared by the rollouts of a case in this process: veRL hands a worker a case's N rollouts
    together, and N separate copies at the start of every step overran the container's memory. The two latest cases
    are kept."""
    with _views_lock:
        if (dataset, case_id) not in _views:
            if len(_views) >= 2:
                _views.pop(next(iter(_views)))
            view = data.dataset(dataset).load_case(case_id)
            view.reader = _Serialized(view.reader)
            _views[dataset, case_id] = view
        return _views[dataset, case_id]


class _Serialized:
    """A reader whose methods run one at a time: a reader holds one database connection (AIOps2025's DuckDB)."""

    def __init__(self, reader):
        self._reader, self._lock = reader, threading.Lock()

    def __getattr__(self, name):
        attr = getattr(self._reader, name)
        if not callable(attr):
            return attr

        def call(*args, **kwargs):
            with self._lock:
                return attr(*args, **kwargs)
        return call


class RCAAgentLoop(AgentLoopBase):
    """The episode loop and the tools are synchronous, so a rollout runs in a worker thread and hands each
    generation back to veRL's event loop."""

    async def run(self, sampling_params, **kwargs):
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(None, self._rollout, kwargs["extra_info"], sampling_params, loop)

    def _rollout(self, case, sampling_params, loop):
        t0 = time.time()
        request_id = uuid.uuid4().hex      # one per episode: veRL routes it to the same server, which keeps its prefix
        fields = {}                        # veRL's per-rollout fields (the policy versions that sampled it)

        def generate(ids, max_tokens):
            out = asyncio.run_coroutine_threadsafe(self.server_manager.generate(
                request_id=request_id, prompt_ids=ids, sampling_params={**sampling_params, "max_tokens": max_tokens}),
                loop).result()
            if not fields:                 # as veRL's own multi-turn loop: the first turn's, then the latest version
                fields.update(out.extra_fields)
            else:
                fields["max_global_steps"] = out.extra_fields["max_global_steps"]
            return out.token_ids, out.log_probs

        def score(ids, start):
            return asyncio.run_coroutine_threadsafe(self._logprobs(request_id, ids, start), loop)

        view = shared_view(case["dataset"], case["case_id"])
        belief = None
        if self.config.algorithm.get("turn_credit"):
            belief = Belief(_tokenizer(), faulty_end(case["dataset"], answers.keys(case["dataset"])[case["case_id"]]),
                            score)
        client = TokenClient(view.case, _tokenizer(), generate, belief=belief,
                             max_len=self.rollout_config.prompt_length + self.rollout_config.response_length)
        ep = run_episode(view, client)
        r, parts = reward(ep)
        credit = None
        if belief is not None:             # the turns before the submitting one, each with the belief before it
            scored = max(min(submit_turn(ep) - 1, len(client.beliefs) - 1, len(client.spans)), 0)
            beliefs = [b() for b in client.beliefs[:scored + 1]]
            credit = {"spans": client.spans[:scored], "beliefs": beliefs, "scored": scored}
            if None in beliefs:            # unreadable: the outcome advantage only
                credit.update(scored=0, failed=True)
            fields["turn_credit"] = credit
        self._save(ep, r, parts, client, case, fields["min_global_steps"], credit)
        return AgentLoopOutput(
            prompt_ids=client.prompt_ids, response_ids=client.ids,
            response_mask=[0] * len(client.mask) if client.full else client.mask,
            response_logprobs=client.logprobs, reward_score=r, num_turns=len(ep["usage"]),
            metrics=AgentLoopMetrics(generate_sequences=time.time() - t0),
            extra_fields={**fields, "reward_extra_info": parts})

    async def _logprobs(self, request_id, ids, start):
        """[log P(ids[i] | ids[:i]) for i >= start] under the current policy, or None: one request asking for the
        prompt's log-probabilities. vLLM computes none for positions its prefix cache supplied, so when the cache
        reached past `start` (another rollout of the group read the same answer) each answer token is read by
        generating it with only that token allowed, its log-probability taken before the restriction
        (logprobs_mode raw_logprobs, scripts/train_rl.sh)."""
        out = await self.server_manager.generate(
            request_id=request_id, prompt_ids=ids,
            sampling_params={"max_tokens": 1, "temperature": 1.0, "prompt_logprobs": 0, "detokenize": False,
                             "skip_reading_prefix_cache": False})
        if (out.extra_fields.get("num_cached_tokens") or 0) < start:
            lp = out.extra_fields["prompt_logprobs"]        # lp[j] = [log P(ids[j + 1] | ids[:j + 1])]
            return [lp[i - 1][0] for i in range(start, len(ids))]

        async def forced(i):
            o = await self.server_manager.generate(
                request_id=request_id, prompt_ids=ids[:i],
                sampling_params={"max_tokens": 1, "temperature": 1.0, "top_p": 1.0, "top_k": -1, "logprobs": True,
                                 "allowed_token_ids": [ids[i]], "detokenize": False})
            return o.log_probs[0] if o.token_ids == [ids[i]] else None
        lps = await asyncio.gather(*[forced(i) for i in range(start, len(ids))])
        return None if None in lps else list(lps)

    def _save(self, ep, r, parts, client, case, step, credit):
        sequence = {"tokens": len(client.prompt_ids) + len(client.ids), "trained": not client.full,
                    "mismatches": client.mismatches, "truncated_replies": client.truncated, "turn_credit": credit}
        d = Path(self.config.trainer.default_local_dir) / "rollouts" / f"{'val_step' if case.get('val') else 'step'}{step}"
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{ep['case_id']}.{uuid.uuid4().hex[:8]}.json").write_text(json.dumps(
            {**ep, "reward": r, "reward_parts": parts, "sequence": sequence}, ensure_ascii=False))
