"""The agent loop (ReAct): call the model, run the tool calls it makes, append the results, repeat until it submits;
then, if the dataset has a fault-type vocabulary, one more turn maps the diagnosis to it.

The conversation is a standard multi-turn tool-calling transcript (system, user, assistant with tool_calls, tool
results), saved as is together with usage and timings, so it can later become SFT data without reformatting.
"""
import json
import os
import time
from datetime import datetime, timezone

import requests

from . import prompts
from .tools import TOOL_SCHEMAS, Context, call_tool, label_schema

MAX_TOOL_CALLS = 30          # the model uses whatever budget it gets: 15 cut hard cases short, and with 20 most
                             # evaluation questions ran out; 30 calls still fit the context (scripts/serve_qwen.sh)
EXTRA_PER_FAULT = 10         # more for each further failure the question states: two-fault cases ran out twice as
                             # often with the same 20
MAX_NUDGES = 2
MAX_FORCED = 2               # submit-only turns once the tool calls run out


class ChatClient:
    """Minimal OpenAI-compatible chat client (plain HTTP; the SDK's transport broke in our environment)."""

    def __init__(self, model="deepseek-flash", base_url="https://api.deepseek.com", api_key=None, timeout=300,
                 thinking=True):
        self.model, self.base_url, self.timeout = model, base_url.rstrip("/"), timeout
        self.api_key = api_key or os.environ["DEEPSEEK_API_KEY"]
        # DeepSeek's hidden "thinking" stays on: the teacher solves more of the hard cases with it, and its visible
        # notes still say what each step found and what it checks next, as the prompt asks. Only that visible text
        # and the tool calls become training data (sft/build_dataset.py); the hidden reasoning never does.
        self.thinking = thinking

    def chat(self, messages, tools=None, retries=4):
        body = {"model": self.model, "messages": messages,
                "thinking": {"type": "enabled" if self.thinking else "disabled"}}
        if tools:
            body["tools"] = tools
        for attempt in range(retries):
            try:
                r = requests.post(f"{self.base_url}/chat/completions", json=body, timeout=self.timeout,
                                  headers={"Authorization": f"Bearer {self.api_key}", "Accept-Encoding": "identity"})
                if r.status_code == 200 and ((j := r.json()).get("choices") or [{}])[0].get("message"):
                    return j
                if r.status_code in (200, 429, 500, 502, 503, 504):    # 200 without a message: retried as well
                    time.sleep(2 ** attempt * 3)
                    continue
                raise RuntimeError(f"API error {r.status_code}: {r.text[:300]}")
            except requests.RequestException:
                if attempt == retries - 1:
                    raise
                time.sleep(2 ** attempt * 3)
        raise RuntimeError("API kept failing")


def budget(case):
    """Tool calls for a question: MAX_TOOL_CALLS, and EXTRA_PER_FAULT more for each further failure it states
    (case.meta["n_faults"], question side)."""
    return MAX_TOOL_CALLS + EXTRA_PER_FAULT * (max(1, case.meta.get("n_faults") or 1) - 1)


def run_episode(view, client, max_tool_calls=None):
    max_tool_calls = max_tool_calls or budget(view.case)
    ctx = Context(view)
    tools = [{"type": "function", "function": s} for s in TOOL_SCHEMAS]
    messages = [{"role": "system", "content": prompts.system_prompt()},
                {"role": "user", "content": prompts.question_message(view, ctx)}]
    submit_only = [t for t in tools if t["function"]["name"] == "submit_answer"]
    usage, log = [], []
    t_start = time.time()
    try:
        end_reason = _loop(ctx, client, messages, tools, submit_only, max_tool_calls, usage, log)
        types = view.case.meta.get("fault_types")
        if types and ctx.answer is not None:
            _label(ctx, client, messages, types, usage, log, view.case.meta.get("fault_type_descriptions"))
    except Exception as e:  # noqa: BLE001 - keep what we have; the transcript shows where it stopped
        end_reason = f"error: {type(e).__name__}: {str(e)[:300]}"
    return {"case_id": view.case.case_id, "dataset": view.case.dataset, "split": view.case.split,
            "model": client.model, "thinking": client.thinking, "max_tool_calls": max_tool_calls,
            "created_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "end_reason": end_reason, "answer": ctx.answer,
            "tool_calls": sum(1 for x in log if x.get("phase") != "label"), "turns": len(usage),
            "seconds": round(time.time() - t_start, 1), "usage": usage, "tool_log": log, "messages": messages}


def _label(ctx, client, messages, types, usage, log, descriptions=None):
    """After submit_answer: one turn in which the only tool maps the diagnosis to the dataset's fault types."""
    messages.append({"role": "user", "content": prompts.label_message(types, descriptions)})
    for _ in range(2):
        t = time.time()
        resp = client.chat(messages, tools=[{"type": "function", "function": label_schema(types)}])
        msg = resp["choices"][0]["message"]
        usage.append({**resp.get("usage", {}), "seconds": round(time.time() - t, 2), "phase": "label"})
        assistant = {"role": "assistant", "content": msg.get("content") or ""}
        if msg.get("tool_calls"):
            assistant["tool_calls"] = [{"id": c["id"], "type": "function",
                                        "function": {"name": c["function"]["name"], "arguments": c["function"]["arguments"]}}
                                       for c in msg["tool_calls"]]
        messages.append(assistant)
        for c in assistant.get("tool_calls", []):
            out = call_tool(ctx, c["function"]["name"], c["function"]["arguments"])
            log.append({"call": None, "turn": len(usage), "tool": c["function"]["name"], "arguments": c["function"]["arguments"],
                        "chars": len(out), "seconds": 0, "error": out.startswith("ERROR"), "phase": "label"})
            messages.append({"role": "tool", "tool_call_id": c["id"], "content": out})
        if "labels" in ctx.answer:
            return


def relabel(ep, view, client):
    """A saved episode with its labelling turn done again with the case's current fault types and descriptions. The
    turn comes after submit_answer, so nothing before it changes: the episode reads as if collected with the current
    vocabulary. Returns the new episode; one without an answer or a vocabulary comes back unchanged."""
    types = view.case.meta.get("fault_types")
    if not types or not ep.get("answer"):
        return ep
    head = prompts.LABEL_MESSAGE.split("\n")[0]
    cut = next((i for i, m in enumerate(ep["messages"]) if m["role"] == "user" and m["content"].startswith(head)),
               len(ep["messages"]))
    messages = ep["messages"][:cut]
    ctx = Context(view)
    ctx.answer = {k: v for k, v in ep["answer"].items() if k != "labels"}
    usage = [u for u in ep["usage"] if u.get("phase") != "label"]
    log = [x for x in ep["tool_log"] if x.get("phase") != "label"]
    _label(ctx, client, messages, types, usage, log, view.case.meta.get("fault_type_descriptions"))
    return {**ep, "answer": ctx.answer, "messages": messages, "usage": usage, "tool_log": log,
            "turns": len(usage), "relabelled_utc": datetime.now(timezone.utc).isoformat(timespec="seconds")}


ANSWER_TOOLS = ("submit_answer", "choose_fault_type")


def _call_key(name, arguments):
    """A tool call with the same arguments however they are spelled (key order, spacing). The tools are
    deterministic, so a repeat would return the same text again."""
    try:
        args = json.loads(arguments) if isinstance(arguments, str) else arguments
        return name, json.dumps(args, sort_keys=True, ensure_ascii=False)
    except (ValueError, TypeError):
        return name, str(arguments)


def _loop(ctx, client, messages, tools, submit_only, max_tool_calls, usage, log, calls=0, own_tool=None, ended=None,
          limit_message=None, nudge_message=None):
    """Model turns until an answer is submitted. `calls` counts tool calls already in `messages` (a continued
    trajectory, see sft/collect_teacher.run_with_feedback).

    A caller with tools of its own (for example an on-call assistant that also reads incident records and messages a
    person) runs on this same loop: `own_tool(name, arguments)` runs those and returns None for the
    tools here; `ended(assistant)`, asked after each model message and its tool calls, names how the run ended
    other than by an answer, or None; `limit_message` is said instead of STEP_LIMIT_MESSAGE when the calls run out,
    and `nudge_message` instead of NO_TOOL_MESSAGE after a message with no tool call. Without them nothing changes."""
    nudges = forced = 0
    seen = {_call_key(x["tool"], x["arguments"]): x["call"] for x in log if x.get("phase") != "label"}
    while True:
        force = calls >= max_tool_calls
        # rejecting the last forced submission over its form (a name outside the listed candidates, a malformed trace)
        # would lose the whole answer, more than the check is there to prevent
        ctx.last_chance = force and forced + 1 >= MAX_FORCED
        if force:   # out of tool calls: only submit_answer is offered from now on
            messages.append({"role": "user", "content": (limit_message or prompts.STEP_LIMIT_MESSAGE).format(
                max_tool_calls=max_tool_calls)})
        t = time.time()
        resp = client.chat(messages, tools=submit_only if force else tools)
        msg = resp["choices"][0]["message"]
        usage.append({**resp.get("usage", {}), "seconds": round(time.time() - t, 2)})
        assistant = {"role": "assistant", "content": msg.get("content") or ""}
        if msg.get("reasoning_content"):      # thinking mode: must be sent back on later turns
            assistant["reasoning_content"] = msg["reasoning_content"]
        if msg.get("tool_calls"):
            assistant["tool_calls"] = [{"id": c["id"], "type": "function",
                                        "function": {"name": c["function"]["name"], "arguments": c["function"]["arguments"]}}
                                       for c in msg["tool_calls"]]
        messages.append(assistant)
        if not msg.get("tool_calls"):
            if ended and (why := ended(assistant)):
                return why
            if nudges >= MAX_NUDGES or force:
                return "no_answer"
            nudges += 1
            messages.append({"role": "user", "content": nudge_message or prompts.NO_TOOL_MESSAGE})
            continue
        for c in assistant["tool_calls"]:
            name, args = c["function"]["name"], c["function"]["arguments"]
            t = time.time()
            calls += 1
            key = _call_key(name, args)
            repeat = seen.get(key) if name not in ANSWER_TOOLS else None
            if repeat:
                out = prompts.REPEAT_MESSAGE.format(call=repeat)
            else:
                out = own_tool(name, args) if own_tool else None
                if out is None:
                    out = call_tool(ctx, name, args)
                seen.setdefault(key, calls)
            if name != "submit_answer":
                out += prompts.budget_note(calls, max_tool_calls)
            log.append({"call": calls, "turn": len(usage), "tool": name, "arguments": args, "chars": len(out),
                        "seconds": round(time.time() - t, 2), "error": out.startswith("ERROR"),
                        **({"repeat_of": repeat} if repeat else {})})
            messages.append({"role": "tool", "tool_call_id": c["id"], "content": out})
        if ended and (why := ended(assistant)):
            return why
        if ctx.answer is not None:
            return "submitted"
        forced += force
        if forced >= MAX_FORCED:     # a forced submission the tool rejected gets one more try
            return "forced_but_not_submitted"

