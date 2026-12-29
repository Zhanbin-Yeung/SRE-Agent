"""OpenAI-compatible client for the student served locally by vLLM (scripts/serve_qwen.sh): evaluation runs it as the
agent; RL's token client (rl/rollout.py) repairs arguments the same way. Thinking stays off (the agent writes short visible reasoning); sampling defaults to Qwen's
non-thinking recommendation.

vLLM's Qwen tool parser returns a list or object parameter as a string when it cannot parse the model's XML value;
the client parses such strings back (normalize_arguments), otherwise submissions fail on the evidence list.
"""
import json
import time

import requests

from .loop import ChatClient
from .tools import TOOL_SCHEMAS


class StudentClient(ChatClient):
    """OpenAI-compatible client for the local vLLM server. Thinking stays off (the agent writes short visible
    reasoning); sampling follows Qwen's non-thinking recommendation."""

    def __init__(self, model="qwen3.5-9b", base_url="http://127.0.0.1:8001/v1", timeout=600,
                 temperature=0.7, top_p=0.8, top_k=20, max_tokens=2048):
        super().__init__(model=model, base_url=base_url, api_key="none", timeout=timeout, thinking=False)
        self.sampling = {"temperature": temperature, "top_p": top_p, "top_k": top_k, "max_tokens": max_tokens}

    def chat(self, messages, tools=None, retries=4):
        body = {"model": self.model, "messages": messages, **self.sampling,
                "chat_template_kwargs": {"enable_thinking": False}}
        if tools:
            body["tools"] = tools
        for attempt in range(retries):
            try:
                r = requests.post(f"{self.base_url}/chat/completions", json=body, timeout=self.timeout)
                if r.status_code == 200:
                    return normalize_arguments(r.json())
                if r.status_code in (429, 500, 502, 503, 504):
                    time.sleep(2 ** attempt * 3)
                    continue
                raise RuntimeError(f"API error {r.status_code}: {r.text[:300]}")
            except requests.RequestException:
                if attempt == retries - 1:
                    raise
                time.sleep(2 ** attempt * 3)
        raise RuntimeError("API kept failing")


# parameter name -> (type, type of the items when it is an array), per tool, from the schemas the model sees
_PARAM_TYPES = {sch["name"]: {k: (v.get("type"), (v.get("items") or {}).get("type"))
                              for k, v in sch.get("parameters", {}).get("properties", {}).items()}
                for sch in TOOL_SCHEMAS}


def _parse_listish(v, items_type=None):
    """A JSON list/object written as a string; falls back to splitting a bracketed list of quoted strings whose
    JSON is slightly broken (an unescaped quote or newline inside an item). List items are coerced to items_type
    when it is "string" (a dict item becomes its JSON) and left as parsed otherwise."""
    import ast
    import re
    t = v.strip()
    out = None
    for loader in (json.loads, ast.literal_eval):
        try:
            out = loader(t)
            break
        except (ValueError, SyntaxError):
            continue
    if out is None and t.startswith("[") and t.endswith("]"):
        inner = t[1:-1].strip()
        if inner.startswith(("\"", "'")) and inner.endswith(("\"", "'")):
            items = re.split(r"[\"']\s*,\s*[\"']", inner[1:-1])
            out = [i.replace("\\n", " ").strip() for i in items if i.strip()]
    if isinstance(out, tuple):
        out = list(out)
    while isinstance(out, list) and len(out) == 1 and isinstance(out[0], (list, tuple)):
        out = list(out[0])                       # "[...]," parses as a one-element tuple around the list
    if isinstance(out, list) and items_type == "string":
        out = [x if isinstance(x, str) else json.dumps(x, ensure_ascii=False) for x in out]
    return out if isinstance(out, (list, dict)) else None


def normalize_arguments(resp):
    """vLLM's Qwen tool-call parser returns a parameter as a plain string when it cannot parse the model's XML value;
    for list/object parameters (submit_answer's evidence, root_causes) that string is usually valid JSON. Parse it, so
    the tools see the type the schema declares. The teacher (DeepSeek, JSON tool calls) never needs this."""
    for choice in resp.get("choices", []):
        for c in choice.get("message", {}).get("tool_calls", []) or []:
            fn = c["function"]
            types = _PARAM_TYPES.get(fn["name"])
            if not types:
                continue
            try:
                args = json.loads(fn["arguments"])
            except (json.JSONDecodeError, TypeError):
                continue
            changed = False
            for k, v in list(args.items()):
                typ, items_type = types.get(k, (None, None))
                if typ in ("array", "object") and isinstance(v, str):
                    parsed = _parse_listish(v, items_type)
                    if parsed is not None:
                        args[k], changed = parsed, True
            if changed:
                fn["arguments"] = json.dumps(args, ensure_ascii=False)
    return resp

