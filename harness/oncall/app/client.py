"""The Router's model client: DeepSeek's OpenAI-compatible chat API over plain HTTP, as rca_agent's ChatClient
(agent/loop.py), with one difference for a component that must fall back rather than wait: one try per call, with a
60 s timeout. The Engine retries a failed effect and then falls back (core/effects.py, core/engine._gave_up); the
agent's client retries four times with a 300 s timeout each, so behind it a hung API would hold an alert batch for
over an hour before the fallback opened its Ticket. Thinking is on; in thinking mode DeepSeek ignores `temperature`,
so the Router's judgements are not reproducible run to run.
"""
import os

import requests


class RouterClient:
    def __init__(self, model="deepseek-flash", timeout=60, base_url="https://api.deepseek.com", api_key=None):
        self.model, self.timeout, self.base_url = model, timeout, base_url.rstrip("/")
        self.api_key = api_key or os.environ["DEEPSEEK_API_KEY"]

    def chat(self, messages, tools=None):
        body = {"model": self.model, "messages": messages, "thinking": {"type": "enabled"}}
        if tools:
            body["tools"] = tools
        r = requests.post(f"{self.base_url}/chat/completions", json=body, timeout=self.timeout,
                          headers={"Authorization": f"Bearer {self.api_key}", "Accept-Encoding": "identity"})
        if r.status_code == 200 and ((j := r.json()).get("choices") or [{}])[0].get("message"):
            return j
        raise RuntimeError(f"router API {r.status_code}: {r.text[:200]}")
