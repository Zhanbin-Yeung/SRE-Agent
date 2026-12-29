"""The Router Session: the main Session of the prototype (docs/003, 004), one model with one system prompt
(prompts/shared.md with the admission, replies, record and dispatch sections; the Policy section last, regenerated
from the Policy on every request, as docs/004 has it) asked two kinds of things.

A judgement (`ask`: admission, replies, record) is the system prompt and one card, nothing else: the card is built
from the Store as things are now (app/prompts.py), so an earlier card adds nothing to it, and the answer is one
JSON object. The decisions it leads to are in the Store; the request is kept in `model_call` for audit.

A person's message (`converse`) is a chat: the system prompt, the chat window so far (what the person wrote and
what the harness sent them, each with its time; app/dispatch.py builds it from the inbox and the outbox), what
they just wrote and a card with the open and recent Tickets. The Router may call tools (app/lookups.py: facts from
the Store; app/dispatch.py: the actions a person can ask for) until it answers in plain text, which is what the
person reads. Only the chat window carries over to the next message: the card, the tool calls and their results
are this request's own (what an action did is on its Ticket, a lookup can be run again).

Why no running conversation for the judgements: the Router's state lives in the Store, and over the stream
replays the turns a conversation kept never helped a judgement (admission with none: the same decisions at half
the prompt tokens), while a long run of "ignored as known noise" turns once made it stretch that rule. The order
of every request (the system prompt the same for all, then what only grows, then what is new) keeps the model's
prefix cache: a judgement's prefix is the system prompt, a chat's the chat window up to the last message.
"""
import json
from pathlib import Path

from .prompts import PROMPTS, parse_json

SECTIONS = ("shared", "admission", "replies", "record", "dispatch")


class Unreadable(Exception):
    """The Router answered without what the decision needs: retried like a failed call, then the fallback
    (core/engine._gave_up), never read as a decision (an unreadable admission is not an `ignore`)."""
MAX_TOOL_ROUNDS = 6     # tool rounds in one chat request before the Router must answer


class RouterSession:
    def __init__(self, client, store, policy):
        self.client, self.store, self.policy = client, store, policy
        self.sections = "\n\n".join((PROMPTS / f"{name}.md").read_text().strip() for name in SECTIONS)

    def _system(self):
        rules = "\n".join(f"- {rule_id}: {statement}" for rule_id, statement in self.policy.rules)
        return (f"{self.sections}\n\n## Policy\nAccept mode {self.policy.accept}. "
                f"Enabled rules:\n{rules}")

    def ask(self, kind, card, ticket_id="", at_ms=None):
        """A judgement on one card; the answer as a dict ({} when it was not JSON)."""
        messages = [{"role": "system", "content": self._system()},
                    {"role": "user", "content": json.dumps({"ask": kind} | card, ensure_ascii=False)}]
        response = self.client.chat(messages)
        text = response["choices"][0]["message"].get("content") or ""
        try:
            answer = parse_json(text)
        except json.JSONDecodeError:
            answer = {}
        self.store.insert("model_call", {"at": at_ms, "kind": kind, "ticket_id": ticket_id, "card": card,
                                         "answer": answer, "raw": text, "usage": response.get("usage", {})})
        return answer

    def converse(self, chat, said, card, tools, run_tool, at_ms=None):
        """A person's messages: (the text to send them, the tool calls with their results). `chat` is the window
        so far as messages, `said` what they just wrote, each line as the window will show it from now on."""
        messages = [{"role": "system", "content": self._system()}, *chat,
                    *({"role": "user", "content": s} for s in said),
                    {"role": "user", "content": json.dumps({"ask": "dispatch"} | card, ensure_ascii=False)}]
        exchange, calls, usage, text = [], [], [], ""
        for round in range(MAX_TOOL_ROUNDS + 1):
            last = round == MAX_TOOL_ROUNDS                           # the last round answers without tools
            response = self.client.chat(messages + exchange, tools=None if last else tools)
            msg = response["choices"][0]["message"]
            usage.append(response.get("usage", {}))
            assistant = {"role": "assistant", "content": msg.get("content") or ""}
            if msg.get("reasoning_content"):          # thinking mode: sent back within the request's tool rounds
                assistant["reasoning_content"] = msg["reasoning_content"]
            requested = msg.get("tool_calls") or []
            if not requested or last:
                text = assistant["content"]
                break
            assistant["tool_calls"] = [{"id": c["id"], "type": "function",
                                        "function": {"name": c["function"]["name"],
                                                     "arguments": c["function"]["arguments"]}} for c in requested]
            exchange.append(assistant)
            for c in requested:
                name = c["function"]["name"]
                try:
                    args = json.loads(c["function"]["arguments"] or "{}")
                except json.JSONDecodeError:
                    args = {}
                result = run_tool(name, args)
                calls.append({"name": name, "args": args, "result": result})
                exchange.append({"role": "tool", "tool_call_id": c["id"],
                                 "content": json.dumps(result, ensure_ascii=False)})
        self.store.insert("model_call", {"at": at_ms, "kind": "dispatch", "ticket_id": "", "said": said,
                                         "card": card, "chat_messages": len(chat), "tools": calls,
                                         "answer": {"text": text}, "raw": text,
                                         "usage": usage[-1] if usage else {}, "usage_all": usage})
        return text.strip(), calls


def dump_calls(store, path):
    """The Store's model calls as JSON lines, one per call (for reading results without the database)."""
    with open(Path(path), "w") as f:
        for _, d in store.rows("model_call"):
            f.write(json.dumps(d, ensure_ascii=False) + "\n")
