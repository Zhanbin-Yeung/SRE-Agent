"""The chat Source: a person's messages at the local chat window (app/http.py) as Triggers.

The window writes each message to the Store's `inbox`; the Source takes the ones not yet taken whenever the Engine
asks, stamping them with the Engine's clock (the window has no clock of its own: in a paced replay the clock is
the replay's). Every message is on the chat lane and reaches the Router through Eval (the Gate's message rule,
then dispatch), never by fan-out: the window is shared by everyone and every incident, so where a message belongs
is a decision, not a subscription.

The same window is the Channel the Router's messages go to (the `outbox`), as the prototype's Feishu is both.
"""
from ..core.model import Trigger

LANE = "chat"


class ChatSource:
    def __init__(self, store):
        self.store = store
        self.event_id = "chat"

    def post(self, author, text, wall_ms):
        """The window hands in a message (any thread; the Store serialises)."""
        return self.store.insert("inbox", {"author": author, "text": text, "wall_ms": wall_ms, "taken": 0})

    def take(self, now_ms):
        """The messages that arrived since last asked, as Triggers at the clock's `now_ms`."""
        triggers = []
        for id, d in self.store.rows("inbox", taken=0):
            self.store.put("inbox", id, d | {"taken": 1, "time_ms": now_ms})
            triggers.append(Trigger(id=f"chat/{id}", lane=LANE, time_ms=now_ms, kind="message",
                                    text=d["text"], author=d["author"]))
        return triggers
