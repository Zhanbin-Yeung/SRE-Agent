"""The Store's interface, its in-memory implementation and how the domain objects are written as documents.

The prototype keeps everything in one SQLite database (docs/007-architecture.md, Persistence): a table per kind of
record, each row a JSON document plus the few columns a pass filters on. The Engine reads its working set from the
Store when it starts and writes every change back, so a restart finds the Tickets, Decisions and the stored
work exactly as they were. `MemoryStore` has the same interface for tests (the prototype's MemoryRepositories);
`app/store.py` is the SQLite one.

Tables (names as in the prototype; `model_call`, `incident`, `inbox` and `feedback` are ours):
    trigger       every Trigger the Engine received, by id
    disposition   where each Trigger went: the Gate's outcome, the Decision, the Tickets it reached
    ticket        Tickets with their Mandate, alerts, Assignments and Reports; columns `open` and `active`
    decision      Decisions, in order
    effect        stored work: what to do after a decision, done afterwards (core/effects.py)
    outbox        each message sent to a person, by receipt id, so none is sent twice; what the chat window shows
    kv            everything else by key: the clock, each Source's read position, the Gate's learnt noise
    model_call    the Router's calls with their cards and answers, for audit
    incident      the record a Ticket leaves when it ends (app/incidents.py)
    inbox         a person's messages as the chat window received them, until the chat Source takes them
    feedback      a person's judgement that a Ticket was a false alarm, for whoever edits the Policy (app/ledger.py)
    experience    the session worker's lessons from ended incidents, active or retired (app/experience.py)
"""
from dataclasses import asdict
from contextlib import contextmanager

from .model import Assignment, Mandate, Report, Ticket, Trigger

TABLES = {"trigger": ("at", "lane"), "disposition": (), "ticket": ("open", "active"),
          "decision": ("at",), "effect": ("kind", "due_ms", "done"), "outbox": ("ticket_id", "status"),
          "kv": (), "model_call": ("at",), "incident": ("event_id", "ended_ms"),
          "inbox": ("taken",), "feedback": ("ticket_id",), "experience": ("status",)}
AUTO_ID = {"decision", "effect", "model_call", "inbox", "feedback"}      # rows the Store numbers itself


class MemoryStore:
    def __init__(self):
        self.tables = {t: {} for t in TABLES}
        self.next_id = {t: 1 for t in AUTO_ID}

    def put(self, table, id, doc):
        self.tables[table][id] = dict(doc)

    def insert(self, table, doc):
        id = self.next_id[table]
        self.next_id[table] = id + 1
        self.tables[table][id] = dict(doc)
        return id

    def get(self, table, id):
        doc = self.tables[table].get(id)
        return dict(doc) if doc is not None else None

    def rows(self, table, **where):
        """(id, doc) in id order, for the rows whose indexed columns equal `where`."""
        return [(id, dict(doc)) for id, doc in self.tables[table].items()
                if all(doc.get(k) == v for k, v in where.items())]

    def kv_get(self, key, default=None):
        row = self.tables["kv"].get(key)
        return row["value"] if row is not None else default

    def kv_set(self, key, value):
        self.tables["kv"][key] = {"value": value}

    @contextmanager
    def transaction(self):
        yield

    def close(self):
        pass


# -- documents ---------------------------------------------------------------------------------------------------------

def trigger_doc(t: Trigger):
    return asdict(t)


def trigger_of(d):
    return Trigger(**{k: d[k] for k in Trigger.__dataclass_fields__ if k in d})


def ticket_doc(t: Ticket):
    d = asdict(t)
    d["mandate"] = asdict(t.mandate)
    d["recovered_ms"] = sorted([*a, ms] for a, ms in t.recovered_ms.items())
    d["window"] = list(t.window)
    d["open"] = int(t.state == "open")
    d["active"] = int(t.state == "open" and t.running)
    return d


def ticket_of(d):
    m = d["mandate"]
    mandate = Mandate(m["strength"], m["rule_id"], tuple(m["trigger_ids"]))
    assignments = []
    for a in d["assignments"]:
        report = Report(**a["report"]) if a["report"] is not None else None
        assignments.append(Assignment(a["number"], a["dispatched_ms"], a["inputs"], report, a["ended_ms"],
                                      a.get("worker", "local"), a.get("task", "diagnose"), a.get("messages", 0),
                                      a.get("entry", "")))
    return Ticket(id=d["id"], mandate=mandate, opened_ms=d["opened_ms"],
                  event_id=d.get("event_id", ""), alerts=[trigger_of(a) for a in d["alerts"]],
                  recovered_ms={(r, e): ms for r, e, ms in d["recovered_ms"]}, request=d.get("request", ""),
                  window=tuple(d.get("window", ())), inputs=[trigger_of(a) for a in d.get("inputs", [])],
                  assignments=assignments, state=d["state"], ended_ms=d["ended_ms"],
                  end_reason=d.get("end_reason", ""), messages=[dict(m) for m in d["messages"]],
                  proposal=dict(d.get("proposal", {})), withdrawn=[dict(p) for p in d.get("withdrawn", [])],
                  actions=[dict(a) for a in d.get("actions", [])], handler=d.get("handler", ""),
                  asks=[dict(a) for a in d.get("asks", [])], conclusion=dict(d.get("conclusion", {})),
                  dissent=dict(d.get("dissent", {})), replaced=[dict(c) for c in d.get("replaced", [])],
                  related=dict(d.get("related", {})), expect=dict(d.get("expect", {})))
