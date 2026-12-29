"""The session worker's experience: lessons from ended incidents, read when it weighs a disagreement again or
chooses an action.

Whose memory: the session worker's (executors/session_worker.py). It is the one that settles what runs disagree on
(a third opinion, a person's doubt), the cases where "have we seen this mix-up before" helps;
it is a general model that can use what it is told; and it was there: it read the claims, decided, and saw what
the action on the conclusion did. The local worker is trained on two bare question forms and starts from nothing
(the main line stays unanchored); the Router's memory is the incident records (app/incidents.py), which say what
happened, not what tells look-alike faults apart.

When a lesson is written (`worth_learning`): a Ticket whose actions went between repairs (`repaired`: an action that
ran and did not show, and a later one after which the alerts recovered within its settle time: which repair fitted
is known only then, by comparing the two), or a Ticket whose runs went between root causes (`confused`: at least two
claims, service and fault type, or a claim and a person's noise mark), and something outside the runs says which was
right (`verified`): an action taken on a conclusion that ran (not a rehearsal) and showed within its settle time, or
a person marking the Ticket as noise. An action that did not show says only that its conclusion was wrong, not which
one was right, and a lesson is about what told the right one apart: the incident record keeps that action and its
outcome, which is where the choice of action reads it. A Ticket ending because its alerts recovered says nothing:
faults end by themselves too (every recorded fault's injection is removed after minutes, whatever was concluded),
and a lesson written from a wrong conclusion would be followed on the next look-alike (an agent's output follows a
retrieved record's the more alike their inputs are, errors included: arXiv 2505.16067). An evaluation may verify by
the answer key instead (the Engine's `experience_verify`), standing in for a person who confirmed the root cause.

What a lesson holds: the symptoms (what alerted, in words that recur), the root causes that were confused (from the
Reports, by code), the repairs tried and which showed (from the actions, by code), what told them apart (the check
to run), the conclusion with its state, what verified it, and the action with what the alerts did after it. The model writes only the words: symptoms and what told them apart.
A lesson naming a time, a date, an event or a Ticket is dropped (`leaks`): it would fit that incident only.

How a lesson is read: when the session worker decides to, through its `read` tool (app/lookups.py: `lessons`, one
line each with the symptoms, the root causes confused, the conclusion and what verified it; `lesson/<id>` in full).
Nothing picks lessons for it: whether an earlier incident is like this one is a judgement on the symptoms, which it
has. Lessons once put in front of a third opinion by a key in code (the services its dissent named) were mostly about
other faults: the services wrongly blamed are the same few on many incidents (frontend, cart, product-catalog,
shipping), so the same pair of services did not mean the same fault. A lesson is a hint to check against the data
now, never an answer.

How a lesson is retired: the next lesson's writer sees the active lessons about the same root causes (`relevant`,
whose confused causes include the services its runs named) and may retire
one this incident's evidence contradicts, saying why. A retired lesson stays in the Store with who retired it and
why, and is no longer read. Nothing is deleted and nothing is retired without a newer incident's reason.
"""
import re

from ..core.tickets import service_name

NEAR = 5              # lessons the writer of a new one is shown, and may retire
LEAKS = (re.compile(r"ev-\d{8}T"), re.compile(r"\b\d{1,2}:\d{2}(:\d{2})?\b"), re.compile(r"\b20\d{2}-\d{2}-\d{2}\b"),
         re.compile(r"\bt\d{3}\b"), re.compile(r"\b(October|November|December|\d{1,2}月)\b"))


def confused(ticket):
    """The root causes this Ticket's runs went between, as (service, fault type) in the order first named; a
    person's noise mark counts as one more (noise, noise)."""
    out = []
    for a in ticket.assignments:
        r = a.report
        if r is not None and r.root_causes:
            claim = (service_name(r.root_causes[0]["component"]), r.labels[0] if r.labels else "")
            if claim not in out:
                out.append(claim)
    if ticket.end_reason.startswith("marked as noise") and ("noise", "noise") not in out:
        out.append(("noise", "noise"))
    return out


def verified(ticket):
    """What outside the runs says whether this ended Ticket's conclusions were right, or '' when nothing does."""
    if ticket.end_reason.startswith("marked as noise"):
        return "a person marked it as noise"
    for c, which in [(ticket.conclusion, "its conclusion")] + [(c, "an earlier conclusion") for c in ticket.replaced]:
        o = (c or {}).get("outcome") or {}
        if o.get("state") == "recovered":
            return f"an action on {which} ({c['component']}) showed: the alerts recovered within its settle time"
    return ""


def repairs(ticket):
    """The actions that really ran on this Ticket, in order, as (kind, service, showed: True / False / None)."""
    return [(a["kind"], a["service"], a.get("effective")) for a in ticket.actions if a["ok"] and not a["rehearsal"]]


def repaired(ticket):
    """What showed which repair fitted, or '': an action that did not show, then one that did."""
    tried = repairs(ticket)
    failed = [f"{k} on {s}" for k, s, showed in tried if showed is False]
    later = next((f"{k} on {s}" for i, (k, s, showed) in enumerate(tried) if showed is True
                  and any(x[2] is False for x in tried[:i])), "")
    return (f"{', '.join(failed)} did not show; {later} after it did: the alerts recovered within its settle time"
            if failed and later else "")


def worth_learning(ticket, verify=None):
    """Why this ended Ticket leaves a lesson, or '' when it leaves only its incident record: its actions went
    between repairs until one showed, or its runs went between root causes and `verify` (by default `verified`)
    says what showed which was right."""
    why = (verify or verified)(ticket) if len(confused(ticket)) >= 2 else ""
    return "; ".join(x for x in (why, repaired(ticket)) if x)


def at_issue(ticket):
    """The services a lesson must be about: the conclusion's and the dissent's when two runs disagree, else every
    root cause the runs named."""
    if ticket.dissent and ticket.conclusion:
        return {service_name(ticket.conclusion["component"]), service_name(ticket.dissent["component"])}
    return {s for s, _ in confused(ticket)}


def leaks(text):
    """Why a text would fit only the incident it was written from (it names an event, a clock time, a date or a
    Ticket), or '' when it is general."""
    for rx in LEAKS:
        m = rx.search(text)
        if m:
            return f"names {m.group(0)!r}"
    return ""


def repairs_line(lesson):
    """A lesson's repairs as a worker reads them."""
    said = {True: "showed", False: "did not show", None: "not judged"}
    return "; ".join(f"{r['kind']} on {r['service']} {said[r['showed']]}" for r in lesson.get("repairs") or [])


class Experience:
    def __init__(self, store, seed=None):
        """`seed`: another Store whose lessons this one starts with (lessons learnt on other incidents)."""
        self.store = store
        if seed is not None:
            for id, d in seed.rows("experience"):
                if store.get("experience", id) is None:
                    store.put("experience", id, d)
        self.lessons = [d for _, d in store.rows("experience")]     # read by the workers' threads; replaced whole

    def relevant(self, ticket, limit=NEAR):
        """The active lessons about the root causes at issue on this Ticket, newest first."""
        names = at_issue(ticket)
        found = [d for d in self.lessons if d["status"] == "active" and names and names <= set(d["confused"])]
        return sorted(found, key=lambda d: d["time_ms"], reverse=True)[:limit]

    @staticmethod
    def line(d):
        """One lesson as a worker reads it."""
        held = f"{d['conclusion']['component']} ({d['conclusion']['fault_type']}, {d['conclusion']['state']})"
        after = {"recovered": "the alerts recovered after it", "not_recovered": "it did not show"}.get(
            d["outcome"], "whether it showed is not known")
        acted = f"; acted on: {d['action']} ({after})" if d["action"] else "; no action was taken on it"
        claims = " vs ".join(f"{c} ({t})" for c, t in d["claims"]) if d.get("claims") else " vs ".join(d["confused"])
        tried = f" Repairs: {repairs_line(d)}." if d.get("repairs") else ""
        return (f"[{d['id']}] {d['symptoms']} Confused: {claims}.{tried} What told them apart: {d['telling_apart']} "
                f"Concluded: {held}{acted}." + (f" Verified: {d['why']}." if d.get("why") else ""))

    def add(self, ticket, answer, why, now_ms, shown=()):
        """The session worker's answer after the Ticket ended: a lesson (or none) and the lessons it retires.
        Only a lesson it was shown (`shown`) can be retired. Returns (the new lesson or None, [(retired id, reason)],
        why a lesson was dropped or '')."""
        answer = answer or {}
        retired = []
        mine = {d["id"]: d for d in self.lessons if d["id"] in shown and d["status"] == "active"}
        for r in answer.get("retire") or []:
            d, reason = mine.get(str(r.get("id", ""))), str(r.get("reason", "")).strip()
            if d is None or not reason:
                continue
            d |= {"status": "retired", "retired": {"by": ticket.id, "event_id": ticket.event_id, "reason": reason,
                                                   "time_ms": now_ms}}
            self.store.put("experience", d["id"], d)
            retired.append((d["id"], reason))
        lesson, dropped = None, ""
        words = {k: str(answer.get(k, "")).strip() for k in ("symptoms", "telling_apart")}
        claims = confused(ticket)
        if not answer.get("lesson", True) or not all(words.values()):
            dropped = "nothing to learn, as the session worker answered"
        else:
            dropped = next((f"{k} {leak}" for k, v in words.items() if (leak := leaks(v))), "")
        if not dropped:
            held = ticket.conclusion
            acted = next((a for a in reversed(ticket.actions) if not a["rehearsal"] and a["ok"]), None)
            outcome = ("recovered" if acted and acted.get("effective") else "not_recovered" if acted and
                       acted.get("effective") is False else "")
            lesson = {"id": f"x{len(self.store.rows('experience')) + 1:04d}", "ticket": ticket.id,
                      "event_id": ticket.event_id, "time_ms": now_ms, "status": "active", "why": why,
                      "services": sorted({a.service for a in ticket.alerts}),
                      "confused": sorted({c for c, _ in claims}), "claims": [list(c) for c in claims],
                      "symptoms": words["symptoms"], "telling_apart": words["telling_apart"],
                      "conclusion": {"component": service_name(held.get("component", "")),
                                     "fault_type": held.get("fault_type", ""), "state": held.get("state", "")},
                      "action": acted["description"] if acted else "", "outcome": outcome,
                      "repairs": [{"kind": k, "service": sv, "showed": showed} for k, sv, showed in repairs(ticket)]}
            self.store.put("experience", lesson["id"], lesson)
        self.lessons = [d for _, d in self.store.rows("experience")]
        return lesson, retired, dropped
