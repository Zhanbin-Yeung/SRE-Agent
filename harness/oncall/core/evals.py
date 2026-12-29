"""Eval's first layer, the Gate, and how admitted Triggers are batched for its second layer (Assessment for alerts,
app/assessment.py; dispatch for a person's message, app/dispatch.py). Eval holds no state of its own beyond what
the Gate has learnt.

The Gate decides whether a Trigger may ask for work at all and never judges what it means. It is deterministic and
has a rule per Source (the prototype's "Eval → On each Source"):

    alerts      drop PERSISTENT records (the same alert still firing) and OCCURRED records of an alert that also
                fires when nothing is wrong; RECOVERED records are context (never work, but a Ticket subscribed to
                that alert should learn it stopped); any other OCCURRED record is a candidate, of inferred strength.
                An alert an open Ticket holds is never noise: the Ticket should learn it fired again. A PERSISTENT
                record is a candidate once (`worse`) when no Ticket is open and the alert is now worse than when it
                fired: past the known-noise bound it was under then (policy.noisy), or at twice its ratio then.
                An alert is judged when it fires; a fault that starts mild and grows keeps the same alert firing,
                and judging only its first record left such a fault with no Ticket though the rule's own bound was
                passed later
    messages    a person's message is a candidate when it has text and its author is allowed (docs/000: a request
                counts when it comes from a person the team allowed); the Policy's `people` lists them, empty
                meaning anyone at this window

Noise is the alert Source's learnt rule, with no service or rule named: an alert admitted while no Ticket is open
is remembered for the Policy's quiet_ms, and firing again within that time means it fires on its own (A), unless
it is at twice the ratio past its threshold it was admitted at, or was dropped MAX_STREAK times in a row (the next
one is admitted, so a slow worsening is looked at again). An alert that twice recovered within FLAP_HEAL_MS of
being admitted in a quiet period flaps on its own and is dropped while below MILD_RATIO times its threshold (B).
A batch is dropped only when every OCCURRED record in it may be, so a known flapper never splits a fault's batch.
In this data frontend's and frontend-proxy's p99 latency rules fire before any fault in 178 of 192 events.

Triggers that share a time and a Source's lane are one batch (the rules check once a minute, so one check's records
arrive together): the Gate admits each, and its candidates go together to the open alert Ticket or, while none is
open, to Assessment, as the prototype batches the Triggers of one Thread into one Eval. Alerts have no threads of
their own and one fault is handled at a time, so the open alert Ticket is where an alert goes (core/tickets.py).
A person's message is a batch of its own.
"""
import math
from dataclasses import dataclass, field

from ..policy import noisy
from .model import Decision


MAGNITUDE_ESCAPE = 2.0              # a re-fire at twice the ratio it was admitted at is not the same noise
MILD_RATIO = 2.0                    # a known flapper is dropped only below twice its threshold
MAX_STREAK = 3                      # after three drops in a row the next re-fire is admitted to be looked at again
FLAP_HEAL_MS = 2 * 60_000           # recovering this soon after firing, with no Ticket open, is a self-heal
FLAP_MIN_COUNT = 2                  # self-heals in a quiet period before an alert counts as a known flapper
FLAP_WINDOW_MS = 7 * 24 * 3600_000  # how long a self-heal is remembered


def ratio(t):
    """How far past its threshold an alert record is (value / threshold), or None when either is not a number."""
    v, th = t.value, t.threshold
    if isinstance(v, (int, float)) and isinstance(th, (int, float)) and math.isfinite(v) and math.isfinite(th) \
            and th > 0:
        return v / th
    return None


@dataclass
class Gate:
    """State, per alert (rule, entity): `seen_quiet` when it was last admitted while no Ticket was open, at what
    ratio, and how many times in a row it was dropped since; `quiet_open` admitted in a quiet period and not yet
    recovered; `self_heals` when it recovered within FLAP_HEAL_MS of such an admission."""
    policy: object
    seen_quiet: dict = field(default_factory=dict)      # alert -> {"last_ms", "last_ratio", "streak"}
    quiet_open: dict = field(default_factory=dict)      # alert -> (OCCURRED ms, ratio)
    self_heals: dict = field(default_factory=dict)      # alert -> [RECOVERED ms]
    fired: dict = field(default_factory=dict)           # alert -> {"ratio", "noisy", "worse"} of its latest OCCURRED
                                                        #   record seen with no Ticket holding it
    _batch: tuple = (None, None)                        # (the batch's ids, its records' drop reasons or None)

    def admit(self, trigger, quiet, held=frozenset(), batch=()):
        """`quiet`: no Ticket is open at this moment; `held`: the alerts the open Tickets subscribe to; `batch`: the
        Triggers that arrived with this one (one time, one lane), so a batch is dropped whole or not at all. Returns
        a Decision: drop / context / candidate."""
        t = trigger
        for a in held:                                  # an open Ticket's alert is not noise any more
            self.seen_quiet.pop(a, None)
            self.quiet_open.pop(a, None)
        if t.kind == "message":
            if not t.text.strip():
                return Decision(t.time_ms, [t.id], "drop", "empty message")
            if self.policy.people and t.author not in self.policy.people:
                return Decision(t.time_ms, [t.id], "drop", f"{t.author} is not on the allowed list")
            return Decision(t.time_ms, [t.id], "candidate", "a person's message")
        reasons = self._batch_reasons(t, batch, held)               # before this batch changes the state
        if t.status == "PERSISTENT":
            if quiet and t.alert not in held and self._worse(t):
                was = self.fired[t.alert]
                return Decision(t.time_ms, [t.id], "candidate", f"still firing, worse than when it fired "
                                f"({ratio(t):.2f}x its threshold, {was['ratio'] or 0:.2f}x then)")
            return Decision(t.time_ms, [t.id], "drop", "still firing")
        if t.status == "RECOVERED":
            self.fired.pop(t.alert, None)
            occ = self.quiet_open.pop(t.alert, None)
            if occ is not None and quiet and t.alert not in held and not t.note \
                    and 0 <= t.time_ms - occ[0] <= FLAP_HEAL_MS:
                heals = [ms for ms in self.self_heals.get(t.alert, []) if t.time_ms - ms <= FLAP_WINDOW_MS]
                self.self_heals[t.alert] = heals + [t.time_ms]
            return Decision(t.time_ms, [t.id], "context", "recovered")
        if t.status != "OCCURRED":
            return Decision(t.time_ms, [t.id], "drop", f"status {t.status}")
        if t.alert in held:
            return Decision(t.time_ms, [t.id], "candidate", "an open Ticket's alert fired again")
        r, entry = ratio(t), self.seen_quiet.get(t.alert)
        self.fired[t.alert] = {"ratio": r, "noisy": noisy(t, self.policy.noise), "worse": False}
        if reasons:
            if entry is None:
                self.seen_quiet[t.alert] = {"last_ms": t.time_ms, "last_ratio": r, "streak": 1}
            else:
                entry["streak"] += 1
            return Decision(t.time_ms, [t.id], "drop", reasons[t.id])
        if quiet:
            self.seen_quiet[t.alert] = {"last_ms": t.time_ms, "last_ratio": r, "streak": 0}
            self.quiet_open[t.alert] = (t.time_ms, r)
        elif entry is not None:
            entry["streak"] = 0                         # admitted to be looked at again
        return Decision(t.time_ms, [t.id], "candidate", "new alert")

    def _worse(self, t):
        """Whether this still-firing record of an alert is worse than its OCCURRED record was, once per firing:
        no longer noise under known-noise when it was then, or at twice its ratio then (MAGNITUDE_ESCAPE, as for a
        re-fire), and not noise now."""
        was, r = self.fired.get(t.alert), ratio(t)
        if was is None or was["worse"] or noisy(t, self.policy.noise):
            return False
        grew = r is not None and was["ratio"] is not None and r >= MAGNITUDE_ESCAPE * was["ratio"]
        was["worse"] = was["noisy"] or grew
        return was["worse"]

    def _batch_reasons(self, t, batch, held):
        """The drop reason of each OCCURRED record of `t`'s batch when every one of them has one, else None; judged
        once per batch, on the state before it."""
        batch = list(batch) or [t]
        key = tuple(x.id for x in batch)
        if self._batch[0] != key:
            occurred = [x for x in batch if x.kind == "alert" and x.status == "OCCURRED"]
            reasons = {x.id: self._suppress_reason(x, held) for x in occurred}
            self._batch = (key, reasons if reasons and all(reasons.values()) else None)
        return self._batch[1]

    def _suppress_reason(self, item, held):
        """Why this OCCURRED record may be dropped, or None. A: it was admitted in a quiet period within quiet_ms,
        has not been dropped MAX_STREAK times in a row, and is not at twice the ratio it was admitted at. B: it
        healed on its own within FLAP_HEAL_MS at least FLAP_MIN_COUNT times in FLAP_WINDOW_MS and is below
        MILD_RATIO."""
        if item.alert in held:
            return None
        entry, r = self.seen_quiet.get(item.alert), ratio(item)
        streak_ok = entry is None or entry["streak"] < MAX_STREAK
        if entry is not None and 0 < item.time_ms - entry["last_ms"] <= self.policy.quiet_ms and streak_ok \
                and (r is None or entry["last_ratio"] is None or r < MAGNITUDE_ESCAPE * entry["last_ratio"]):
            return "fires on its own (seen in a quiet period)"
        heals = [ms for ms in self.self_heals.get(item.alert, ()) if item.time_ms - ms <= FLAP_WINDOW_MS]
        if len(heals) >= FLAP_MIN_COUNT and streak_ok and r is not None and r < MILD_RATIO:
            return "flaps and self-heals when mild & isolated"
        return None

    def state(self):
        return {"seen_quiet": [[*a, d["last_ms"], d["last_ratio"], d["streak"]] for a, d in self.seen_quiet.items()],
                "quiet_open": [[*a, ms, r] for a, (ms, r) in self.quiet_open.items()],
                "self_heals": [[*a, ms] for a, ms in self.self_heals.items()],
                "fired": [[*a, d["ratio"], d["noisy"], d["worse"]] for a, d in self.fired.items()]}

    def restore(self, d):
        self.seen_quiet = {(rule, ent): {"last_ms": ms, "last_ratio": r, "streak": s}
                           for rule, ent, ms, r, s in d.get("seen_quiet", [])}
        self.quiet_open = {(rule, ent): (ms, r) for rule, ent, ms, r in d.get("quiet_open", [])}
        self.self_heals = {(rule, ent): list(ms) for rule, ent, ms in d.get("self_heals", [])}
        self.fired = {(rule, ent): {"ratio": r, "noisy": n, "worse": w} for rule, ent, r, n, w in d.get("fired", [])}


def batches(triggers):
    """Triggers in time order -> lists of Triggers of one kind that share a time and a lane: a minute's alert records,
    or the messages a person's window handed over together (answered together)."""
    out = []
    for t in triggers:
        if out and out[-1][0].kind == t.kind and out[-1][0].time_ms == t.time_ms and out[-1][0].lane == t.lane:
            out[-1].append(t)
        else:
            out.append([t])
    return out
