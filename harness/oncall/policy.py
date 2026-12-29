"""The Policy: the rules under which work is accepted.

Who may originate work through the alert Source is one monitoring bot, so everything it sends has inferred
strength; a person's request through the chat window has explicit strength and needs no rule, only that the person
is allowed (`people`; empty means anyone at the window, which is the demo's setting). Assessment judges an inferred
candidate against the rules and names the one it matched. The accept mode says what a positive assessment does:

    off       inferred candidates are not assessed
    observe   assessed; a positive assessment is recorded as would_accept and no Ticket opens. How a deployment
              starts: run on quiet history, read the recorded Decisions, fix the rules, then switch to auto
    auto      a positive assessment opens a Ticket

The rules (RULES) are read by the Router's model, which is asked only while no alert Ticket is open: one fault at a
time, so while one is open every admitted alert is its (core/tickets.py). known-noise is what this environment's
alerts do on their own: the alert-noise skill's rule (skills/alert-noise, loaded by oncall/skills.py), which its script applies in code and
the rule's statement here is written from, so that oncall/evolution/ can draft and check changes to it. The skill in
the repo was written by hand, read from replays of the training events: frontend's and frontend-proxy's p99 latency
rules fire with nothing wrong, often past twice their thresholds; on the other services, and for frontend's average
latency, the latency alerts that opened Tickets with nothing wrong were under twice their thresholds, while a fault
that showed only latency mostly went past twice. The price is recall on faults whose only symptom is a mild latency
rise (a CPU stress of a few minutes): their alerts are the ones noise raises, and only the telemetry under them tells
the two apart. That is what `signs` are for: while one holds, nothing is noise. None is written by hand;
oncall/evolution/ looks for them.

`auto_actions` is the standing Mandate for actions: the runbook's actions (executors/runbook.py), as the session
worker chooses them, that run on the Ticket's conclusion, preliminary or agreed, without asking first, the person
being told instead (whether the alerts
recover after it then checks a preliminary diagnosis that no later alert would). Only an action that can be undone
exactly and touches nothing but the diagnosed service is eligible, and only the first action on a Ticket: one
that did not show sends every later action on that Ticket to the person. Every other action waits for a person's
approval, an explicit Mandate for that one action.

`max_actions` bounds what is tried on one Ticket: once that many actions ran, the next proposal is a person,
whatever the session worker would choose. Choosing again after an action that did not show is its judgement; how
many times the shop is touched for one incident is not.

`noise_horizon_ms` is how soon alerts that fired on their own go away here: the longest noise Ticket of the
training replays lasted 9 minutes from its first alert. A conclusion that the alerts are noise, or a choice of no
action, predicts that they recover on their own within it; when they do not, the Ticket is looked at again
(core/engine.py, expectations). Environment data, like the runbook's settle times, not a rule about faults.

`approve_all` is for measuring repair, not for running on call: the person is taken to approve every action the
session worker proposes, so a Ticket's actions run until one shows or `max_actions` is reached without anyone at the
window, and what the diagnosis and the actions together repair can be counted on the VM. Off by default.
"""
from dataclasses import dataclass, replace

from .skills import ALERT_NOISE, check

MIN_MS = 60_000
QUIET_MS = 30 * MIN_MS      # an alert seen firing while no Ticket was open is noise for this long (core/evals.py)
RECENT_MS = 5 * MIN_MS      # how far back Assessment is shown the alerts admitted before a batch

# the skill's script: what a rule is made of and how a batch is judged by it
LATENCY, TITLES, Noise, Sign = check.LATENCY, check.TITLES, check.Noise, check.Sign
judge, known_noise, noisy, signs_holding, read_rule = (check.judge, check.known_noise, check.noisy,
                                                       check.signs_holding, check.read_rule)

NOISE, SIGNS = read_rule(ALERT_NOISE)       # the skill in the repo; a run takes another with `with_skill`


def noise_statement(clauses, signs=()):
    """known-noise in words, for the Router's system prompt: what the code applies before it is asked."""
    listed = "; ".join(f"({i}) {c.words()}" for i, c in enumerate(clauses, 1))
    return (f"Alerts that fire on their own in this environment: {listed}. A batch made only of such alerts, with "
            "no error, call-count or severe latency alert (响应时间严重告警) in it or among the earlier alerts "
            "(admitted in the five minutes before it and taken by no Ticket), is not an incident: ignore. An alert "
            "these do not cover is not noise under this rule and is a candidate for new-incident."
            + ("" if not signs else " Nor is any batch noise while the telemetry shows "
               + "; or ".join(s.words() for s in signs) + ": noise does not do that here, so such a batch is new work.")
            )


def rules_for(clauses, signs=()):
    """The Policy's rules with known-noise stated for these clauses and signs; with no clause there is no such rule."""
    return RULES + ((("known-noise", noise_statement(clauses, signs)),) if clauses else ())


RULES = (
    ("new-incident",
     "The batch reports a problem that no open Ticket is already working on and no ended Ticket's diagnosis "
     "already explains: open a Ticket."),
    ("same-incident",
     "The batch is explained by an ended Ticket's confirmed diagnosis whose alerts have not all recovered yet "
     "(ignore: already handled)."),
)


@dataclass(frozen=True)
class Policy:
    accept: str = "auto"            # off / observe / auto
    rules: tuple = rules_for(NOISE, SIGNS)  # (rule id, statement)
    noise: tuple = NOISE                # known-noise's clauses; change all three with `with_noise`
    signs: tuple = SIGNS                # what noise does not do: while one holds, nothing is noise
    look_again_ms: int = 2 * MIN_MS     # a batch taken as noise is looked at again for signs this much later
    miss_cost: float = 10               # how many false Tickets one missed incident is worth: the owner's number, by
                                        # which oncall/evolution/ says whether one noise rule is better than another
    people: tuple = ()              # who may ask for work at the chat window; empty: anyone
    quiet_ms: int = QUIET_MS
    recent_ms: int = RECENT_MS
    request_window_ms: int = 20 * MIN_MS    # how far back a person's request looks when it names no time
    auto_actions: tuple = ("flag_off", "scale", "config")   # the runbook's actions under the standing Mandate
    max_actions: int = 3                            # actions on one Ticket before the next proposal is a person
    noise_horizon_ms: int = 10 * MIN_MS             # alerts that fired on their own are gone within this
    approve_all: bool = False                       # simulated approval of every proposed action (measuring repair)


def with_noise(policy, clauses, signs=()):
    """The Policy with these known-noise clauses and signs, in code and in the rule's statement alike."""
    clauses, signs = tuple(clauses), tuple(signs)
    return replace(policy, noise=clauses, signs=signs, rules=rules_for(clauses, signs))


def with_skill(policy, folder):
    """The Policy on another version of the alert-noise skill: its folder, or `none` for an empty one."""
    return with_noise(policy, *(((), ()) if str(folder) == "none" else read_rule(folder)))
