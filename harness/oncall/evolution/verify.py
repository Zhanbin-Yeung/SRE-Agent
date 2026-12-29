"""The gate: the current rule and a draft, each replayed as one stream on events the draft was not read from.

A noise rule trades two mistakes: a false Ticket costs the person on call a few minutes and is seen at once, a missed
incident costs the users the time until somebody else notices. So "better" needs both in one unit, and only the owner
can say what one is worth in the other (Policy.miss_cost, the false Tickets one missed incident is worth). The draft
passes when

    it costs less                    false Tickets + miss_cost x incidents without a Ticket, on the same events as the
                                     current rule; at the same cost, when it misses fewer, the mistake seen late.
                                     Incidents no alert fired on are missed under both and cancel out. There is no
                                     limit on either count alone: a limit says nothing about whether the rule in use
                                     does better, and a draft fitted under one spends all of it
    the Ticket opens no later        median minutes from the injection to the fault's Ticket not more than half a
                                     minute later than under the current rule (the alert rules are checked once a
                                     minute, so this is fewer than half of the faults waiting one more check)

One part of events is a small sample, so passing is provisional: the version a draft replaced goes on being replayed
beside it, and `better` on everything both have seen since says which of the two is in use (rolling.py).

The replay is the harness itself on recorded alerts with the oracle as the Executor (admission is what is judged,
not the agent), scored against the injection record: the answer side, standing in here for how those Tickets were
found to end, as a deployment would replay its own recorded alerts against the marks and outcomes its Store holds.
"""
from pathlib import Path

from ..app.runtime import executor_for
from ..app.store import SqliteStore
from ..evaluation.replay import replay
from ..policy import Policy, with_noise
from ..sources.alerts import DATASETS

KEPT = ("events", "faults_with_ticket", "false_tickets", "median_minutes_to_ticket", "tickets_total",
        "messages_per_event")


def run(events, rule, out, client, dataset="casegen", log=print):
    """One stream replay under this rule (clauses, signs); the part of its summary the gate reads. RuntimeError when the
    Router's model could not be reached for some judgement: the harness then falls back and opens the Ticket, as it
    should when it is live, but the counts say how the fallback did and not the rule."""
    root = DATASETS[dataset]
    _, summary = replay(events, with_noise(Policy(), *rule), client, executor_for("oracle", out, root), out,
                        stream=True, log=log, root=root)
    store = SqliteStore(Path(out) / "state")
    lost = [d["last_error"] for _, d in store.rows("effect", done=1) if d["last_error"] not in ("", "dropped")]
    store.close()
    if lost:
        raise RuntimeError(f"{out}: {len(lost)} judgements were the fallback's, not a result: {lost[-1]}")
    return {k: summary[k] for k in KEPT}


def total(results):
    """Several replays' counts together."""
    return {k: sum(r[k] for r in results) for k in ("events", "faults_with_ticket", "false_tickets")}


def missed(result):
    return result["events"] - result["faults_with_ticket"]


def cost(result, miss_cost):
    """What the mistakes of a replay come to, in false Tickets."""
    return result["false_tickets"] + miss_cost * missed(result)


def better(one, other, miss_cost):
    """Whether `one` did better than `other` on the same events: cheaper, or as cheap with fewer incidents missed."""
    return (cost(one, miss_cost), missed(one)) < (cost(other, miss_cost), missed(other))


def words(result, miss_cost):
    return (f"{cost(result, miss_cost):g} ({missed(result)} of {result['events']} incidents missed, "
            f"{result['false_tickets']} false Tickets)")


def verdict(current, candidate, miss_cost):
    """(passed, reasons)."""
    reasons = []
    if not better(candidate, current, miss_cost):
        reasons.append(f"it costs {words(candidate, miss_cost)}, no less than the current rule's "
                       f"{words(current, miss_cost)}")
    a, b = candidate["median_minutes_to_ticket"], current["median_minutes_to_ticket"]
    if a is not None and b is not None and a > b + 0.5:
        reasons.append(f"the Ticket opens later: median {a} min after the injection, {b} now")
    return not reasons, reasons
