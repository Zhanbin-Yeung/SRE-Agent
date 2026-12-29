"""When the skill is rewritten: when what it got wrong comes to enough, not by the clock and not at every mistake.

What it got wrong is a Ticket opened on noise (a person marked it) or an incident without a Ticket (users or a
postmortem brought it up). Both are counted in false Tickets, a missed incident as many as the owner says
(Policy.miss_cost). A generation starts when the reports no generation has read yet come to BATCH of them: a rule
drafted from one or two false Tickets takes what happened to be odd about them for what noise is, and a few missed
incidents weigh enough not to wait for a batch of noise. An incident no alert fired on is not counted, since no rule
about alerts changes that.

A rule that does well gives neither, and stays as it is.
"""
BATCH = 40


def time_of(row):
    return row.get("opened_ms") or row.get("time_ms") or 0


def due(fresh, miss_cost, batch=BATCH):
    """(whether a generation starts now, in words why or why not). `fresh`: the evidence rows (evidence.py) no
    generation has read."""
    false, lost = sum(r["label"] == "noise" for r in fresh), sum(bool(r.get("missed")) for r in fresh)
    worth = false + miss_cost * lost
    return worth >= batch, (f"{'due' if worth >= batch else 'not due'}: {false} false Tickets and {lost} missed incidents "
                            f"since the last generation, worth {worth:g} false Tickets of {batch}")
