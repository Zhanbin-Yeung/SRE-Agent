"""The harness changes its own known-noise rule from its own record: the loop a person ran by hand to write the
clauses the skill in the repo has (read the Tickets that turned out to be noise, write a rule, replay, keep it or not),
run by the harness.

What changes is the alert-noise skill (skills/alert-noise, oncall/skills.py): its clauses, the alerts that are noise,
and its signs, what the telemetry shows when they are not, with the SKILL.md written from them. The skill's script
applies them in code on every batch and the rule's statement to the Router is written from them. Nothing else changes:
the agent is frozen and the prompts are the Router's. One generation:

    trigger.py    whether one is due: what the skill got wrong since the last one comes to enough
    evidence.py   what the harness's own Store says about its admissions: each ended Ticket that opened on alerts,
                  with its alerts and their worst values, whether a person marked it as noise, and what the telemetry
                  showed then; each batch known-noise ignored; and the incidents it ignored altogether
    propose.py    a model reads that evidence against the current rule and drafts a whole new one; code checks each
                  draft on the evidence before any replay (how many noise Tickets it stops, which incidents it
                  hides), also on events set aside from the model, and tells it, a bounded number of times; the draft
                  kept is the one that costs least
    verify.py     the gate: the current rule and the draft replayed on events the draft was not read from; the draft
                  passes when it costs less there, and the Ticket opens no later
    versions.py   the versions, each a skill folder: every draft is kept with its evidence counts and its gate
                  report, the passed one becomes current, and going back is naming an earlier version
    evolve.py     one generation, end to end
    rolling.py    several generations in a row over the events in the order they happened, nobody in between; the
                  version a draft replaced is replayed beside it and put back when it does better

The next generation reads the Store of a run under the new version: a later replay, or the harness going on.

Why each part. The label comes from outside the harness's judgement (a person's noise mark; in an evaluation the
answer key stands in for that person, as it does for a confirmed root cause in app/experience.py), because a rule
learnt from the harness's own conclusions would repeat their mistakes. The rule has signs because a loop can only
find what its rule can say: a mild fault raises exactly the alerts noise raises, so with clauses alone every
generation traded faults for noise, and what tells the two apart is in the telemetry. No metric is named for the
model: it is shown all that were different, and has to say why a fault would move one. The draft is data, not free
text, so it cannot name a day or an event and it means in code exactly what it says. The incidents the rule ignored
are evidence because the record of what it let through cannot show what it cost. A rule trades false Tickets for missed
incidents, so which of two is better depends on what one is worth in the other: that number (Policy.miss_cost) is the
owner's, and the cost it gives is the one measure at every step, when to start, which draft to keep, whether it
passes and whether it stays. Events are set aside from the model and the gate replays others still, because a draft
fitted to the events it was read from loses on others. Versions make every change one that can be undone.
"""
