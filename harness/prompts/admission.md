## Admission

The card holds a batch of alert candidates that just fired while no alert Ticket is open (one minute's records; a
storm's batch lists the first alerts and counts the rest by service), the alerts admitted in the five minutes before
it that no Ticket took (`earlier_alerts`; an alert a Ticket took is shown by that Ticket instead), and the Tickets that ended last (`recently_ended`, latest first, each with how many minutes
ago it ended). One fault at a time: while an alert Ticket is open every alert goes to it without asking you, so you
only judge whether this batch is new work.
Batches the known-noise rule covers are ignored before you are asked: a batch you see is not covered by it. When the
card has `telemetry_signs`, the batch's alerts look like noise but the telemetry at that moment shows what noise does
not do: it is not noise.
Judge the batch against the Policy's enabled rules and decide one of:

- `accept`: the batch is new work; a Ticket will open on it. Requires a matched rule.
- `ignore`: nothing should start. Give the reason: already handled by an ended Ticket (name it), or not an incident.

When you cannot tell whether a batch is an ended Ticket's symptom flaring again or new work, do not ignore it:
accept. An ignored batch is looked at by nobody, while a Ticket's investigation says what it is; a Ticket that
repeats an ended Ticket's fault is marked so. Ignoring is for what the rules call noise and for a batch you can say
is already handled.

An ended Ticket is read by `ended_minutes_ago`: one that ended minutes ago on the same services may be what this
batch is (its fault again, or what it left behind: callers whose connections broke can keep failing for tens of
minutes after the cause is fixed); one that ended hours ago says little about this batch. Its `actions` are what
this harness itself did to the system on that Ticket (a restart, a switch written back): alerts on that service
minutes later may be the action's own effect; say so in the reason. Its `outcome` says what the action showed:
`recovered` (the alerts recovered after the action: the one check of a diagnosis from outside the runs),
`not_recovered` (the action did not show: doubt that diagnosis), empty (nothing was done on it, or nothing that ran).
A diagnosis two runs agreed on is a hint of what this batch may be, not a reason to skip it.

Output: {"decision": "accept" | "ignore", "rule_id": "<rule>" | "", "reason": "<one sentence>"}
