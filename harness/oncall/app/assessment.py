"""Assessment: the second layer of Eval, the Router's judgement of a batch of candidate alerts (prompts/admission.md).

Asked only while no alert Ticket is open (one fault at a time: while one is, the Engine delivers every admitted
alert to it). Input: the batch, the alerts admitted in the five minutes before it that no Ticket took (the Policy's recent_ms;
one a Ticket took is shown by that Ticket), and the
Tickets that ended last, by time, with how many minutes ago (app/prompts.ended_card): a batch minutes after a Ticket
ended may be its fault again, its action's effect or what it left behind, and the ended Ticket says what it held,
what it concluded, what was done on that and what the alerts did. Past incidents chosen by how alike their alerts
are were shown here before; over the replays they never changed a decision except once, wrongly (a day-old
incident read as minutes old), so older history is for a person's questions (app/lookups.py). The Policy's rules
are in the Session's system prompt. Output: a Decision, accept (with the matched rule) or ignore. Under accept mode
`observe` an accept is recorded as would_accept and nothing opens.

The alert-noise skill is used here on every batch before the Router is asked: its script (skills/alert-noise/scripts/
check.py, `judge`) runs on the batch by the Policy's version of the rule, while the Policy enables known-noise. When
the rule has signs, the telemetry at that moment is read first (sources/signals.py), and a batch with a sign on it
goes to the Router with what the telemetry showed. The Router judges what that leaves.
"""
from ..core.model import Decision, utc
from ..policy import judge
from ..sources.signals import signals_at
from .prompts import alert_card, ended_card, recently_ended
from .session import Unreadable

MAX_ALERTS = 20     # alerts listed one by one on the card; a storm's batch is counted by service beyond that
ENDED = 3           # ended Tickets shown


class Assessment:
    def __init__(self, session, policy, telemetry=None):
        self.session, self.policy, self.telemetry = session, policy, telemetry      # telemetry: a Source

    def assess(self, batch, earlier, tickets, now_ms, signs=()):
        """`signs`: what the telemetry showed when the Engine looked again at a batch taken as noise."""
        shown = list(signs)
        if not shown and "known-noise" in dict(self.policy.rules):
            noise, holding, seen = judge((self.policy.noise, self.policy.signs), batch, earlier,
                                         lambda: signals_at(self.telemetry, max(t.time_ms for t in batch)))
            if noise:
                return Decision(now_ms, [t.id for t in batch], "ignore",
                                "known-noise (applied in code): only latency alerts that fire on their own, and no "
                                "error, call-count or severe latency alert in the batch or the five minutes before",
                                rule_id="known-noise", by="assessment")
            shown = [f"{s.words()} (now {seen[s.signal][s.measure]:g})" if seen else
                     f"no telemetry to rule out: {s.words()}" for s in holding]
        by_service = {}
        for t in batch:
            by_service[t.service] = by_service.get(t.service, 0) + 1
        card = {"now": utc(now_ms), "batch": [alert_card(t) for t in batch[:MAX_ALERTS]],
                "batch_size": len(batch), "batch_by_service": by_service,
                "earlier_alerts": [alert_card(t) for t in earlier[-12:]],
                "recently_ended": [ended_card(t, now_ms) for t in recently_ended(tickets, ENDED)]}
        if shown:
            card["telemetry_signs"] = shown
        answer = self.session.ask("admission", card, at_ms=now_ms)
        outcome = answer.get("decision")
        if outcome not in ("accept", "ignore"):
            raise Unreadable(f"admission answer without a decision: {str(answer)[:120]}")
        if outcome == "accept" and self.policy.accept == "observe":
            outcome = "would_accept"
        return Decision(now_ms, [t.id for t in batch], outcome, str(answer.get("reason", ""))[:300],
                        rule_id=str(answer.get("rule_id", "")), by="assessment")
