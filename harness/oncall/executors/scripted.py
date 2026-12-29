"""The scripted Executor: answers a fixed sequence, one item per run, whatever the Ticket. For tests and for the
interaction scenarios (evaluation/scenarios.py) that need a run to disagree with the one before, a session worker
that answers a question in text, or a run that really takes a while (`wall_s`: the run sleeps that long and reports
it as its duration) so that what the Engine does while an investigation is going can be exercised."""
import time

from ..core.model import Report


PICKS = ("flag_off", "restart")      # the scripted choice of action: the first the runbook can build


class ScriptedExecutor:
    chooses = True      # it stands in for the session worker's choice of action as well (task `mitigate`)
    reviews = False     # set on an instance standing in for the session worker's review (task `review`)

    def __init__(self, claims, seconds=60, wall_s=0, picks=PICKS):
        """`claims`: in run order, a claim `(component, fault_type)` or `(component, fault_type, began_ms)`, a list
        of such claims (one root cause per failure), or a plain-text answer (a string); the last one repeats once
        used up."""
        self.claims, self.seconds, self.wall_s, self.picks = list(claims), wall_s or seconds, wall_s, picks
        self.seen = []                                # (task, the notes' claim component) of each run, for checks
        self.asked = []                               # the alert each run was asked about (its Trigger id)

    def run(self, source, ticket, now_ms):
        if ticket.assignments[-1].task == "mitigate":
            return self.choose(ticket)
        item = self.claims.pop(0) if len(self.claims) > 1 else self.claims[0]
        self.seen.append((ticket.assignments[-1].task, ticket.diagnosis))
        self.asked.append(ticket.assignments[-1].entry)
        time.sleep(self.wall_s)
        if isinstance(item, str):
            return Report(text=item, end_reason="scripted", seconds=self.seconds)
        claims = [(*x, None)[:3] for x in (item if isinstance(item, list) else [item])]
        component, fault = claims[0][:2]
        return Report(root_causes=[{"component": c, "reason": f"scripted {f}", "began_ms": b} for c, f, b in claims],
                      labels=[f for _, f, _ in claims],
                      end_reason="scripted", seconds=self.seconds, evidence=[f"{component} {fault} evidence"],
                      examined=[component])

    def choose(self, ticket):
        """The first of `picks` the runbook can build on the conclusion that did not already fail on this Ticket,
        else a person; it takes no time and consumes no claim."""
        from .runbook import NotApplicable, build
        held = ticket.conclusion
        failed = {a["kind"] for a in ticket.actions if a.get("effective") is False}
        for choice in self.picks:
            try:
                kind = build(choice, held["component"], held.get("fault_type", "")).kind
            except NotApplicable:
                continue
            if kind not in failed:
                return Report(action={"action": choice, "why": f"scripted {choice}"}, end_reason="scripted")
        return Report(action={"action": "escalate", "why": "scripted: nothing left to try"}, end_reason="scripted")
