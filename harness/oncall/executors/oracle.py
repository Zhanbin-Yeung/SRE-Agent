"""The oracle Executor reports the injected root cause (rca_agent's manifest: the answer side). It exercises the
flow, Assessment and replies without an agent and shows what the harness alone costs (time to a message, messages per
incident); a result with it says nothing about the agent.

`answer_from`: the Assignment number from which it answers; earlier Assignments return no root cause (blocked), to
exercise re-runs. `seconds`: how long the engine pretends a run took.

Standing in for the session worker as well, it chooses the action (task `mitigate`) by how the fault was injected:
the repair that undoes that injection (REPAIRS), a person for a node. Also the answer side, and also says nothing
about how well a worker chooses.
"""
import json

from ..core.model import Report
from ..sources.alerts import CASEGEN

REPAIRS = {"flagd": "flag_off", "patch": "config", "resources": "config", "scale": "replicas_back",
           "schedule": "unfault", "chaos-mesh": "unfault"}        # by the case pipeline's injector


class OracleExecutor:
    chooses = True

    def __init__(self, answer_from=1, seconds=60, root=CASEGEN):
        self.answer_from, self.seconds = answer_from, seconds
        self.roots, self.injectors = {}, {}
        for line in open(root / "manifest.jsonl"):
            m = json.loads(line)
            causes = m["root_cause"] if isinstance(m["root_cause"], list) else [m["root_cause"]]
            types = m["fault_type_l3"] if isinstance(m["fault_type_l3"], list) else [m["fault_type_l3"]]
            self.roots.setdefault(m["event_id"], list(zip(causes, types)))
            self.injectors.setdefault(m["event_id"], m.get("injector") or "")

    def run(self, source, ticket, now_ms):
        if not ticket.event_id:
            return Report(end_reason="error: no telemetry recorded for this time", seconds=1)
        if len(ticket.assignments) < self.answer_from:
            return Report(end_reason="oracle: not yet", seconds=self.seconds)
        event_id = source.replay(ticket.event_id).event_id
        if ticket.assignments[-1].task == "mitigate":
            injector = self.injectors.get(event_id, "")
            choice = REPAIRS.get(injector, "escalate")
            return Report(action={"action": choice, "why": f"oracle: the repair of a {injector or 'node'} injection"},
                          end_reason="oracle")
        roots = self.roots.get(event_id)
        if roots is None:                             # a live Ticket, or a request outside the recorded events
            return Report(end_reason="error: the oracle knows no answer for this Ticket (no injection record)",
                          seconds=1)
        causes = [{"component": c.split(":")[-1].split("/")[-1], "reason": f"injected {t}"} for c, t in roots]
        return Report(root_causes=causes, labels=[t for _, t in roots], end_reason="oracle", seconds=self.seconds,
                      evidence=[f"manifest: {t} injected on {c['component']}" for c, (_, t) in zip(causes, roots)],
                      examined=[c["component"] for c in causes])
