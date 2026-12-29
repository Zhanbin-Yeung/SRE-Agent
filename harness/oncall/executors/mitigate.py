"""The mitigation Executor: the second kind of worker, which acts instead of investigating.

It runs after the first one: once a Ticket has a diagnosis (its conclusion, preliminary or agreed), the session
worker chooses what to do about it from the incident's evidence (task `mitigate`), and `action` makes its choice
into the runbook's commands on the diagnosed service (executors/runbook.py: `build`, which refuses what cannot act
on this diagnosis). An action under the Policy's standing Mandate runs at once and the person is told; any other is
put to the person at the window as a proposal, and only their approval (dispatch action `approve`: an explicit
Mandate for one action) makes it run. The commands go through a channel
(`Commands.run(cmd)`: the VM over SSH, or a fake in tests and replays) and the outcome is recorded on the Ticket.
Three facts are kept apart: the commands ran (`ok`), the alerts recovered (the Ticket ends, the record says how long
after the action), and the action showed (`effective`: the alerts recovered within the runbook's settle time for
that action). What the action's outcome says about the diagnosis it rested on is the Engine's to draw
(core/engine.py: `outcome` on the conclusion).

Rehearsal (the default everywhere but a live run that asks for it) runs the action's rehearsal commands, which
touch nothing.
"""
from dataclasses import asdict

from ..core.model import NOISE
from ..core.tickets import service_name
from . import runbook


class FakeCommands:
    """A channel that runs nothing: records the commands and reports them done."""

    def __init__(self):
        self.ran = []

    def run(self, cmd, timeout_s=120):
        self.ran.append(cmd)
        return 0, f"(not run) {cmd}"


class Mitigation:
    def __init__(self, commands, rehearsal=True):
        self.commands, self.rehearsal = commands, rehearsal

    @staticmethod
    def wanted(ticket):
        """Whether the Ticket's conclusion is something to repair: judged noise, nothing is failing."""
        report = ticket.backing
        if report is None:
            return False
        return NOISE not in ((report.labels[0] if report.labels else ""), service_name(report.component))

    @staticmethod
    def nothing_to_run(ticket):
        """Why no action of the runbook can act on the conclusion (a node's fault, a component that is not one of
        the shop's deployments), or '': then a person is told at once, with nothing to choose."""
        report = ticket.backing
        fault = report.labels[0] if report.labels else ""
        for choice in runbook.CHOICES:
            if choice == "escalate":
                continue
            try:
                runbook.build(choice, report.component, fault)
                return ""
            except runbook.NotApplicable as exc:
                why = str(exc)
        return why

    def action(self, ticket, choice):
        """The proposal for a chosen action ({"action", "why", "evidence"}, the session worker's), on the Ticket's
        conclusion; raises runbook.NotApplicable when it cannot act on it."""
        report = ticket.backing
        fault = report.labels[0] if report.labels else ""
        why = str(choice.get("why", "")).strip()
        a = runbook.build(str(choice.get("action", "")), report.component, fault, why=why)
        tried = sorted({x["kind"] for x in ticket.actions if x.get("effective") is False
                        and x["service"] == service_name(report.component)})
        return asdict(a) | {"fault_type": fault, "dry_run": self.rehearsal, "settle_ms": a.settle_ms, "tried": tried,
                            "why": why, "evidence": [str(e) for e in choice.get("evidence") or [] if str(e).strip()]}

    def escalation(self, ticket, why):
        """A person, with `why` and how the conclusion's kind of fault is repaired by hand."""
        return self.action(ticket, {"action": "escalate", "why": why})

    def _run(self, cmds):
        outputs, ok = [], True
        for cmd in cmds:
            code, out = self.commands.run(cmd)
            outputs.append({"command": cmd, "code": code, "output": out[-600:]})
            if code != 0:
                ok = False
                break
        return {"ok": ok, "dry_run": self.rehearsal, "ran": outputs}

    def run(self, action):
        """Run the action's commands (its rehearsal ones in rehearsal); returns the outcome."""
        return self._run(action["rehearsal"] if self.rehearsal else action["commands"])

    def undo(self, action):
        """Take back an action that really ran, with the commands it carries for that."""
        return self._run(action["undo_commands"])
