"""The domain objects, named as in the Super-agent domain model (docs/001-domain.md of dsh-superagent-prototype):

    Trigger      one message from a Source. Here an alert record (a rule on an entity OCCURRED, is PERSISTENT or
                 RECOVERED) or a person's message in the chat window. Immutable.
                 There is no Thread: an alert stream has none of its own, and one fault is handled at a time, so
                 while an alert Ticket is open every admitted alert goes to it (core/tickets.py). A Trigger's
                 `lane` only keeps the recordings of a replayed stream apart; a person's messages are on the
                 chat lane, and the Router routes each one (app/dispatch.py).
    Decision     the outcome of Eval on a batch of Triggers: accept, ignore, or would_accept (observe mode);
                 the Gate's drop / context / candidate outcomes are recorded as Decisions too.
    Mandate      what an accept grants: the strength (inferred for a bot's alert, explicit for a person's
                 request) and the matched rule. Immutable.
    Ticket       a unit of authorized work: one incident, opened on alerts, or one investigation a person asked
                 for. Holds the alerts it is subscribed to, the person's messages delivered to it, its Assignments
                 and what was said to a person. open -> ended (alerts recovered) or stopped (by a person).
    Assignment   one run of a worker on a Ticket, with the telemetry up to its dispatch time; a Ticket has several.
                 Which worker and what for is on the Assignment: the local worker diagnoses, the session worker
                 gives a third opinion or takes a person's message (core/tickets.py).
    Report       what an Assignment reports to its Ticket: a claim (a root cause), an answer (plain text, to a
                 person's question), nothing (blocked) or a broken run (failed). A Report is evidence; what the
                 Ticket concludes from its Reports is the Ticket's conclusion (core/tickets.py), because a worker
                 cannot tell whether another run will agree with it. A claim says when the fault began, which is
                 what tells one fault from the same thing happening again (core/tickets.relation).
"""
from dataclasses import dataclass, field
from datetime import datetime, timezone


def clock(ms):
    """An epoch-ms time as HH:MM:SS UTC, for logs and the Router's cards."""
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%H:%M:%S")


NOISE = "noise"     # a diagnosis that the alerts fired on their own: nothing is failing (the session worker's to give)
NO_ACTION = "none"  # a choice of no action (the session worker's propose_action): the alerts are to recover alone


def utc(ms):
    """An epoch-ms time as the Router's cards and the chat window show it: date, time and zone, so what it writes
    for a person can say UTC (messages showed a bare 16:32 to a person eight hours east) and a day-old time is
    not read as minutes old."""
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def stamp(ms):
    """An epoch-ms time with its date, for what may be days old (a past incident)."""
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")


@dataclass(frozen=True)
class Trigger:
    id: str
    lane: str               # the recording a replayed record came from ("" live); "chat" for a person's message
    time_ms: int
    kind: str = "alert"     # alert / message
    # an alert record
    status: str = ""        # OCCURRED / PERSISTENT / RECOVERED
    rule_id: str = ""
    entity_id: str = ""
    entity_type: str = ""
    entity_name: str = ""
    service: str = ""
    title: str = ""         # the rule's name, e.g. "payment 错误率告警"
    value: float = float("nan")
    threshold: float = float("nan")
    severity: str = ""
    note: str = ""          # how the Source made this record, when not the monitoring rule itself (sources/alerts.py)
    # a person's message
    text: str = ""
    author: str = ""

    @property
    def alert(self):
        """What makes two records the same alert: the rule on the entity."""
        return (self.rule_id, self.entity_id)


@dataclass
class Decision:
    time_ms: int
    trigger_ids: list
    outcome: str            # accept / attach / ignore / would_accept / drop / context / candidate, or a dispatch action
    reason: str
    rule_id: str = ""
    ticket_id: str = ""     # the Ticket opened (accept) or attached to
    by: str = "gate"        # gate / assessment / dispatch


@dataclass(frozen=True)
class Mandate:
    strength: str           # inferred (a bot's alert) or explicit (a person's request)
    rule_id: str
    trigger_ids: tuple


@dataclass
class Report:
    status: str = ""                                  # claim / answer / proposal / blocked / failed, set by the
                                                      # Ticket; dropped: the run was cut off (host restarted)
    root_causes: list = field(default_factory=list)   # [{"component", "reason", "began_ms"}], the first is the
                                                      # main claim; began_ms: when the worker says it began, or None
    labels: list = field(default_factory=list)        # fault types in rca_agent's casegen vocabulary
    end_reason: str = ""
    tool_calls: int = 0
    max_tool_calls: int = 0
    seconds: float = 0.0                              # how long the run took; advances the simulated clock
    transcript: str = ""                              # where the full episode was written
    evidence: list = field(default_factory=list)      # the run's own evidence lines for its claim (strings)
    examined: list = field(default_factory=list)      # services the run looked at (from its tool calls)
    text: str = ""                                    # a plain answer to a person's question (the session worker)
    action: dict = field(default_factory=dict)        # the action it chose on the conclusion (task `mitigate`):
                                                      # {"action": runbook.CHOICES key, "why", "evidence"}

    @property
    def component(self):
        return self.root_causes[0]["component"] if self.root_causes else ""

    @property
    def began_ms(self):
        return self.root_causes[0].get("began_ms") if self.root_causes else None


@dataclass
class Assignment:
    number: int
    dispatched_ms: int
    inputs: int                                       # Inputs on the Ticket at dispatch; more later = re-run
    report: Report | None = None
    ended_ms: int | None = None
    worker: str = "local"                             # local / session: who runs it (core/tickets.owed)
    task: str = "diagnose"                            # diagnose / third_opinion / person
    messages: int = 0                                 # of `inputs`, how many are a person's messages
    entry: str = ""                                   # the alert (Trigger id) a diagnosing run is asked about


@dataclass
class Ticket:
    id: str
    mandate: Mandate
    opened_ms: int
    event_id: str = ""                                # the recorded event it belongs to, when replaying
    alerts: list = field(default_factory=list)        # Triggers (OCCURRED) delivered to it; alerts[0] is the anchor
    recovered_ms: dict = field(default_factory=dict)  # alert -> when its latest RECOVERED record arrived
    request: str = ""                                 # a person's request this Ticket was opened on, if any
    window: tuple = ()                                # (start_ms, end_ms) the request asked about
    inputs: list = field(default_factory=list)        # a person's messages delivered to it (Triggers)
    assignments: list = field(default_factory=list)
    state: str = "open"                               # open / ended / stopped
    ended_ms: int | None = None
    end_reason: str = ""
    messages: list = field(default_factory=list)      # what a person was sent: {"time_ms", "text"}
    proposal: dict = field(default_factory=dict)      # the chosen action put to the person (executors/mitigate.py)
    withdrawn: list = field(default_factory=list)     # earlier proposals: withdrawn when the diagnosis was revised,
                                                      #   or followed by the next choice after one did not show
    conclusion: dict = field(default_factory=dict)    # what the Ticket holds from its Reports: {"component",
                                                      #   "fault_type", "state": preliminary / agreed, "by": the
                                                      #   Assignments that named it, "since_ms"}, and once an
                                                      #   action was taken on it, "outcome": whether the alerts
                                                      #   recovered after it (core/tickets.py)
    dissent: dict = field(default_factory=dict)       # one claim that named something else, awaiting a third opinion
    replaced: list = field(default_factory=list)      # earlier conclusions a revision replaced
    related: dict = field(default_factory=dict)       # an ended Ticket it stands to: {"ticket", "relation":
                                                      #   continuation / again / same_place}
    handler: str = ""                                 # a person who took the Ticket over ("" = the harness works it)
    asks: list = field(default_factory=list)          # what a person asked to be told: {"time_ms", "author", "when",
                                                      #   "text", "done_ms"}; when = recovered / agreed
    expect: dict = field(default_factory=dict)        # the latest prediction that the alerts recover on their own:
                                                      #   {"what": noise / none, "since_ms", "due_ms", "state":
                                                      #   pending / held / failed / moot} (core/engine.py)
    actions: list = field(default_factory=list)       # actions the harness ran: on a person's approval, or under
                                                      #   the Policy's standing Mandate (`standing`)

    @property
    def subscribed(self):
        return {t.alert for t in self.alerts}

    @property
    def recovered(self):
        """Alerts that are not firing now: recovered after their latest OCCURRED record. An alert that recovers and
        fires again is firing until its next recovery."""
        last = {}
        for t in self.alerts:
            last[t.alert] = max(last.get(t.alert, t.time_ms), t.time_ms)
        return {a for a, ms in self.recovered_ms.items() if ms >= last.get(a, ms)}

    @property
    def all_recovered(self):
        return bool(self.alerts) and self.subscribed <= self.recovered

    @property
    def input_count(self):
        return len(self.alerts) + len(self.inputs)

    @property
    def running(self):
        return bool(self.assignments) and self.assignments[-1].report is None

    @property
    def reports(self):
        """The Reports that said something: a dropped run (cut off by a restart) is not one of them."""
        return [a.report for a in self.assignments if a.report is not None and a.report.status != "dropped"]

    @property
    def claim(self):
        """The latest Report that named a root cause, or None."""
        return next((r for r in reversed(self.reports) if r.component), None)

    @property
    def diagnosis(self):
        """The conclusion's root cause, else ''. One run that disagrees does not change it (core/tickets.receive)."""
        return self.conclusion.get("component", "")

    @property
    def agreed(self):
        """Two runs named the conclusion: the same service, the same kind of fault. Agreement, not proof."""
        return self.conclusion.get("state") == "agreed"

    @property
    def backing(self):
        """The latest Report that named the conclusion, or None."""
        by = self.conclusion.get("by")
        return self.assignments[by[-1] - 1].report if by else None

    @property
    def services(self):
        return sorted({a.service for a in self.alerts})

    def end(self, now_ms, reason="alerts recovered", state="ended"):
        self.state, self.ended_ms, self.end_reason = state, now_ms, reason
