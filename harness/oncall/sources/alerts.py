"""The alert Source: recorded alert records as Triggers, each on its lane.

The alert Source replays recorded injection events of rca_agent's casegen data: `events/<event>/alerts_all.parquet`
holds every alert record of the event's 40-minute window (20 quiet minutes, the fault, its recovery), computed from
the recorded telemetry with the same rules and OCCURRED / PERSISTENT / RECOVERED state machine as RCA100's alert
platform; `events/<event>/data/` holds the telemetry the Executor reads. Replaying the records by their timestamps
is what a live deployment would see from a loop that runs the rules every minute; nothing downstream knows the
difference.

Lanes: an alert's `lane` is the recording it came from, so the open alert Ticket of one recorded event never takes
another's alerts (consecutive recordings overlap by half a minute). That is the replay's form of the harness's
assumption that one fault happens at a time: the live Source (sources/live.py) has a single lane, where two faults
close in time would go to one Ticket.

`AlertReplay` is one event; `AlertStream` is several events in time order as one stream (a day on call), with
Trigger ids and lanes prefixed by their event so a Ticket knows which telemetry to read and the scorer which
injection it belongs to. Both answer `replay(event_id)` with the one event's replay. A recording ends 40 minutes
after it began, and in some events an alert is still firing then; a live platform would have reported its recovery
later, the recording cannot, so the stream closes such alerts with a RECOVERED record at the window's end (noted
"recording ended"), or the Ticket would stay open into the next event and take its alerts.
"""
import json
from dataclasses import replace
from pathlib import Path

import pandas as pd

from .. import RCA_AGENT
from ..core.model import Trigger

RAW = RCA_AGENT / "data/raw"
CASEGEN = RAW / "casegen"
# both laid out alike; casegen_eval holds the second round of injections (other targets and intensities), kept
# for evaluation only: the student never trained on it
DATASETS = {"casegen": CASEGEN, "casegen_eval": RAW / "casegen_eval"}


class AlertReplay:
    """One event's alert stream in time order, and where its telemetry is."""

    def __init__(self, event_id, root=CASEGEN):
        self.event_id = event_id
        self.dir = root / "events" / event_id
        self.data_dir = self.dir / "data"
        window = json.loads((self.data_dir / "task.json").read_text())["window"]
        self.window_start_ms, self.window_end_ms = int(window["start_ms"]), int(window["end_ms"])
        self._records = pd.read_parquet(self.dir / "alerts_all.parquet").sort_values("time_ms", kind="stable")

    def replay(self, event_id=""):
        return self

    def event_at(self, start_ms, end_ms=None):
        """The recorded event whose window overlaps [start_ms, end_ms] (a moment when end_ms is None), or None:
        what an Executor can read telemetry for. A window that runs past the recording is cut to it."""
        end_ms = start_ms if end_ms is None else end_ms
        return self if start_ms <= self.window_end_ms and end_ms >= self.window_start_ms else None

    def triggers(self):
        triggers = []
        for r in self._records.to_dict("records"):
            time_ms, status = int(r["time_ms"]), str(r["status"])
            alert_id = r.get("alert_id") or f"{r['rule_id']}:{r['entity_id']}:{time_ms}"
            triggers.append(Trigger(
                id=f"{alert_id}#{status}@{time_ms}", lane="", time_ms=time_ms, status=status,
                rule_id=str(r["rule_id"]), entity_id=str(r["entity_id"]), entity_type=str(r["entity_type"]),
                entity_name=str(r["entity_name"]), service=str(r["service"]), title=str(r["rule_name"]),
                value=float(r["value"]) if pd.notna(r["value"]) else float("nan"),
                threshold=float(r["threshold"]) if pd.notna(r["threshold"]) else float("nan"),
                severity=str(r["severity"])))
        return triggers


class AlertStream:
    """Several events' alert streams as one, in time order."""

    def __init__(self, event_ids, root=CASEGEN):
        self.replays = {e: AlertReplay(e, root) for e in event_ids}
        self.event_id = "stream"
        self.window_start_ms = min(r.window_start_ms for r in self.replays.values())
        self.window_end_ms = max(r.window_end_ms for r in self.replays.values())

    def replay(self, event_id):
        return self.replays[event_id]

    def event_at(self, start_ms, end_ms=None):
        """The recorded event overlapping the window most."""
        end_ms = start_ms if end_ms is None else end_ms
        overlapping = [(min(end_ms, r.window_end_ms) - max(start_ms, r.window_start_ms), r)
                       for r in self.replays.values() if r.event_at(start_ms, end_ms)]
        return max(overlapping, key=lambda x: x[0])[1] if overlapping else None

    def triggers(self):
        out = []
        for event_id, r in self.replays.items():
            triggers = r.triggers()
            last = {}
            for t in triggers:
                last[t.alert] = t
            for t in last.values():
                if t.status != "RECOVERED":
                    end = r.window_end_ms
                    triggers.append(replace(t, id=f"{t.id.split('#')[0]}#RECOVERED@{end}", time_ms=end,
                                            status="RECOVERED", value=float("nan"), note="recording ended"))
            out.extend(replace(t, id=f"{event_id}/{t.id}", lane=f"{event_id}/") for t in triggers)
        return sorted(out, key=lambda t: t.time_ms)
