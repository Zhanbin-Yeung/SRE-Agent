"""The live alert Source: the monitoring rules evaluated on the VM's recorder as it writes, pushed here as they
exist, and the telemetry an Executor reads exported from it on demand.

The same rules as the recorded events (oncall/vm/alerts_stream.py runs the pipeline's own code on the VM), so what
reaches the Engine is the same kind of Trigger as a replay's, only now. The rules fire at one-minute ticks; the
stream prints a tick's records about 15 s after it (the spans' way to the recorder) and a reader thread here hands
them to the Engine at its next look (a quarter of a second), instead of the Engine asking once a minute and the VM
re-reading 40 minutes of spans each time. The connection is kept open; when it drops, the stream is started again
and prints its whole window, and an alert's OCCURRED record keeps its id and time (the pipeline hashes them from the
rule, the operation and the tick), so the Source emits only records it has not emitted yet (kept in the Store's kv,
so a restart does not replay them either).

The stream reports a firing alert at every tick (PERSISTENT) until it recovers. One it stops reporting while its
heartbeat goes on (it was down longer than its window, so the recovery fell outside what it read again) is closed
here after STALE_TICKS with a RECOVERED noted "no longer reported", as Alertmanager resolves an alert its source
stopped sending once the alert's end time passes; the replay closes alerts still firing when a recording ends the
same way. Without it, the alert's Ticket would never end and, one fault at a time, would take every later alert.

A Ticket's Executor needs telemetry: `LiveRecording` exports the window the Ticket is about from the recorder
(export_window.py on the VM, scrubbed of injection tooling as the recorded events are) and fetches it here; each
Assignment extends the export to its own dispatch time.
"""
import json
import queue
import threading
import time
from collections import deque
from pathlib import Path

from ..core.model import Trigger
from ..vm import PIPELINE_DIR, PYTHON, REMOTE_DIR, VM

MIN_MS = 60_000
STALE_TICKS = 4         # ticks without a report of a firing alert, the stream's heartbeat going on


class LiveRecording:
    """A window of the VM's telemetry, exported when an Executor needs it."""

    def __init__(self, vm, start_ms, end_ms, local_root):
        self.vm, self.window_start_ms, self.window_end_ms = vm, start_ms, end_ms
        self.event_id = f"live/{start_ms}-{end_ms}"
        self.local_root = Path(local_root)
        self.data_dir, self.exported_end_ms = None, None

    def prepare(self, now_ms):
        """Export up to `now_ms` (whole minutes) unless already exported that far."""
        end = min(now_ms, int(time.time() * 1000)) // MIN_MS * MIN_MS
        if self.exported_end_ms is not None and end <= self.exported_end_ms:
            return
        name = f"{self.window_start_ms}-{end}"
        remote = f"{REMOTE_DIR}/exports/{name}"
        code, out = self.vm.run(f"cd {PIPELINE_DIR} && sudo {PYTHON} export_window.py --start {self.window_start_ms} "
                                f"--end {end} --out {remote} --case-id {name} >/dev/null && echo exported",
                                timeout_s=900)
        if code != 0 or "exported" not in out:
            raise RuntimeError(f"export failed: {out[-300:]}")
        local = self.local_root / name
        code, out = self.vm.fetch(remote, local)
        if code != 0:
            raise RuntimeError(f"fetch failed: {out[-300:]}")
        self.data_dir, self.exported_end_ms, self.window_end_ms = local, end, max(self.window_end_ms, end)


class LiveAlerts:
    def __init__(self, store, vm=None, local_root="results/live/exports", window_min=40, baseline_min=20,
                 lookback_min=20, reconnect_s=10, log=lambda s: None):
        """`window_min`, `baseline_min`: the alert rules' window and the part of it a relative rule compares with
        (the recorded events: 40 and 20, the quiet 20 minutes before a fault); `lookback_min`: how far before a
        Ticket's first alert its telemetry is exported, which is what the diagnosis tools compare with."""
        self.store, self.vm, self.log = store, vm or VM(), log
        self.local_root, self.reconnect_s = local_root, reconnect_s
        self.window_min, self.baseline_min, self.lookback_min = window_min, baseline_min, lookback_min
        self.event_id = "live"
        self.window_start_ms, self.window_end_ms = 0, 0
        self._seen = set(store.kv_get("live-seen", []))
        self._firing = dict(store.kv_get("live-firing", {}))   # rule|entity -> its last report, while it fires
        self._recordings = {}
        self._arrived, self._held = queue.Queue(), []
        self._reader, self._proc, self._closed = None, None, False
        self.heartbeat = {}                           # the stream's last tick: {"tick_ms", "spans", "seconds", ...}
        self.said = deque(maxlen=20)                  # what the stream printed that is not a record (errors)

    def triggers(self):
        return []                                     # nothing is known in advance

    def take(self, now_ms):
        """The records that arrived since the last call and have not been emitted before, as Triggers. A record
        stamped after `now_ms` (the VM's clock ahead of this one) waits until the clock reaches it."""
        if self._reader is None:
            self._reader = threading.Thread(target=self._read, name="live-alerts", daemon=True)
            self._reader.start()
        beat = self.heartbeat.get("tick_ms")              # read before the queue: its tick's records are in it
        records, self._held = self._held, []
        while True:
            try:
                records.append(self._arrived.get_nowait())
            except queue.Empty:
                break
        fresh, firing = [], dict(self._firing)
        for r in sorted(records, key=lambda r: r["time_ms"]) + self._stale(beat, records):
            if r["time_ms"] > now_ms:
                self._held.append(r)
                continue
            alert = f"{r['rule_id']}|{r['entity_id']}"
            if r["status"] == "RECOVERED":
                firing.pop(alert, None)
            elif r["time_ms"] >= firing.get(alert, {}).get("time_ms", 0):
                firing[alert] = r
            key = f"{r['alert_id']}#{r['status']}@{r['time_ms']}"
            if key in self._seen:
                continue
            self._seen.add(key)
            fresh.append(r)
        if fresh:
            self.store.kv_set("live-seen", sorted(self._seen)[-5000:])
        if firing != self._firing:
            self._firing = firing
            self.store.kv_set("live-firing", firing)
        return self._as_triggers(fresh)

    def _stale(self, beat, records):
        """A RECOVERED for each firing alert the stream has not reported for STALE_TICKS while its heartbeat went on
        (the module docstring)."""
        if beat is None:
            return []
        reported = {f"{r['rule_id']}|{r['entity_id']}" for r in records}
        return [r | {"status": "RECOVERED", "time_ms": beat, "value": None, "note": "no longer reported"}
                for alert, r in self._firing.items()
                if alert not in reported and beat - r["time_ms"] >= STALE_TICKS * MIN_MS]

    def close(self):
        self._closed = True
        if self._proc is not None and self._proc.poll() is None:
            self._proc.terminate()

    def _read(self):
        """The reader thread: keep the stream running and queue what it prints."""
        cmd = (f"sudo {PYTHON} -u {REMOTE_DIR}/alerts_stream.py --minutes {self.window_min} "
               f"--baseline-minutes {self.baseline_min}")
        while not self._closed:
            self._proc = proc = self.vm.stream(cmd)
            for line in proc.stdout:
                if not line.startswith("{"):
                    self.said.append(line.rstrip())
                    continue
                r = json.loads(line)
                if r.get("heartbeat"):
                    self.heartbeat = r | {"received_ms": int(time.time() * 1000)}
                else:
                    self._arrived.put(r)
            proc.wait()
            if self._closed:
                return
            self.log(f"  alert stream ended (exit {proc.returncode}): {' | '.join(list(self.said)[-3:])}; "
                     f"starting it again in {self.reconnect_s} s")
            time.sleep(self.reconnect_s)

    def _as_triggers(self, records):
        triggers = []
        for r in records:
            triggers.append(Trigger(id=f"{r['alert_id']}#{r['status']}@{r['time_ms']}", lane="",
                                    time_ms=int(r["time_ms"]), status=r["status"], rule_id=r["rule_id"],
                                    entity_id=r["entity_id"], entity_type=r["entity_type"],
                                    entity_name=r["entity_name"], service=r["service"], title=r["rule_name"],
                                    value=float(r["value"]) if r.get("value") is not None else float("nan"),
                                    threshold=float(r["threshold"]), severity=r["severity"],
                                    note=r.get("note", "")))
        return triggers

    def event_at(self, start_ms, end_ms=None):
        """A recording of the window a Ticket is about, exported when its Executor runs."""
        end_ms = start_ms if end_ms is None else end_ms
        start = start_ms - (0 if end_ms > start_ms else self.lookback_min * MIN_MS)
        rec = LiveRecording(self.vm, start // MIN_MS * MIN_MS, end_ms, self.local_root)
        self._recordings[rec.event_id] = rec
        return rec

    def replay(self, event_id):
        if event_id not in self._recordings:
            start, end = event_id.split("/")[1].split("-")
            self._recordings[event_id] = LiveRecording(self.vm, int(start), int(end), self.local_root)
        return self._recordings[event_id]
