"""The monitoring rules evaluated as the recorder writes, each tick's alert records printed the moment they exist:
the alert platform a live deployment would have, pushing instead of being asked.

Runs on the VM as long as the live Source's SSH connection stays open (installed by oncall.vm.VM.install), with the
case-generation pipeline's own rule and scrub code so the records are the same kind the recorded events hold:

    sudo ~/casegen/venv/bin/python ~/oncall/alerts_stream.py --minutes 40 --baseline-minutes 20

The rules are checked once a minute on whole-minute statistics and fire after two checks in a row (rca_pipeline/
alerts.py), so an alert exists only at a tick; what this process removes is the wait between a tick and someone
asking, and the re-reading. It reads every span once: at start the last `minutes` from the recorder's files, then
the collector's active file as it grows (following it across rotation), keeping the spans of the window in memory.
At each tick, GRACE_MS after it (the time the spans of the tick's minute take to reach the file), it computes the
rules' values over the window [tick - minutes, tick] with the pipeline's own code and takes one step of each
alert's state (`Rules`), prints the tick's records as JSON lines, then a heartbeat line ({"tick_ms", "spans",
"seconds"}). Each tick is judged once, as a monitoring platform evaluates each interval once.

It ends when its output is closed (the SSH connection dropped: the next write fails), so nothing is left running.
"""
import argparse
import hashlib
import json
import os
import sys
import time

HOME = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))       # ~/oncall/.. also under sudo
sys.path.insert(0, os.path.join(HOME, "casegen", "pipeline"))

import numpy as np  # noqa: E402
import orjson  # noqa: E402
import pyarrow as pa  # noqa: E402
import pyarrow.compute as pc  # noqa: E402

from rca_pipeline import alerts, scrub  # noqa: E402
from rca_pipeline.extract import _json, _split_resource  # noqa: E402
from rca_pipeline.recorder import RECORDER_DIR, attrs, files_for_window, iter_batches  # noqa: E402

MIN_MS = 60_000
GRACE_MS = 15_000     # spans reached the active file at most 11.6 s after they ended (VM, 28k spans, 2026-11-06)
SEED = "live"         # the tick phase (alerts.evaluate): the same as the polled evaluation's
KEEP = ["service", "span_name", "kind", "start_ns", "duration_ns", "status_code"]   # what the rules read


def span_table(batches):
    """OTLP export requests -> the spans as extract.spans builds them, scrubbed as the recorded events are (no
    flagd, no calls to it), cut to the columns the rules read."""
    c = {k: [] for k in ("service", "span_name", "kind", "start_ns", "duration_ns", "status_code", "status_message",
                         "attributes", "events")}
    for b in batches:
        for rs in b.get("resourceSpans", []):
            rc, _ = _split_resource(rs.get("resource", {}))
            for ss in rs.get("scopeSpans", []):
                for s in ss.get("spans", []):
                    st = int(s["startTimeUnixNano"])
                    status = s.get("status", {})
                    c["service"].append(rc["service"])
                    c["span_name"].append(s.get("name", ""))
                    c["kind"].append(int(s.get("kind", 0)))
                    c["start_ns"].append(st)
                    c["duration_ns"].append(int(s["endTimeUnixNano"]) - st)
                    c["status_code"].append(int(status.get("code", 0)))
                    c["status_message"].append(status.get("message", ""))
                    c["attributes"].append(_json(attrs(s.get("attributes"))))
                    c["events"].append(_json([{"name": e.get("name")} for e in s.get("events", [])])
                                       if s.get("events") else "")
    t = pa.table({k: (pa.array(v, pa.int64()) if k in ("kind", "start_ns", "duration_ns", "status_code")
                      else pa.array(v, pa.string())) for k, v in c.items()})
    t, _ = scrub.spans(t)
    return t.select(KEEP)


class ActiveFile:
    """The collector's active file, read as it grows. The collector rotates it by renaming it and starting a new
    one, so the open handle is read to its end before the new file is opened."""

    def __init__(self, path):
        self.path = path
        self.fh = open(path, "rb")
        self.inode = os.fstat(self.fh.fileno()).st_ino
        self.rest = b""

    def lines(self):
        """The complete lines written since the last call."""
        out = self._read()
        try:
            rotated = os.stat(self.path).st_ino != self.inode
        except FileNotFoundError:          # between the rename and the new file
            rotated = False
        if rotated:
            out += self._read()
            if self.rest.strip():
                out.append(self.rest)
            self.fh.close()
            self.fh, self.rest = open(self.path, "rb"), b""
            self.inode = os.fstat(self.fh.fileno()).st_ino
            out += self._read()
        return out

    def _read(self):
        data = self.fh.read()
        if not data:
            return []
        *lines, self.rest = (self.rest + data).split(b"\n")
        return [x for x in lines if x.strip()]


def parse(lines):
    for line in lines:
        try:
            yield orjson.loads(line)
        except orjson.JSONDecodeError:
            continue


class Window:
    """The spans of the last `minutes` (plus a margin for spans that started before it and arrive late)."""

    def __init__(self, minutes):
        self.keep_ns = (minutes + 5) * MIN_MS * 1_000_000
        self.parts = []

    def add(self, table):
        if table.num_rows:
            self.parts.append(table)

    def spans(self, start_ms, end_ms):
        lo, hi = start_ms * 1_000_000, end_ms * 1_000_000
        cut = hi - self.keep_ns
        self.parts = [p for p in self.parts if pc.max(p.column("start_ns")).as_py() >= cut]
        if not self.parts:
            return pa.table({k: pa.array([], pa.int64() if k in KEEP[2:] else pa.string()) for k in KEEP})
        t = pa.concat_tables(self.parts)
        s = t.column("start_ns")
        return t.filter(pc.and_(pc.greater_equal(s, lo), pc.less(s, hi)))

    @property
    def rows(self):
        return sum(p.num_rows for p in self.parts)


def ticks_after(ms, phase_ms):
    """The first tick at or after `ms`: ticks end at whole minutes + 1 s + phase (alerts.features' t0)."""
    base = ms // MIN_MS * MIN_MS + 1000 + phase_ms
    while base < ms:
        base += MIN_MS
    while base - MIN_MS >= ms:
        base -= MIN_MS
    return base


class Rules:
    """The monitoring rules' state from tick to tick, as a monitoring platform keeps it (Prometheus keeps each alert
    by its rule and labels between evaluations). At each tick the values come from the pipeline's own features over
    the window (rca_pipeline/alerts.features), and the pipeline's state machine (alerts.evaluate: firing after
    PENDING_TICKS checks in a row, RECOVERED on the first quiet one) takes one step per rule and operation. So:

    - an alert keeps the id it got when it began for as long as it fires. Running the state machine over the last
      `minutes` again at every tick, as before, gave an alert that outlived the window a new OCCURRED every minute;
    - a rule that compares with the operation's baseline (the p99 rise, the call-count drop) keeps the baseline from
      before it began to hold, until it is quiet again. With the window's first minutes as the baseline, a fault
      that lasted that long became the baseline, and the rule stopped holding with no RECOVERED: its Ticket could
      not end. It is held for one window at most, then taken again from the window as for a rule just starting: a
      baseline taken in a disturbance (the end of a traffic surge, a recovery) made the rule hold for good once the
      operation was back to normal (live on the VM, 2026-11-19: a call-count drop against a surge, an hour long).
    - a call-count drop needs an operation that had calls in every minute of the window before the tick: one absent
      from some of it has no steady call count to drop from. The pipeline's baseline is the time before the
      injection; a live window's first part can hold a fault's own minutes, and a series that only a fault produced
      (live on the VM, 2026-11-20: the frontend's cart requests named bare `POST` while the cart's store was down,
      for 9 minutes) read as a 100 % drop once it was gone, as soon as the baseline was made of those minutes. The
      first step after a start sees only the window it reads, so there this holds for what the window holds.

    The first step (at start, or when the stream is started again) goes through the whole window, so an alert that
    began in it has the id it had before."""

    RELATIVE = ("rt_p99_rise", "count_drop")
    VALUES = ("errors_1m", "error_pct_1m", "avg_ms_1m", "p99_ms_1m", "p99_rise_pct_3m", "count_drop_pct_1m")

    def __init__(self):
        self.state = {}       # (rule_id, service, span_name) -> (firing, streak, alert_id), while pending or firing
        self.base = {}        # (service, span_name) -> (calls, p99, held since ms), while a relative rule holds there
        self.last_ms = 0      # the last tick stepped
        self.hold_ms = 0      # how long a baseline is held at most: the window

    def step(self, window, tick_ms, minutes, baseline_minutes, phase_ms):
        """The records of the ticks up to `tick_ms` not stepped yet. The window starts on a whole minute, so the
        ticks fall where they always do."""
        start = tick_ms - 1000 - phase_ms - minutes * MIN_MS
        end_base = start + baseline_minutes * MIN_MS
        self.hold_ms = minutes * MIN_MS
        f = alerts.features(window.spans(start, tick_ms), start, tick_ms, end_base, phase_ms)
        window_base, ticks = {}, ([tick_ms] if tick_ms > self.last_ms else [])
        if not f.empty:
            for op, g in f[f["tick_ms"] <= end_base].groupby(["service", "span_name"]):
                window_base[op] = (float(g["calls_1m"].median()), float(g["p99_ms_1m"].median()))
            idle = f[f["calls_1m"] == 0].groupby(["service", "span_name"])["tick_ms"].min()   # first idle tick
            ticks = sorted(t for t in set(f["tick_ms"]) if t > self.last_ms)
        out = []
        for t in ticks:
            rows = ({(r["service"], r["span_name"]): r for r in f[f["tick_ms"] == t].to_dict("records")}
                    if not f.empty else {})
            for op in sorted(set(rows) | {(svc, name) for _, svc, name in self.state}):
                steady = op in rows and not (op in idle.index and idle[op] < t)
                out += self._op(op, rows.get(op), window_base.get(op, (np.nan, np.nan)), int(t), steady)
            self.last_ms = int(t)
        return sorted(out, key=lambda r: (r["time_ms"], r["entity_id"], r["rule_id"]))

    def _values(self, op, row, window_base, steady):
        """The rules' values for one operation at one tick: the window's, or, while the operation's baseline is held,
        the relative ones against that baseline (the 3-minute p99 is recovered from the window's own rise). No
        call-count drop for an operation that was not steady before the tick."""
        if row is None:                                   # no spans of it in the window any more
            return dict.fromkeys(self.VALUES, np.nan)
        v = {k: float(row[k]) for k in self.VALUES}
        if op not in self.base:
            if not steady:
                v["count_drop_pct_1m"] = np.nan
            return v
        calls, p99, _ = self.base[op]
        rise, now_base = v["p99_rise_pct_3m"], window_base[1]
        p99_3m = now_base * (1 + rise / 100) if np.isfinite(rise) and np.isfinite(now_base) else np.nan
        v["p99_rise_pct_3m"] = 100.0 * (p99_3m / p99 - 1) if np.isfinite(p99_3m) and np.isfinite(p99) and p99 > 0 \
            else np.nan
        v["count_drop_pct_1m"] = 100.0 * (1 - float(row["calls_1m"]) / calls) \
            if np.isfinite(calls) and calls >= alerts.COUNT_DROP_MIN_BASE else np.nan
        return v

    def _op(self, op, row, window_base, tick_ms, steady=True):
        svc, name = op
        values, out = self._values(op, row, window_base, steady), []
        for rule_id, suffix, statement, key, thr in alerts.RULES:
            firing, streak, alert_id = self.state.get((rule_id, svc, name), (False, 0, None))
            v = values[key]
            streak = streak + 1 if np.isfinite(v) and v > thr else 0
            now = streak >= alerts.PENDING_TICKS or (firing and streak > 0)
            if now and not firing:
                status = "OCCURRED"
                alert_id = hashlib.sha1(f"{rule_id}|{svc}|{name}|{tick_ms}".encode()).hexdigest()[:16]
            elif now:
                status = "PERSISTENT"
            elif firing:
                status = "RECOVERED"
            else:
                status = None
            if now or streak:
                self.state[(rule_id, svc, name)] = (now, streak, alert_id)
            else:
                self.state.pop((rule_id, svc, name), None)
            if status:
                out.append({
                    "time_ms": tick_ms, "alert_id": alert_id, "status": status, "severity": "CRITICAL",
                    "rule_id": rule_id, "rule_name": f"{svc} {suffix}",
                    "rule_statement": f"应用提供服务统计 {statement} 触发紧急告警。", "for_checks": alerts.PENDING_TICKS,
                    "entity_id": f"operation:{svc}::{name}", "entity_type": "operation",
                    "entity_name": f"{svc}::{name}", "service": svc, "operation": name,
                    "threshold": float(thr), "value": round(float(v), 4) if np.isfinite(v) else None,
                    "message": (f"应用提供服务统计 接口名称: {name} {statement} 触发紧急告警，当前值 {v:.4f}"
                                if np.isfinite(v) else f"应用提供服务统计 接口名称: {name} 告警恢复"),
                })
        if any((r, svc, name) in self.state for r in self.RELATIVE):
            held = self.base.get(op)
            if held is None or tick_ms - held[2] > self.hold_ms:   # a call count only from a steady operation
                self.base[op] = (window_base[0] if steady else np.nan, window_base[1], tick_ms)
        else:
            self.base.pop(op, None)
        return out


def emit(obj):
    sys.stdout.write(json.dumps({k: (None if (isinstance(v, float) and v != v) else v) for k, v in obj.items()},
                                ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=int, default=40)
    ap.add_argument("--baseline-minutes", type=int, default=20)
    a = ap.parse_args()
    phase_ms = int(hashlib.sha1(SEED.encode()).hexdigest(), 16) % 60 * 1000
    root = RECORDER_DIR / "traces"

    # open the active file first, then read everything before it: a rotation in between leaves the renamed file
    # both listed and open, and it is read once, through the handle
    active = ActiveFile(root / "traces.jsonl")
    size = os.fstat(active.fh.fileno()).st_size
    now = int(time.time() * 1000)
    window = Window(a.minutes)
    for p in files_for_window("traces", now - (a.minutes + 5) * MIN_MS, now):
        if p.name == "traces.jsonl" or (p.suffix == ".jsonl" and os.stat(p).st_ino == active.inode):
            continue
        window.add(span_table(iter_batches(p)))
    head = active.fh.read(size)
    *lines, active.rest = head.split(b"\n")
    window.add(span_table(parse(lines)))

    rules = Rules()
    tick = ticks_after(int(time.time() * 1000) - GRACE_MS, phase_ms) - MIN_MS   # the last tick already due
    while True:
        window.add(span_table(parse(active.lines())))
        if time.time() * 1000 < tick + GRACE_MS:
            time.sleep(1)
            continue
        t0 = time.time()
        for r in rules.step(window, tick, a.minutes, a.baseline_minutes, phase_ms):
            emit(r)
        emit({"heartbeat": True, "tick_ms": tick, "spans": window.rows, "seconds": round(time.time() - t0, 1)})
        tick += MIN_MS


if __name__ == "__main__":
    try:
        main()
    except (BrokenPipeError, KeyboardInterrupt):
        os._exit(0)
