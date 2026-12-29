"""The Sources and the VM scripts: the live alert Source, the recorder-side alert stream, and the flag and
restore scripts.

    python -m pytest tests
"""
import json

from oncall import RCA_AGENT
from oncall.core.store import MemoryStore
from helpers import utc_ms


def test_live_source_streams():
    """The stream's records become Triggers once, on the Source's one lane; a record stamped ahead of the clock waits
    for it; a dropped stream is started again and its repeated window emits nothing new; a restart keeps what was
    seen; heartbeats are kept, not emitted."""
    import time as _time
    from oncall.sources.live import LiveAlerts

    class FakeProc:
        def __init__(self, lines):
            self.stdout, self.returncode = iter(lines), 255

        def wait(self):
            return self.returncode

        def poll(self):
            return self.returncode

    class FakeVM:
        def __init__(self, records):
            self.records, self.calls = records, 0

        def stream(self, cmd):
            self.calls += 1
            beat = json.dumps({"heartbeat": True, "tick_ms": self.records[-1]["time_ms"], "spans": 9, "seconds": 0.1})
            return FakeProc([json.dumps(r) + "\n" for r in self.records] + [beat + "\n", "Connection closed\n"])

    def take_all(live, now_ms, want):
        got = []
        for _ in range(200):
            got += live.take(now_ms)
            if len(got) >= want:
                return got
            _time.sleep(0.01)
        return got

    t0 = utc_ms(7, 34, 28)
    rec = lambda i, status, ms: {"time_ms": ms, "alert_id": f"a{i}", "status": status, "severity": "CRITICAL",  # noqa: E731
                                 "rule_id": "error_rate", "entity_id": f"operation:payment::op{i}",
                                 "entity_type": "operation", "entity_name": f"payment::op{i}", "service": "payment",
                                 "rule_name": "payment 错误率告警", "threshold": 5.0, "value": 42.0}
    records = [rec(1, "OCCURRED", t0), rec(2, "OCCURRED", t0 + 60000), rec(1, "PERSISTENT", t0 + 60000),
               rec(1, "RECOVERED", t0 + 120000), rec(2, "RECOVERED", t0 + 120000), rec(3, "OCCURRED", t0 + 10 * 60000)]
    store, vm, said = MemoryStore(), FakeVM(records), []
    live = LiveAlerts(store, vm, reconnect_s=0.01, log=said.append)
    first = take_all(live, t0 + 9 * 60000, 5)                         # the last record is ahead of the clock
    assert [t.id for t in first] == ["a1#OCCURRED@" + str(t0), "a2#OCCURRED@" + str(t0 + 60000),
                                     "a1#PERSISTENT@" + str(t0 + 60000), "a1#RECOVERED@" + str(t0 + 120000),
                                     "a2#RECOVERED@" + str(t0 + 120000)] and {t.lane for t in first} == {""}
    assert [t.alert for t in take_all(live, t0 + 10 * 60000, 1)] == [("error_rate", "operation:payment::op3")]
    take_all(live, t0 + 11 * 60000, 99)                               # the stream ends and is started again
    assert vm.calls >= 2 and live.take(t0 + 11 * 60000) == []         # nothing new the second time
    assert "Connection closed" in said[0] and live.heartbeat["tick_ms"] == t0 + 10 * 60000
    live.close()
    again = LiveAlerts(store, FakeVM(records), reconnect_s=0.01)      # a restart: the seen set came from the Store
    assert take_all(again, t0 + 12 * 60000, 1) == []
    again.close()


def test_live_source_closes_an_alert_no_longer_reported():
    """A firing alert the stream stops reporting while its heartbeat goes on (it was down longer than its window)
    is closed after STALE_TICKS with a RECOVERED noted as such; one reported at every tick is not; what is firing
    is kept in the Store, so a restart of the harness still closes it."""
    import time as _time
    from oncall.sources.live import STALE_TICKS, LiveAlerts

    class FakeVM:
        def __init__(self, lines):
            self.lines = lines

        def stream(self, cmd):
            lines, self.lines = self.lines, []
            return type("P", (), {"stdout": iter(lines), "returncode": 0, "wait": lambda s: 0, "poll": lambda s: 0})()

    t0 = utc_ms(7, 34, 28)
    rec = lambda i, status, ms: json.dumps({"time_ms": ms, "alert_id": f"a{i}", "status": status,  # noqa: E731
                                            "severity": "CRITICAL", "rule_id": "error_rate",
                                            "entity_id": f"operation:payment::op{i}", "entity_type": "operation",
                                            "entity_name": f"payment::op{i}", "service": "payment",
                                            "rule_name": "payment 错误率告警", "threshold": 5.0, "value": 42.0}) + "\n"
    beat = lambda ms: json.dumps({"heartbeat": True, "tick_ms": ms, "spans": 9, "seconds": 0.1}) + "\n"  # noqa: E731
    lines = [rec(1, "OCCURRED", t0), rec(2, "OCCURRED", t0), beat(t0)]
    for k in range(1, STALE_TICKS + 1):                           # a2 is reported at every tick, a1 no more
        lines += [rec(2, "PERSISTENT", t0 + k * 60000), beat(t0 + k * 60000)]
    store = MemoryStore()
    live = LiveAlerts(store, FakeVM(lines), reconnect_s=60)
    got = []
    for _ in range(200):
        got += live.take(t0 + 10 * 60000)
        if any(t.status == "RECOVERED" for t in got):
            break
        _time.sleep(0.01)
    closed = [t for t in got if t.status == "RECOVERED"]
    assert [(t.alert, t.time_ms, t.note) for t in closed] == [
        (("error_rate", "operation:payment::op1"), t0 + STALE_TICKS * 60000, "no longer reported")]
    assert list(store.kv_get("live-firing", {})) == ["error_rate|operation:payment::op2"]
    live.close()


def test_alert_stream_reads_the_recorder_once(tmp_path, monkeypatch):
    """The VM side of the stream on a recorder directory: the active file followed across a rotation without losing
    or repeating a line, flagd's spans dropped as in the recorded events, the window cut by span start, and the
    evaluated window starting on a whole minute so the ticks fall where they always do."""
    import sys
    sys.path.insert(0, str(RCA_AGENT / "casegen/pipeline"))
    from oncall.vm import alerts_stream as st

    def batch(service, name, start_ms, n=1):
        spans = [{"name": name, "kind": 2, "startTimeUnixNano": str((start_ms + i) * 1_000_000),
                  "endTimeUnixNano": str((start_ms + i + 5) * 1_000_000), "status": {}} for i in range(n)]
        return json.dumps({"resourceSpans": [{"resource": {"attributes": [
            {"key": "service.name", "value": {"stringValue": service}}]}, "scopeSpans": [{"spans": spans}]}]})

    traces = tmp_path / "traces"
    traces.mkdir()
    active = traces / "traces.jsonl"
    active.write_text(batch("cart", "GetCart", 1000) + "\n" + batch("cart", "GetCart", 2000)[:30])   # a half line
    f = st.ActiveFile(active)
    assert len(f.lines()) == 1
    with open(active, "a") as fh:
        fh.write(batch("cart", "GetCart", 2000)[30:] + "\n" + batch("flagd", "flagd.Resolve", 3000) + "\n")
    active.rename(traces / "traces-2026-11-06T16-10-16.183-size.jsonl")      # the collector rotates
    active.write_text(batch("checkout", "PlaceOrder", 4000, n=3) + "\n")
    lines = f.lines()
    assert len(lines) == 3 and f.lines() == []
    table = st.span_table(st.parse(lines))
    assert table.column("service").to_pylist() == ["cart", "checkout", "checkout", "checkout"]   # flagd dropped

    w = st.Window(minutes=40)
    w.add(table)
    assert w.spans(4001, 4003).num_rows == 2 and w.rows == 4

    phase = 37_000
    tick = st.ticks_after(utc_ms(7, 35, 0), phase)
    assert tick == utc_ms(7, 35, 38) and st.ticks_after(tick, phase) == tick
    seen = {}
    monkeypatch.setattr(st.alerts, "features", lambda spans, start, end, base, phase: seen.update(
        start=start, end=end, base=base, phase=phase) or __import__("pandas").DataFrame())
    assert st.Rules().step(w, tick, 40, 20, phase) == []
    assert seen == {"start": utc_ms(6, 55, 0), "end": tick, "base": utc_ms(7, 15, 0), "phase": phase}


def test_alert_stream_keeps_alerts_across_ticks():
    """The live stream keeps each alert's state from tick to tick: an error that outlives the window keeps one id
    and recovers when it stops; a call-count drop that lasts longer than the baseline keeps firing against the
    baseline from before it for one window, then against the window's own baseline again, where a drop longer than
    the window has become the baseline. Re-running the window at every tick gave the first a new id each minute and
    dropped the second with no RECOVERED; holding the baseline for good kept an alert whose baseline was taken in a
    disturbance firing for good. A series absent from part of its baseline raises no call-count drop."""
    import sys
    sys.path.insert(0, str(RCA_AGENT / "casegen/pipeline"))
    import pyarrow as pa
    from oncall.vm import alerts_stream as st
    minute, t0 = 60_000, utc_ms(6, 0, 0)

    def spans(calls_errors):
        rows = {"service": [], "span_name": [], "kind": [], "start_ns": [], "duration_ns": [], "status_code": []}
        for m in range(130):
            n, err = calls_errors(m)
            for k in range(n):
                rows["service"].append("payment"), rows["span_name"].append("Charge"), rows["kind"].append(2)
                rows["start_ns"].append((t0 + m * minute + k * (55_000 // n)) * 1_000_000)
                rows["duration_ns"].append(5_000_000), rows["status_code"].append(2 if err else 0)
        return pa.table(rows)

    for rule, calls_errors in (("error_count", lambda m: (20, 25 <= m < 100)),
                               ("count_drop", lambda m: (10 if 25 <= m < 100 else 40, False))):
        w, rules, records = st.Window(40), st.Rules(), []
        w.add(spans(calls_errors))
        tick = st.ticks_after(t0 + 41 * minute, 0)
        while tick < t0 + 125 * minute:
            records += [r for r in rules.step(w, tick, 40, 20, 0) if r["rule_id"] == rule]
            tick += minute
        assert len({r["alert_id"] for r in records}) == 1, rule
        assert [(r["status"], (r["time_ms"] - t0) // minute) for r in records if r["status"] != "PERSISTENT"] == [
            ("OCCURRED", 27), ("RECOVERED", 101 if rule == "error_count" else 68)], rule

    # a series only a fault produced (calls in minutes 25-34 only): once gone, its baseline holds the fault's minutes,
    # but it had no calls in part of it, so it has no normal call count to drop from
    w, rules = st.Window(40), st.Rules()
    w.add(spans(lambda m: (40 if 25 <= m < 35 else 0, False)))
    tick, records = st.ticks_after(t0 + 41 * minute, 0), []
    while tick < t0 + 125 * minute:
        records += [r for r in rules.step(w, tick, 40, 20, 0) if r["rule_id"] == "count_drop"]
        tick += minute
    assert records == []


def test_flag_script_changes_one_services_switches():
    """The VM-side flag script's document edits: a service's flags go back to their declared definitions whole (a
    targeting rule too), the other flags stay as served, and what was there is kept for the way back."""
    from oncall.vm.flags import put_back, restored
    off = {"state": "ENABLED", "variants": {"on": True, "off": False}, "defaultVariant": "off"}
    declared = {"flags": {"paymentFailure": dict(off), "cartFailure": dict(off), "productCatalogFailure": dict(off)}}
    served = {"flags": {"paymentFailure": dict(off) | {"defaultVariant": "on"},
                        "cartFailure": dict(off) | {"defaultVariant": "on"},
                        "productCatalogFailure": dict(off) | {"targeting": {"if": [{"var": "id"}, "on"]}},
                        "extra": dict(off)}}
    doc, before = restored(served, declared, ["paymentFailure", "productCatalogFailure", "extra", "missing"])
    assert doc["flags"]["paymentFailure"] == off and doc["flags"]["productCatalogFailure"] == off
    assert doc["flags"]["cartFailure"]["defaultVariant"] == "on"            # another service's switch: untouched
    assert "extra" not in doc["flags"] and "missing" not in doc["flags"]    # not declared: gone
    assert before["paymentFailure"]["defaultVariant"] == "on" and before["missing"] is None
    assert served["flags"]["paymentFailure"]["defaultVariant"] == "on"      # the input is not changed
    assert put_back(doc, before) == served


def test_restore_script_finds_the_declared_spec_and_the_fault_on_one_service():
    """The config rung takes the chart's declared Deployment spec and Service ports of the named service; the unfault
    rung removes only an injected object whose own selector is the named service (not one that targets it from the
    other side of a partition), a Schedule by its experiment's selector, and saves it so it can be created again."""
    from oncall.vm.restore import bare, declared, selects
    objects = [{"kind": "Deployment", "metadata": {"name": "currency"}, "spec": {"replicas": 1}},
               {"kind": "Service", "metadata": {"name": "currency"}, "spec": {"ports": [{"port": 8080}]}},
               {"kind": "Deployment", "metadata": {"name": "cart"}, "spec": {"replicas": 1}}]
    assert declared(objects, "currency") == ({"replicas": 1}, [{"port": 8080}])
    assert declared(objects, "cart") == ({"replicas": 1}, None)
    sel = lambda name: {"selector": {"labelSelectors": {"app.kubernetes.io/name": name}}}  # noqa: E731
    partition = {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": "NetworkChaos",
                 "metadata": {"name": "rca-1", "namespace": "otel-demo", "uid": "u", "resourceVersion": "9"},
                 "spec": sel("payment") | {"target": sel("checkout")}, "status": {}}
    assert selects(partition, "payment") and not selects(partition, "checkout")
    killer = {"kind": "Schedule", "spec": {"type": "PodChaos", "podChaos": sel("currency")}}
    assert selects(killer, "currency") and not selects(killer, "cart")
    assert bare(partition) == {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": "NetworkChaos",
                               "metadata": {"name": "rca-1", "namespace": "otel-demo"}, "spec": partition["spec"]}
