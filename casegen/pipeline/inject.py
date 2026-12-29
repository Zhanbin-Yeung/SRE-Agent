"""Injection runner: wait until the system is quiet, inject, hold, revert, and log exact times (docs/pipeline.md).

    ~/casegen/venv/bin/python inject.py run plans/<plan>.yaml     # a sequence of injections (run it in tmux)
    ~/casegen/venv/bin/python inject.py revert-all                # emergency: put every flag back to pristine
    ~/casegen/venv/bin/python inject.py status                    # flags, pod health, entry error rate

Each injection gets an event id. Its record is kept up to date in <out>/injections/<event_id>.json and appended to
<out>/injection_log.jsonl when it ends (completed / aborted / skipped). The log is where the ground truth comes from.

Before injecting, the runner waits until (a) nothing is left perturbed (flags, Chaos Mesh objects, helper pods,
paused nodes; faults.environment_dirty()), (b) all pods are ready and no container in the
namespace started within the baseline length plus 2 minutes to settle, (c) the previous injection's end + recovery + baseline has passed,
and (d) the entry error rate over the last 5 minutes is at most 1%. So every case gets a clean baseline window.
"""
import argparse
import json
import re
import signal
import socket
import sys
import time
from pathlib import Path

import yaml

from rca_pipeline import cluster, faults, recorder

OUT = Path("~/casegen/cases").expanduser()
MAX_ENTRY_ERROR_RATE = 0.01
BASELINE_MAX_ERR, BASELINE_MEAN_ERR = 0.02, 0.005      # = G7 (rca_pipeline/gates.py)
# Instrumented links that a fault can silently break for good: after the 19:55 node pause on 2026-10-20, cart
# reconnected to Valkey without its Redis instrumentation and never emitted a Redis span again. Before each
# injection, every (service, span name prefix) below must have recent spans; if not, its deployment is restarted.
CANARIES = [("cart", "valkey-cart"), ("product-catalog", "astronomy-db"), ("accounting", "astronomy_db"),
            ("checkout", "publish orders"), ("fraud-detection", "process orders"), ("accounting", "receive orders")]
SETTLE_S = 120   # after a container starts, give the system (e.g. the load generator ramping up users) time to settle
POLL_S = 15


def seconds(s):
    m = re.fullmatch(r"(\d+(?:\.\d+)?)([smh]?)", str(s))
    return float(m[1]) * {"": 1, "s": 1, "m": 60, "h": 3600}[m[2]]


def _save(rec):
    d = OUT / "injections"
    d.mkdir(parents=True, exist_ok=True)
    tmp = d / f".{rec['event_id']}.json"
    tmp.write_text(json.dumps(rec, ensure_ascii=False, indent=1))
    tmp.rename(d / f"{rec['event_id']}.json")


def _finish(rec):
    _save(rec)
    with open(OUT / "injection_log.jsonl", "a") as fh:
        fh.write(json.dumps(rec, ensure_ascii=False) + "\n")


def last_injection_quiet_ms():
    """When the effects of the latest logged injection are assumed gone: its end + its recovery length."""
    log = OUT / "injection_log.jsonl"
    if not log.exists():
        return 0
    recs = [json.loads(line) for line in log.read_text().splitlines() if line.strip()]
    ends = [r["t_end_ms"] + r["planned"]["recovery_s"] * 1000 for r in recs if r.get("t_end_ms")]
    return max(ends, default=0)


CANARY_EVERY_S = 300
_canary_checked = 0.0


def check_canaries():
    """Restart the deployment of every service whose canary link has gone quiet; returns what was restarted."""
    counts = recorder.recent_span_counts()
    healed = []
    for svc, prefix in CANARIES:
        alive = sum(n for (s, name), n in counts.items() if s == svc)
        if alive and not any(n for (s, name), n in counts.items() if s == svc and name.startswith(prefix)):
            cluster.kubectl("-n", cluster.NS, "rollout", "restart", "deploy", svc)
            cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", svc, "--timeout=300s", check=False)
            healed.append(f"{svc} (no '{prefix}' spans)")
    if healed:
        with open(OUT / "self_heal.log", "a") as fh:
            fh.write(json.dumps({"time": cluster.iso(cluster.now_ms()), "restarted": healed}) + "\n")
    return healed


def readiness(baseline_s):
    """(ready, details). Not ready -> details say what is still blocking."""
    now = cluster.now_ms()
    dirty = faults.environment_dirty()
    healed = []
    global _canary_checked
    quiet_inj = last_injection_quiet_ms()
    err = cluster.entry_error_rate("5m")
    # Only once the previous injection's recovery window is over and the entry is healthy: a fault silences links
    # by itself (no orders, no "publish orders" spans while currency is scaled to 0), and a restart inside the
    # recovery window would pollute that event (scaleDown, 2026-10-21 08:44).
    if (not dirty and now >= quiet_inj and err is not None and err <= MAX_ENTRY_ERROR_RATE
            and time.time() - _canary_checked > CANARY_EVERY_S):   # reading the recorder tail costs ~2 s
        _canary_checked = time.time()
        healed = check_canaries()
    pods = cluster.pod_health()
    quiet_pods = max((p["last_start_ms"] or 0) for p in pods.values())
    d = {"dirty": dirty, "pods": len(pods),
         "pods_not_ready": sorted(n for n, p in pods.items() if not (p["phase"] == "Running" and p["ready"])),
         "last_container_start": cluster.iso(quiet_pods), "last_injection_quiet": cluster.iso(quiet_inj),
         "entry_error_rate_5m": err}
    quiet_since = max(quiet_pods + SETTLE_S * 1000, quiet_inj)
    d["quiet_for_s"] = round((now - quiet_since) / 1000)
    blocking = []
    if dirty:
        blocking.append(f"environment not clean: {dirty}")
    if healed:
        d["self_healed"] = healed
        blocking.append(f"restarted {healed}: instrumentation was lost")
    if d["pods_not_ready"]:
        blocking.append("pods not ready")
    if now - quiet_since < baseline_s * 1000:
        blocking.append(f"quiet for {d['quiet_for_s']}s < baseline {baseline_s:.0f}s")
    if err is None or err > MAX_ENTRY_ERROR_RATE:
        blocking.append(f"entry error rate {err}")
    elif baseline_s and not blocking:
        # the whole coming baseline must pass G7 (max <= 2 %, mean <= 0.5 % per minute at the entry): a replaced
        # pod leaves callers with dead connections whose requests time out (504) for 20-40 minutes
        mx, avg = cluster.entry_error_window(baseline_s)
        d["entry_error_window"] = {"max": mx, "mean": avg}
        if mx is None or mx > BASELINE_MAX_ERR or avg > BASELINE_MEAN_ERR:
            blocking.append(f"entry errors in the last {baseline_s / 60:.0f} min (max {mx}, mean {avg})")
    d["blocking"] = blocking
    return not blocking, d


STOP_FILE = "STOP"


def stop_requested():
    """`touch ~/casegen/cases/STOP` stops a running plan at its next wait, before anything is injected. Stopping with a
    signal can land a few seconds after an injection started: the quiet wait ends without warning."""
    if (OUT / STOP_FILE).exists():
        print(f"[{cluster.iso(cluster.now_ms())}] {OUT / STOP_FILE} exists: stopping before the next injection", flush=True)
        raise SystemExit(0)


def run_one(catalog, item, defaults, max_wait_s):
    """Wait for quiet, inject, hold, revert. Durations: plan item > catalog entry > plan defaults."""
    spec = catalog[item["fault"]]

    def dur(k):
        return seconds(item.get(k) or spec.get(f"{k}_s") or defaults[k])
    baseline_s, duration_s, recovery_s = dur("baseline"), dur("duration"), dur("recovery")
    fault = faults.build(item["fault"], catalog, item["value"], item.get("target"))
    rec = {"event_id": None, "fault": item["fault"], "injector": spec["injector"], "params": fault.params(),
           "target": None, "level": spec["level"], "fault_type": spec["fault_type"],
           "planned": {"baseline_s": baseline_s, "duration_s": duration_s, "recovery_s": recovery_s},
           "purpose": item.get("purpose", defaults.get("purpose", "case")), "note": item.get("note", ""),
           "host": socket.gethostname(), "status": "waiting"}

    t_wait = time.time()
    while True:
        stop_requested()
        ok, pre = readiness(baseline_s)
        if ok:
            stop_requested()           # the last chance to stop before anything is injected
            break
        if time.time() - t_wait > max_wait_s:
            rec.update(event_id=f"skip-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{item['fault']}",
                       status="skipped", precheck=pre)
            _finish(rec)
            print(f"SKIP {item['fault']}: {pre['blocking']}", flush=True)
            return rec
        print(f"[{cluster.iso(cluster.now_ms())}] waiting: {'; '.join(pre['blocking'])}", flush=True)
        time.sleep(POLL_S)
    pre["waited_s"] = round(time.time() - t_wait)
    rec["precheck"] = pre
    rec["event_id"] = f"ev-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{item['fault']}"

    try:
        rec["apply"] = fault.apply()
        rec["t_start_ms"] = rec["apply"]["t_start_ms"]   # when the fault is in effect (see faults.py per injector)
        rec["root"] = fault.root()
        rec["target"] = rec["root"]["entity_id"]
        rec["status"] = "injected"
        _save(rec)
        print(f"[{cluster.iso(rec['t_start_ms'])}] INJECTED {rec['event_id']} {fault.params()}", flush=True)
        time.sleep(max(0.0, rec["t_start_ms"] / 1000 + duration_s - time.time()))
        rec["status"] = "completed"
    except BaseException as e:   # includes Ctrl-C / SIGTERM: always revert
        rec["status"], rec["error"] = "aborted", repr(e)
        raise
    finally:
        try:
            rec["revert"] = fault.revert()
            rec["t_end_ms"] = rec["revert"]["t_start_ms"]
        except Exception as e:
            rec["status"], rec["revert_error"] = "aborted", repr(e)
        if rec.get("t_start_ms"):
            rec["t_start"] = cluster.iso(rec["t_start_ms"])
        if rec.get("t_end_ms") and rec.get("t_start_ms"):   # an injection that never started has no window
            rec["t_end"] = cluster.iso(rec["t_end_ms"])
            rec["window"] = {"start_ms": rec["t_start_ms"] - int(baseline_s * 1000),
                             "end_ms": rec["t_end_ms"] + int(recovery_s * 1000)}
        _finish(rec)
        print(f"[{cluster.iso(cluster.now_ms())}] REVERTED {rec['event_id']} status={rec['status']}", flush=True)
    return rec


def run_pair(catalog, items, mode, delay_s, defaults, max_wait_s):
    """Two-fault event: one quiet wait, then the first fault; the second starts `delay_s` after the first starts
    (mode "overlap", while the first is still on) or after the first ends ("sequential"). Each fault keeps its own
    apply / revert record under "faults"; the event's start, end and window cover both. Whatever was applied is
    reverted on any error or signal."""
    subs, built = [], []
    for item in items:
        spec = catalog[item["fault"]]
        d = seconds(item.get("duration") or spec.get("duration_s") or defaults["duration"])
        r = seconds(item.get("recovery") or spec.get("recovery_s") or defaults["recovery"])
        fault = faults.build(item["fault"], catalog, item["value"], item.get("target"))
        built.append(fault)
        subs.append({"fault": item["fault"], "injector": spec["injector"], "params": fault.params(), "target": None,
                     "level": spec["level"], "fault_type": spec["fault_type"],
                     "planned": {"duration_s": d, "recovery_s": max(r, seconds(defaults["recovery"]))},
                     "status": "waiting"})
    baseline_s = seconds(defaults["baseline"])
    name = "-".join(i["fault"] for i in items)
    rec = {"event_id": None, "fault": name, "faults": subs, "mode": mode, "delay_s": delay_s,
           "injector": "+".join(x["injector"] for x in subs), "params": [x["params"] for x in subs],
           "planned": {"baseline_s": baseline_s}, "purpose": defaults.get("purpose", "case"),
           "note": items[0].get("note", ""), "host": socket.gethostname(), "status": "waiting"}
    t_wait = time.time()
    while True:
        stop_requested()
        ok, pre = readiness(baseline_s)
        if ok:
            stop_requested()           # the last chance to stop before anything is injected
            break
        if time.time() - t_wait > max_wait_s:
            rec.update(event_id=f"skip-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{name}", status="skipped",
                       precheck=pre)
            _finish(rec)
            print(f"SKIP {name}: {pre['blocking']}", flush=True)
            return rec
        print(f"[{cluster.iso(cluster.now_ms())}] waiting: {'; '.join(pre['blocking'])}", flush=True)
        time.sleep(POLL_S)
    pre["waited_s"] = round(time.time() - t_wait)
    rec["precheck"] = pre
    rec["event_id"] = f"ev-{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}-{name}"

    def apply(i):
        sub = subs[i]
        sub["status"] = "applying"            # a failed apply may have left something behind: revert it too
        sub["apply"] = built[i].apply()
        sub["t_start_ms"] = sub["apply"]["t_start_ms"]
        sub["root"] = built[i].root()
        sub["target"] = sub["root"]["entity_id"]
        sub["status"] = "injected"
        _save(rec)
        print(f"[{cluster.iso(sub['t_start_ms'])}] INJECTED {rec['event_id']} #{i + 1} {sub['fault']} {sub['params']}",
              flush=True)

    def revert(i):
        sub = subs[i]
        try:
            sub["revert"] = built[i].revert()
            sub["t_end_ms"] = sub["revert"]["t_start_ms"]
            sub["status"] = "completed" if sub["status"] == "injected" else "aborted"
        except Exception as e:
            sub["status"], sub["revert_error"] = "aborted", repr(e)
        print(f"[{cluster.iso(cluster.now_ms())}] REVERTED {rec['event_id']} #{i + 1} {sub['fault']}", flush=True)

    def sleep_until(t_ms):
        time.sleep(max(0.0, t_ms / 1000 - time.time()))

    try:
        apply(0)
        a = subs[0]
        a_end = a["t_start_ms"] + a["planned"]["duration_s"] * 1000
        if mode == "overlap":
            sleep_until(a["t_start_ms"] + delay_s * 1000)
            apply(1)
            ends = sorted([(a_end, 0), (subs[1]["t_start_ms"] + subs[1]["planned"]["duration_s"] * 1000, 1)])
            for t_ms, i in ends:
                sleep_until(t_ms)
                revert(i)
        else:
            sleep_until(a_end)
            revert(0)
            sleep_until(a["t_end_ms"] + delay_s * 1000)
            apply(1)
            sleep_until(subs[1]["t_start_ms"] + subs[1]["planned"]["duration_s"] * 1000)
            revert(1)
        rec["status"] = "completed" if all(x["status"] == "completed" for x in subs) else "aborted"
    except BaseException as e:   # includes Ctrl-C / SIGTERM: always revert what is on
        rec["status"], rec["error"] = "aborted", repr(e)
        raise
    finally:
        for i, sub in enumerate(subs):
            if sub["status"] in ("applying", "injected") and "revert" not in sub:
                revert(i)
        done = [x for x in subs if x.get("t_start_ms") and x.get("t_end_ms")]
        if subs[0].get("t_start_ms"):
            rec["t_start_ms"] = subs[0]["t_start_ms"]
            rec["t_start"] = cluster.iso(rec["t_start_ms"])
        if done and rec.get("t_start_ms"):
            for x in done:
                x["t_start"], x["t_end"] = cluster.iso(x["t_start_ms"]), cluster.iso(x["t_end_ms"])
            rec["t_end_ms"] = max(x["t_end_ms"] for x in done)
            rec["t_end"] = cluster.iso(rec["t_end_ms"])
            quiet = max(x["t_end_ms"] + x["planned"]["recovery_s"] * 1000 for x in done)
            rec["planned"]["recovery_s"] = (quiet - rec["t_end_ms"]) / 1000      # read by last_injection_quiet_ms()
            rec["planned"]["duration_s"] = (rec["t_end_ms"] - rec["t_start_ms"]) / 1000
            rec["window"] = {"start_ms": rec["t_start_ms"] - int(baseline_s * 1000), "end_ms": int(quiet)}
            rec["target"] = "+".join(x.get("target") or "" for x in subs)
        if rec["status"] == "completed" and len(done) < 2:
            rec["status"] = "aborted"
        _finish(rec)
        print(f"[{cluster.iso(cluster.now_ms())}] DONE {rec['event_id']} status={rec['status']}", flush=True)
    return rec


def _sigterm(*_):
    raise KeyboardInterrupt("SIGTERM")


def main():
    global OUT
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "revert-all", "status"])
    ap.add_argument("plan", nargs="?")
    ap.add_argument("--out", default=str(OUT))
    ap.add_argument("--max-wait", default="2h", help="give up on an injection if the system is not quiet by then")
    a = ap.parse_args()
    OUT = Path(a.out).expanduser()
    OUT.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, _sigterm)
    catalog = faults.load_catalog()

    if a.cmd == "revert-all":
        print(json.dumps(faults.revert_all(), indent=1))
        return
    if a.cmd == "status":
        print(json.dumps(readiness(0)[1], indent=1))
        return

    plan = yaml.safe_load(Path(a.plan).read_text())
    for i, item in enumerate(plan["injections"]):
        print(f"=== {i + 1}/{len(plan['injections'])}: {item}", flush=True)
        try:
            run_one(catalog, item, plan["defaults"], seconds(a.max_wait))
        except Exception as e:   # the injection was reverted and logged as aborted; go on with the plan
            print(f"[{cluster.iso(cluster.now_ms())}] FAILED {item['fault']}: {e!r}", flush=True)
    # Let the last injection's recovery window pass so it can be exported right away.
    tail = last_injection_quiet_ms() / 1000 - time.time()
    if tail > 0:
        print(f"waiting {tail:.0f}s for the last recovery window", flush=True)
        time.sleep(tail)
    print("PLAN DONE", flush=True)


if __name__ == "__main__":
    sys.exit(main())
