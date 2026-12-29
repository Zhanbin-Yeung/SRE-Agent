"""Unattended health check of a running calibration or production run (run on the VM, e.g. every 30 minutes by a
watcher loop on another machine; docs/pipeline.md, "Running it").

    ~/casegen/venv/bin/python tools/health_check.py <run>      # the run's log is ~/casegen/cases/<run>.log

Prints one line per new anomaly and nothing when all is well, so the watcher only wakes someone up when needed.
State (what was already reported) lives in ~/casegen/cases/health_state.json.
"""
import calendar
import hashlib
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

OUT = Path("~/casegen/cases").expanduser()
RUN = sys.argv[1]                       # e.g. produce or calibrate_round1: the commands in docs/pipeline.md log there
LOG = OUT / f"{RUN}.log"
BUILDS = OUT / ("production" if RUN.startswith("produce") else "calibration") / "builds.log"
STALL_MIN = 75            # one cycle is ~30 min; a restart adds a ~22 min baseline wait
ENV_GATES = {"G6", "G7", "G8"}


def ts(line):
    m = re.match(r"\[(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)", line)
    return calendar.timegm(time.strptime(m[1], "%Y-%m-%dT%H:%M:%S")) if m else None   # log times are UTC


def h(x):
    return hashlib.md5(x.encode()).hexdigest()[:12]


def main():
    state_p = OUT / "health_state.json"
    state = json.loads(state_p.read_text()) if state_p.exists() else {}
    seen = set(state.get("seen", []))
    found = []

    def report(key, msg):
        if key not in seen:
            found.append(msg)
            seen.add(key)

    lines = LOG.read_text().splitlines() if LOG.exists() else []
    done = next((x for x in lines[-5:] if "CALIBRATION DONE" in x or "PRODUCTION DONE" in x), None)
    running = subprocess.run(["pgrep", "-f", "(calibrate|produce).py run"], capture_output=True).returncode == 0
    if done:
        # keyed by the line: a smoke run (--max-events) logs its own DONE line, which must not mute the real one
        report(f"done-{RUN}-{h(done)}", f"{RUN} finished ({done.strip()[:200]})")
    elif not running:
        report(f"stopped-{len(lines)}", "calibrator / producer is not running and did not finish")

    inj = [x for x in lines if "INJECTED" in x]
    if running and inj and (time.time() - ts(inj[-1])) / 60 > STALL_MIN:
        last_wait = next((x for x in reversed(lines) if "waiting:" in x), "")
        report(f"stall-{inj[-1][:25]}", f"no injection for {(time.time() - ts(inj[-1])) / 60:.0f} min; last wait: "
                                        f"{last_wait[32:200]}")

    for name, p in (("log", LOG), ("builds", BUILDS)):
        text = p.read_text().splitlines() if p.exists() else []
        start = state.get(f"{name}_lines", len(text))      # first run: only look forward
        for x in text[start:]:
            if re.search(r"ERROR|Traceback|Error:", x):
                report(f"{name}-{h(x)}", f"{name}: {x[:240]}")
        state[f"{name}_lines"] = len(text)

    reports = sorted((OUT / "gate_reports").glob("ev-*.json"))[-3:]
    env = []
    for p in reports:
        r = json.loads(p.read_text())
        if r["verdict"] == "rejected" and set(r["failed"]) & ENV_GATES:
            env.append(f"{p.stem}: {[r['gates'][g]['reason'][:90] for g in r['failed'] if g in ENV_GATES]}")
        if "G8" in r["failed"]:
            report(f"g8-{p.stem}", f"data holes in {p.stem}: {r['gates']['G8']['reason']}")
    if len(env) >= 2:
        report(f"env-{env[-1][:40]}", "2 of the last 3 events failed environment gates (G6/G7/G8): " + " | ".join(env))

    now_ms = time.time() * 1000
    for p in sorted((OUT / "injections").glob("ev-*.json"))[-6:]:
        rec = json.loads(p.read_text())
        if rec.get("purpose", "case") != "case" or "window" not in rec or rec.get("status") != "completed":
            continue                  # an aborted injection (stopped mid-way) is never packaged
        if now_ms > rec["window"]["end_ms"] + 20 * 60_000 and not (OUT / "gate_reports" / p.name).exists():
            report(f"nobuild-{p.stem}", f"{p.stem} ended {(now_ms - rec['window']['end_ms']) / 60000:.0f} min ago "
                                        "but has no gate report")

    # A Valkey outage, a frozen node or packet loss makes cart lose its Redis instrumentation; the canary restarting
    # cart right after such an event is the designed behaviour, not an anomaly.
    expected_breaks = {"valkeyFailure", "nodeDown", "netLoss"}
    recs = sorted((json.loads(p.read_text()) for p in (OUT / "injections").glob("ev-*.json")),
                  key=lambda r: r.get("t_start_ms") or 0)
    heal = (OUT / "self_heal.log").read_text().splitlines() if (OUT / "self_heal.log").exists() else []
    for x in heal[state.get("heal_lines", len(heal)):]:
        t = calendar.timegm(time.strptime(json.loads(x)["time"][:19], "%Y-%m-%dT%H:%M:%S")) * 1000
        prev = [r for r in recs if (r.get("t_start_ms") or 0) < t]
        prev_faults = {f["fault"] for f in prev[-1].get("faults", [prev[-1]])} if prev else set()
        if prev_faults & expected_breaks and all(s.startswith("cart") for s in json.loads(x)["restarted"]):
            continue
        report(f"heal-{h(x)}", f"canary restarted a service: {x[:200]}")
    state["heal_lines"] = len(heal)

    du = shutil.disk_usage("/")
    if du.used / du.total > 0.8:
        report(f"disk-{int(du.used / du.total * 100)}", f"disk {du.used / du.total:.0%} full")

    state["seen"] = sorted(seen)[-500:]
    state_p.write_text(json.dumps(state))
    for f in found:
        print(f)


if __name__ == "__main__":
    main()
