"""Calibration: find, for each fault, an intensity that mostly passes the gates (docs/pipeline.md, "Scheduling").

    ~/casegen/venv/bin/python calibrate.py run plans/calibrate_round1.yaml      # in tmux; resumable
    ~/casegen/venv/bin/python calibrate.py report plans/calibrate_round1.yaml   # table of where each fault stands

Faults take turns (round robin), so while one event is being packaged the next fault's baseline is recorded. For each
fault the search starts in the middle of its catalog ladder and moves on the gate diagnosis of its previous event:

  pass        accepted (or needs review)          -> repeat the same intensity until `confirm` passes
  too_weak    G1 passed but G2-G5 failed           -> one step stronger
  no_effect   G1 failed                            -> one step stronger; at the top: infeasible as injected
  too_strong  G6 failed (unexpected restart, OOM, replaced pod ...) -> one step weaker
  retry       G7 / G8 failed (dirty baseline, data holes) or the injector errored -> same intensity again

Every event is a normal event: accepted ones become cases. State: ~/casegen/cases/calibration/<plan>.json.
"""
import argparse
import json
import signal
import subprocess
import sys
import time
from pathlib import Path

import yaml

import inject
from rca_pipeline import faults
from rca_pipeline.cluster import iso, now_ms

PIPELINE = Path(__file__).resolve().parent
BUILD_LAG_S = 150      # after an event's recovery window, before packaging (recorder flush)
MAX_RETRIES = 2


def diagnose(report):
    if report["verdict"] in ("accepted", "needs_review"):
        return "pass"
    if report["verdict"] == "invalid":
        return "invalid"      # our environment spoiled it: redo, without counting against the retry limit
    failed = set(report["failed"])
    if failed & {"G7", "G8"}:
        return "retry"
    if "G6" in failed:
        return "too_strong"
    if "G1" in failed:
        return "no_effect"
    return "too_weak"


def key(item):
    return f"{item['fault']}@{item.get('target') or ''}"


class Calibration:
    def __init__(self, plan_path):
        self.plan = yaml.safe_load(Path(plan_path).read_text())
        self.catalog = faults.load_catalog()
        self.path = inject.OUT / "calibration" / f"{Path(plan_path).stem}.json"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {}
        for item in self.plan["faults"]:
            ladder = item.get("ladder") or self.catalog[item["fault"]]["ladder"]
            self.state.setdefault(key(item), {"item": item, "ladder": ladder, "index": (len(ladder) - 1) // 2,
                                              "status": "searching", "history": [], "passes": {}, "retries": 0})
        # a fault taken out of the plan (e.g. found infeasible) stays in the state file for the record, but is not run
        planned = {key(i) for i in self.plan["faults"]}
        for k, st in self.state.items():
            if k not in planned and st["status"] == "searching":
                st["status"] = "dropped"
        self.builds = {}       # key -> (Popen, event_id)
        self.replay()

    def replay(self):
        """Recompute every search from its event history with the current gate reports, so a gate fix (and a
        rebuild of the affected events) also corrects the search. An attempt cut short by a restart is dropped."""
        for st in self.state.values():
            if st["status"] == "dropped":
                continue
            # an attempt that never injected (stopped while waiting for a quiet system) leaves no trace to replay
            hist = [h for h in st["history"]
                    if h.get("event_id") or "diagnosis" in h or (h.get("error") and h["error"] != "interrupted")]
            st.update(index=(len(st["ladder"]) - 1) // 2, status="searching", passes={}, retries=0, history=[])
            st.pop("confirmed_value", None)
            for h in hist:
                st["history"].append(h)
                if "diagnosis" not in h:
                    break              # still to be collected
                rep = self._gate_report(h["event_id"]) if h.get("event_id") else None
                if rep is not None:
                    h.update(diagnosis=diagnose(rep), verdict=rep["verdict"], failed=rep["failed"])
                self.step(st, h["diagnosis"])
        self.save()

    def save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=1))
        tmp.rename(self.path)

    def _gate_report(self, event_id):
        p = inject.OUT / "gate_reports" / f"{event_id}.json"
        return json.loads(p.read_text()) if p.exists() else None

    def collect(self, k):
        """Fold the last event of fault k into its search state (waits for its packaging if still running)."""
        st = self.state[k]
        if not st["history"] or "diagnosis" in st["history"][-1]:
            return
        h = st["history"][-1]
        if k in self.builds:
            proc, _ = self.builds.pop(k)
            proc.wait()
        rep = self._gate_report(h["event_id"]) if h.get("event_id") else None
        if rep is None and h.get("event_id") and not h.get("error"):
            # packaging was started by an earlier run of this process (or failed): wait for any build of this event
            # still running, then build it here
            while subprocess.run(["pgrep", "-f", f"build_event.py {h['event_id']}"], capture_output=True).returncode == 0:
                time.sleep(10)
            rep = self._gate_report(h["event_id"])
            if rep is None:
                subprocess.run(["nice", "-n", "19", sys.executable, "build_event.py", h["event_id"]], cwd=PIPELINE,
                               capture_output=True)
                rep = self._gate_report(h["event_id"])
        if rep is None:
            h.update(diagnosis="retry", reason=h.get("error") or "no gate report")
        else:
            h.update(diagnosis=diagnose(rep), verdict=rep["verdict"], failed=rep["failed"],
                     reasons={g: rep["gates"][g]["reason"] for g in rep["failed"] + rep["uncertain"]},
                     cases=list(rep.get("questions", {})))
        self.step(st, h["diagnosis"])
        self.save()

    def step(self, st, d):
        n, i = len(st["ladder"]), st["index"]
        v = json.dumps(st["ladder"][i])
        if d == "pass":
            st["passes"][v] = st["passes"].get(v, 0) + 1
            if st["passes"][v] >= self.plan.get("confirm", 3):
                st.update(status="confirmed", confirmed_value=st["ladder"][i])
        elif d in ("too_weak", "no_effect"):
            if i + 1 < n:
                st["index"] = i + 1
            else:
                st["status"] = "too_weak_at_max" if d == "too_weak" else "no_effect"
        elif d == "too_strong":
            weaker_failed = any(x.get("diagnosis") in ("too_weak", "no_effect") and x["value"] == st["ladder"][i - 1]
                                for x in st["history"]) if i > 0 else False
            if i == 0:
                st["status"] = "side_effects_at_min"
            elif weaker_failed:
                st["status"] = "no_window"   # one step weaker is too weak, this one has side effects
            else:
                st["index"] = i - 1
        elif d == "invalid":
            pass
        elif d == "retry":
            st["retries"] += 1
            if st["retries"] > MAX_RETRIES:
                st["status"] = "environment_problem"
        valid = [h for h in st["history"] if h.get("diagnosis") != "invalid"]
        if st["status"] == "searching" and len(valid) >= self.plan.get("max_events", 6):
            st["status"] = "exhausted"

    def launch_build(self, k, rec):
        wait = max(0, rec["window"]["end_ms"] / 1000 + BUILD_LAG_S - time.time())
        cmd = f"sleep {wait:.0f}; nice -n 19 {sys.executable} build_event.py {rec['event_id']}"
        log = open(inject.OUT / "calibration" / "builds.log", "a")
        # own session: a restart of the calibrator (or of its tmux session) must not kill a pending packaging job
        self.builds[k] = (subprocess.Popen(["sh", "-c", cmd], cwd=PIPELINE, stdout=log, stderr=subprocess.STDOUT,
                                           start_new_session=True), rec["event_id"])

    def run(self, max_wait_s):
        defaults = self.plan["defaults"]
        order = {k: i for i, k in enumerate(self.state)}
        while True:
            todo = [k for k, st in self.state.items() if st["status"] == "searching"]
            if not todo:
                break
            # breadth first: the fault with the fewest attempts goes next, so a restart does not starve the faults
            # that have not been tried yet
            for k in [min(todo, key=lambda k: (len(self.state[k]["history"]), order[k]))]:
                self.collect(k)
                st = self.state[k]
                if st["status"] != "searching":
                    print(f"[{iso(now_ms())}] {k}: {st['status']} {st.get('confirmed_value', '')}", flush=True)
                    continue
                item = {**st["item"], "value": st["ladder"][st["index"]]}
                print(f"[{iso(now_ms())}] === {k} value={item['value']} (try {len(st['history']) + 1})", flush=True)
                h = {"value": item["value"], "started": iso(now_ms())}
                st["history"].append(h)
                self.save()
                try:
                    rec = inject.run_one(self.catalog, item, defaults, max_wait_s)
                except KeyboardInterrupt:
                    h["error"] = "interrupted"
                    self.save()
                    raise
                except Exception as e:     # injector failure: logged, retried, the loop goes on
                    h["error"] = repr(e)
                    print(f"[{iso(now_ms())}] ERROR {k}: {e!r}", flush=True)
                    self.save()
                    continue
                h["event_id"] = rec.get("event_id")
                if rec.get("status") == "completed" and rec.get("window"):
                    self.launch_build(k, rec)
                else:
                    h["error"] = f"injection {rec.get('status')}"
                self.save()
        for k in list(self.builds):
            self.collect(k)
        print("CALIBRATION DONE", flush=True)

    def report(self):
        rows = []
        for k, st in self.state.items():
            hist = ", ".join(f"{h['value']}:{h.get('diagnosis', '…')}" for h in st["history"])
            rows.append(f"{k:42} {st['status']:20} {str(st.get('confirmed_value', '')):8} {hist}")
        return "\n".join(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "report", "invalidate", "note", "review-accept", "review-reject"])
    ap.add_argument("plan", help="plan file (run, report) or event id (invalidate, note)")
    ap.add_argument("reason", nargs="?", default="")
    ap.add_argument("--max-wait", default="2h")
    a = ap.parse_args()
    if a.cmd.startswith("review-"):
        # G9: a human-style review of an event left "needs_review" by the gates, recorded with its reason
        p = inject.OUT / "injections" / f"{a.plan}.json"
        rec = json.loads(p.read_text())
        rec["review"] = {"by": "llm", "decision": a.cmd.split("-")[1], "reason": a.reason, "time": iso(now_ms())}
        p.write_text(json.dumps(rec, ensure_ascii=False, indent=1))
        subprocess.run(["nice", "-n", "19", sys.executable, "build_event.py", a.plan, "--reuse-export"], cwd=PIPELINE)
        return
    if a.cmd in ("invalidate", "note"):
        # invalidate: the event's data is unusable for a known reason (the search retries it);
        # note: the cases stay valid, but the manifest records a telemetry caveat
        p = inject.OUT / "injections" / f"{a.plan}.json"
        rec = json.loads(p.read_text())
        rec["invalid" if a.cmd == "invalidate" else "telemetry_note"] = a.reason
        p.write_text(json.dumps(rec, ensure_ascii=False, indent=1))
        subprocess.run(["nice", "-n", "19", sys.executable, "build_event.py", a.plan, "--reuse-export"], cwd=PIPELINE)
        return
    signal.signal(signal.SIGTERM, inject._sigterm)   # tmux kill / systemd stop: revert before exiting
    c = Calibration(a.plan)
    if a.cmd == "report":
        print(c.report())
        return
    c.run(inject.seconds(a.max_wait))


if __name__ == "__main__":
    sys.exit(main())
