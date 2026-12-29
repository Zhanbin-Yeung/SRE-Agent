"""Production: generate single-fault and two-fault events in bulk (docs/pipeline.md, "Scheduling").

    ~/casegen/venv/bin/python produce.py run plans/produce_single.yaml plans/produce_pair.yaml   # tmux; resumable
    ~/casegen/venv/bin/python produce.py report plans/produce_single.yaml plans/produce_pair.yaml

With several plans, each turn goes to the unfinished plan that is furthest behind (accepted / target), so every kind
of event keeps coming in. A plan is finished at `target_events` accepted (or pending) events, after `max_attempts`
injections, or when nothing is left to try. Packaging runs detached, as in calibrate.py.
State: ~/casegen/cases/production/<plan>.json.

Single-fault plans (`faults` with `arms`): each fault has one or more arms (target, value). The arm calibration confirmed
is `calibrated`; the others (another target from the catalog, one step stronger) are on probation. A fault takes at
most `per_fault_max` accepted events, or its own `max`. Each turn picks the
fault with the fewest accepted events (ties: fewest attempts, then plan order), then its active arm with the fewest
valid events. An arm is dropped once it has at least `probation` valid events and more failures than passes
(calibrated arms get twice the margin). The fault duration is sampled from `durations` unless the catalog fixes it.

Two-fault plans (`kind: pair`): each turn draws a mode (sequential / overlap) and the eligible pair whose faults
have been used least. Eligible: different targets, not two flagd faults (they would overwrite each other's flags), the
first fault leaves no residue (catalog recovery <= `first_max_recovery_s`, no restart after reverting), and for overlap the two faults' user-facing
operations (`ops`, measured on the calibration events) are disjoint. A fault that took part in `fail_limit` failed pairs and no
passing one is left out.
"""
import argparse
import itertools
import json
import random
import signal
import subprocess
import sys
import time
from pathlib import Path

import yaml

import inject
from calibrate import BUILD_LAG_S, diagnose
from rca_pipeline import faults
from rca_pipeline.cluster import iso, now_ms

PIPELINE = Path(__file__).resolve().parent
REBUILD_AFTER_S = 1200    # a missing gate report this long after the window: package again
MAX_RETRY_RUN = 3         # consecutive G7 / G8 failures or injector errors on one arm: drop it


class Production:
    def __init__(self, plan_path):
        self.plan = yaml.safe_load(Path(plan_path).read_text())
        self.name = Path(plan_path).stem
        self.catalog = faults.load_catalog()
        self.path = inject.OUT / "production" / f"{self.name}.json"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.state = json.loads(self.path.read_text()) if self.path.exists() else {"history": [], "dropped": {}}
        # an attempt cut short by a restart before it injected leaves nothing to collect
        self.state["history"] = [h for h in self.state["history"] if h.get("event_id") or "diagnosis" in h]
        self.rng = random.Random(f"{self.plan.get('seed', 0)}-{len(self.state['history'])}")
        self.setup()          # no save here: `report` must not touch the state of a running producer

    def setup(self):
        self.arms = {}             # "fault@target=value" -> arm dict
        for item in self.plan["faults"]:
            for a in item["arms"]:
                arm = {"fault": item["fault"], "target": a["target"], "value": a["value"],
                       "calibrated": bool(a.get("calibrated"))}
                self.arms[self.arm_key(arm)] = arm

    @staticmethod
    def arm_key(a):
        return f"{a['fault']}@{a['target']}={json.dumps(a['value'])}"

    def save(self):
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=1))
        tmp.rename(self.path)

    # ---- bookkeeping ----
    def collect(self):
        """Fold the gate reports into the history, every time: a report changes after the fact when an event is
        invalidated, reviewed (G9) or rebuilt with new rules. Repackage events whose build vanished."""
        for h in self.state["history"]:
            if not h.get("event_id"):
                continue
            p = inject.OUT / "gate_reports" / f"{h['event_id']}.json"
            if p.exists():
                rep = json.loads(p.read_text())
                h.update(diagnosis=diagnose(rep), verdict=rep["verdict"], failed=rep["failed"],
                         cases=len(rep.get("questions", {})))
            elif "diagnosis" in h:
                continue                     # an injection that failed and was never packaged
            elif time.time() > h["window_end_ms"] / 1000 + BUILD_LAG_S + REBUILD_AFTER_S and subprocess.run(
                    ["pgrep", "-f", f"build_event.py {h['event_id']}"], capture_output=True).returncode != 0:
                print(f"[{iso(now_ms())}] repackaging {h['event_id']}", flush=True)
                self.launch_build(h["event_id"], 0)
                h["window_end_ms"] = now_ms()        # do not relaunch before this one had its time
        self.save()

    def counts(self, pred):
        return sum(1 for h in self.state["history"] if pred(h))

    @staticmethod
    def good(h):
        return h.get("diagnosis") == "pass" or ("diagnosis" not in h and h.get("event_id"))   # pending counts

    def pending(self):
        return any("diagnosis" not in h and h.get("event_id") for h in self.state["history"])

    def progress(self):
        return self.counts(self.good) / self.plan["target_events"]

    def done(self):
        return (self.counts(self.good) >= self.plan["target_events"]
                or len(self.state["history"]) >= self.plan["max_attempts"] or self.next_item() is None)

    def arm_active(self, k):
        if k in self.state["dropped"]:
            return False
        hist = [h for h in self.state["history"] if h["arm"] == k and h.get("diagnosis") != "invalid"]
        done = [h for h in hist if "diagnosis" in h]
        passes = sum(h["diagnosis"] == "pass" for h in done)
        fails = len(done) - passes
        margin = self.plan.get("probation", 2) * (2 if self.arms[k]["calibrated"] else 1)
        reason = None
        if len(done) >= margin and fails > passes:
            reason = f"{fails} of {len(done)} valid events failed the gates"
        tail = [h["diagnosis"] for h in done][-MAX_RETRY_RUN:]
        if len(tail) == MAX_RETRY_RUN and all(d == "retry" for d in tail):
            reason = f"{MAX_RETRY_RUN} environment failures in a row"
        if reason:
            self.state["dropped"][k] = reason
            print(f"[{iso(now_ms())}] dropping arm {k}: {reason}", flush=True)
            self.save()
            return False
        return True

    def next_item(self):
        order = {f["fault"]: i for i, f in enumerate(self.plan["faults"])}
        cap = {f["fault"]: f.get("max", self.plan["per_fault_max"]) for f in self.plan["faults"]}
        cands = []
        for f in order:
            arms = [k for k, a in self.arms.items() if a["fault"] == f and self.arm_active(k)]
            n_ok = self.counts(lambda h: h["fault"] == f and self.good(h))
            if arms and n_ok < cap[f]:
                n_try = self.counts(lambda h: h["fault"] == f)
                cands.append((n_ok, n_try, order[f], arms))
        if not cands:
            return None
        arms = min(cands)[3]
        return min(arms, key=lambda k: (self.counts(lambda h: h["arm"] == k and h.get("diagnosis") != "invalid"),
                                        list(self.arms).index(k)))

    def duration(self, fault, choices=None):
        if self.catalog[fault].get("duration_s"):
            return None                      # fixed by the catalog
        d = {k: v for k, v in self.plan["durations"].items() if choices is None or k in choices}
        return self.rng.choices(list(d), weights=list(d.values()))[0]

    def launch_build(self, event_id, wait):
        log = open(inject.OUT / "production" / "builds.log", "a")
        cmd = f"sleep {wait:.0f}; nice -n 19 {sys.executable} build_event.py {event_id}"
        # own session: a restart of the producer (or of its tmux session) must not kill a pending packaging job
        subprocess.Popen(["sh", "-c", cmd], cwd=PIPELINE, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)

    def record(self, h, rec):
        """Book one attempt; False if nothing was injected (the system never got quiet)."""
        if rec.get("status") == "completed" and rec.get("window"):
            h.update(event_id=rec["event_id"], window_end_ms=rec["window"]["end_ms"])
            self.launch_build(rec["event_id"], max(0, rec["window"]["end_ms"] / 1000 + BUILD_LAG_S - time.time()))
        elif rec.get("status") == "skipped":
            return False
        else:
            h.update(diagnosis="retry", error=f"injection {rec.get('status')}", event_id=rec.get("event_id"))
        self.state["history"].append(h)
        self.save()
        return True

    def run_once(self, max_wait_s):
        k = self.next_item()
        arm = self.arms[k]
        item = {"fault": arm["fault"], "target": arm["target"], "value": arm["value"],
                "note": f"{self.name} {'calibrated' if arm['calibrated'] else 'probation'} arm"}
        dur = self.duration(arm["fault"])
        if dur:
            item["duration"] = dur
        h = {"arm": k, "fault": arm["fault"], "duration": dur or f"{self.catalog[arm['fault']]['duration_s']}s",
             "started": iso(now_ms())}
        print(f"[{h['started']}] === {self.name}: {k} duration={h['duration']} "
              f"(attempt {len(self.state['history']) + 1}, accepted so far {self.counts(self.good)})", flush=True)
        try:
            rec = inject.run_one(self.catalog, item, self.plan["defaults"], max_wait_s)
        except Exception as e:           # injector failure: logged, counted as a retry, the loop goes on
            print(f"[{iso(now_ms())}] ERROR {k}: {e!r}", flush=True)
            h.update(diagnosis="retry", error=repr(e))
            self.state["history"].append(h)
            self.save()
            return
        self.record(h, rec)

    def report(self):
        rows = []
        for k, arm in self.arms.items():
            hist = [h for h in self.state["history"] if h["arm"] == k]
            ds = [h.get("diagnosis", "…") for h in hist]
            status = "dropped: " + self.state["dropped"][k] if k in self.state["dropped"] else "active"
            rows.append(f"{k:52} {'cal' if arm['calibrated'] else 'new'} pass {ds.count('pass'):2} / {len(hist):2}  "
                        f"{status}  {' '.join(d[:4] for d in ds)}")
        return "\n".join(rows + [self.summary()])

    def summary(self):
        return (f"{self.name}: accepted or pending {self.counts(self.good)} / {self.plan['target_events']}; "
                f"attempts {len(self.state['history'])} / {self.plan['max_attempts']}")


class PairProduction(Production):
    def setup(self):
        self.faults = {f["fault"]: f for f in self.plan["faults"]}

    def uses(self, f, pred=lambda h: h.get("diagnosis") != "invalid"):
        return self.counts(lambda h: f in h["pair"] and pred(h))

    def excluded(self, f):
        failed = self.uses(f, lambda h: h.get("diagnosis") in ("too_weak", "no_effect", "too_strong"))  # not retry
        return (failed >= self.plan.get("fail_limit", 3) and self.uses(f, lambda h: h.get("diagnosis") == "pass") == 0
                or self.uses(f, self.good) >= self.plan["per_fault_max"])

    def eligible(self, a, b, mode):
        fa, fb = self.faults[a], self.faults[b]
        ca, cb = self.catalog[a], self.catalog[b]
        if a == b or fa["target"] == fb["target"] or self.excluded(a) or self.excluded(b):
            return False
        if ca["injector"] == "flagd" and cb["injector"] == "flagd":
            return False
        if (ca.get("recovery_s") or 0) > self.plan["first_max_recovery_s"] or ca.get("restart_after"):
            return False          # the first fault's residue or its cleanup restart would fall into the second's window
        if mode == "overlap":
            return bool(fa["ops"]) and bool(fb["ops"]) and not set(fa["ops"]) & set(fb["ops"])
        return True

    def pairs(self, mode):
        return [(a, b) for a, b in itertools.permutations(self.faults, 2) if self.eligible(a, b, mode)]

    def next_item(self):
        modes = self.plan["modes"]
        for mode in [self.rng.choices(list(modes), weights=list(modes.values()))[0]] + list(modes):
            cands = self.pairs(mode)
            if cands:
                pick = min(cands, key=lambda p: (self.uses(p[0]) + self.uses(p[1]), self.rng.random()))
                return mode, pick
        return None

    def run_once(self, max_wait_s):
        mode, (a, b) = self.next_item()
        if mode == "overlap":
            delay = self.rng.uniform(*self.plan["offset"])
            d_a = self.duration(a, [k for k in self.plan["durations"] if inject.seconds(k) >= delay * 60 + 60])
        else:
            delay = self.rng.uniform(*self.plan["gap"])
            d_a = self.duration(a)
        d_b = self.duration(b)
        items = []
        for f, d in ((a, d_a), (b, d_b)):
            x = self.faults[f]
            items.append({"fault": f, "target": x["target"], "value": x["value"], "note": f"{self.name} {mode}",
                          **({"duration": d} if d else {})})
        h = {"pair": [a, b], "mode": mode, "delay_s": round(delay * 60), "durations": [d_a, d_b],
             "started": iso(now_ms())}
        print(f"[{h['started']}] === {self.name}: {mode} {a} -> {b} delay={delay:.1f}m durations={d_a},{d_b} "
              f"(attempt {len(self.state['history']) + 1}, accepted so far {self.counts(self.good)})", flush=True)
        try:
            rec = inject.run_pair(self.catalog, items, mode, h["delay_s"], self.plan["defaults"], max_wait_s)
        except Exception as e:
            print(f"[{iso(now_ms())}] ERROR {a}+{b}: {e!r}", flush=True)
            h.update(diagnosis="retry", error=repr(e))
            self.state["history"].append(h)
            self.save()
            return
        self.record(h, rec)

    def report(self):
        rows = [f"{h['mode']:10} {h['pair'][0]:28} -> {h['pair'][1]:28} {h.get('diagnosis', '…'):9} "
                f"{','.join(h.get('failed') or [])}" for h in self.state["history"]]
        use = {f: (self.uses(f, lambda h: h.get("diagnosis") == "pass"), self.uses(f)) for f in self.faults}
        rows.append("fault use (pass / tried): " + ", ".join(f"{f} {p}/{n}" for f, (p, n) in use.items() if n))
        return "\n".join(rows + [self.summary()])


def load(plan_path):
    plan = yaml.safe_load(Path(plan_path).read_text())
    return (PairProduction if plan.get("kind") == "pair" else Production)(plan_path)


def run(plans, max_wait_s, max_events=None):
    n = 0
    while max_events is None or n < max_events:
        for p in plans:
            p.collect()
        todo = [p for p in plans if not p.done()]
        if not todo:
            break
        min(todo, key=lambda p: p.progress()).run_once(max_wait_s)
        n += 1
    while any(p.pending() for p in plans):
        time.sleep(30)
        for p in plans:
            p.collect()
    print("PRODUCTION DONE: " + "; ".join(p.summary() for p in plans), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("cmd", choices=["run", "report"])
    ap.add_argument("plans", nargs="+")
    ap.add_argument("--max-wait", default="2h")
    ap.add_argument("--max-events", type=int, help="stop after this many attempts (smoke tests)")
    a = ap.parse_args()
    plans = [load(p) for p in a.plans]
    if a.cmd == "report":
        print("\n\n".join(p.report() for p in plans))
        return
    signal.signal(signal.SIGTERM, inject._sigterm)   # tmux kill / systemd stop: revert before exiting
    run(plans, inject.seconds(a.max_wait), a.max_events)


if __name__ == "__main__":
    main()
