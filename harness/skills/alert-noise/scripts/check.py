"""Whether a batch of alerts is this environment's own noise, by the skill's rule (rule.json).

    echo '{"batch": [{"service": "frontend", "rule_id": "rt_p99_500", "value": 900, "threshold": 500}],
           "earlier": [], "signals": {"node cpu_utilization": {"high": 0.4, "rise": 1.1}}}' | python scripts/check.py

prints {"noise": true | false, "signs": [what the telemetry shows that noise does not do]}. `batch` is the alerts that
fired together, `earlier` the ones of the five minutes before that no Ticket took, `signals` what the telemetry shows
now (null: no telemetry). The harness runs the same functions on every batch, before its Router is asked
(oncall/skills.py loads them, oncall/app/assessment.py calls `judge`); nothing here is the model's to apply: asked to
apply the rule in words, the Router stretched it past its wording once and split on batches at its edge from one run
to the next.

The rule has two parts, and evolution (oncall/evolution/) rewrites both; this script stays as it is:
    clauses   the alerts that fire on their own: alert rules, services, and how far past the threshold
    signs     what noise does not do: while one holds, nothing is noise
"""
import argparse
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

LATENCY = ("rt_p99_500", "rt_p99_rise", "rt_avg_300")        # p99, p99 surge, average latency (not the severe one)
TITLES = {"rt_p99_500": "p99 响应时间告警", "rt_p99_rise": "p99 响应时间突增告警", "rt_avg_300": "响应时间告警",
          "rt_avg_1000": "响应时间严重告警", "error_rate": "错误率告警", "error_count": "错误次数告警",
          "count_drop": "调用次数突降告警"}


@dataclass(frozen=True)
class Noise:
    """One clause: these alert rules, on these services (none named: any service), fire on their own while under
    `below` times their threshold (None: at any value)."""
    rules: tuple
    services: tuple = ()
    below: float | None = None

    def holds(self, service, rule_id, ratio):
        """Whether an alert of this rule on this service, at `ratio` times its threshold, is covered."""
        if rule_id not in self.rules or (self.services and service not in self.services):
            return False
        return self.below is None or ratio < self.below

    def covers(self, alert):
        v, th = alert.value, alert.threshold
        usable = isinstance(v, (int, float)) and isinstance(th, (int, float)) and th > 0 and v == v
        return self.holds(alert.service, alert.rule_id, v / th if usable else float("inf"))

    def words(self):
        whose = " and ".join(f"{s}'s" for s in self.services) if self.services else "any service's"
        which = ", ".join(TITLES.get(r, r) for r in self.rules)
        return f"{whose} {which} " + ("at any value" if self.below is None else f"under {self.below:g}x its threshold")


@dataclass(frozen=True)
class Sign:
    """What noise does not do here: while this metric of some entity of this type is past the bound when a batch is
    judged, the batch is not noise whatever its alerts are. `measure`: high (the highest value of any such entity) or
    rise (the largest rise of one over its own level before), at the bound or over it; fall (the deepest fall), at it
    or under."""
    entity: str
    metric: str
    measure: str
    bound: float

    @property
    def signal(self):
        return f"{self.entity} {self.metric}"

    def holds(self, signals):
        v = signals.get(self.signal, {}).get(self.measure)
        return v is not None and (v <= self.bound if self.measure == "fall" else v >= self.bound)

    def words(self):
        how = {"high": f"at {self.bound:g} or more", "rise": f"at {self.bound:g}x its own level before or more",
               "fall": f"down to {self.bound:g}x its own level before or less"}[self.measure]
        return f"some {self.entity}'s {self.metric} {how}"


def read_rule(path):
    """(clauses, signs) of a rule.json, or of the skill folder that holds one."""
    path = Path(path)
    d = json.loads((path / "rule.json" if path.is_dir() else path).read_text())
    return (tuple(Noise(tuple(c["rules"]), tuple(c.get("services") or ()), c.get("below")) for c in d["clauses"]),
            tuple(Sign(s["entity"], s["metric"], s["measure"], s["bound"]) for s in d.get("signs", ())))


def noisy(alert, clauses):
    """An alert that a clause covers."""
    return any(c.covers(alert) for c in clauses)


def known_noise(batch, earlier, clauses):
    """What the clauses say of a batch, from the alerts' values alone: noisy alerts only, with nothing but noisy or
    latency alerts among the earlier ones (no error, call-count or severe latency alert there)."""
    return bool(clauses) and all(noisy(a, clauses) for a in batch) \
        and all(a.rule_id in LATENCY or noisy(a, clauses) for a in earlier)


def signs_holding(signs, signals):
    """The signs that hold. Without telemetry (`signals` None) there is no telling, and no telling is not noise:
    all of them are taken to hold."""
    return tuple(s for s in signs if signals is None or s.holds(signals))


def judge(rule, batch, earlier, read=lambda: None):
    """(whether the batch is noise, the signs that say it is not, the telemetry read for them). `read` gives the
    telemetry of this moment, and is called only when the clauses take the batch as noise and the rule has signs."""
    clauses, signs = rule
    if not known_noise(batch, earlier, clauses):
        return False, (), None
    if not signs:
        return True, (), None
    seen = read()
    holding = signs_holding(signs, seen)
    return not holding, holding, seen


def main():
    ap = argparse.ArgumentParser(description="Is this batch of alerts noise? The batch is read as JSON from stdin.")
    ap.add_argument("--rule", default=Path(__file__).resolve().parent.parent, help="a rule.json or a skill folder")
    args = ap.parse_args()
    asked = json.load(sys.stdin)

    def alerts(key):
        return [SimpleNamespace(**{"value": None, "threshold": None} | a) for a in asked.get(key) or ()]

    noise, holding, _ = judge(read_rule(args.rule), alerts("batch"), alerts("earlier"), lambda: asked.get("signals"))
    print(json.dumps({"noise": noise, "signs": [s.words() for s in holding]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
