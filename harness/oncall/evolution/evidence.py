"""What a Store says about the harness's admissions, as the evidence a change to known-noise is drafted from and
first checked against.

    python -m oncall.evolution.evidence results/<run>/state [--marks answers]

A row is one of:
    noise     an ended Ticket that opened on alerts and that a person marked as a false alarm
    fault     any other ended Ticket that opened on alerts; or an incident the current rule ignored altogether
              (`missed`), made of the batches it ignored: without these the record shows only what the rule let
              through, and a rule could never learn from what it cost
    ignored   another batch known-noise ignored, or that the Gate dropped as firing on its own (`dropped`: the Gate
              does not read the clauses, so only a sign brings such a batch back), with `followed`: a Ticket that was not noise opened within the next
              ten minutes on one of the same alerts, or an incident was already going on, so the rule made that
              fault wait
    unseen    an incident with neither a Ticket nor an ignored batch: no alert fired, and no clause can change that

`alerts` maps each alert's rule on a service ("frontend rt_p99_500") to the worst it reached (value / threshold);
`first` is the same for the first minute alone. The worst value is enough: a clause covers an alert under a bound, so
it covers every record of that alert exactly when it covers the worst one. `signals` is what the telemetry showed at
those batches and when they would be looked at again (Policy.look_again_ms), the most extreme over them, for the same reason: a sign holds at one of the
batches exactly when it holds on the extreme. What the telemetry showed on noise is read only up to the moment an
incident began: noise that fired a minute before it would otherwise be recorded as doing what the incident did. It is
computed for rows whose alerts are all of rules that noise raises, the only ones a clause can cover, and for every
incident: what a kind of fault does to the system shows on its plain cases before a weak one is missed.

`marks` and `incidents` are where the labels come from when no person was there: an evaluation passes the answer key's
(evaluation/replay.answer_key_marks: a Ticket holding only alerts from before the injection; answer_key_incidents),
standing in for the person who would have marked the Ticket and for the users or the postmortem that would have
brought up the incident.
"""
import argparse
import json
import math

from ..app.store import SqliteStore
from ..core.evals import ratio
from ..core.store import ticket_of, trigger_of
from ..policy import TITLES, Policy
from ..sources.signals import signals_at

FOLLOW_MS = 10 * 60_000


def name(alert):
    return f"{alert.service} {alert.rule_id}"


def rules_of(row):
    return {a.split(" ", 1)[1] for a in row["alerts"]}


def worst(alerts):
    """rule on a service -> the highest ratio among these records (inf when a record has no usable value)."""
    out = {}
    for a in alerts:
        r = ratio(a)
        out[name(a)] = max(out.get(name(a), 0.0), math.inf if r is None else r)
    return out


def extreme(readings):
    """The most extreme of several moments' signals: the highest of `high` and `rise`, the lowest of `fall`; None when
    a moment had no telemetry (every sign is then taken to hold, as in policy.signs_holding)."""
    if not readings or any(r is None for r in readings):
        return None
    out = {}
    for r in readings:
        for signal, values in r.items():
            mine = out.setdefault(signal, {})
            for measure, v in values.items():
                mine[measure] = v if measure not in mine else (min if measure == "fall" else max)(mine[measure], v)
    return out


def evidence(store, marks=None, incidents=None, source=None):
    marked = {d["ticket_id"] for _, d in store.rows("feedback") if d.get("kind") == "noise"}
    rows, faults = [], []
    for _, d in store.rows("ticket"):
        t = ticket_of(d)
        occurred = [a for a in t.alerts if a.status == "OCCURRED"]
        if t.state == "open" or t.request or not occurred:
            continue
        noise = t.id in marked or t.end_reason.startswith("marked as noise") or bool(marks and marks(t))
        times = sorted({a.time_ms for a in occurred})
        rows.append({"label": "noise" if noise else "fault", "ticket": t.id, "event": t.event_id,
                     "opened_ms": t.opened_ms, "alerts": worst(occurred), "times": times,
                     "first": worst([a for a in occurred if a.time_ms == times[0]])})
        if not noise:
            faults.append((t.opened_ms, {a.alert for a in occurred}))
    ignored, triggers, batches = [], {id: trigger_of(t) for id, t in store.rows("trigger")}, {}
    for id, d in store.rows("decision"):
        records = [triggers[i] for i in d["trigger_ids"] if i in triggers]
        if d.get("by") == "assessment" and d.get("rule_id") == "known-noise" and d.get("outcome") == "ignore":
            batches[id] = (records, False)
        elif d.get("by") == "gate" and d.get("outcome") == "drop" and records and records[0].status == "OCCURRED":
            batches.setdefault((records[0].time_ms, records[0].lane), ([], True))[0].extend(records)
    for batch, dropped in batches.values():
        at = max(a.time_ms for a in batch)
        event = source.event_at(at) if source is not None else None
        mine = {a.alert for a in batch}
        ignored.append({"label": "ignored", "event": event.event_id if event else "", "time_ms": at, "times": [at],
                        "alerts": worst(batch), "batch": batch, "dropped": dropped,
                        "followed": at >= (incidents or {}).get(event.event_id if event else "", math.inf)
                        or any(0 <= opened - at <= FOLLOW_MS and mine & theirs for opened, theirs in faults)})
    seen = {r["event"] for r in rows if r["label"] == "fault"}
    for event, start in (incidents or {}).items():
        if event in seen:
            continue
        lost = [r for r in ignored if r["event"] == event and r["time_ms"] >= start]
        if not lost:
            rows.append({"label": "unseen", "ticket": "", "event": event, "opened_ms": start, "alerts": {},
                         "times": []})
            continue
        ignored = [r for r in ignored if not any(r is x for x in lost)]
        rows.append({"label": "fault", "missed": True, "ticket": f"missed:{event}", "event": event,
                     "opened_ms": lost[0]["time_ms"], "times": [r["time_ms"] for r in lost],
                     "alerts": worst([a for r in lost if not r["dropped"] for a in r["batch"]]),
                     "dropped": all(r["dropped"] for r in lost), "first": lost[0]["alerts"],
                     "dropped_alerts": worst([a for r in lost if r["dropped"] for a in r["batch"]])})
    rows += [{k: v for k, v in r.items() if k != "batch"} for r in ignored]
    if source is not None:
        coverable = {x for r in rows if r["label"] in ("noise", "ignored") for x in rules_of(r)}
        for r in sorted(rows, key=lambda r: r["times"][:1]):
            if r["times"] and (rules_of(r) <= coverable or r["label"] == "fault"):
                quiet = r["label"] == "noise" or (r["label"] == "ignored" and not r["followed"])
                until = (incidents or {}).get(r["event"], math.inf) if quiet else math.inf
                again = [signals_at(source, t + Policy().look_again_ms) for t in r["times"]
                         if t + Policy().look_again_ms < until]
                r["signals"] = extreme([signals_at(source, t) for t in r["times"]] + [s for s in again if s])
    return rows


LEVELS = {"95%": 0.95, "99%": 0.99}


def quiet(rows):
    """The rows a sign is measured against: the noise Tickets, and the batches the rule ignored that no incident
    followed."""
    return [r for r in rows if (r["label"] == "noise" or (r["label"] == "ignored" and not r["followed"]))
            and r.get("signals")]


def readings(rows, signal, measure):
    """The values of one measure of a signal over rows, ordered towards the side a sign would be on."""
    values = (r["signals"].get(signal, {}).get(measure) for r in rows)
    return sorted((v for v in values if v is not None), reverse=measure == "fall")


def level(values, name):
    """How far out noise went (`readings` of it): `extreme`, all of it; or a share, "99%" or "95%"."""
    return values[-1] if name == "extreme" else values[min(len(values) - 1, int(LEVELS[name] * len(values)))]


def spread(values):
    """How one measure of a signal was on noise (its `readings`): its middle, and how far out it went."""
    return {"median": round(values[len(values) // 2], 3)} | {name: round(level(values, name), 3)
                                                             for name in (*LEVELS, "extreme")}


def apart(rows, top=30):
    """The signals that were further out on incidents than on noise, where a sign could be: how far noise went, and on
    how many incidents each was beyond all of it. Every incident whose alerts a clause could cover is compared (the
    incidents), not only the ones that look like noise: a fault that is plain in its alerts moves the system
    as a weaker one of its kind does, so the plain ones show a sign before any weak one is missed. The ones that look
    like noise (every alert one noise raised) are where a sign is needed now: they are listed one by one, and ranked
    first."""
    on_noise = {a for r in rows if r["label"] in ("noise", "ignored") for a in r["alerts"]}
    noise = quiet(rows)
    faults = [r for r in rows if r["label"] == "fault" and r.get("signals")]
    alike = {r["ticket"] for r in faults if set(r["alerts"]) <= on_noise}
    out = []
    for signal, measure in sorted({(s, m) for r in faults for s, v in r["signals"].items() for m in v}):
        values = readings(noise, signal, measure)
        if len(values) < 0.5 * len(noise) or not values:
            continue
        past = (lambda v, b: v < b) if measure == "fall" else (lambda v, b: v > b)  # noqa: E731
        theirs = {r["ticket"]: r["signals"][signal][measure] for r in faults
                  if r["signals"].get(signal, {}).get(measure) is not None}
        clear = {t for t, v in theirs.items() if past(v, level(values, "extreme"))}
        near = {t: round(v, 3) for t, v in theirs.items() if t in alike and past(v, level(values, "95%"))}
        if clear or near:
            out.append({"signal": signal, "measure": measure, "on_noise": spread(values),
                        "incidents_beyond_all_noise": len(clear), "of": len(theirs),
                        "look_alikes_beyond_95%": near, "look_alikes_beyond_all_noise": len(clear & alike)})
    return sorted(out, key=lambda d: (-d["look_alikes_beyond_all_noise"], -d["incidents_beyond_all_noise"],
                                      -len(d["look_alikes_beyond_95%"])))[:top]


def view(rows, limit=120):
    """The evidence as the drafting model reads it: Tickets with the same alerts together, most noise first, each
    alert with the range of its worst values over the noise Tickets and over the others; the incidents whose alerts
    are all ones noise raises, one by one; the signals further out on incidents than on noise; and how the batches the current
    rule ignored turned out. Alerts are written "service rule_id". A group with an alert that no noise held is left
    out: a clause about noise cannot cover it."""
    on_noise = {a for r in rows if r["label"] in ("noise", "ignored") for a in r["alerts"]}
    groups = {}
    for r in rows:
        if r["label"] in ("noise", "fault") and set(r["alerts"]) <= on_noise:
            groups.setdefault(tuple(sorted(r["alerts"])), {"noise": [], "fault": []})[r["label"]].append(r)

    def side(rs):
        if not rs:
            return {"tickets": 0}
        return {"tickets": len(rs), "worst_ratio": {a: [round(min(r["alerts"][a] for r in rs), 2),
                                                        round(max(r["alerts"][a] for r in rs), 2)]
                                                    for a in rs[0]["alerts"]}}

    ordered = sorted(groups.items(), key=lambda kv: (-len(kv[1]["noise"]), -len(kv[1]["fault"])))
    ignored = [r for r in rows if r["label"] == "ignored"]
    return {"rule_titles": TITLES,
            "tickets": {"noise": sum(r["label"] == "noise" for r in rows),
                        "not_noise": sum(r["label"] == "fault" for r in rows),
                        "of_them_missed_by_the_current_rule": sum(bool(r.get("missed")) for r in rows)},
            "ticket_groups": [{"alerts": list(k), "noise": side(g["noise"]), "not_noise": side(g["fault"])}
                              for k, g in ordered[:limit]],
            "groups_left_out": max(0, len(ordered) - limit),
            "incidents_that_look_like_noise": [
                {"ticket": r["ticket"], "alerts": {a: round(v, 2) for a, v in
                                                  (r["alerts"] | r.get("dropped_alerts", {})).items()},
                 "missed": bool(r.get("missed"))}
                for r in rows if r["label"] == "fault" and set(r["alerts"]) <= on_noise],
            "signals_apart": apart(rows),
            "ignored_by_current_rule": {"batches": len(ignored),
                                        "followed_by_a_ticket_that_was_not_noise": sum(r["followed"] for r in ignored)}}


def main():
    from ..evaluation.replay import answer_key_incidents, answer_key_marks
    from ..sources.alerts import DATASETS, AlertStream
    ap = argparse.ArgumentParser()
    ap.add_argument("state", help="a Store directory")
    ap.add_argument("--marks", choices=["store", "answers"], default="store")
    ap.add_argument("--dataset", default="casegen")
    args = ap.parse_args()
    store = SqliteStore(args.state)
    events = sorted({d["event_id"] for _, d in store.rows("ticket") if d.get("event_id")})
    source = AlertStream(events, DATASETS[args.dataset])
    answers = args.marks == "answers"
    known = {e: ms for e, ms in answer_key_incidents(args.dataset).items() if e in events} if answers else None
    print(json.dumps(view(evidence(store, answer_key_marks(args.dataset) if answers else None, known, source)),
                     ensure_ascii=False, indent=1))
    store.close()


if __name__ == "__main__":
    main()
