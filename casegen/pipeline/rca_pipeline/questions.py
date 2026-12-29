"""Described questions: a time range and the number of failures, OpenRCA style, or an anomaly window,
AIOps2025 style. The wording is ours, written after the public question format of each benchmark; nothing comes from
their answers.

The time range must not give the fault time away: it starts a random 2-12 minutes before the first fault and ends a
random 1-5 minutes after the last one (within the exported data).
"""
import random
from datetime import datetime, timezone

MIN = 60_000
FIELDS = {"time": "root cause occurrence datetime", "component": "root cause component", "reason": "root cause reason"}
# OpenRCA's seven tasks, by what they ask for (task_1 ... task_7)
VARIANTS = [("time",), ("reason",), ("component",), ("time", "reason"), ("time", "component"),
            ("component", "reason"), ("time", "component", "reason")]
NUM = {1: ("a single failure", "failure", "this failure"), 2: ("two failures", "failures", "these failures")}


def time_range(rng, first_start_ms, last_end_ms, data_start_ms, data_end_ms):
    lo = first_start_ms - rng.randint(2, 12) * MIN
    hi = last_end_ms + rng.randint(1, 5) * MIN
    lo = max(lo // MIN * MIN, -(-data_start_ms // MIN) * MIN)       # whole minutes, inside the data
    hi = min(-(-hi // MIN) * MIN, data_end_ms // MIN * MIN)
    return lo, hi


def _when(lo, hi):
    a, b = (datetime.fromtimestamp(x / 1000, timezone.utc) for x in (lo, hi))
    day = f"{a:%B} {a.day}, {a.year}"
    if a.date() == b.date():
        return day, f"{a:%H:%M}", f"{b:%H:%M}"
    return None, f"{day} {a:%H:%M}", f"{b:%B} {b.day}, {b.year} {b:%H:%M}"


def _fields(asked):
    names = [FIELDS[f] for f in asked]
    return names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]


def openrca(rng, n_faults, asked, lo, hi):
    day, t0, t1 = _when(lo, hi)
    of_span = f"of {day}, from {t0} to {t1} UTC" if day else f"from {t0} to {t1} UTC"
    span = f"on {day}, from {t0} to {t1} UTC" if day else f"from {t0} to {t1} UTC"
    many, _, these = NUM[n_faults]
    was = "were" if n_faults > 1 else "was"
    intro = rng.choice([
        f"Within the time range {of_span}, {many} {was} detected in the system.",
        f"{many[0].upper() + many[1:]} {was} reported in the system {span}.",
        f"The system experienced {many} {span}.",
    ])
    be = "are" if len(asked) > 1 else "is"
    unknown = rng.choice([f"The {_fields(asked)} of {these} {be} not known yet.",
                          f"It is not yet known what the {_fields(asked)} of {these} {be}."])
    ask = rng.choice([f"Please identify the {_fields(asked)}.", f"Your task is to determine the {_fields(asked)}."])
    if n_faults > 1:
        ask += " Give one answer per failure."
    return f"{intro} {unknown} {ask}"


def aiops2025(rng, lo, hi):
    a, b = (datetime.fromtimestamp(x / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") for x in (lo, hi))
    return rng.choice([f"The system experienced an anomaly from {a} to {b}. Please infer the possible cause.",
                       f"Please analyze the abnormal event between {a} and {b} and provide the root cause."])


def rng_for(event_id, salt=""):
    return random.Random(f"{event_id}|{salt}")
