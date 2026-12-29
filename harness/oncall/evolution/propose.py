"""A model drafts a new known-noise rule from the evidence, and code checks each draft on that evidence before any
replay (prompts/propose.md).

A rule is (clauses, signs): the alerts that are noise, and what the telemetry shows when they are not. Both mean in
code what they say, so `check` is exact on what the evidence holds: which noise Tickets the draft would stop (every
alert covered at its worst value and no sign at any of its batches), which incidents it would hide (the same: `lost`),
which of those would open later (their first minute covered: `delayed`, counted for the gate, which measures the
time), and which batches the current rule ignored that the draft would let through (`released`; the ones no Ticket
followed would open Tickets again). Noise and some incidents raise the same alerts, so a draft trades one mistake for
the other, and its cost is the gate's (verify.py): the noise Tickets still opening and the quiet batches released,
and Policy.miss_cost for each incident hidden.

A draft chosen for doing best on the events it was read from does worse on others: measured on this record, a rule
fitted until it hid nothing there still hid 5% elsewhere. So the evidence is split by event (`set_aside`): the model
reads one part, and is told of the other only the totals. The draft kept costs less than the current rule on the
whole record and no more on either part, and is the cheapest of those; of drafts that cost the same, the one that
hides fewer incidents, then the one whose signs hold on the most incidents (`held`: each would still be found if its
alerts had looked like noise, the only measure the record has of how a rule does on weaker faults than it saw), then
the one with fewer signs (each may also hold on noise not yet seen). The model proposes, the record decides.
"""
import json
import math

import requests

from ..app.prompts import PROMPTS, parse_json
from ..policy import TITLES, Noise, Sign, signs_holding
from ..skills import as_dicts
from ..sources.signals import MEASURES
from .evidence import LEVELS, level, quiet, readings, rules_of

ROUNDS = 8
TRIES = 4               # of one call: the client tries once (app/client.py), and nothing falls back for a draft
MAX_CLAUSES = 12
MAX_SIGNS = 6


def covered(rule, alerts, signals=None, dropped=False):
    """Whether every alert ("service rule_id" -> ratio) is covered by some clause and no sign holds. A batch the Gate
    dropped needs no clause."""
    clauses, signs = rule
    return (dropped or bool(alerts)) and all(dropped or any(c.holds(*a.split(" ", 1), r) for c in clauses) for a, r in alerts.items()) \
        and not signs_holding(signs, signals)


def check(rule, rows, miss_cost):
    of = {label: [r for r in rows if r["label"] == label] for label in ("noise", "fault", "ignored", "unseen")}
    hidden = lambda r: covered(rule, r["alerts"], r.get("signals"), r.get("dropped", False))  # noqa: E731
    stopped, lost = [r for r in of["noise"] if hidden(r)], [r for r in of["fault"] if hidden(r)]
    released = [r for r in of["ignored"] if not hidden(r)]
    out = {"noise_tickets": len(of["noise"]), "noise_stopped": len(stopped), "other_tickets": len(of["fault"]),
           "lost": [{"ticket": r["ticket"], "alerts": r["alerts"]} for r in lost],
           "missed_now": sum(bool(r.get("missed")) for r in of["fault"]),
           "delayed": sum(covered(rule, r["first"], r.get("signals")) for r in of["fault"]) - len(lost),
           "released": len(released), "released_quiet": sum(not r["followed"] for r in released)}
    shown = [r for r in of["fault"] if r.get("signals")]
    out["held"] = sum(bool(signs_holding(rule[1], r["signals"])) for r in shown)
    out["incidents_with_signals"] = len(shown)
    out["cost"] = out["noise_tickets"] - out["noise_stopped"] + out["released_quiet"] + miss_cost * len(lost)
    out["found_again"] = out["missed_now"] - sum(bool(r.get("missed")) for r in lost)
    return out


def still_opening(rule, rows, top=6):
    """The noise Tickets a draft leaves opening, the same alerts together, most first, with the signs that kept them
    open: where the rest of the noise is."""
    groups = {}
    for r in rows:
        if r["label"] == "noise" and not covered(rule, r["alerts"], r.get("signals")):
            groups.setdefault(tuple(sorted(r["alerts"])), []).append(r)
    return [{"alerts": {a: [round(min(r["alerts"][a] for r in rs), 2), round(max(r["alerts"][a] for r in rs), 2)]
                        for a in k}, "noise_tickets": len(rs),
             "opened_by_a_sign": sum(covered((rule[0], ()), r["alerts"]) for r in rs)}
            for k, rs in sorted(groups.items(), key=lambda kv: -len(kv[1]))[:top]]


def beyond(value, measure):
    """The bound just past a value noise reached, in three significant digits: a sign holds at its bound, so this is
    the next such number out (under it for `fall`)."""
    digits = 2 - math.floor(math.log10(abs(value))) if value else 3
    step = 10.0 ** -digits
    if measure == "fall":
        bound = math.floor(value / step) * step
        bound = round(bound - step if bound >= value else bound, digits)
        if bound <= 0:
            raise ValueError("noise fell all the way on this signal: no fall is past it")
        return bound
    bound = math.ceil(value / step) * step
    return round(bound + step if bound <= value else bound, digits)


def parse(answer, rows):
    """The (clauses, signs) of a model's answer, or None for "no change"; ValueError says what is malformed. The model
    names a sign's signal and how far past noise it sits (`past`: everything noise did on the record, or a share of
    it); its bound is computed here, just past that point: the model chooses the signal, the record sets the number."""
    if answer.get("clauses") is None:
        return None
    noise = [r for r in rows if r["label"] in ("noise", "ignored")]
    services, rules = {a.split(" ", 1)[0] for r in rows for a in r["alerts"]}, {x for r in noise for x in rules_of(r)}
    known = {(s, m) for r in rows for s, v in (r.get("signals") or {}).items() for m in v}
    number = lambda v: isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0  # noqa: E731
    clauses, signs = [], []
    for c in answer["clauses"]:
        rs, ss, below = tuple(c.get("rules") or ()), tuple(c.get("services") or ()), c.get("below")
        if not rs or not set(rs) <= rules:
            raise ValueError(f"a clause names no rule or one noise never raised: {list(rs)}; noise raised {sorted(rules)}")
        if not set(ss) <= services:
            raise ValueError(f"a clause names a service not in the record: {sorted(set(ss) - services)}")
        if below is not None and not number(below):
            raise ValueError(f"`below` must be a positive number or null, not {below!r}")
        clauses.append(Noise(rs, ss, None if below is None else float(below)))
    quiet_rows = quiet(rows)
    for s in answer.get("signs") or ():
        signal, measure, past = str(s.get("signal", "")), s.get("measure"), s.get("past")
        if measure not in MEASURES or (signal, measure) not in known:
            raise ValueError(f"a sign names a signal or measure not in the record: {signal!r} {measure!r}")
        if past not in ("extreme", *LEVELS):
            raise ValueError(f"`past` must be one of {['extreme', *LEVELS]}, not {past!r}")
        values = readings(quiet_rows, signal, measure)
        if not values:
            raise ValueError(f"noise never showed {signal!r} {measure!r} on the record: there is nothing to be past")
        signs.append(Sign(*signal.split(" ", 1), measure, beyond(level(values, past), measure)))
    if len(clauses) > MAX_CLAUSES or len(signs) > MAX_SIGNS:
        raise ValueError(f"more than {MAX_CLAUSES} clauses or {MAX_SIGNS} signs")
    return tuple(clauses), tuple(signs)


def words(rule):
    clauses, signs = rule
    return ("; ".join(c.words() for c in clauses) or "no clause") \
        + ("; not noise while " + " or ".join(s.words() for s in signs) if signs else "")


def set_aside(rows, every=3):
    """(the rows the model reads, the rows it is only told totals of): every third event's are set aside."""
    events = sorted({r["event"] for r in rows})
    aside = set(events[1::every])
    return [r for r in rows if r["event"] not in aside], [r for r in rows if r["event"] in aside]


def answer_of(client, messages):
    for n in range(1, TRIES + 1):
        try:
            return client.chat(messages)["choices"][0]["message"].get("content") or ""
        except (requests.RequestException, RuntimeError):
            if n == TRIES:
                raise


def draft(client, current, read, aside, view, miss_cost, log=print):
    """(rule or None, rationale, the check's result on all the evidence or None, the attempts)."""
    messages = [{"role": "system", "content": (PROMPTS / "propose.md").read_text()},
                {"role": "user", "content": json.dumps({"current_rule": as_dicts(current), "miss_cost": miss_cost}
                                                       | view, ensure_ascii=False)}]
    records = (read, aside, read + aside)
    costs_now = [check(current, rs, miss_cost)["cost"] for rs in records]       # not what the record cost: part of it
    attempts, best, tried = [], None, set()                                     # may be from under an earlier rule
    for n in range(1, ROUNDS + 1):
        text = answer_of(client, messages)
        try:
            answer = parse_json(text)
            rule = parse(answer, read)
        except (ValueError, KeyError, TypeError, AttributeError) as e:
            told = {"malformed": str(e)}
            attempts.append({"round": n, "answer": text[:2000], "problem": told})
            log(f"  round {n}: malformed: {str(e)[:200]}")
        else:
            rationale = str(answer.get("rationale", ""))
            if rule is None or rule in tried:
                attempts.append({"round": n, "rule": None, "rationale": rationale})
                log(f"  round {n}: no further draft: {rationale}")
                break
            tried.add(rule)
            here, there, whole = (check(rule, rs, miss_cost) | {"cost_now": now}
                                  for rs, now in zip(records, costs_now))
            passed = whole["cost"] < whole["cost_now"] and all(x["cost"] <= x["cost_now"] for x in (here, there))
            attempts.append({"round": n, "rule": as_dicts(rule), "rationale": rationale, "check": here,
                             "set_aside": there | {"lost": len(there["lost"])}, "passed": passed})
            log(f"  round {n}: {words(rule)} -> " + "; ".join(
                f"{what}: costs {x['cost']:g} (now {x['cost_now']:g}), stops {x['noise_stopped']}/{x['noise_tickets']} "
                f"noise Tickets, hides {len(x['lost'])}, finds again {x['found_again']}/{x['missed_now']} missed, releases "
                f"{x['released_quiet']} quiet batches" for what, x in (("read", here), ("set aside", there))))
            rank = lambda x, signs: (-x["cost"], -len(x["lost"]), x["held"], -len(signs))  # noqa: E731
            if passed and (best is None or rank(whole, rule[1]) > rank(best[2], best[0][1])):
                best = (rule, rationale, whole)
            told = {"better_than_the_current_rule": passed, "cost": here["cost"], "cost_of_the_current_rule": here["cost_now"],
                    "noise_tickets_stopped": here["noise_stopped"], "of": here["noise_tickets"], "hidden": len(here["lost"]),
                    "hidden_tickets_that_were_not_noise": here["lost"][:12],
                    "missed_incidents_found_again": here["found_again"], "of_missed": here["missed_now"],
                    "incidents_a_sign_holds_on": here["held"], "of_incidents": here["incidents_with_signals"],
                    "quiet_batches_released": here["released_quiet"], "noise_still_opening": still_opening(rule, read),
                    "on_the_events_set_aside": {"cost": there["cost"], "cost_of_the_current_rule": there["cost_now"],
                                                "noise_tickets_stopped": there["noise_stopped"],
                                                "of": there["noise_tickets"], "hidden": len(there["lost"]),
                                                "quiet_batches_released": there["released_quiet"]}}
        messages += [{"role": "assistant", "content": text},
                     {"role": "user", "content": json.dumps({"your_draft": told, "next": "draft again, or answer with "
                                                             "clauses null to keep the best draft so far"},
                                                            ensure_ascii=False)}]
    if best is None:
        return None, attempts[-1].get("rationale") or "no draft cost less than the current rule", None, attempts
    return *best, attempts
