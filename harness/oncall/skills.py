"""The harness's skills: folders in the Agent Skills format (SKILL.md, data, scripts) under skills/, and how the
harness uses the one it has, alert-noise.

A skill is what the harness knows about this environment, kept outside its code and its prompts so that it can be
read, replaced and rewritten as one thing. alert-noise holds

    SKILL.md            when to use it, how, what noise is here and why, in words
    rule.json           the same rule as data: clauses and signs
    scripts/check.py    judges a batch by rule.json

It is loaded by the harness for every batch, not picked by a model: a batch always has to be judged, and the judgement
is the script's (its docstring says why). So the harness imports the script and calls it in process; what the script
leaves goes to the Router, whose Policy states the rule in the same words (oncall/policy.py).

oncall/evolution/ rewrites the skill: a version is a folder with its own rule.json and the SKILL.md written from it
(`write_skill`), so the words and the data cannot drift apart; the script is the same for all of them.
"""
import importlib.util
import json
import sys
from pathlib import Path

SKILLS = Path(__file__).resolve().parent.parent / "skills"
ALERT_NOISE = SKILLS / "alert-noise"


def load_script(folder, name):
    """A skill's script as a module, under a name of its own (its classes are pickled by it when a replay runs in
    another process)."""
    module_name = f"{folder.name}_{name}".replace("-", "_")
    if module_name not in sys.modules:
        spec = importlib.util.spec_from_file_location(module_name, folder / "scripts" / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        sys.modules[module_name] = module
        spec.loader.exec_module(module)
    return sys.modules[module_name]


check = load_script(ALERT_NOISE, "check")


def as_dicts(rule):
    clauses, signs = rule
    return {"clauses": [{"rules": list(c.rules), "services": list(c.services), "below": c.below} for c in clauses],
            "signs": [{"entity": s.entity, "metric": s.metric, "measure": s.measure, "bound": s.bound} for s in signs]}


SKILL_MD = """---
name: alert-noise
description: Tells alerts that fire on their own in this environment from alerts of an incident. Use on every batch of new alerts, before a Ticket is opened on it.
---

# Alert noise

## How to use

1. Run `scripts/check.py` with the batch, the alerts of the five minutes before it that no Ticket took, and what the
   telemetry shows now, as JSON on stdin.
2. `"noise": true`: ignore the batch, and run the script once more two minutes later with the telemetry of then. A
   fault's first alerts can fire before the telemetry under them has moved.
3. `"noise": false`: the batch is a candidate for a Ticket. When `signs` is not empty, the alerts look like noise but
   the telemetry shows what noise does not do: treat the batch as new work.

Use the script's answer as it is: do not stretch the rule to alerts it does not cover.

## What noise is here

{clauses}

A batch is noise when every alert in it is one of these, with no error, call-count or severe latency alert in it or
among the earlier ones.

## What noise does not do

{signs}

## Why

{why}
"""


def skill_md(rule, why):
    clauses, signs = rule
    return SKILL_MD.format(
        clauses="\n".join(f"- {c.words()}" for c in clauses) or "Nothing is known to be noise yet: no batch is.",
        signs="\n".join(f"- {s.words()}" for s in signs) or "No sign is known yet: the alerts alone decide.",
        why=why.strip() or "Not said.")


def write_skill(folder, rule, why):
    """The two files of the skill that change with the rule."""
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "rule.json").write_text(json.dumps(as_dicts(rule), ensure_ascii=False, indent=1) + "\n")
    (folder / "SKILL.md").write_text(skill_md(rule, why))
