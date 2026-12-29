"""The versions of the alert-noise skill, in one directory: v0/, v1/, ... and `current`, which names the one in use.

    python -m oncall.evolution.versions <dir>                   # list them
    python -m oncall.evolution.versions <dir> --init none       # v0: an empty skill (or `shipped`: skills/alert-noise)
    python -m oncall.evolution.versions <dir> --use v1          # go back (or forward) to a version that passed

A version is a skill folder without the script, which is the same for all (oncall/skills.py): rule.json and the
SKILL.md written from it. Beside them record.json holds the version it was drafted from, what started the generation,
why the model drafted it, the evidence it was read from, what the check on that evidence found, the gate's report
and whether it was adopted or refused. A refused draft is kept too: what was tried and why it failed is part of the
record. A run takes a version with `--skill <dir>/v2`. `read.json` says up to when the record under each version was
read by a generation, so that the next one starts on what is new (trigger.py).
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from ..policy import read_rule
from ..skills import ALERT_NOISE, as_dicts, write_skill


def path(directory, number):
    return Path(directory) / f"v{number}"


def numbers(directory):
    return sorted(int(p.name[1:]) for p in Path(directory).glob("v*") if p.is_dir() and p.name[1:].isdigit())


def read(directory, number):
    """A version's record with its rule."""
    folder = path(directory, number)
    return json.loads((folder / "record.json").read_text()) | as_dicts(read_rule(folder))


def current(directory):
    """(number, (clauses, signs)) of the version in use."""
    number = int((Path(directory) / "current").read_text().strip()[1:])
    return number, read_rule(path(directory, number))


def write(directory, rule, status, parent=None, **record):
    """A new version; returns its number. `status`: start / adopted / refused."""
    number = max(numbers(directory), default=-1) + 1
    folder = path(directory, number)
    write_skill(folder, rule, record.get("rationale") or ("Where the versions start." if status == "start" else ""))
    doc = {"version": number, "parent": parent, "status": status,
           "time": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")} | record
    (folder / "record.json").write_text(json.dumps(doc, ensure_ascii=False, indent=1))
    return number


def use(directory, number):
    """Make a version the current one: the first, or one that passed the gate."""
    if read(directory, number)["status"] == "refused":
        raise SystemExit(f"v{number} was refused by the gate")
    (Path(directory) / "current").write_text(f"v{number}\n")


def read_until(directory, number):
    """Up to when a generation has read the record under this version (ms), whatever came of it; 0: none has."""
    file = Path(directory) / "read.json"
    return json.loads(file.read_text()).get(f"v{number}", 0) if file.exists() else 0


def mark_read(directory, number, until_ms):
    file = Path(directory) / "read.json"
    known = json.loads(file.read_text()) if file.exists() else {}
    file.write_text(json.dumps(known | {f"v{number}": until_ms}, indent=1) + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("directory")
    ap.add_argument("--init", choices=["none", "shipped"])
    ap.add_argument("--use")
    args = ap.parse_args()
    if args.init:
        if numbers(args.directory):
            raise SystemExit(f"{args.directory} already has versions")
        use(args.directory, write(args.directory, ((), ()) if args.init == "none" else read_rule(ALERT_NOISE), "start"))
    if args.use:
        use(args.directory, int(args.use.lstrip("v")))
    now = current(args.directory)[0]
    for n in numbers(args.directory):
        d = read(args.directory, n)
        rule = read_rule(path(args.directory, n))
        words = "; ".join(c.words() for c in rule[0]) or "no clause"
        words += "".join(f"; not noise while {s.words()}" for s in rule[1])
        origin = "" if d["parent"] is None else f", from v{d['parent']}"
        print(f"{'*' if n == now else ' '} v{n} ({d['status']}{origin}, {d['time']}): {words}")


if __name__ == "__main__":
    main()
