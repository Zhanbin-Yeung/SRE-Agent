"""Restore the case folders after a download that skipped their shared files. Run from the repo root:

    python casegen/handoff/link_cases.py [data/raw/casegen data/raw/casegen_eval]

All questions of one injection event read the same telemetry: events/<event_id>/data/ holds it once, and each
cases/<case_id>/ holds hard links to it plus the two files of its own (task.json, alerts.parquet). Hugging Face stores
each path as a separate file, so a full download writes the shared files once per question (about 80 GB instead of
17). The dataset card's short download skips the shared files under cases/; this script links them back from the
event folder named in manifest.jsonl. Files already present are left alone, so it can be rerun.
"""
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SETS = [ROOT / "data/raw/casegen", ROOT / "data/raw/casegen_eval"]
OWN = {"task.json"}                        # in events/<event_id>/data/ too, but each case has its own


def link_set(raw):
    event_of = {r["case_id"]: r["event_id"] for r in map(json.loads, open(raw / "manifest.jsonl"))}
    cases = sorted(p for p in (raw / "cases").iterdir() if p.is_dir())
    made = 0
    for case in cases:
        shared = raw / "events" / event_of[case.name] / "data"
        for src in shared.iterdir():
            dst = case / src.name
            if src.name not in OWN and not dst.exists():
                os.link(src, dst)
                made += 1
    print(f"{raw}: {len(cases)} cases, {made} links made")


if __name__ == "__main__":
    for raw in map(Path, sys.argv[1:]) if len(sys.argv) > 1 else SETS:
        link_set(raw)
