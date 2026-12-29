"""Distribution of the exported dataset: what kinds of faults, roots and questions the cases cover.

Reads only cases/manifest.jsonl and cases/events.jsonl (standard library, a few seconds), so it runs on the VM next to
the data, also while the producer is running.

    python3 tools/dataset_stats.py [cases_dir=~/casegen/cases] [--since 2026-10-23T15:40]   # --since: events started at/after (UTC)
"""
import collections
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

args, since = sys.argv[1:], None
if "--since" in args:
    i = args.index("--since")
    since = datetime.fromisoformat(args[i + 1]).replace(tzinfo=timezone.utc)
    del args[i:i + 2]
root = Path(args[0] if args else "~/casegen/cases").expanduser()


def started(event_id):
    """Injection start from the event id (ev-YYYYmmddTHHMMSSZ-...), UTC."""
    return datetime.strptime(event_id.split("-")[1], "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)


def as_list(v):
    return v if isinstance(v, list) else [v]


def component(rc):
    """'pod:otel-demo/cart-7cdb88f75-mnvxb' -> 'cart'; 'service:payment' -> 'payment'; node names stay."""
    kind, name = rc.split(":", 1)
    name = name.split("/")[-1]
    return re.sub(r"-[0-9a-f]{5,10}-[0-9a-z]{5}$", "", name) if kind == "pod" else name


def table(title, counter, total=None):
    total = total or sum(counter.values())
    print(f"\n-- {title} (n={total})")
    for k, n in counter.most_common():
        print(f"  {str(k):34s} {n:5d}  {100 * n / total:5.1f}%")


events = [json.loads(line) for line in open(root / "events.jsonl")]
rows = [json.loads(line) for line in open(root / "manifest.jsonl")]
if since:
    events = [e for e in events if started(e["event_id"]) >= since]
    rows = [r for r in rows if started(r["event_id"]) >= since]
kept = {r["event_id"] for r in rows}  # events whose questions are exported (accepted or needs_review)
by_event = {}
for r in rows:
    by_event.setdefault(r["event_id"], r)

print(f"cases dir {root}" + (f", events started >= {since:%Y-%m-%d %H:%M} UTC" if since else ""))
table("event verdicts (every built event)", collections.Counter(e["verdict"] for e in events))
print(f"\nexported: {len(kept)} events, {len(rows)} questions "
      f"({sum(r['verdict'] == 'accepted' for r in rows)} accepted, {sum(r['verdict'] == 'needs_review' for r in rows)} needs_review)")

ev = list(by_event.values())
table("events: faults per event", collections.Counter(r["n_faults"] for r in ev))
table("events: two-fault mode", collections.Counter(r["mode"] for r in ev if r["n_faults"] == 2))
faults = [(f, l1, lvl, component(rc)) for r in ev for f, l1, lvl, rc in
          zip(as_list(r.get("faults", r["fault"])), as_list(r["fault_type_l1"]), as_list(r["root_cause_level"]),
              as_list(r["root_cause"]))]
table("root causes: fault type", collections.Counter(f[0] for f in faults))
table("root causes: category (L1)", collections.Counter(f[1] for f in faults))
table("root causes: level", collections.Counter(f[2] for f in faults))
table("root causes: component", collections.Counter(f[3] for f in faults))

table("questions: type", collections.Counter(r["question_type"] for r in rows))
table("questions: described style", collections.Counter(r["style"] for r in rows if "style" in r))
table("questions: alert rule (alert questions)", collections.Counter(r["alert_rule"] for r in rows if "alert_rule" in r))
table("questions: hops root -> alert (alert questions)",
      collections.Counter(r["hops_root_to_alert"] for r in rows if "hops_root_to_alert" in r))
table("questions: asked fields (described questions)",
      collections.Counter("+".join(r["asked"]) for r in rows if "asked" in r))
table("questions: cross-layer (root and alert on different levels)", collections.Counter(r["cross_layer"] for r in rows))
table("questions: modalities needed", collections.Counter("+".join(sorted(r["modalities_needed"])) for r in rows))
table("questions: telemetry note", collections.Counter(r["telemetry_note"] or "(none)" for r in rows))
