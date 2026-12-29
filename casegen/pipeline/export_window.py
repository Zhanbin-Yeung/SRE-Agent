"""Export a time window from the recorder as one RCA100-style case directory.

    sudo ~/casegen/venv/bin/python export_window.py --start 2026-10-20T14:45:00Z --end 2026-10-20T15:45:00Z \
        --out ~/casegen/cases/normal-001

Writes traces / logs / events / metrics / metrics_raw (parquet, zstd), topology.json and task.json, and prints a
manifest of row counts, sizes and timings. Times are UTC; parquet columns use epoch ns (spans, logs) or ms.
Injection tooling (flagd, Chaos Mesh) is scrubbed from the data unless --no-scrub (see rca_pipeline/scrub.py).
The window is widened to whole 30 s KPI bins.
"""
import argparse
import datetime
import json
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from rca_pipeline import extract, kpis, scrub, topology


def _ms(s):
    if s.isdigit():
        return int(s)
    return int(datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def _iso(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).isoformat(timespec="seconds")


def _write(table, path):
    pq.write_table(table, path, compression="zstd", use_dictionary=True)
    return {"rows": table.num_rows, "bytes": path.stat().st_size}


def align(start, end):
    """Widen a window to whole KPI bins, so the first and last 30 s bins are complete (a partial bin looks like a
    traffic dip at the edges)."""
    return start // kpis.STEP_MS * kpis.STEP_MS, -(-end // kpis.STEP_MS) * kpis.STEP_MS


def export(start, end, out, case_id=None, do_scrub=True):
    start, end = align(start, end)
    out = Path(out).expanduser()
    out.mkdir(parents=True, exist_ok=True)
    manifest, timings, scrubbed = {}, {}, {}
    clean = (lambda fn, t: fn(t)) if do_scrub else (lambda fn, t: (t, {}))

    t = time.time()
    spans, s = clean(scrub.spans, extract.spans(start, end))
    scrubbed.update(s)
    manifest["traces"] = _write(spans, out / "traces.parquet")
    timings["traces"] = time.time() - t

    t = time.time()
    logs, s = clean(scrub.logs, extract.logs(start, end))
    scrubbed.update(s)
    manifest["logs"] = _write(logs, out / "logs.parquet")
    timings["logs"] = time.time() - t

    t = time.time()
    records = extract.k8s_records(start, end)
    events, s = clean(scrub.events, extract.events(records, start, end))
    scrubbed.update(s)
    manifest["events"] = _write(events, out / "events.parquet")
    topo = topology.build(records, spans, start, end)
    (out / "topology.json").write_text(json.dumps(topo, ensure_ascii=False, indent=1))
    manifest["topology"] = {"entities": len(topo["entities"]), "edges": len(topo["edges"]),
                            "bytes": (out / "topology.json").stat().st_size}
    timings["events+topology"] = time.time() - t

    t = time.time()
    raw, s = clean(scrub.metrics_raw, extract.metrics_raw(start, end))
    scrubbed.update(s)
    manifest["metrics_raw"] = _write(raw, out / "metrics_raw.parquet")
    timings["metrics_raw"] = time.time() - t

    t = time.time()
    kpi = kpis.rollup_deployments(pd.concat([kpis.apm(spans), kpis.infra(raw)], ignore_index=True), topo)
    kpi = kpi.sort_values(["ts_ms", "entity_type", "entity_id", "metric"])
    manifest["metrics"] = _write(pa.Table.from_pandas(kpi, preserve_index=False), out / "metrics.parquet")
    timings["metrics"] = time.time() - t

    task = {"case_id": case_id or out.name, "window": {"start": _iso(start), "end": _iso(end),
                                                       "start_ms": start, "end_ms": end},
            "kind": "window_export", "available_modalities": ["metrics", "logs", "traces", "events", "topology"],
            "exported_at": _iso(int(time.time() * 1000))}
    (out / "task.json").write_text(json.dumps(task, ensure_ascii=False, indent=1))
    return {"case_dir": str(out), "manifest": manifest, "scrubbed": scrubbed,
            "timings_s": {k: round(v, 1) for k, v in timings.items()}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True, help="UTC ISO time or epoch ms")
    ap.add_argument("--end", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--case-id", default=None)
    ap.add_argument("--no-scrub", action="store_true", help="keep flagd / Chaos Mesh telemetry (forensics only)")
    a = ap.parse_args()
    print(json.dumps(export(_ms(a.start), _ms(a.end), a.out, a.case_id, not a.no_scrub), indent=1))


if __name__ == "__main__":
    main()
