"""Read rca-recorder output: OTLP JSON lines written by the collector file exporter.

Layout (see casegen/docs/deployment.md 6.3): <RECORDER_DIR>/<signal>/<signal>.jsonl is the active file; rotated files are
<signal>-<UTC rotation time>-size.jsonl, compressed later to .jsonl.zst. A rotated file holds data written between
the previous rotation and its own rotation time, so a time window maps to a contiguous run of files.
"""
import datetime
import io
import os
import re
from pathlib import Path

import orjson
import zstandard

RECORDER_DIR = Path(os.environ.get("RECORDER_DIR", "/data/rca-recorder"))
SIGNALS = ("traces", "metrics", "logs", "k8s")
_ROTATED = re.compile(r"-(\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}\.\d{3})(?:-size)?\.jsonl(?:\.zst)?$")
# Batches reach the recorder after a delay (SDK export interval, agent batching, file flush) and exporter
# timestamps lag behind data timestamps, so file selection is widened by this margin on both sides.
WRITE_LAG_MS = 3 * 60 * 1000


def _rotation_ms(name):
    m = _ROTATED.search(name)
    if not m:
        return None
    dt = datetime.datetime.strptime(m[1], "%Y-%m-%dT%H-%M-%S.%f").replace(tzinfo=datetime.timezone.utc)
    return int(dt.timestamp() * 1000)


def files_for_window(signal, start_ms, end_ms, root=RECORDER_DIR):
    """Files of one signal that may contain data in [start_ms, end_ms], oldest first."""
    d = root / signal
    rotated, active = [], None
    for p in d.iterdir():
        if p.name in (f"{signal}.jsonl",):
            active = p
        elif (ts := _rotation_ms(p.name)) is not None:
            rotated.append((ts, p))
    rotated.sort()
    chosen, prev_end = [], None
    for ts, p in rotated:
        # file covers (prev_end, ts]; prev_end unknown for the oldest file
        if ts >= start_ms - WRITE_LAG_MS and (prev_end is None or prev_end <= end_ms + WRITE_LAG_MS):
            chosen.append(p)
        prev_end = ts
    if active is not None and (prev_end is None or prev_end <= end_ms + WRITE_LAG_MS):
        chosen.append(active)
    return chosen


def iter_batches(path, fh=None):
    """Yield one parsed OTLP export request (dict) per line of a recorder file (.jsonl or .jsonl.zst). `fh` is the
    file already opened by iter_window."""
    fh = fh or open(path, "rb")
    if path.suffix == ".zst":
        fh = io.BufferedReader(zstandard.ZstdDecompressor().stream_reader(fh), buffer_size=1 << 20)
    with fh:
        for line in fh:
            if line.strip():
                try:
                    yield orjson.loads(line)
                except orjson.JSONDecodeError:
                    continue   # the active file's last line may still be partially written


def iter_window(signal, start_ms, end_ms, root=RECORDER_DIR):
    # Open every file before reading any: reading the older ones takes minutes, and meanwhile the collector may
    # rotate the active file (rename it and start a new one). Opening by name afterwards would then read the new,
    # almost empty file and silently lose up to 15 minutes of data (2026-10-21, traces of an event ending 03:42).
    paths = files_for_window(signal, start_ms, end_ms, root)
    handles = [open(p, "rb") for p in paths]
    for p, fh in zip(paths, handles):
        yield from iter_batches(p, fh)


def any_value(v):
    """Convert an OTLP AnyValue to a plain Python value."""
    if not v:
        return None
    if "stringValue" in v:
        return v["stringValue"]
    if "intValue" in v:
        return int(v["intValue"])
    if "doubleValue" in v:
        return float(v["doubleValue"])
    if "boolValue" in v:
        return bool(v["boolValue"])
    if "arrayValue" in v:
        return [any_value(x) for x in v["arrayValue"].get("values", [])]
    if "kvlistValue" in v:
        return {kv["key"]: any_value(kv.get("value")) for kv in v["kvlistValue"].get("values", [])}
    if "bytesValue" in v:
        return v["bytesValue"]
    return None


def attrs(lst):
    """OTLP attribute list -> dict."""
    return {kv["key"]: any_value(kv.get("value")) for kv in (lst or [])}


def recent_span_counts(seconds=120, max_bytes=80 << 20, root=RECORDER_DIR):
    """(service, span name) -> number of spans that started in the last `seconds`, read from the tail of the active
    traces file (about a minute of data per 30 MB). Used to check that instrumentation is still alive."""
    import time
    path = root / "traces" / "traces.jsonl"
    lo = (time.time() - seconds) * 1e9
    counts = {}
    with open(path, "rb") as fh:
        size = fh.seek(0, 2)
        fh.seek(max(0, size - max_bytes))
        if size > max_bytes:
            fh.readline()                       # skip the partial first line
        for line in fh:
            try:
                b = orjson.loads(line)
            except orjson.JSONDecodeError:
                continue
            for rs in b.get("resourceSpans", []):
                svc = attrs(rs.get("resource", {}).get("attributes")).get("service.name")
                for ss in rs.get("scopeSpans", []):
                    for sp in ss.get("spans", []):
                        if int(sp["startTimeUnixNano"]) >= lo:
                            k = (svc, sp.get("name", ""))
                            counts[k] = counts.get(k, 0) + 1
    return counts
