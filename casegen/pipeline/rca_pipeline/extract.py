"""Extract one time window from the recorder into flat tables (pyarrow), one function per signal.

All timestamps are UTC epoch: spans/logs keep nanoseconds (*_ns), everything else uses milliseconds (*_ms).
Entity columns use the names the rest of the pipeline relies on: service, pod, node, namespace, container.
"""
import orjson
import pyarrow as pa

from .recorder import any_value, attrs, iter_window

# Resource attributes promoted to columns (and removed from the JSON leftovers).
_RES_COLS = {"service.name": "service", "k8s.pod.name": "pod", "k8s.node.name": "node",
             "k8s.namespace.name": "namespace", "k8s.container.name": "container"}

# OTLP severity numbers -> canonical level (https://opentelemetry.io/docs/specs/otel/logs/data-model/).
_SEVERITY = [(21, "fatal"), (17, "error"), (13, "warn"), (9, "info"), (5, "debug"), (1, "trace")]
_SEVERITY_TEXT = {"information": "info", "warning": "warn", "err": "error", "critical": "fatal"}


def _json(d):
    return orjson.dumps(d, option=orjson.OPT_SORT_KEYS).decode() if d else ""


def _split_resource(res):
    ra = attrs(res.get("attributes"))
    cols = {c: ra.pop(k, None) for k, c in _RES_COLS.items()}
    return cols, ra


def spans(start_ms, end_ms):
    """One row per span that starts inside the window."""
    lo, hi = start_ms * 1_000_000, end_ms * 1_000_000
    c = {k: [] for k in ("trace_id", "span_id", "parent_span_id", "service", "span_name", "kind", "start_ns",
                         "duration_ns", "status_code", "status_message", "pod", "node", "namespace",
                         "attributes", "events", "resource")}
    for b in iter_window("traces", start_ms, end_ms):
        for rs in b.get("resourceSpans", []):
            rc, rest = _split_resource(rs.get("resource", {}))
            rest_json = _json(rest)
            for ss in rs.get("scopeSpans", []):
                for s in ss.get("spans", []):
                    st = int(s["startTimeUnixNano"])
                    if not lo <= st < hi:
                        continue
                    status = s.get("status", {})
                    c["trace_id"].append(s.get("traceId", ""))
                    c["span_id"].append(s.get("spanId", ""))
                    c["parent_span_id"].append(s.get("parentSpanId", ""))
                    c["service"].append(rc["service"])
                    c["span_name"].append(s.get("name", ""))
                    c["kind"].append(int(s.get("kind", 0)))          # 1 internal 2 server 3 client 4 producer 5 consumer
                    c["start_ns"].append(st)
                    c["duration_ns"].append(int(s["endTimeUnixNano"]) - st)
                    c["status_code"].append(int(status.get("code", 0)))  # 0 unset 1 ok 2 error
                    c["status_message"].append(status.get("message", ""))
                    c["pod"].append(rc["pod"])
                    c["node"].append(rc["node"])
                    c["namespace"].append(rc["namespace"])
                    c["attributes"].append(_json(attrs(s.get("attributes"))))
                    ev = [{"name": e.get("name"), "time_ns": int(e.get("timeUnixNano", 0)),
                           "attributes": attrs(e.get("attributes"))} for e in s.get("events", [])]
                    c["events"].append(_json(ev) if ev else "")
                    c["resource"].append(rest_json)
    return pa.table(c).sort_by([("start_ns", "ascending")])


def _level(rec):
    n = int(rec.get("severityNumber", 0) or 0)
    for lo, name in _SEVERITY:
        if n >= lo:
            return name
    t = (rec.get("severityText") or "").lower()
    return _SEVERITY_TEXT.get(t, t) or "unset"   # e.g. Envoy access logs carry no severity


def logs(start_ms, end_ms, drop_services=("otelcol-contrib",)):
    """One row per log record inside the window. The collectors' own debug output is dropped by default."""
    lo, hi = start_ms * 1_000_000, end_ms * 1_000_000
    c = {k: [] for k in ("time_ns", "service", "pod", "node", "namespace", "container", "level", "severity_text",
                         "body", "trace_id", "span_id", "attributes")}
    for b in iter_window("logs", start_ms, end_ms):
        for rl in b.get("resourceLogs", []):
            rc, _ = _split_resource(rl.get("resource", {}))
            if rc["service"] in drop_services:
                continue
            for sl in rl.get("scopeLogs", []):
                for r in sl.get("logRecords", []):
                    t = int(r.get("timeUnixNano") or r.get("observedTimeUnixNano") or 0)
                    if not lo <= t < hi:
                        continue
                    body = any_value(r.get("body"))
                    c["time_ns"].append(t)
                    for k in ("service", "pod", "node", "namespace", "container"):
                        c[k].append(rc[k])
                    c["level"].append(_level(r))
                    c["severity_text"].append(r.get("severityText", ""))
                    c["body"].append(body if isinstance(body, str) else _json(body))
                    c["trace_id"].append(r.get("traceId", ""))
                    c["span_id"].append(r.get("spanId", ""))
                    c["attributes"].append(_json(attrs(r.get("attributes"))))
    return pa.table(c).sort_by([("time_ns", "ascending")])


def k8s_records(start_ms, end_ms):
    """K8s watch events and pulled object snapshots: list of (time_ms, kind, mode, object dict)."""
    out = []
    for b in iter_window("k8s", start_ms, end_ms):
        for rl in b.get("resourceLogs", []):
            for sl in rl.get("scopeLogs", []):
                for r in sl.get("logRecords", []):
                    t = int(r.get("timeUnixNano") or r.get("observedTimeUnixNano") or 0) // 1_000_000
                    body = any_value(r.get("body")) or {}
                    if "object" in body and "type" in body:      # watch notification {type, object}
                        obj, mode = body["object"], "watch"
                    else:
                        obj, mode = body, "pull"
                    out.append((t, obj.get("kind"), mode, obj))
    return out


def _ts_ms(s):
    import datetime
    if not s:
        return None
    return int(datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)


def events(records, start_ms, end_ms):
    """K8s Events (pod restarts, OOM kills, scheduling, probes ...) that happened inside the window, de-duplicated."""
    rows, seen = {}, set()
    for t, kind, mode, o in records:
        if kind != "Event":
            continue
        md = o.get("metadata", {})
        last = _ts_ms(o.get("lastTimestamp") or o.get("eventTime") or o.get("firstTimestamp")) or t
        key = (md.get("uid"), o.get("count"), last)
        if key in seen or not start_ms <= last < end_ms:
            continue
        seen.add(key)
        io = o.get("involvedObject", {})
        rows[key] = {"time_ms": last, "first_time_ms": _ts_ms(o.get("firstTimestamp")) or last,
                     "type": o.get("type", ""), "reason": o.get("reason", ""), "object_kind": io.get("kind", ""),
                     "object_name": io.get("name", ""), "namespace": io.get("namespace", ""),
                     "message": o.get("message", ""), "count": int(o.get("count") or 1),
                     "source": (o.get("source") or {}).get("component", "") or o.get("reportingComponent", ""),
                     "node": (o.get("source") or {}).get("host", "")}
    cols = ["time_ms", "first_time_ms", "type", "reason", "object_kind", "object_name", "namespace", "message",
            "count", "source", "node"]
    data = sorted(rows.values(), key=lambda r: r["time_ms"])
    return pa.table({k: [r[k] for r in data] for k in cols})


def _dp_value(dp):
    if "asDouble" in dp:
        return float(dp["asDouble"])
    if "asInt" in dp:
        return float(int(dp["asInt"]))
    return None


def metrics_raw(start_ms, end_ms):
    """Every metric data point in the window (long format). Histograms keep count/sum and their buckets as JSON."""
    c = {k: [] for k in ("time_ms", "metric", "type", "unit", "monotonic", "value", "count", "sum", "buckets",
                         "service", "pod", "node", "namespace", "container", "attributes", "resource")}
    for b in iter_window("metrics", start_ms, end_ms):
        for rm in b.get("resourceMetrics", []):
            rc, rest = _split_resource(rm.get("resource", {}))
            rest_json = _json(rest)
            for sm in rm.get("scopeMetrics", []):
                for m in sm.get("metrics", []):
                    kind = next((k for k in ("gauge", "sum", "histogram") if k in m), None)
                    if kind is None:
                        continue
                    body = m[kind]
                    for dp in body.get("dataPoints", []):
                        t = int(dp.get("timeUnixNano", 0)) // 1_000_000
                        if not start_ms <= t < end_ms:
                            continue
                        c["time_ms"].append(t)
                        c["metric"].append(m["name"])
                        c["type"].append(kind)
                        c["unit"].append(m.get("unit", ""))
                        c["monotonic"].append(bool(body.get("isMonotonic", False)))
                        if kind == "histogram":
                            c["value"].append(None)
                            c["count"].append(float(int(dp.get("count", 0))))
                            c["sum"].append(float(dp.get("sum", 0.0)))
                            c["buckets"].append(_json({"bounds": dp.get("explicitBounds", []),
                                                       "counts": [int(x) for x in dp.get("bucketCounts", [])]}))
                        else:
                            c["value"].append(_dp_value(dp))
                            c["count"].append(None)
                            c["sum"].append(None)
                            c["buckets"].append("")
                        for k in ("service", "pod", "node", "namespace", "container"):
                            c[k].append(rc[k])
                        c["attributes"].append(_json(attrs(dp.get("attributes"))))
                        c["resource"].append(rest_json)
    return pa.table(c).sort_by([("time_ms", "ascending")])
