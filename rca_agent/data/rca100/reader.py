"""RCA100 adapter (evaluation set, data/raw/RCA100/cases/<task>/). It reads the question side only (task.json and the
telemetry files of each case); the answer keys are never opened.

Source format:
- metrics.parquet: long table, `time` in µs, `entity_set` (apm.service.legacy, apm.operation, apm.instance,
  k8s.deployment, k8s.node, ...), 30-second points;
- traces.parquet: OTel spans, times and durations in ns as text, kind and statusCode as OTel numbers in text,
  `resources` / `attributes` JSON text;
- logs.parquet: SLS container logs, `_time_` ISO with +08:00, the level only inside the text;
- events.parquet: K8s events, each row a JSON object (involvedObject, reason, message, first/lastTimestamp, count);
- alerts.parquet: other alerts of the case, not exposed (our own cases give the agent only the question's alert).
Pods are Deployment pods (`checkout-76dd8cf45b-fhsp2`); their service is the Deployment name.
"""
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from ..schema import (EVENT_COLUMNS, LOG_COLUMNS, METRIC_COLUMNS, TRACE_COLUMNS, DatasetReader, MetricSpec, empty,
                      entity_id, normalize_level)

ROOT = Path(__file__).resolve().parents[3]

DATA = ROOT / "data/raw/RCA100/cases"

NAMESPACE = "cms-demo"

MIN = 60_000

# entity_set -> unified entity type (operations and cluster-wide sets keep their own types)
ENTITY_TYPES = {"apm.service.legacy": "service", "k8s.deployment": "service", "apm.metric.jvm": "service",
                "apm.metric.thread": "service", "apm.instance": "pod", "k8s.node": "node",
                "apm.operation": "operation", "k8s.cluster": "cluster", "k8s.namespace": "namespace"}

_POD = re.compile(r"-[a-z0-9]{6,10}-[a-z0-9]{5}$")

def _ms(iso):
    return int(datetime.fromisoformat(iso).astimezone(timezone.utc).timestamp() * 1000)

class Reader(DatasetReader):
    dataset = "rca100"
    namespace = NAMESPACE
    step_ms = 30_000
    has_events = True

    def __init__(self, case_dir):
        self.dir = Path(case_dir)
        self.con = duckdb.connect()
        self.con.execute("SET enable_progress_bar = false")
        self.scrub_stats = {"dropped": 0, "rewritten": 0}

    def time_range(self):
        lo, hi = self.con.execute(f"select min(time), max(time) from '{self.dir / 'metrics.parquet'}'").fetchone()
        return lo // 1000, hi // 1000

    def metrics(self, t0, t1):
        df = self.con.execute(f"""select time // 1000 ts_ms, entity_set, entity_name, metric, value
                                  from '{self.dir / 'metrics.parquet'}' where time // 1000 between ? and ?""",
                              [t0, t1]).df()
        if df.empty:
            return empty(METRIC_COLUMNS)
        df = df[df.entity_name.fillna("") != ""]
        df["entity_type"] = df.entity_set.map(ENTITY_TYPES).fillna(df.entity_set)
        df["labels"] = ""
        df["entity_id"] = [entity_id(t, n, NAMESPACE) for t, n in zip(df.entity_type, df.entity_name)]
        return df[METRIC_COLUMNS].sort_values(["ts_ms", "entity_id", "metric"], ignore_index=True)

    def metric_specs(self):
        names = self.con.execute(f"select distinct entity_set, metric from '{self.dir / 'metrics.parquet'}'").fetchall()
        out = []
        for es, m in names:
            unit = ("s" if m.endswith("_seconds") or m.endswith("_seconds_total") else "bytes" if "bytes" in m
                    else "0-1" if m.endswith("_rate") else "count" if m.endswith("_count") else "unknown")
            out.append(MetricSpec(m, ENTITY_TYPES.get(es, es), unit, f"{es} metric {m}", m, unit != "unknown"))
        return out

    def traces(self, t0, t1):
        df = self.con.execute(f"""
            select traceId trace_id, spanId span_id, coalesce(parentSpanId, '') parent_span_id, serviceName service,
                   spanName span_name, cast(kind as int) kind, cast(startTime as bigint) start_ns,
                   cast(duration as bigint) duration_ns, cast(statusCode as int) status_code,
                   coalesce(statusMessage, '') status_message, resources, attributes, coalesce(events, '') events
            from '{self.dir / 'traces.parquet'}'
            where cast(startTime as bigint) // 1000000 between ? and ?""", [t0, t1]).df()
        if df.empty:
            return empty(TRACE_COLUMNS)
        df["pod"] = df.resources.str.extract(r'"k8s\.pod\.name":"([^"]+)"')[0].fillna("")
        df["node"] = df.resources.str.extract(r'"k8s\.node\.name":"([^"]+)"')[0].fillna("")
        df["namespace"] = df.resources.str.extract(r'"k8s\.namespace\.name":"([^"]+)"')[0].fillna("")
        peer = df.attributes.str.extract(r'"(?:peer\.service|upstream_cluster\.name|server\.address|net\.peer\.name)"'
                                         r':"([^":]+)')[0].fillna("")
        df["peer_service"] = np.where(df.kind == 3, peer, "")
        return df[TRACE_COLUMNS].sort_values("start_ns", ignore_index=True)

    _LEVEL = re.compile(r'"(?:severity|level)"\s*:\s*"(\w+)"|\b(TRACE|DEBUG|INFO|WARN|WARNING|ERROR|FATAL)\b'
                        r'|^(trce|dbug|info|warn|fail|crit):')        # .NET console header lines

    def logs(self, t0, t1):
        df = self.con.execute(f"""
            select "_time_" t, "_pod_name_" pod, "_container_name_" service, "__tag__:_node_name_" node,
                   "_namespace_" namespace, content body
            from '{self.dir / 'logs.parquet'}'""").df()
        if df.empty:
            return empty(LOG_COLUMNS)
        df["time_ns"] = pd.to_datetime(df.t, utc=True, format="ISO8601").astype("int64")
        df = df[(df.time_ns // 1_000_000).between(t0, t1)].copy()
        lv = df.body.str.extract(self._LEVEL)
        df["severity_text"] = lv[0].fillna(lv[1]).fillna(lv[2].replace({"fail": "error", "crit": "fatal"})).fillna("")
        df["level"] = df.severity_text.map(normalize_level)
        for c in ("pod", "service", "node", "namespace"):
            df[c] = df[c].fillna("")
        return df[LOG_COLUMNS].sort_values("time_ns", kind="stable", ignore_index=True)

    def events(self, t0, t1):
        raw = pd.read_parquet(self.dir / "events.parquet", columns=["eventId", "hostname"])
        if raw.empty:
            return empty(EVENT_COLUMNS)
        rows = []
        for text, host in zip(raw.eventId, raw.hostname):
            e = json.loads(text)
            obj = e.get("involvedObject") or {}
            last = e.get("lastTimestamp") or e.get("eventTime") or e.get("firstTimestamp")
            if not last:
                continue
            rows.append({"time_ms": _ms(last.replace("Z", "+00:00")),
                         "first_time_ms": _ms((e.get("firstTimestamp") or last).replace("Z", "+00:00")),
                         "type": e.get("type") or "", "reason": e.get("reason") or "", "object_kind": obj.get("kind") or "",
                         "object_name": obj.get("name") or "", "namespace": obj.get("namespace") or "",
                         "node": (e.get("source") or {}).get("host") or host or "", "message": e.get("message") or "",
                         "count": int(e.get("count") or 1), "source": (e.get("source") or {}).get("component") or ""})
        df = pd.DataFrame(rows, columns=EVENT_COLUMNS)
        return df[df.time_ms.between(t0, t1)].sort_values("time_ms", ignore_index=True)

    def pod_hosts(self, t0, t1):
        return self.con.execute(f"""select distinct "_pod_name_" pod, "__tag__:_node_name_" node
                                    from '{self.dir / 'logs.parquet'}' where "_pod_name_" is not null
                                    and "__tag__:_node_name_" is not null""").df()

    @staticmethod
    def service_of(pod):
        return _POD.sub("", pod) if _POD.search(pod) else re.sub(r"-\d+$", "", pod)
