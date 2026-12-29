"""OpenRCA adapter (evaluation set: Market cloudbed-1/2, Bank, Telecom;
data/raw/OpenRCA/<system>/telemetry/<local date>/).
It reads the question side only, i.e. the `instruction` column of query.csv and the telemetry; the answer files are
never opened. Not yet complete: Market's mesh metrics and proxy logs are not read.

Source format (all CSV, one directory per local date in UTC+8; epoch timestamps are UTC):
- Market: metric_service (service-grpc: rr, sr, mrt, count; s), metric_container (`node-x.pod`, kpi_name; s),
  metric_node (s), metric_runtime (`service.ts:port`; s); trace_span (pod, operation_name, status_code; ms; duration
  in µs); log_service (pod; s). metric_mesh and log_proxy (3 GB a day) are not read yet.
- Bank: metric_app (tc service: rr, sr, cnt, mrt; s), metric_container (component such as Tomcat01, Mysql02; s);
  trace_span (cmdb_id only, no service or status; ms); log_service (component; s).
- Telecom: metric_app (serviceName; ms), metric_container / node / middleware / service (cmdb_id os_*, docker_*,
  db_*, redis_*; ms); trace_span (cmdb_id, success flag, dsName for database calls; ms). No logs.
Questions give the window in UTC+8 without saying so; the case question adds the UTC times.

Entities: Market has services with replica pods (frontend, frontend-0), and its candidate components name both. Bank's
and Telecom's components (Tomcat01, docker_002, db_003) are named as themselves in every modality and in the
candidates, so each is one service entity of its own; none is grouped under a service made up from its name ("Tomcat",
"docker"), which no candidate names and which would merge Telecom's call graph into a few such groups. Telecom's os_*
hosts are nodes, except the two that send spans (TELECOM_SPAN_HOSTS).
"""
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from ..schema import (EVENT_COLUMNS, LOG_COLUMNS, METRIC_COLUMNS, TRACE_COLUMNS, DatasetReader, empty, entity_id,
                      normalize_level)

ROOT = Path(__file__).resolve().parents[3]

DATA = ROOT / "data/raw/OpenRCA"

SYSTEMS = {"market1": "Market/cloudbed-1", "market2": "Market/cloudbed-2", "bank": "Bank", "telecom": "Telecom"}

LOCAL = timezone(timedelta(hours=8))
# Telecom's service-bus (OSB) hosts: they open the traces and call docker_001-004, so they are services with call
# edges, not nodes. Measured over the trace files of all three days: no other os_* sends spans.
TELECOM_SPAN_HOSTS = {"os_021", "os_022"}

MIN = 60_000

class Reader(DatasetReader):
    dataset = "openrca"
    step_ms = MIN
    has_events = False
    namespace = ""

    def __init__(self, system):
        self.system = system
        self.root = DATA / SYSTEMS[system] / "telemetry"
        self.con = duckdb.connect()
        self.con.execute("SET enable_progress_bar = false")
        self.con.sql("set threads=8")
        self.scrub_stats = {"dropped": 0, "rewritten": 0}

    def _files(self, t0, t1, rel):
        days = {datetime.fromtimestamp(t / 1000, LOCAL).strftime("%Y_%m_%d") for t in range(t0, t1 + 1, 3_600_000)}
        days.add(datetime.fromtimestamp(t1 / 1000, LOCAL).strftime("%Y_%m_%d"))
        return [str(p) for d in sorted(days) if (p := self.root / d / rel).exists()]

    def _q(self, rel, select, where, t0, t1, scale):
        """Rows of one CSV kind in [t0, t1] ms; `scale` turns the file's time unit into ms."""
        files = self._files(t0, t1, rel)
        if not files:
            return pd.DataFrame()
        return self.con.execute(f"select {select} from read_csv_auto(?, union_by_name=true) where {where} "
                                f"between ? and ?", [files, t0 // scale, t1 // scale]).df()

    # --- metrics -------------------------------------------------------------------------------------------------
    def metrics(self, t0, t1):
        frames = getattr(self, f"_metrics_{self.system.rstrip('12')}")(t0, t1)
        frames = [f for f in frames if len(f)]
        if not frames:
            return empty(METRIC_COLUMNS)
        df = pd.concat(frames, ignore_index=True)
        df["labels"] = ""
        df["entity_id"] = [entity_id(t, n) for t, n in zip(df.entity_type, df.entity_name)]
        df["ts_ms"] = df.ts_ms // MIN * MIN          # Telecom reports at arbitrary seconds: bucket to minutes
        df = df.groupby(["ts_ms", "entity_type", "entity_id", "entity_name", "metric", "labels"], as_index=False).value.mean()
        return df[METRIC_COLUMNS].sort_values(["ts_ms", "entity_id", "metric"], ignore_index=True)

    @staticmethod
    def _wide(df, ts, name, etype, cols):
        long = df.melt(id_vars=[ts, name], value_vars=cols, var_name="metric")
        return long.rename(columns={ts: "ts_ms", name: "entity_name"}).assign(entity_type=etype)

    def _metrics_market(self, t0, t1):
        svc = self._q("metric/metric_service.csv", "timestamp * 1000 ts_ms, replace(service, '-grpc', '') svc, rr, sr, "
                      "mrt, count", "timestamp", t0, t1, 1000)
        out = [self._wide(svc, "ts_ms", "svc", "service", ["rr", "sr", "mrt", "count"])] if len(svc) else []
        c = self._q("metric/metric_container.csv", "timestamp * 1000 ts_ms, cmdb_id, kpi_name metric, value",
                    "timestamp", t0, t1, 1000)
        if len(c):
            c["entity_name"] = c.cmdb_id.str.split(".", n=1).str[1].fillna(c.cmdb_id)
            out.append(c.assign(entity_type="pod")[["ts_ms", "entity_name", "metric", "value", "entity_type"]])
        n = self._q("metric/metric_node.csv", "timestamp * 1000 ts_ms, cmdb_id entity_name, kpi_name metric, value",
                    "timestamp", t0, t1, 1000)
        out.append(n.assign(entity_type="node"))
        r = self._q("metric/metric_runtime.csv", "timestamp * 1000 ts_ms, split_part(cmdb_id, '.', 1) entity_name, "
                    "kpi_name metric, value", "timestamp", t0, t1, 1000)
        out.append(r.assign(entity_type="service"))
        return out

    def _metrics_bank(self, t0, t1):
        app = self._q("metric/metric_app.csv", "timestamp * 1000 ts_ms, tc, rr, sr, cnt, mrt", "timestamp", t0, t1, 1000)
        out = [self._wide(app, "ts_ms", "tc", "service", ["rr", "sr", "cnt", "mrt"])] if len(app) else []
        c = self._q("metric/metric_container.csv", "timestamp * 1000 ts_ms, cmdb_id entity_name, kpi_name metric, value",
                    "timestamp", t0, t1, 1000)
        out.append(c.assign(entity_type="service"))  # components (Tomcat01, Mysql02, ...), each its own service
        return out

    def _metrics_telecom(self, t0, t1):
        app = self._q("metric/metric_app.csv", "startTime ts_ms, serviceName, avg_time, num, succee_num, succee_rate",
                      "startTime", t0, t1, 1)
        out = [self._wide(app, "ts_ms", "serviceName", "service", ["avg_time", "num", "succee_num", "succee_rate"])] \
            if len(app) else []
        for f in ["container", "node", "middleware", "service"]:
            x = self._q(f"metric/metric_{f}.csv", "timestamp ts_ms, cmdb_id entity_name, name metric, value",
                        "timestamp", t0, t1, 1)
            if len(x):
                host = x.entity_name.str.startswith("os_") & ~x.entity_name.isin(TELECOM_SPAN_HOSTS)
                x["entity_type"] = np.where(host, "node", "service")
                out.append(x)
        return out

    def metric_specs(self):
        return []                    # OpenRCA documents its KPIs only by name

    # --- traces --------------------------------------------------------------------------------------------------
    def traces(self, t0, t1):
        s = self.system.rstrip("12")
        if s == "market":
            df = self._q("trace/trace_span.csv", "trace_id, span_id, coalesce(cast(parent_span as varchar), '') "
                         "parent_span_id, cmdb_id pod, operation_name span_name, timestamp * 1000000 start_ns, "
                         "duration * 1000 duration_ns, cast(status_code as varchar) sc", "timestamp", t0, t1, 1)
            if len(df):
                df["status_code"] = np.where(df.sc.isin(["0", "200", ""]), 1, 2)
        elif s == "bank":
            df = self._q("trace/trace_span.csv", "trace_id, cast(span_id as varchar) span_id, cast(parent_id as varchar) "
                         "parent_span_id, cmdb_id pod, '' span_name, timestamp * 1000000 start_ns, duration * 1000000 "
                         "duration_ns", "timestamp", t0, t1, 1)
            df["status_code"] = 0                    # Bank spans carry no status
        else:
            df = self._q("trace/trace_span.csv", "traceId trace_id, id span_id, pid parent_span_id, cmdb_id pod, "
                         "callType span_name, startTime * 1000000 start_ns, elapsedTime * 1000000 duration_ns, success, "
                         "coalesce(dsName, '') ds", "startTime", t0, t1, 1)
            if len(df):
                df["status_code"] = np.where(df.success.astype(str).str.lower() == "true", 1, 2)
        if df.empty:
            return empty(TRACE_COLUMNS)
        df["pod"] = df.pod.fillna("")              # a few Telecom spans carry no cmdb_id
        df["service"] = df.pod.map(self.service_of)
        if s != "market":                          # Bank's and Telecom's components are services, not pods
            df["pod"] = ""
        df["peer_service"] = df.pop("ds") if "ds" in df else ""
        df["kind"], df["status_message"], df["node"], df["namespace"] = 0, "", "", ""
        df["attributes"], df["events"] = "", ""
        df["parent_span_id"] = df.parent_span_id.fillna("").astype(str)
        df["span_id"] = df.span_id.astype(str)
        return df[TRACE_COLUMNS].sort_values("start_ns", ignore_index=True)

    # --- logs ----------------------------------------------------------------------------------------------------
    _LEVEL = re.compile(r"severity:\s*(\w+)|\b(DEBUG|INFO|WARN|WARNING|ERROR|FATAL|SEVERE)\b", re.I)

    def logs(self, t0, t1):
        if self.system == "telecom":
            return empty(LOG_COLUMNS)
        df = self._q("log/log_service.csv", "timestamp * 1000000000 time_ns, cmdb_id pod, log_name, value body",
                     "timestamp", t0, t1, 1000)
        if df.empty:
            return empty(LOG_COLUMNS)
        lv = df.body.astype(str).str.extract(self._LEVEL)
        df["severity_text"] = lv[0].fillna(lv[1]).fillna("")
        df["level"] = df.severity_text.map(normalize_level)
        df["service"] = df.pod.map(self.service_of)
        if not self.system.startswith("market"):
            df["pod"] = ""
        df["node"], df["namespace"] = "", ""
        df["body"] = df.body.astype(str)
        return df[LOG_COLUMNS].sort_values("time_ns", kind="stable", ignore_index=True)

    def events(self, t0, t1):
        return empty(EVENT_COLUMNS)

    def pod_hosts(self, t0, t1):
        if not self.system.startswith("market"):
            return pd.DataFrame(columns=["pod", "node"])
        c = self._q("metric/metric_container.csv", "distinct cmdb_id", "timestamp", t0, t1, 1000)
        parts = c.cmdb_id.str.split(".", n=1)
        return pd.DataFrame({"pod": parts.str[1], "node": parts.str[0]}).dropna()

    def service_of(self, pod):
        if self.system.startswith("market"):
            return re.sub(r"2?-\d+$", "", pod)      # adservice2-0 belongs to adservice
        return pod                                   # Bank, Telecom: a component is its own service
