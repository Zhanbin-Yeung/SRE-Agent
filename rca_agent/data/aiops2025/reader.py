"""Reads AIOps2025's raw files (data/raw/AIOps2025/) into the unified frames of the data layer, and holds the
dataset's metric dictionary.

Quirks handled here:
- Directory and file names are Beijing dates / hours; every timestamp inside is UTC.
- Metrics keep the dataset's own field names (the challenge scores reasons and reasoning traces by them); only their
  units are converted, as the dictionary says.
- Metrics are 1 minute apart; traces are sampled (frontend keeps ~4% of requests) while the APM metrics count all
  traffic, so request counts must come from metrics, never from spans.
- APM `rrt`/`rrt_max` are microseconds (from magnitudes: as ms, checkout would average 7 s while its spans take
  ~150 ms), shown in ms; `*_ratio` are percentages, shown as 0-1 (computed from the counts).
- Label columns hold the string 'null' instead of nulls; pods killed mid-day leave a second "(deleted)" series.
- Logs mix JSON (severity/level fields), .NET console lines with ANSI colours (`warn: ...` header, body on the next
  line) and Redis lines.
"""
import json
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

from ..schema import (ANSI, EVENT_COLUMNS, LOG_COLUMNS, METRIC_COLUMNS, SPAN_KIND, STATUS_ERROR, STATUS_UNSET,
                      TRACE_COLUMNS, DatasetReader, MetricSpec, empty, entity_id, normalize_level)

DATA = Path(__file__).resolve().parents[3] / "data/raw/AIOps2025"
BJ = timezone(timedelta(hours=8))   # directory and file names are Beijing time
NAMESPACE = "hipstershop"
MIN = 60_000
STEP_MS = MIN


def bj(ms):
    return datetime.fromtimestamp(ms / 1000, BJ)


# ---------------------------------------------------------------------------------------------------------------
# Metric dictionary: the dataset's field names, scaled to the dictionary's unit
# ---------------------------------------------------------------------------------------------------------------
# Smallest change worth reporting (the tools' unit floor), by metric name: absolute, in the metric's unit. Tuned on
# AIOps2025; it lives here because it depends on this dataset's metrics. TiDB KPIs: 0.05 for CPU, 3 for counts, else
# 0.5.
FLOOR = {"request": 3, "response": 3, "error": 3, "client_error": 3, "server_error": 3, "timeout": 3,
         "error_ratio": 0.01, "client_error_ratio": 0.01, "server_error_ratio": 0.01, "rrt": 1.0, "rrt_max": 5.0,
         "pod_cpu_usage": 0.05, "pod_memory_working_set_bytes": 1000, "pod_network_receive_bytes": 1000,
         "pod_network_transmit_bytes": 1000, "pod_network_receive_packets": 5, "pod_network_transmit_packets": 5,
         "pod_fs_reads_bytes": 1000, "pod_fs_writes_bytes": 1000, "pod_processes": 1,
         "node_cpu_usage_rate": 0.02, "node_memory_usage_rate": 0.02, "node_memory_MemAvailable_bytes": 1e7,
         "node_memory_MemTotal_bytes": 1e7, "node_filesystem_usage_rate": 0.02, "node_filesystem_free_bytes": 1e7,
         "node_filesystem_size_bytes": 1e7, "node_disk_read_bytes_total": 1000, "node_disk_written_bytes_total": 1000,
         "node_disk_read_time_seconds_total": 0.05, "node_disk_write_time_seconds_total": 0.05,
         "node_network_receive_bytes_total": 1000, "node_network_transmit_bytes_total": 1000,
         "node_network_receive_packets_total": 1000, "node_network_transmit_packets_total": 1000,
         "node_sockstat_TCP_inuse": 5}


def metric_floor(name):
    if name in FLOOR:
        return FLOOR[name]
    return 0.05 if name == "cpu_usage" else 3 if name.endswith("_count") else 0.5


APM_SPECS = [
    MetricSpec("request", "service|pod", "requests/min", "requests received", "request"),
    MetricSpec("response", "service|pod", "responses/min", "responses returned", "response"),
    MetricSpec("error", "service|pod", "errors/min", "failed requests (client errors + server errors)", "error"),
    MetricSpec("client_error", "service|pod", "errors/min", "client errors", "client_error"),
    MetricSpec("server_error", "service|pod", "errors/min", "server errors", "server_error"),
    MetricSpec("timeout", "service|pod", "timeouts/min", "timeouts", "timeout"),
    MetricSpec("error_ratio", "service|pod", "0-1", "error / request", "error_ratio (percent)"),
    MetricSpec("client_error_ratio", "service|pod", "0-1", "client_error / request", "client_error_ratio"),
    MetricSpec("server_error_ratio", "service|pod", "0-1", "server_error / request", "server_error_ratio"),
    MetricSpec("rrt", "service|pod", "ms", "average response time", "rrt (microseconds)", unit_inferred=True,
               caveat="measured at the network layer: includes network round trips, so it differs from span durations"),
    MetricSpec("rrt_max", "service|pod", "ms", "slowest response in the minute", "rrt_max (microseconds)",
               unit_inferred=True),
]
# infra_pod_<field> -> (scale, spec)
POD_FIELDS = {
    "pod_cpu_usage": (1.0, MetricSpec(
        "pod_cpu_usage", "pod", "cores (inferred)", "CPU used", "pod_cpu_usage", True,
        "two decimals only; goes from 0 to 0.4 under a CPU stress")),
    "pod_memory_working_set_bytes": (1.0, MetricSpec(
        "pod_memory_working_set_bytes", "pod", "unknown", "memory working set (raw value)",
        "pod_memory_working_set_bytes", True,
        "jumps between hundreds and hundreds of thousands from one minute to the next: looks like a rate, not memory "
        "in use; do not read it as a memory level", unreliable=True)),
    "pod_network_receive_bytes": (1.0, MetricSpec(
        "pod_network_receive_bytes", "pod", "bytes/s (inferred)", "network receive rate", "pod_network_receive_bytes",
        True)),
    "pod_network_transmit_bytes": (1.0, MetricSpec(
        "pod_network_transmit_bytes", "pod", "bytes/s (inferred)", "network transmit rate", "pod_network_transmit_bytes",
        True)),
    "pod_network_receive_packets": (1.0, MetricSpec(
        "pod_network_receive_packets", "pod", "packets/s (inferred)", "packets received per second",
        "pod_network_receive_packets", True)),
    "pod_network_transmit_packets": (1.0, MetricSpec(
        "pod_network_transmit_packets", "pod", "packets/s (inferred)", "packets sent per second",
        "pod_network_transmit_packets", True)),
    "pod_fs_reads_bytes": (1.0, MetricSpec(
        "pod_fs_reads_bytes", "pod", "bytes/s (inferred)", "filesystem read rate (sum over disks)", "pod_fs_reads_bytes",
        True)),
    "pod_fs_writes_bytes": (1.0, MetricSpec(
        "pod_fs_writes_bytes", "pod", "bytes/s (inferred)", "filesystem write rate (sum over disks)",
        "pod_fs_writes_bytes", True)),
    "pod_processes": (1.0, MetricSpec("pod_processes", "pod", "count", "processes in the container", "pod_processes")),
}
# infra_node_<field> -> (scale, label column, unit, description, unit inferred, caveat)
NODE_FIELDS = {
    "node_cpu_usage_rate": (0.01, None, "0-1", "CPU utilization", False, ""),
    "node_memory_usage_rate": (0.01, None, "0-1", "memory utilization", False, ""),
    "node_memory_MemAvailable_bytes": (1.0, None, "bytes", "available memory", False, ""),
    "node_memory_MemTotal_bytes": (1.0, None, "bytes", "total memory", False, ""),
    "node_filesystem_usage_rate": (0.01, "mountpoint", "0-1", "filesystem utilization", False, ""),
    "node_filesystem_free_bytes": (1.0, "mountpoint", "bytes", "free filesystem space", False, ""),
    "node_filesystem_size_bytes": (1.0, "mountpoint", "bytes", "filesystem size", False, ""),
    "node_disk_read_bytes_total": (1.0, "device", "bytes/s (inferred)", "disk read rate", True,
                                   "the field name says total, but the values do not only grow: it is a rate"),
    "node_disk_written_bytes_total": (1.0, "device", "bytes/s (inferred)", "disk write rate", True,
                                      "the field name says total, but the values do not only grow: it is a rate"),
    "node_disk_read_time_seconds_total": (1.0, "device", "s/s (inferred)", "share of time spent reading from disk",
                                          True, ""),
    "node_disk_write_time_seconds_total": (1.0, "device", "s/s (inferred)", "share of time spent writing to disk",
                                           True, ""),
    "node_network_receive_bytes_total": (1.0, None, "unknown", "network received (raw value)", True,
                                         "smaller than a single pod's receive rate; unit unclear (maybe KB/s)"),
    "node_network_transmit_bytes_total": (1.0, None, "unknown", "network sent (raw value)", True,
                                          "same as node_network_receive_bytes_total"),
    "node_network_receive_packets_total": (1.0, None, "unknown", "network packets received (raw value)", True, ""),
    "node_network_transmit_packets_total": (1.0, None, "unknown", "network packets sent (raw value)", True, ""),
    "node_sockstat_TCP_inuse": (1.0, None, "count", "TCP connections in use", False, ""),
}
NODE_SPECS = [MetricSpec(f, "node", u, d, f, inf, c, unreliable=(u == "unknown"))
              for f, (_, _, u, d, inf, c) in NODE_FIELDS.items()]
# TiDB KPIs keep their kpi_key; the files describe them in Chinese (kpi_name), translated here
TIDB_DESCRIPTIONS = {
    "abnormal_region_count": "abnormal regions", "cpu_usage": "CPU usage", "leader_count": "leaders",
    "leader_primary": "PD leader (primary) node", "learner_count": "learners", "memory_usage": "memory usage",
    "region_count": "regions", "region_health": "region health", "storage_capacity": "cluster storage capacity",
    "storage_size": "storage used", "storage_used_ratio": "share of storage used", "store_down_count": "stores down",
    "store_low_space_count": "stores low on space", "store_slow_count": "slow stores",
    "store_unhealth_count": "unhealthy stores", "store_up_count": "healthy stores", "witness_count": "witnesses",
    "block_cache_size": "block cache size", "connection_count": "connections", "duration_95th": "request latency p95",
    "duration_99th": "request latency p99", "duration_avg": "average request latency", "failed_query_ops": "failed queries",
    "qps": "queries per second", "server_is_up": "servers up", "slow_query": "slow queries", "top_sql_cpu": "TopSQL CPU",
    "transaction_retry": "transaction retries", "uptime": "uptime", "available_size": "available storage",
    "capacity_size": "storage capacity", "grpc_qps": "gRPC requests per second, by type", "io_util": "I/O utilization",
    "raft_apply_wait": "Raft apply wait, p99", "raft_propose_wait": "Raft propose wait, p99",
    "read_mbps": "read rate (Mbps)", "region_pending": "pending regions", "rocksdb_write_stall": "RocksDB write stalls",
    "snapshot_apply_count": "snapshot applies", "store_size": "store size used",
    "threadpool_readpool_cpu": "storage read pool CPU", "write_wal_mbps": "WAL write rate (Mbps)"}
TIDB_COMPONENTS = {"infra_tidb_": "tidb-tidb", "infra_pd_": "tidb-pd", "infra_tikv_": "tidb-tikv"}



class Reader(DatasetReader):
    dataset = "aiops2025"
    namespace = NAMESPACE
    step_ms = STEP_MS
    has_events = False                # AIOps2025 ships no K8s events

    def __init__(self):
        self.con = duckdb.connect()
        self.con.execute("SET enable_progress_bar = false")
        self._tidb_specs = {}
        self.scrub_stats = {"dropped": 0, "rewritten": 0}   # last logs() call; for checks, never shown to the model

    # --- files ---------------------------------------------------------------------------------------------------
    @staticmethod
    def _day_dirs(t0, t1):
        d, last, out = bj(t0).date(), bj(t1).date(), []
        while d <= last:
            p = DATA / d.isoformat()
            if p.is_dir():
                out.append(p)
            d += timedelta(days=1)
        return out

    @staticmethod
    def _hour_files(kind, t0, t1):
        stem = "log-parquet/log_filebeat-server" if kind == "log" else "trace-parquet/trace_jaeger-span"
        h, out = bj(t0).replace(minute=0, second=0, microsecond=0), []
        while h.timestamp() * 1000 <= t1:
            p = DATA / h.strftime("%Y-%m-%d") / f"{stem}_{h:%Y-%m-%d_%H}-00-00.parquet"
            if p.exists():
                out.append(str(p))
            h += timedelta(hours=1)
        return out

    def _metric_files(self, t0, t1, sub, pattern):
        return [str(p) for d in self._day_dirs(t0, t1) for p in sorted((d / "metric-parquet" / sub).glob(pattern))]

    # --- metrics -------------------------------------------------------------------------------------------------
    def metrics(self, t0, t1):
        frames = [self._apm(t0, t1), self._pod(t0, t1), self._node(t0, t1), self._tidb(t0, t1)]
        frames = [f for f in frames if not f.empty]
        if not frames:
            return empty(METRIC_COLUMNS)
        # a full sort key: DuckDB returns rows in no fixed order, and variants of one metric (TiDB's labels) must not
        # come out in a different order on every read
        return pd.concat(frames, ignore_index=True)[METRIC_COLUMNS].sort_values(
            ["ts_ms", "entity_id", "metric", "labels", "value"], ignore_index=True, kind="stable")

    def _ts(self):
        return "epoch_ms(cast(time as timestamptz))"

    def _apm(self, t0, t1):
        files = self._metric_files(t0, t1, "apm", "*/*.parquet")
        if not files:
            return empty(METRIC_COLUMNS)
        df = self.con.execute(f"""
            select {self._ts()} ts_ms, object_type, replace(object_id, ' (deleted)', '') as name,
                   request, response, error, client_error, server_error, timeout, rrt, rrt_max
            from read_parquet(?, union_by_name=true) where {self._ts()} between ? and ?""", [files, t0, t1]).df()
        if df.empty:
            return empty(METRIC_COLUMNS)
        # A pod killed mid-minute leaves a "(deleted)" row next to its successor's: merge them into one point.
        df["rrt_w"] = df.rrt * df.request
        g = df.groupby(["ts_ms", "object_type", "name"], as_index=False).agg(
            request=("request", "sum"), response=("response", "sum"), error=("error", "sum"),
            client_error=("client_error", "sum"), server_error=("server_error", "sum"), timeout=("timeout", "sum"),
            rrt_w=("rrt_w", "sum"), rrt=("rrt", "mean"), rrt_max=("rrt_max", "max"))
        req = g.request.astype(float)
        g["rrt"] = np.where(req > 0, g.rrt_w / req.where(req > 0, 1), g.rrt) / 1000
        g["rrt_max"] = g.rrt_max / 1000
        for src in ("error", "client_error", "server_error"):
            g[f"{src}_ratio"] = np.where(req > 0, g[src] / req.where(req > 0, 1), 0.0)
        names = [s.name for s in APM_SPECS]
        long = g.melt(id_vars=["ts_ms", "object_type", "name"], value_vars=names, var_name="metric")
        long["entity_type"] = long.object_type
        long["entity_name"] = long.name
        long["entity_id"] = [entity_id(t, n, NAMESPACE) for t, n in zip(long.object_type, long.name)]
        long["labels"] = ""
        return long[METRIC_COLUMNS]

    def _pod(self, t0, t1):
        out = []
        for field, (scale, _) in POD_FIELDS.items():
            files = self._metric_files(t0, t1, "infra/infra_pod", f"infra_pod_{field}_*.parquet")
            if not files:
                continue
            df = self.con.execute(f"""
                select {self._ts()} ts_ms, pod, sum("{field}") * {scale} as value
                from read_parquet(?, union_by_name=true)
                where {self._ts()} between ? and ? and pod <> 'null' group by all""", [files, t0, t1]).df()
            df["metric"] = field
            out.append(df)
        if not out:
            return empty(METRIC_COLUMNS)
        df = pd.concat(out, ignore_index=True)
        df["entity_type"], df["entity_name"], df["labels"] = "pod", df.pod, ""
        df["entity_id"] = [entity_id("pod", p, NAMESPACE) for p in df.pod]
        return df[METRIC_COLUMNS]

    def _node(self, t0, t1):
        out = []
        for field, (scale, label, *_) in NODE_FIELDS.items():
            files = self._metric_files(t0, t1, "infra/infra_node", f"infra_node_{field}_*.parquet")
            if not files:
                continue
            lab = f"'{label}=' || coalesce(nullif({label}, 'null'), '')" if label else "''"
            df = self.con.execute(f"""
                select {self._ts()} ts_ms, kubernetes_node as node, {lab} as labels, avg("{field}") * {scale} as value
                from read_parquet(?, union_by_name=true)
                where {self._ts()} between ? and ? and kubernetes_node <> 'null' group by all""",
                                  [files, t0, t1]).df()
            df["metric"] = field
            out.append(df)
        if not out:
            return empty(METRIC_COLUMNS)
        df = pd.concat(out, ignore_index=True)
        df["entity_type"], df["entity_name"] = "node", df.node
        df["entity_id"] = "node:" + df.node
        return df[METRIC_COLUMNS]

    def _tidb(self, t0, t1):
        out = []
        days = self._day_dirs(t0, t1)
        if not days:
            return empty(METRIC_COLUMNS)
        stems = sorted({p.name.split("_2025")[0] for p in (days[0] / "metric-parquet").glob("*/*.parquet")
                        if p.name.startswith(tuple(TIDB_COMPONENTS))} |
                       {p.name.split("_2025")[0] for p in (days[0] / "metric-parquet/infra/infra_tidb").glob("*.parquet")})
        for stem in stems:
            files = [str(p) for d in days for p in (d / "metric-parquet").rglob(f"{stem}_*.parquet")]
            comp = next(v for k, v in TIDB_COMPONENTS.items() if stem.startswith(k))
            key, kname = self.con.execute("select kpi_key, kpi_name from read_parquet(?) limit 1", [files[:1]]).fetchone()
            labels = ("concat_ws(',', " + ", ".join(
                f"case when coalesce({c}, 'null') <> 'null' then '{c}=' || {c} end"
                for c in ["instance", "type", "sql_type", "device"]) + ")")
            df = self.con.execute(f"""
                select {self._ts()} as ts_ms, {labels} as labels, avg("{key}") as value
                from read_parquet(?, union_by_name=true) where {self._ts()} between ? and ? group by all""",
                                  [files, t0, t1]).df()
            df["metric"], df["entity_name"] = key, comp
            self._tidb_specs[(comp, key)] = MetricSpec(key, "service", "raw TiDB monitoring unit",
                                                       TIDB_DESCRIPTIONS.get(key, key), stem)
            out.append(df)
        if not out:
            return empty(METRIC_COLUMNS)
        df = pd.concat(out, ignore_index=True)
        df["entity_type"] = "service"
        df["entity_id"] = "service:" + df.entity_name
        return df[METRIC_COLUMNS]

    def metric_specs(self):
        """Dictionary of the unified metrics with their unit floors (TiDB ones are known once `metrics()` has read
        them)."""
        specs = APM_SPECS + [s for _, s in POD_FIELDS.values()] + NODE_SPECS + list(self._tidb_specs.values())
        return [replace(s, floor=metric_floor(s.name)) if s.floor is None else s for s in specs]

    def events(self, t0, t1):
        return empty(EVENT_COLUMNS)       # AIOps2025 ships no K8s events

    # --- traces --------------------------------------------------------------------------------------------------
    def traces(self, t0, t1):
        files = self._hour_files("trace", t0, t1)
        if not files:
            return empty(TRACE_COLUMNS)

        def tag(col, key):
            return f"list_filter({col}, x -> x.key = '{key}')[1].value"
        df = self.con.execute(f"""
            select traceID trace_id, spanID span_id,
                   coalesce(list_filter("references", r -> r.refType = 'CHILD_OF')[1].spanID, '') parent_span_id,
                   process.serviceName service, operationName span_name,
                   lower(coalesce({tag('tags', 'span.kind')}, '')) kind_text,
                   coalesce(nullif(split_part(coalesce({tag('tags', 'net.peer.name')}, ''), '.', 1), ''),
                            nullif(lower(regexp_extract(coalesce({tag('tags', 'rpc.service')}, ''), '([^.]+)$', 1)), ''),
                            '') peer_name,
                   startTime * 1000 start_ns, duration * 1000 duration_ns,
                   coalesce({tag('tags', 'error')}, '') error_tag,
                   coalesce({tag('tags', 'status.message')}, '') status_message,
                   coalesce({tag('process.tags', 'name')}, {tag('process.tags', 'podName')}, '') pod,
                   coalesce({tag('process.tags', 'node_name')}, {tag('process.tags', 'nodeName')}, '') node,
                   coalesce({tag('process.tags', 'namespace')}, '') namespace,
                   cast(to_json(list_transform(
                       list_filter(tags, x -> x.key not in ('span.kind', 'error', 'status.message', 'internal.span.format')),
                       x -> struct_pack(k := x.key, v := x.value))) as varchar) as attributes,
                   case when len(logs) > 0 then cast(to_json(logs) as varchar) else '' end as events
            from read_parquet(?) where startTimeMillis between ? and ?""", [files, t0, t1]).df()
        df["kind"] = df.kind_text.map(SPAN_KIND).fillna(0).astype(int)
        # Spans are attributed to the emitting pod's service: cartservice's Redis client spans come with
        # serviceName "redis", which would otherwise look like a separate service.
        pod_svc = df.pod.str.replace(r"-\d+$", "", regex=True)
        df["service"] = np.where((df.pod != "") & (pod_svc != df.service), pod_svc, df.service)
        # Callee of a client span (net.peer.name, else the gRPC service name: hipstershop.PaymentService ->
        # paymentservice), so calls to services without spans of their own (payment, currency, ad) stay visible.
        df["peer_service"] = np.where(df.kind == SPAN_KIND["client"], df.peer_name, "")
        df["status_code"] = np.where(df.error_tag == "true", STATUS_ERROR, STATUS_UNSET)
        df["attributes"] = [json.dumps({x["k"]: x["v"] for x in json.loads(a)}, ensure_ascii=False) if a else "{}"
                            for a in df.attributes]
        return df[TRACE_COLUMNS].sort_values("start_ns", ignore_index=True)

    # --- logs ----------------------------------------------------------------------------------------------------
    _JSON_LEVEL = re.compile(r'"(?:severity|level)"\s*:\s*"(\w+)"', re.I)
    _DOTNET_LEVEL = re.compile(r"^(trce|dbug|info|warn|fail|crit): ")
    _REDIS_LEVEL = re.compile(r"^\d+:[A-Z] \d{2} \w{3} \d{4} [\d:.]+ ([.\-*#]) ")

    def logs(self, t0, t1):
        files = self._hour_files("log", t0, t1)
        self.scrub_stats = {"dropped": 0, "rewritten": 0}
        if not files:
            return empty(LOG_COLUMNS)
        df = self.con.execute("""
            select epoch_ms(cast("@timestamp" as timestamptz)) * 1000000 as time_ns, k8_pod as pod,
                   nullif(k8_node_name, 'null') as node, nullif(k8_namespace, 'null') as namespace, message
            from read_parquet(?) where epoch_ms(cast("@timestamp" as timestamptz)) between ? and ?""",
                              [files, t0, t1]).df()
        df["body"] = df.message.str.replace(ANSI, "", regex=True)
        sev = df.body.str.extract(self._JSON_LEVEL)[0]
        sev = sev.fillna(df.body.str.extract(self._DOTNET_LEVEL)[0])
        redis = df.body.str.extract(self._REDIS_LEVEL)[0].map({"#": "warning", "*": "notice", "-": "info", ".": "debug"})
        df["severity_text"] = sev.fillna(redis).fillna("")
        df["level"] = df.severity_text.map(normalize_level)
        # .NET console logs put the level on a header line and the text on the next, indented line: inherit it.
        df = df.sort_values(["pod", "time_ns"], kind="stable")
        cont = (df.level == "unset") & df.body.str.match(r"^\s")
        lv = df.level.where(~cont)
        df["level"] = lv.groupby(df.pod).ffill().fillna("unset")
        df = self._scrub(df)
        df["service"] = df.pod.str.replace(r"-\d+$", "", regex=True)
        df["node"] = df.node.fillna("")
        df["namespace"] = df.namespace.fillna("")
        return df[LOG_COLUMNS].sort_values("time_ns", kind="stable", ignore_index=True)

    # Chaos Mesh injects the JVM faults through a Byteman agent inside adservice. The agent's own log lines name the
    # tool, the rule and the fault type ("Rule.execute called for AdService--gc-...", "AdService-getRandomAds-latency",
    # "java.lang.Error: Injected error"); they appear only while a JVM fault runs and in no other service
    # They are the injector's fingerprints, not symptoms, so they are removed. The exceptions
    # the application throws are symptoms and stay, minus the frames and words that name the injection.
    INJECTOR = re.compile(
        r"byteman|chaos[_ ]?mesh|chaos[_ ]?agent|ChaosAgent|rule\.btm|Rule\.execute|ThrowException|TransformListener|"
        r"Default helper|HelperManager|AccessManager:init|RuleTriggerMethodAdapter|retransforming|Installed rule|"
        r"Uninstalled rule|calling (?:activated|deactivated|installed|uninstalled)|AdService--|AdService-getRandomAds-|"
        r'Agent failed to start|sun\.instrument\.|Exception in thread "Attach Listener"', re.I)
    _CONTINUATION = re.compile(r"^\s+(?:at |\.\.\. \d+ more)|^Caused by: ")
    # Reflection frames come only from the agent being attached (adservice's own exceptions have none); they can
    # end up away from their header when other threads log in between, so they are dropped on their own too.
    _AGENT_FRAMES = re.compile(r"^\s+at (?:sun\.reflect\.|java\.lang\.reflect\.Method\.invoke)")

    def _scrub(self, df):
        """Drop injector lines, and the stack frames of blocks whose header line is an injector line (e.g. the agent's
        attach failure). Expects `df` sorted by pod and time, so a stack trace's lines follow its header."""
        tool = df.body.str.contains(self.INJECTOR)
        cont = df.body.str.match(self._CONTINUATION)
        block = (~cont).astype(int).groupby(df.pod).cumsum()
        tool_blocks = set(zip(df.pod[tool & ~cont], block[tool & ~cont]))
        in_tool_block = pd.Series([(p, b) in tool_blocks for p, b in zip(df.pod, block)], index=df.index) & cont
        drop = tool | in_tool_block | df.body.str.match(self._AGENT_FRAMES)
        out = df[~drop].copy()
        named = out.body.str.contains(r":\s*Injected error", regex=True)
        out["body"] = out.body.str.replace(r":\s*Injected error", "", regex=True)
        self.scrub_stats = {"dropped": int(drop.sum()), "rewritten": int(named.sum())}
        return out

    # --- topology inputs -----------------------------------------------------------------------------------------
    def pod_hosts(self, t0, t1):
        """Which node each pod ran on (from the infra_pod 'instance' column)."""
        files = self._metric_files(t0, t1, "infra/infra_pod", "infra_pod_pod_cpu_usage_*.parquet")
        if not files:
            return pd.DataFrame(columns=["pod", "node"])
        return self.con.execute(f"""
            select distinct pod, instance as node from read_parquet(?, union_by_name=true)
            where {self._ts()} between ? and ? and pod <> 'null' and instance <> 'null'""", [files, t0, t1]).df()

    @staticmethod
    def service_of(pod):
        return re.sub(r"-\d+$", "", pod)
