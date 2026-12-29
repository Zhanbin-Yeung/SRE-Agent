"""Reader of our own generated cases (data/raw/casegen/cases/<case_id>/; format: casegen/docs/case_format.md). It
reads the agent's side of a case only: the telemetry files, topology.json and task.json; the injection records, gate
reports, manifest and alerts are never opened.

The files are already close to the unified columns (casegen writes them that way), so this adapter mostly selects:
- metrics.parquet: tidy 30 s KPIs with our entity IDs (service, operation, pod, node, deployment); no labels column;
- traces.parquet: OTel spans; the stack frames of the injector (Byteman, which throws the injected Java exceptions)
  are cut from the exception events' stack traces, so a trace shows the exception as the application raised it;
  a client, producer or consumer span names its callee only in attributes
  (`peer.service`, `server.address`, Envoy's `upstream_cluster.name`, `messaging.system`), which becomes
  peer_service when it is a service of the case; calls to the database, the cache and Kafka are known only that way
  (they emit no spans). A span that names nothing or only a cluster IP (checkout's calls) gets its callee in
  schema.conform, from the spans that answer the same call;
- logs.parquet: levels already normalized;
- events.parquet: K8s events in our columns;
- metrics_raw.parquet: every raw point; the Kubernetes state that metrics.parquet leaves out is taken from it
  (RAW_METRICS: CPU limits and requests, memory requests, pod phase, node pressure conditions), binned like the rest;
  a limit is reported only for containers that have one;
- topology.json: which node each pod ran on and which app it belongs to (the Kubernetes inventory), and each pod's
  phase, restart count and last termination reason (pod_states: OOMKilled shows only here, the events lack it).
"""
import json
import re
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from ..schema import (EVENT_COLUMNS, LOG_COLUMNS, METRIC_COLUMNS, POD_STATE_COLUMNS, TRACE_COLUMNS, DatasetReader,
                      MetricSpec, empty)

ROOT = Path(__file__).resolve().parents[3]

def cases_dir(name="casegen"):
    """The case folders of one set of our cases: data/raw/casegen/cases (training and validation) or
    data/raw/casegen_eval/cases (evaluation, rca_agent.data.casegen_eval)."""
    return ROOT / "data/raw" / name / "cases"


DATA = cases_dir()

NAMESPACE = "otel-demo"

# metric -> (unit, meaning), from casegen/docs/case_format.md section 2
METRICS = {
    "request_count": ("per minute", "requests (server and consumer spans)"),
    "error_count": ("per minute", "requests that ended in an error"),
    "error_rate": ("0-1", "share of requests that ended in an error"),
    "avg_latency_ms": ("ms", "mean request latency"), "p95_latency_ms": ("ms", "95th percentile request latency"),
    "cpu_cores": ("cores", "CPU used"), "cpu_utilization": ("0-1", "CPU used / allocatable CPU"),
    "allocatable_cpu": ("cores", "allocatable CPU"),
    "memory_working_set_bytes": ("bytes", "memory working set"), "memory_limit_bytes": ("bytes", "memory limit"),
    "memory_utilization": ("0-1", "working set / limit (pod) or / allocatable memory (node)"),
    "allocatable_memory_bytes": ("bytes", "allocatable memory"),
    "network_rx_bytes_per_s": ("bytes/s", "network received"), "network_tx_bytes_per_s": ("bytes/s", "network sent"),
    "network_errors_per_s": ("per s", "network errors"),
    "restarts": ("count", "container restarts, cumulative"), "ready": ("0/1", "ready"),
    "filesystem_usage_bytes": ("bytes", "filesystem used"), "filesystem_capacity_bytes": ("bytes", "filesystem size"),
    "filesystem_utilization": ("0-1", "filesystem used / size"),
    "desired_replicas": ("count", "replicas the deployment asks for"),
    "available_replicas": ("count", "replicas available"),
    "jvm_heap_used_bytes": ("bytes", "JVM heap used"), "jvm_heap_max_bytes": ("bytes", "JVM heap maximum"),
    "jvm_gc_count_per_min": ("per minute", "JVM garbage collections"),
    "jvm_gc_time_ms_per_min": ("ms per minute", "time spent in JVM garbage collection"),
    "jvm_threads": ("count", "JVM threads"), "jvm_cpu_utilization": ("0-1", "CPU used by the JVM"),
    "go_goroutines": ("count", "Go goroutines"), "go_memory_used_bytes": ("bytes", "Go runtime memory"),
    "nodejs_eventloop_delay_p99_ms": ("ms", "Node.js event loop delay, p99"),
    "nodejs_eventloop_utilization": ("0-1", "Node.js event loop utilization"),
    "dotnet_gc_pause_ms_per_min": ("ms per minute", ".NET GC pause time"),
    "dotnet_threadpool_queue_length": ("count", ".NET thread pool queue length"),
    "kafka_consumer_lag": ("messages", "Kafka consumer lag"),
    "redis_commands_per_s": ("per s", "Redis commands"), "redis_memory_used_bytes": ("bytes", "Redis memory used"),
    "redis_clients_connected": ("count", "Redis connected clients"),
    "redis_keyspace_misses_per_s": ("per s", "Redis keyspace misses"),
    "postgres_backends": ("count", "PostgreSQL backends"), "postgres_commits_per_s": ("per s", "PostgreSQL commits"),
    "postgres_rollbacks_per_s": ("per s", "PostgreSQL rollbacks"),
    "postgres_deadlocks_per_s": ("per s", "PostgreSQL deadlocks"),
    "cpu_limit_cores": ("cores", "CPU limit of the pod's containers (sum); absent for a pod without one"),
    "cpu_request_cores": ("cores", "CPU requested by the pod's containers (sum)"),
    "memory_request_bytes": ("bytes", "memory requested by the pod's containers (sum)"),
    "phase": ("code", "pod phase: 1 Pending, 2 Running, 3 Succeeded, 4 Failed, 5 Unknown"),
    "memory_pressure": ("0/1", "the node reports memory pressure"),
    "disk_pressure": ("0/1", "the node reports disk pressure"),
    "pid_pressure": ("0/1", "the node reports PID pressure"),
}
# raw metric -> (entity type, our name, sum over a pod's containers)
RAW_METRICS = {"k8s.container.cpu_limit": ("pod", "cpu_limit_cores", True),
               "k8s.container.cpu_request": ("pod", "cpu_request_cores", True),
               "k8s.container.memory_request": ("pod", "memory_request_bytes", True),
               "k8s.pod.phase": ("pod", "phase", False),
               "k8s.node.condition_memory_pressure": ("node", "memory_pressure", False),
               "k8s.node.condition_disk_pressure": ("node", "disk_pressure", False),
               "k8s.node.condition_pid_pressure": ("node", "pid_pressure", False)}

_POD = re.compile(r"-[a-z0-9]{6,10}-[a-z0-9]{5}$")     # Deployment pods: payment-5fc5c79fb4-cgqxv
_PEER_KEYS = ("peer.service", "server.address", "upstream_cluster.name", "messaging.system")


def _ms(iso):
    return int(datetime.fromisoformat(iso).astimezone(timezone.utc).timestamp() * 1000)


class Reader(DatasetReader):
    dataset = "casegen"
    namespace = NAMESPACE
    step_ms = 30_000
    has_events = True

    def __init__(self, case_dir):
        self.dir = Path(case_dir)
        top = json.loads((self.dir / "topology.json").read_text())
        pods = [e for e in top["entities"] if e["type"] == "pod" and e["props"].get("namespace") == NAMESPACE]
        self._hosts = pd.DataFrame([(e["name"], e["props"].get("node") or "") for e in pods], columns=["pod", "node"])
        self._apps = {e["name"]: e["props"].get("app") or e["props"].get("deployment") for e in pods}
        self._services = {e["name"] for e in top["entities"] if e["type"] == "service"}
        self._states = pd.DataFrame([(e["name"], e["props"].get("phase") or "", int(e["props"].get("restarts") or 0),
                                      ", ".join(e["props"].get("last_termination_reasons") or []))
                                     for e in pods], columns=POD_STATE_COLUMNS)

    def _read(self, name, col, t0, t1, scale=1):
        return pd.read_parquet(self.dir / f"{name}.parquet",
                               filters=[(col, ">=", t0 * scale), (col, "<=", t1 * scale + scale - 1)])

    def metrics(self, t0, t1):
        df = self._read("metrics", "ts_ms", t0, t1)
        df = pd.concat([df, self._raw_metrics(t0, t1)], ignore_index=True)
        if df.empty:
            return empty(METRIC_COLUMNS)
        df["labels"] = ""
        return df[METRIC_COLUMNS].sort_values(["ts_ms", "entity_id", "metric"], ignore_index=True)

    def _raw_metrics(self, t0, t1):
        """RAW_METRICS from metrics_raw.parquet, in step_ms bins (the last value of each), entity IDs as in
        metrics.parquet."""
        raw = pd.read_parquet(self.dir / "metrics_raw.parquet",
                              columns=["time_ms", "metric", "pod", "node", "namespace", "container", "value"],
                              filters=[("metric", "in", list(RAW_METRICS)), ("time_ms", ">=", t0), ("time_ms", "<=", t1)])
        if raw.empty:
            return raw
        raw["ts_ms"] = raw.time_ms // self.step_ms * self.step_ms
        raw = raw.sort_values("time_ms")
        out = []
        for m, (etype, name, summed) in RAW_METRICS.items():
            r = raw[raw.metric == m]
            if r.empty:
                continue
            if etype == "pod":
                last = r.groupby(["ts_ms", "namespace", "pod", "container"], dropna=False).value.last().reset_index()
                g = last.groupby(["ts_ms", "namespace", "pod"]).value.agg("sum" if summed else "last").reset_index()
                g["entity_id"] = "pod:" + g.namespace + "/" + g.pod
                g["entity_name"] = g.pod
            else:
                g = r.groupby(["ts_ms", "node"]).value.last().reset_index()
                g["entity_id"] = "node:" + g.node
                g["entity_name"] = g.node
            out.append(g.assign(entity_type=etype, metric=name)[["ts_ms", "entity_type", "entity_id", "entity_name",
                                                                 "metric", "value"]])
        return pd.concat(out, ignore_index=True) if out else pd.DataFrame()

    def metric_specs(self):
        pairs = pd.read_parquet(self.dir / "metrics.parquet", columns=["entity_type", "metric"]).drop_duplicates()
        specs = [MetricSpec(m, t, *METRICS[m], source=m) for t, m in pairs.itertuples(index=False) if m in METRICS]
        return specs + [MetricSpec(name, t, *METRICS[name], source=raw) for raw, (t, name, _) in RAW_METRICS.items()]

    def pod_states(self):
        return self._states.copy()

    def traces(self, t0, t1):
        df = self._read("traces", "start_ns", t0, t1, 1_000_000)
        if df.empty:
            return empty(TRACE_COLUMNS)
        df["peer_service"] = [self._peer(k, a) for k, a in zip(df.kind, df.attributes)]
        df["events"] = [_without_injector(e) for e in df.events]
        return df[TRACE_COLUMNS].sort_values("start_ns", kind="stable", ignore_index=True)

    def _peer(self, kind, attributes):
        """The callee a client / producer / consumer span names, when it is one of the case's services."""
        if kind not in (3, 4, 5) or not attributes:
            return ""
        a = json.loads(attributes)
        return next((v for v in (str(a.get(k) or "").split(":")[0] for k in _PEER_KEYS) if v in self._services), "")

    def logs(self, t0, t1):
        df = self._read("logs", "time_ns", t0, t1, 1_000_000)
        if df.empty:
            return empty(LOG_COLUMNS)
        return df[LOG_COLUMNS].sort_values("time_ns", kind="stable", ignore_index=True)

    def events(self, t0, t1):
        df = self._read("events", "time_ms", t0, t1)
        if df.empty:
            return empty(EVENT_COLUMNS)
        return df[EVENT_COLUMNS].sort_values("time_ms", kind="stable", ignore_index=True)

    def pod_hosts(self, t0, t1):
        """From the Kubernetes inventory in topology.json, the app's namespace only (pod IDs carry one namespace)."""
        return self._hosts[self._hosts.node != ""].reset_index(drop=True)

    def service_of(self, pod):
        return self._apps.get(pod) or (_POD.sub("", pod) if _POD.search(pod) else pod)


INJECTOR_FRAME = re.compile(r"\n\s*at org\.jboss\.byteman\.[^\n]*")


def _without_injector(events):
    """A span's events JSON with the injector's frames cut from each exception.stacktrace."""
    if not events or "byteman" not in events:
        return events
    ev = json.loads(events)
    for e in ev:
        a = e.get("attributes") or {}
        if "exception.stacktrace" in a:
            a["exception.stacktrace"] = INJECTOR_FRAME.sub("", a["exception.stacktrace"])
    return json.dumps(ev, ensure_ascii=False, separators=(",", ":"))
