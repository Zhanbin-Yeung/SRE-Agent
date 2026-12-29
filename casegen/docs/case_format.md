# Case format

[中文](case_format.zh.md)

> Data files are exported by `casegen/pipeline/export_window.py`. Questions, alerts and answer keys are written by
> `casegen/pipeline/build_event.py`. Every question is one directory, laid out like RCA100 with tidier fields.
> All times are UTC epoch: nanoseconds for spans and logs (`*_ns`), milliseconds otherwise (`*_ms`). Parquet files are
> zstd-compressed.

```
<case_id>/
  task.json              the question and its time windows (§9)
  alerts.parquet         alert records of the alerting entity (§10)
  metrics.parquet        tidy KPIs (one point per 30 s, long format)
  metrics_raw.parquet    every raw metric point (for digging deeper)
  traces.parquet         every span in the window
  logs.parquet           every log line in the window
  events.parquet         Kubernetes events
  topology.json          entities and relations
```

Output directory of `build_event.py` (`~/casegen/cases/` on the VM, `data/raw/casegen/` after the hand-off):

```
injections/<event_id>.json      injection record (written by the injector; the source of the answer key)
injection_log.jsonl             every injection record, including aborted and skipped ones
events/<event_id>/data/         the event's exported and scrubbed data, shared by all its questions (hard links in the case dirs)
events/<event_id>/alerts_all.parquet   every alert record of every operation and rule (packaging input, not for agents)
cases/<case_id>/                what an agent sees
answer_key/<case_id>.gt.json    answer key (§11; an agent never sees it)
gate_reports/<event_id>.json    G1–G10 verdicts with numeric evidence
manifest.jsonl                  one line per question: question tags + its event (group by event_id when splitting)
events.jsonl                    one line per event: verdict and reasons, rejected events included
```

`case_id` is an opaque hash (e.g. `c3f9a01b2c4d`), because the `event_id` contains the fault's name and must not
appear anywhere an agent can see.

---

## 1. Entity IDs

Every file uses the same entity IDs. They are the basis of the normalized entities, and scoring compares them.

| Entity type | ID format | Example |
|---|---|---|
| service | `service:<service>` | `service:payment`, `service:valkey-cart` |
| operation | `operation:<service>::<span name>` | `operation:checkout::oteldemo.CheckoutService/PlaceOrder` |
| pod | `pod:<namespace>/<pod>` | `pod:otel-demo/payment-5fc5c79fb4-cgqxv` |
| node | `node:<node>` | `node:rca-worker3` |
| deployment | `deployment:<namespace>/<deployment>` | `deployment:otel-demo/payment` |

Databases, caches and queues (astronomy-db, valkey-cart, kafka) are service entities too. They produce no spans of
their own; their calls are inferred from the callers' spans.

---

## 2. `metrics.parquet`: tidy KPIs

Columns: `ts_ms` (start of the 30 s bin), `entity_type`, `entity_id`, `entity_name`, `metric`, `value`.

| entity_type | metric | Unit / meaning | Source |
|---|---|---|---|
| service, operation | `request_count`, `error_count` | per minute (server and consumer spans) | spans |
| | `error_rate` | 0–1 | spans |
| | `avg_latency_ms`, `p95_latency_ms` | ms | spans |
| pod | `cpu_cores` | cores | kubelet |
| | `memory_working_set_bytes`, `memory_limit_bytes`, `memory_utilization` | bytes; ratio | kubelet; k8s_cluster |
| | `network_rx_bytes_per_s`, `network_tx_bytes_per_s`, `network_errors_per_s` | rates | kubelet |
| | `restarts` (cumulative), `ready` (0/1) | | k8s_cluster |
| node | `cpu_cores`, `cpu_utilization`, `allocatable_cpu` | cores; ratio | kubelet; k8s_cluster |
| | `memory_working_set_bytes`, `memory_utilization`, `allocatable_memory_bytes` | | kubelet; k8s_cluster |
| | `filesystem_usage_bytes`, `filesystem_capacity_bytes`, `filesystem_utilization` | | kubelet |
| | `network_rx_bytes_per_s`, `network_tx_bytes_per_s`, `ready` | | kubelet; k8s_cluster |
| deployment | `desired_replicas`, `available_replicas` | count | k8s_cluster |
| | `cpu_cores`, `memory_working_set_bytes` | sum over the deployment's pods | kubelet |
| service (Java: ad, kafka, fraud-detection) | `jvm_heap_used_bytes`, `jvm_heap_max_bytes`, `jvm_gc_count_per_min`, `jvm_gc_time_ms_per_min`, `jvm_threads`, `jvm_cpu_utilization` | | app SDK |
| service (Go: product-catalog, checkout) | `go_goroutines`, `go_memory_used_bytes` | | app SDK |
| service (Node.js: frontend, payment) | `nodejs_eventloop_delay_p99_ms`, `nodejs_eventloop_utilization` | | app SDK |
| service (.NET: cart, accounting) | `dotnet_gc_pause_ms_per_min`, `dotnet_threadpool_queue_length` | | app SDK |
| service (consumers: fraud-detection, accounting) | `kafka_consumer_lag` | messages | kafkametrics |
| service (valkey-cart) | `redis_commands_per_s`, `redis_memory_used_bytes`, `redis_clients_connected`, `redis_keyspace_misses_per_s` | | redis receiver |
| service (astronomy-db) | `postgres_backends`, `postgres_commits_per_s`, `postgres_rollbacks_per_s`, `postgres_deadlocks_per_s` | | postgresql receiver |

Conventions:
- A bin without requests has no APM metrics. A bin with requests but no errors has `error_count` and `error_rate`
  written as 0 (RCA100 leaves those rows out).
- Rates are differences of neighbouring points of cumulative counters; points where a counter resets (negative
  difference) are skipped.
- Metrics reported less often than every 30 s (some runtime metrics) can be missing in some bins.

## 3. `metrics_raw.parquet`: raw metrics

Every metric data point received in the window.

| Column | Meaning |
|---|---|
| `time_ms`, `metric`, `type` (gauge / sum / histogram), `unit`, `monotonic` | |
| `value` | value of a gauge / sum |
| `count`, `sum`, `buckets` | count, sum and buckets of a histogram (JSON: `bounds` + `counts`) |
| `service`, `pod`, `node`, `namespace`, `container` | entity columns lifted from resource attributes |
| `attributes`, `resource` | remaining point attributes, resource attributes (JSON) |

## 4. `traces.parquet`

One row per span, ordered by start time.

| Column | Meaning |
|---|---|
| `trace_id`, `span_id`, `parent_span_id` | hex strings; empty `parent_span_id` for a root span |
| `service`, `span_name` | |
| `kind` | 1 internal, 2 server, 3 client, 4 producer, 5 consumer |
| `start_ns`, `duration_ns` | |
| `status_code`, `status_message` | 0 unset, 1 OK, **2 error** |
| `pod`, `node`, `namespace` | the pod and node that produced the span |
| `attributes`, `events`, `resource` | JSON; exception stack traces are in `events` |

## 5. `logs.parquet`

| Column | Meaning |
|---|---|
| `time_ns`, `service`, `pod`, `node`, `namespace`, `container` | |
| `level` | normalized level: trace / debug / info / warn / error / fatal; `unset` for lines without one (e.g. Envoy access logs) |
| `severity_text` | original level text (`INFO`, `Information`, …) |
| `body` | the log text |
| `trace_id`, `span_id` | link to traces |
| `attributes` | JSON |

The collector's own debug output (service = `otelcol-contrib`) is not exported by default.

## 6. `events.parquet`: Kubernetes events

| Column | Meaning |
|---|---|
| `time_ms`, `first_time_ms` | last / first occurrence |
| `type` | Normal / Warning |
| `reason` | e.g. Killing, BackOff, Unhealthy, FailedScheduling, ScalingReplicaSet. Note: an OOM kill produces no Kubernetes event; see the pod's `last_termination_reasons` (e.g. `OOMKilled`) and `restarts` in the topology |
| `object_kind`, `object_name`, `namespace` | the object involved |
| `message`, `count`, `source`, `node` | |

## 7. `topology.json`

```json
{
  "window": {"start_ms": ..., "end_ms": ...},
  "entities": [{"id": "service:payment", "type": "service", "name": "payment", "props": {...}}, ...],
  "edges":    [{"src": "service:checkout", "dst": "service:payment", "relation": "calls", "spans": 4680, "error_spans": 0}, ...],
  "stats":    {"entities_by_type": {...}, "edges_by_relation": {...}}
}
```

| relation | src → dst | Source |
|---|---|---|
| `calls` | service → service | cross-service parent / child spans; for databases, caches and queues, the callers' client / producer / consumer span attributes |
| `contains` | service → operation | spans |
| `runs_as` | service → deployment | the pod a span came from |
| `manages` | deployment → pod | Kubernetes snapshots (via the ReplicaSet) |
| `hosts` | node → pod | Kubernetes snapshots |

A pod's `props` hold `node`, `deployment`, `app` and `phase`. They also hold the first and last time the pod was seen
in the window, `restarts`, and `last_termination_reasons` (the previous exit reason, e.g. `OOMKilled`, `Error`). If a
pod is replaced within the window (e.g. killed and recreated), both the old and the new pod appear.

## 8. Fields compared with RCA100

| Content | RCA100 | Here |
|---|---|---|
| Metric time | `time` (µs) | `ts_ms` (ms) |
| Metric entity type | `entity_set` (e.g. `apm.operation`, `k8s.node`) | `entity_type` (e.g. `operation`, `node`) |
| Latency | `avg_request_latency_seconds` (s) | `avg_latency_ms`, `p95_latency_ms` (ms) |
| Node CPU | `node_cpu_usage_rate` | `cpu_utilization` |
| Span time | `startTime`, `duration` (ns, strings) | `start_ns`, `duration_ns` (int64) |
| Span status | `statusCode` (string "0/1/2") | `status_code` (int) |
| Log time | `_time_` (string with +08:00) | `time_ns` (int64, UTC) |
| Log owner | `_container_name_`, `_pod_name_`, `__tag__:_node_name_` | `service`, `pod`, `node` |
| Events | the whole event JSON in an `eventId` field | separate columns |
| Trace / log coverage | a ~6 s snapshot every 5 minutes | everything in the window |

---

## 9. `task.json`: alert questions

Fields as in RCA100; entity IDs in our format.

| Field | Content |
|---|---|
| `task_id` | equals the case_id |
| `question_type` | `alert` (RCA100 style); described questions in §13 |
| `alert_title`, `alert_event_id`, `alert_trigger_time` | rule name (e.g. `checkout 错误次数告警`, RCA100's wording), alert ID, first firing time |
| `alert_window` | `{start, end}`: as in RCA100, from injection start to injection end |
| `alert_entity` | `{entity_id, entity_name, entity_type: "operation", entity_domain: "apm"}` |
| `prompt_text` | `<alert_event event_id=... rule_name=... alert_time=... entity_id=... /> 帮我分析下根因。` (RCA100's wording: "please analyse the root cause") |
| `data_window` | time range covered by the data (baseline + fault + recovery), widened to whole 30 s |
| `available_modalities`, `time_note` | available data; time-zone note (everything UTC) |

## 10. `alerts.parquet`: alerts

Computed offline by `rca_pipeline/alerts.py`: once a minute, every operation's server / consumer spans of the last
1 (or 3) minutes are checked. A question keeps only the records of its alerting entity; each RCA100 case also has one
alerting entity.

| Column | Meaning |
|---|---|
| `time_ms`, `status` | check time; `OCCURRED` (starts firing) / `PERSISTENT` (still firing) / `RECOVERED` |
| `alert_id` | shared by one alert from firing to recovery |
| `severity`, `rule_id`, `rule_name`, `rule_statement`, `for_checks` | the rule, worded as in RCA100; `for_checks`: consecutive checks needed to fire (2, i.e. about 2 minutes) |
| `entity_id`, `entity_type`, `entity_name` | alerting entity (an operation) |
| `threshold`, `value`, `message` | threshold, current value, alert text |

Rules (`rule_id`):

| rule_id | Condition | Source |
|---|---|---|
| `error_count` | errors in the last minute > 10 | RCA100 |
| `error_rate` | error rate in the last minute > 5 % (at least 10 calls) | RCA100 |
| `rt_avg_300`, `rt_avg_1000` | average latency in the last minute > 300 / 1000 ms | RCA100 |
| `rt_p99_500` | p99 in the last minute > 500 ms | RCA100 |
| `rt_p99_rise` | p99 over the last 3 minutes 500 % above the pre-fault baseline (and ≥ 100 ms) | RCA100 compares with the same time the day before; we compare with the pre-fault baseline |
| `count_drop` | calls in the last minute 50 % below the baseline (baseline ≥ 20 a minute) | as above |

## 11. Answer key `answer_key/<case_id>.gt.json`

The outer structure follows RCA100 (`outcome` / `reasoning.steps` / checkpoints), with a few additions.

| Field | Content |
|---|---|
| `outcome.root_cause_entities` | root entity ID and level, plus `related`: its deployment, pods and node (for partial credit one level up or down) |
| `outcome.fault_type` | `l1` / `l2` / `l3` (RCA100's three-level taxonomy) + `synonyms` |
| `outcome.fault_time` | injection start / end, and the anomaly onset seen in the data, `observed_onset` |
| `outcome.expected_conclusion` | one-sentence conclusion |
| `reasoning.steps` | each step from the root to the alerting entity: `step_type` (cause / propagation / impact), `target`, `onset`, `observability` (checkpoints: `entity_id`, `signal`, `expected: {comparator, value}`, `baseline_median`, `sample_time`) |
| `propagation` | propagation graph: nodes (service + onset + anomalous signals) and edges (`propagates_to`, callee → caller) |
| `key_evidence` | evidence that points straight at the root: the root service's error spans, newly appearing warn / error logs, K8s Warning events on its pods, with counts during the fault and in the baseline, and sample trace_ids |
| `alert` | the chosen alert |
| `answer_formats` | the answer in other benchmarks' formats (alert questions: `rca100` only) |
| `difficulty` | `hops_root_to_alert`, `chain_length`, `cross_layer`, `modalities_needed` |
| `forensics` | forensic details (injection parameters etc.); **never put into a training prompt** |

Checkpoint values are read from the last full 30 s bin before the alert (RCA100 also reads them at the alert).

## 12. Scrubbing the injection's traces

The injection tools leave telemetry of their own, which has to go on export; otherwise an agent could "see the answer"
without reasoning. For example, flagd's spans say `feature_flag.key=paymentFailure`,
`feature_flag.result.variant=50%`. The rules of `rca_pipeline/scrub.py`:

| Data | Removed |
|---|---|
| Traces | flagd's own spans; other services' spans calling flagd; every attribute whose key contains `feature_flag`; span events named `feature_flag.*` |
| Metrics | all of flagd's metrics (including its container's and deployment's resource metrics); `feature_flag.*` metrics; client metrics of calls to flagd; every metric of the chaos-mesh and rca-chaos namespaces (stress and traffic pods). The chaos-daemon carrying out an injection shows a CPU spike on the target node, which would give away where and when |
| Logs | flagd / flagd-ui logs; logs of the chaos-mesh and rca-chaos namespaces; every attribute whose key contains `feature_flag`; whole lines whose attributes name a flag (e.g. shipping's `shipping.feature_flag.evaluated`) |
| K8s events | events about Chaos Mesh objects (PodChaos etc.); events of the rca-chaos namespace (a stress pod's scheduling events would show which node it is pinned to) |
| Text | text in which a service names its own flag: cut from error messages (`Error: Product Catalog Fail Feature Flag Enabled` → `Error: Product Catalog Fail`); pure "flag is on" announcement lines are dropped |

flagd's pod and deployment stay in the topology (the Kubernetes inventory), but without any telemetry or call edges.
The scrubbed data contains no `flag` / `flagd` at all. To debug, export the raw data with
`export_window.py --no-scrub`.

## 13. Described questions and multi-root answers

Two-fault events get only OpenRCA-style described questions, no alert questions. Single-fault events get two described
questions besides their alert questions. Questions are written by `rca_pipeline/questions.py` in our own words; they
follow only the public question formats of OpenRCA / AIOps2025.

**Question directory**: the data files of §2–7 (hard links to the event's export) plus `task.json`; no
`alerts.parquet`.

**`task.json` (`question_type: "described"`)**

| Field | Content |
|---|---|
| `style` | `openrca`: a time range and the number of failures; asks some of the items. `aiops2025`: only the anomaly window; asks for the cause (`asked` is always component + reason) |
| `n_faults` | the number of failures the question states (1 or 2) |
| `asked` | which items: a combination of `time` (occurrence time), `component` (root component) and `reason`, matching OpenRCA's seven task variants |
| `time_range` | the range the question gives, `{start, end, start_ms, end_ms}`. It starts a random 2–12 minutes before the first fault and ends a random 1–5 minutes after the last one, in whole minutes and inside the exported data, so the start of the range never gives away the fault time |
| `prompt_text` | the question (English, times in UTC), e.g. "Within the time range of October 23, 2026, from 16:05 to 16:34 UTC, two failures were detected in the system. ... Give one answer per failure." |
| `data_window`, `available_modalities`, `time_note` | as in §9 (no alerts) |

Each two-fault event gets 2 questions: one asking for all three items, and one with another variant drawn at random.
Each accepted single-fault event also gets 2: one OpenRCA question (one of the seven variants at random) and one
AIOps2025 question. A single-fault event that fired no alert therefore still has questions.

**Answer key `answer_key/<case_id>.gt.json` (`schema_version: "rca-agent-gt-v2"`)**

| Field | Content |
|---|---|
| `question` | the question (`style`, `asked`, `range_ms`, `text`) |
| `n_faults` | number of root causes |
| `root_causes` | in order of occurrence. Each has `order`, `root_cause_entities`, `fault_type`, `fault_time` (injection start / end + observed onset), `expected_conclusion`, `reasoning.steps` (root to user entry: cause / propagation / impact, with checkpoints), `propagation`, `key_evidence`, `difficulty` (`hops_root_to_entry`, …) |
| `answer_formats.openrca` | one item per root cause: `root cause occurrence datetime` (injection start), `root cause component`, `root cause reason` (fault type l3; synonyms in `fault_type.synonyms`) |
| `answer_formats.rca100` | the RCA100 type and entity of each root cause |
| `difficulty` | `n_faults`, `mode` (`sequential` / `overlap`), hops per root cause, cross-layer or not, needed data kinds |
| `forensics` | injector and parameters of each fault; **never put into a training prompt** |

The impact step uses the entry KPI that showed the fault to users. For a single fault and for the first of two faults
that is the KPI G3 found; for the second fault it is the one G10 found (a change that belongs to it alone).

**Injection records and gate reports of two-fault events.**
- The injection record `injections/<event_id>.json` has these additional fields:
  - `faults`: each fault's parameters, apply / revert times and root;
  - `mode`;
  - `delay_s`: for overlap, seconds between the two starts; for sequential, seconds from the first fault's end to the
    second's start.

  The top-level `t_start_ms` / `t_end_ms` / `window` span both faults.
- In the gate report, `roots` holds each fault's own G1–G5, and `gates` holds the event's G6–G8, G10 and G9. In
  `failed` / `uncertain`, a single fault's check is written `1:G3`, `2:G1`.
- In `manifest.jsonl`, such a question has:
  - `fault` written as `faultA+faultB`;
  - `faults`, `root_cause`, `root_cause_level`, `fault_type_l1` / `l3`, `duration_s` and `hops_root_to_entry` as
    lists in order of occurrence;
  - also `mode` and `asked`, and `n_faults` set to 2.
