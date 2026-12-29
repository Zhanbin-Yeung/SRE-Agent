# Case 数据格式

[English](case_format.md)

> 数据文件由 `casegen/pipeline/export_window.py` 导出，题面、告警和标准答案由 `casegen/pipeline/build_event.py` 生成。每道题是一个目录，结构对齐 RCA100，字段更规整。
> 时间一律为 UTC epoch：span 和日志用纳秒（`*_ns`），其余用毫秒（`*_ms`）。parquet 使用 zstd 压缩。

```
<case_id>/
  task.json              题面与时间窗口（第 9 节）
  alerts.parquet         告警实体的告警记录（第 10 节）
  metrics.parquet        整理后的 KPI（30 秒一个点，长表）
  metrics_raw.parquet    全部原始指标点（深入排查用）
  traces.parquet         窗口内全部 span
  logs.parquet           窗口内全部日志
  events.parquet         K8s 事件
  topology.json          实体与关系
```

`build_event.py` 的输出目录（虚拟机上是 `~/casegen/cases/`，交付到训练机器后是 `data/raw/casegen/`）：

```
injections/<event_id>.json      注入记录（注入执行器写入，标准答案的来源）
injection_log.jsonl             全部注入记录，包括中止和跳过的
events/<event_id>/data/         该次注入导出并清洗后的数据，同一事件的所有题共用（题目录里是硬链接）
events/<event_id>/alerts_all.parquet   所有接口、所有规则的告警记录（打包用，不给 agent）
cases/<case_id>/                agent 能看到的部分
answer_key/<case_id>.gt.json    标准答案（第 11 节，agent 看不到）
gate_reports/<event_id>.json    G1–G10 判定和数值证据
manifest.jsonl                  每道题一行：出题标签 + 所属事件（划分数据集按 event_id 分组）
events.jsonl                    每个事件一行：判定结果和原因，包括被拒的事件
```

`case_id` 是不透明的哈希（如 `c3f9a01b2c4d`），因为 `event_id` 里含有故障名，不能出现在 agent 能看到的地方。

---

## 1. 实体 ID 约定

所有文件里的实体都使用同一套 ID。这是"归一化实体"的基础，评分时也按这个 ID 比对。

| 实体类型 | ID 格式 | 例子 |
|---|---|---|
| service | `service:<服务名>` | `service:payment`、`service:valkey-cart` |
| operation | `operation:<服务名>::<span 名>` | `operation:checkout::oteldemo.CheckoutService/PlaceOrder` |
| pod | `pod:<namespace>/<pod 名>` | `pod:otel-demo/payment-5fc5c79fb4-cgqxv` |
| node | `node:<节点名>` | `node:rca-worker3` |
| deployment | `deployment:<namespace>/<部署名>` | `deployment:otel-demo/payment` |

数据库、缓存、消息队列（astronomy-db、valkey-cart、kafka）同样作为 service 实体出现。它们自己不产生 span，调用关系是从调用方的 span 推断出来的。

---

## 2. `metrics.parquet`：整理后的 KPI

列：`ts_ms`（30 秒时间桶的起点）、`entity_type`、`entity_id`、`entity_name`、`metric`、`value`。

| entity_type | metric | 单位 / 含义 | 来源 |
|---|---|---|---|
| service、operation | `request_count`、`error_count` | 次/分钟（server 和 consumer span） | span |
| | `error_rate` | 0–1 | span |
| | `avg_latency_ms`、`p95_latency_ms` | ms | span |
| pod | `cpu_cores` | 核 | kubelet |
| | `memory_working_set_bytes`、`memory_limit_bytes`、`memory_utilization` | 字节；比例 | kubelet；k8s_cluster |
| | `network_rx_bytes_per_s`、`network_tx_bytes_per_s`、`network_errors_per_s` | 速率 | kubelet |
| | `restarts`（累计）、`ready`（0/1） | | k8s_cluster |
| node | `cpu_cores`、`cpu_utilization`、`allocatable_cpu` | 核；比例 | kubelet；k8s_cluster |
| | `memory_working_set_bytes`、`memory_utilization`、`allocatable_memory_bytes` | | kubelet；k8s_cluster |
| | `filesystem_usage_bytes`、`filesystem_capacity_bytes`、`filesystem_utilization` | | kubelet |
| | `network_rx_bytes_per_s`、`network_tx_bytes_per_s`、`ready` | | kubelet；k8s_cluster |
| deployment | `desired_replicas`、`available_replicas` | 个 | k8s_cluster |
| | `cpu_cores`、`memory_working_set_bytes` | 该部署下所有 pod 之和 | kubelet |
| service（Java：ad、kafka、fraud-detection） | `jvm_heap_used_bytes`、`jvm_heap_max_bytes`、`jvm_gc_count_per_min`、`jvm_gc_time_ms_per_min`、`jvm_threads`、`jvm_cpu_utilization` | | 应用 SDK |
| service（Go：product-catalog、checkout） | `go_goroutines`、`go_memory_used_bytes` | | 应用 SDK |
| service（Node.js：frontend、payment） | `nodejs_eventloop_delay_p99_ms`、`nodejs_eventloop_utilization` | | 应用 SDK |
| service（.NET：cart、accounting） | `dotnet_gc_pause_ms_per_min`、`dotnet_threadpool_queue_length` | | 应用 SDK |
| service（消费者：fraud-detection、accounting） | `kafka_consumer_lag` | 条 | kafkametrics |
| service（valkey-cart） | `redis_commands_per_s`、`redis_memory_used_bytes`、`redis_clients_connected`、`redis_keyspace_misses_per_s` | | redis receiver |
| service（astronomy-db） | `postgres_backends`、`postgres_commits_per_s`、`postgres_rollbacks_per_s`、`postgres_deadlocks_per_s` | | postgresql receiver |

约定：
- 某个时间桶里没有请求时，APM 指标不出现；有请求但没有错误时，`error_count` 和 `error_rate` 明确写 0（RCA100 在这种情况下直接省略那一行）。
- 速率由累计计数器相邻两点的差值计算；计数器重置（差值为负）的点会被跳过。
- 指标上报间隔比 30 秒长的（例如部分运行时指标），某些时间桶里可能没有值。

## 3. `metrics_raw.parquet`：原始指标

窗口内收到的每一个指标数据点。

| 列 | 说明 |
|---|---|
| `time_ms`、`metric`、`type`（gauge / sum / histogram）、`unit`、`monotonic` | |
| `value` | gauge / sum 的值 |
| `count`、`sum`、`buckets` | histogram 的计数、总和、分桶（JSON：`bounds` + `counts`） |
| `service`、`pod`、`node`、`namespace`、`container` | 从 resource 属性提升出来的实体列 |
| `attributes`、`resource` | 其余数据点属性、resource 属性（JSON） |

## 4. `traces.parquet`

每个 span 一行，按开始时间排序。

| 列 | 说明 |
|---|---|
| `trace_id`、`span_id`、`parent_span_id` | 十六进制字符串；根 span 的 `parent_span_id` 为空 |
| `service`、`span_name` | |
| `kind` | 1 internal、2 server、3 client、4 producer、5 consumer |
| `start_ns`、`duration_ns` | |
| `status_code`、`status_message` | 0 未设置、1 OK、**2 错误** |
| `pod`、`node`、`namespace` | 产生该 span 的 pod 和节点 |
| `attributes`、`events`、`resource` | JSON；异常堆栈在 `events` 里 |

## 5. `logs.parquet`

| 列 | 说明 |
|---|---|
| `time_ns`、`service`、`pod`、`node`、`namespace`、`container` | |
| `level` | 统一后的级别：trace / debug / info / warn / error / fatal；没有级别的日志（如 Envoy 访问日志）为 `unset` |
| `severity_text` | 原始级别文本（`INFO`、`Information` 等） |
| `body` | 日志正文 |
| `trace_id`、`span_id` | 与 traces 关联 |
| `attributes` | JSON |

采集器自身的调试输出（service = `otelcol-contrib`）默认不导出。

## 6. `events.parquet`：K8s 事件

| 列 | 说明 |
|---|---|
| `time_ms`、`first_time_ms` | 最近一次 / 第一次发生的时间 |
| `type` | Normal / Warning |
| `reason` | 例如 Killing、BackOff、Unhealthy、FailedScheduling、ScalingReplicaSet。注意：容器因 OOM 被杀不会产生 K8s 事件，要看 topology 中 pod 的 `last_termination_reasons`（如 `OOMKilled`）和 `restarts` |
| `object_kind`、`object_name`、`namespace` | 事件涉及的对象 |
| `message`、`count`、`source`、`node` | |

## 7. `topology.json`

```json
{
  "window": {"start_ms": ..., "end_ms": ...},
  "entities": [{"id": "service:payment", "type": "service", "name": "payment", "props": {...}}, ...],
  "edges":    [{"src": "service:checkout", "dst": "service:payment", "relation": "calls", "spans": 4680, "error_spans": 0}, ...],
  "stats":    {"entities_by_type": {...}, "edges_by_relation": {...}}
}
```

| relation | src → dst | 来源 |
|---|---|---|
| `calls` | service → service | span 的跨服务父子关系；对数据库、缓存、消息队列，则从调用方的 client / producer / consumer span 属性推断 |
| `contains` | service → operation | span |
| `runs_as` | service → deployment | span 所在 pod 的归属 |
| `manages` | deployment → pod | K8s 快照（经由 ReplicaSet） |
| `hosts` | node → pod | K8s 快照 |

pod 的 `props` 里有 `node`、`deployment`、`app`、`phase`、窗口内第一次和最后一次出现的时间，以及 `restarts`（重启次数）和 `last_termination_reasons`（上一次退出原因，如 `OOMKilled`、`Error`）。如果窗口内 pod 被替换（例如被杀后重建），新旧两个 pod 都会出现。

## 8. 与 RCA100 的字段对照

| 内容 | RCA100 | 我们 |
|---|---|---|
| 指标时间 | `time`（微秒） | `ts_ms`（毫秒） |
| 指标实体类型 | `entity_set`（如 `apm.operation`、`k8s.node`） | `entity_type`（如 `operation`、`node`） |
| 延迟 | `avg_request_latency_seconds`（秒） | `avg_latency_ms`、`p95_latency_ms`（毫秒） |
| 节点 CPU | `node_cpu_usage_rate` | `cpu_utilization` |
| span 时间 | `startTime`、`duration`（纳秒，字符串） | `start_ns`、`duration_ns`（int64） |
| span 状态 | `statusCode`（字符串 "0/1/2"） | `status_code`（int） |
| 日志时间 | `_time_`（带 +08:00 的字符串） | `time_ns`（int64，UTC） |
| 日志所属 | `_container_name_`、`_pod_name_`、`__tag__:_node_name_` | `service`、`pod`、`node` |
| 事件 | 整条事件 JSON 存在 `eventId` 字段里 | 拆成独立的列 |
| 链路 / 日志覆盖 | 每 5 分钟一段约 6 秒的快照 | 窗口内全量 |

---

## 9. `task.json`：告警式题面

字段对齐 RCA100，实体 ID 用我们自己的格式。

| 字段 | 内容 |
|---|---|
| `task_id` | 等于 case_id |
| `question_type` | `alert`（RCA100 式）；描述式见第 13 节 |
| `alert_title`、`alert_event_id`、`alert_trigger_time` | 告警规则名（如 `checkout 错误次数告警`）、告警 ID、首次触发时间 |
| `alert_window` | `{start, end}`：与 RCA100 一样，从注入开始到注入结束 |
| `alert_entity` | `{entity_id, entity_name, entity_type: "operation", entity_domain: "apm"}` |
| `prompt_text` | `<alert_event event_id=... rule_name=... alert_time=... entity_id=... /> 帮我分析下根因。` |
| `data_window` | 数据覆盖的时间范围（基线 + 故障 + 恢复），向外对齐到整 30 秒 |
| `available_modalities`、`time_note` | 可用数据；时区说明（全部 UTC） |

## 10. `alerts.parquet`：告警

由 `rca_pipeline/alerts.py` 离线计算：每分钟对每个接口检查一次最近 1 分钟（或 3 分钟）的 server / consumer span。题目只保留被选中的告警实体上的记录（RCA100 每道题也只有 1 个告警实体）。

| 列 | 说明 |
|---|---|
| `time_ms`、`status` | 检查时刻；`OCCURRED`（开始触发）/ `PERSISTENT`（持续）/ `RECOVERED`（恢复） |
| `alert_id` | 同一次告警（从触发到恢复）共用一个 ID |
| `severity`、`rule_id`、`rule_name`、`rule_statement`、`for_checks` | 规则，措辞沿用 RCA100；`for_checks`：条件要连续满足几次检查才触发（目前为 2，即约 2 分钟） |
| `entity_id`、`entity_type`、`entity_name` | 告警实体（接口） |
| `threshold`、`value`、`message` | 阈值、当前值、告警文本 |

规则（`rule_id`）：

| rule_id | 条件 | 来源 |
|---|---|---|
| `error_count` | 最近 1 分钟错误数 > 10 | RCA100 原规则 |
| `error_rate` | 最近 1 分钟错误率 > 5%（至少 10 次调用） | RCA100 原规则 |
| `rt_avg_300`、`rt_avg_1000` | 最近 1 分钟平均响应时间 > 300 / 1000 ms | RCA100 原规则 |
| `rt_p99_500` | 最近 1 分钟 p99 > 500 ms | RCA100 原规则 |
| `rt_p99_rise` | 最近 3 分钟 p99 比故障前基线增加 500%（且 ≥ 100 ms） | RCA100 用"同比"，即和前一天同一时刻比；我们和故障前基线比 |
| `count_drop` | 最近 1 分钟调用次数比基线减少 50%（基线 ≥ 20 次/分钟） | 同上 |

## 11. 标准答案 `answer_key/<case_id>.gt.json`

外层结构对齐 RCA100（`outcome` / `reasoning.steps` / 检查点），并补充了几项。

| 字段 | 内容 |
|---|---|
| `outcome.root_cause_entities` | 根因实体 ID、层级，以及 `related`：对应的部署、pod、节点（答到上下一级时可据此给部分分） |
| `outcome.fault_type` | `l1` / `l2` / `l3`（RCA100 三级分类）+ `synonyms` |
| `outcome.fault_time` | 注入开始 / 结束时间，以及数据里观察到的异常起点 `observed_onset` |
| `outcome.expected_conclusion` | 一句话结论 |
| `reasoning.steps` | 从根因到告警实体的每一步：`step_type`（cause / propagation / impact）、`target`、`onset`、`observability`（检查点：`entity_id`、`signal`、`expected: {comparator, value}`、`baseline_median`、`sample_time`） |
| `propagation` | 传播图：节点（服务 + 异常起点 + 异常信号）和边（`propagates_to`，方向为被调用方 → 调用方） |
| `key_evidence` | 直接指向根因的证据：根因服务的报错 span、新出现的 warn/error 日志、pod 上的 K8s Warning 事件，带故障期与基线的计数和样例 trace_id |
| `alert` | 被选中的告警 |
| `answer_formats` | 其他评测集的答案格式（告警式题只有 `rca100`） |
| `difficulty` | `hops_root_to_alert`、`chain_length`、`cross_layer`、`modalities_needed` |
| `forensics` | 取证信息（注入参数等），**任何情况下都不能放进训练 prompt** |

检查点的数值取告警前最后一个完整的 30 秒时间桶的读数（RCA100 也是取告警那一刻的读数）。

## 12. 注入痕迹清洗

注入工具本身也会留下观测数据，必须在导出时删掉，否则 agent 不用推理就能"看到答案"。例如 flagd 的链路里直接写着 `feature_flag.key=paymentFailure`、`feature_flag.result.variant=50%`。`rca_pipeline/scrub.py` 的规则：

| 数据 | 删除的内容 |
|---|---|
| 链路 | flagd 自身的 span；其他服务调用 flagd 的 span；所有 key 含 `feature_flag` 的属性；名为 `feature_flag.*` 的 span 事件 |
| 指标 | flagd 的全部指标（含其容器和部署的资源指标）；`feature_flag.*` 指标；调用 flagd 的客户端指标；chaos-mesh、rca-chaos（压测 pod、流量 pod）命名空间的全部指标（执行注入的 chaos-daemon 会在目标节点上出现 CPU 尖峰，暴露注入的位置和时刻） |
| 日志 | flagd / flagd-ui 的日志、chaos-mesh 和 rca-chaos 命名空间的日志；所有 key 含 `feature_flag` 的属性；属性里点名开关的日志（如 shipping 的 `shipping.feature_flag.evaluated`）整条删除 |
| K8s 事件 | Chaos Mesh 对象（PodChaos 等）相关的事件；rca-chaos 命名空间的事件（压测 pod 的调度事件会暴露它钉在哪台节点上） |
| 文字 | 服务自己点名开关的文字：报错里删去这几个字（`Error: Product Catalog Fail Feature Flag Enabled` → `Error: Product Catalog Fail`），纯"宣布开关已打开"的日志整条删除 |

拓扑里仍保留 flagd 的 pod 和部署（K8s 清单），但没有任何遥测，也没有调用关系。清洗后的数据里不再出现任何 `flag` / `flagd` 字样。需要排查时可以用 `export_window.py --no-scrub` 导出原始数据。

## 13. 描述式题面与多根因答案

双故障事件不出告警式题，只出 OpenRCA 式的描述题；单故障事件在告警式题之外，也出两道描述题。题目由 `rca_pipeline/questions.py` 生成，措辞是我们自己写的，只仿照 OpenRCA / AIOps2025 公开的题面格式。

**题目目录**：数据文件同第 2–7 节（硬链接到事件的导出数据），外加 `task.json`；没有 `alerts.parquet`。

**`task.json`（`question_type: "described"`）**

| 字段 | 内容 |
|---|---|
| `style` | `openrca`：给时间范围和故障个数，问其中几项；`aiops2025`：只给异常时间段，请推断原因（`asked` 固定为 component + reason） |
| `n_faults` | 题目里写明的故障个数（1 或 2） |
| `asked` | 问哪几项：`time`（发生时间）、`component`（根因组件）、`reason`（原因）的组合，对应 OpenRCA 的 7 种问法 |
| `time_range` | 题目给出的时间范围 `{start, end, start_ms, end_ms}`：起点在第一个故障前随机 2–12 分钟，终点在最后一个故障结束后随机 1–5 分钟，都取整分钟，并且落在导出数据之内，避免"范围起点就是故障起点"这种送分规律 |
| `prompt_text` | 题目原文（英文，时间带 UTC），例如 "Within the time range of October 23, 2026, from 16:05 to 16:34 UTC, two failures were detected in the system. ... Give one answer per failure." |
| `data_window`、`available_modalities`、`time_note` | 同第 9 节（没有 alerts） |

每个双故障事件出 2 道题：问全部三项的一道，加上随机抽的另一种问法。每个合格的单故障事件也出 2 道：一道 OpenRCA 式（7 种问法随机抽一种），一道 AIOps2025 式。没有触发任何告警的单故障事件，因此也有题。

**标准答案 `answer_key/<case_id>.gt.json`（`schema_version: "rca-agent-gt-v2"`）**

| 字段 | 内容 |
|---|---|
| `question` | 题目（`style`、`asked`、`range_ms`、`text`） |
| `n_faults` | 根因个数 |
| `root_causes` | 按发生先后排列的列表。每项含 `order`、`root_cause_entities`、`fault_type`、`fault_time`（注入起止 + 观察到的异常起点）、`expected_conclusion`、`reasoning.steps`（从根因到用户入口：cause / propagation / impact，带检查点）、`propagation`、`key_evidence`、`difficulty`（`hops_root_to_entry` 等） |
| `answer_formats.openrca` | 每个根因一项：`root cause occurrence datetime`（注入开始时间）、`root cause component`、`root cause reason`（故障类型 l3，同义词见 `fault_type.synonyms`） |
| `answer_formats.rca100` | 各根因的 RCA100 类型和实体 |
| `difficulty` | `n_faults`、`mode`（`sequential` / `overlap`）、各根因的跳数、是否跨层、需要的数据种类 |
| `forensics` | 每个故障的注入器和参数，**任何情况下都不能放进训练 prompt** |

impact 一步取"让顾客看到这个故障"的入口 KPI：单故障和第一个故障取 G3 找到的那个，第二个故障取 G10 找到的那个（只属于它的变化）。

**双故障事件的注入记录和质检报告**：注入记录 `injections/<event_id>.json` 多出 `faults`（每个故障各自的参数、apply / revert 时间、根因）、`mode`、`delay_s`（同时发生：两次开始之间的秒数；先后发生：第一个结束到第二个开始的秒数）；顶层的 `t_start_ms` / `t_end_ms` / `window` 覆盖两个故障。质检报告的 `roots` 是每个故障自己的 G1–G5，`gates` 是整个事件的 G6–G8、G10、G9；`failed` / `uncertain` 里，单个故障的检查写成 `1:G3`、`2:G1`。清单 `manifest.jsonl` 里，这类题的 `fault` 是 `故障A+故障B`，`faults`、`root_cause`、`root_cause_level`、`fault_type_l1` / `l3`、`duration_s`、`hops_root_to_entry` 是按发生先后排列的列表，另有 `mode`、`asked`，`n_faults` 为 2。
