"""The tool schemas the model sees (OpenAI function format). Kept free of imports so that code outside the agent's
environment (the likelihood scorer in the vLLM environment) can read them."""

SQL_SCHEMA = ("metrics(ts_ms BIGINT, entity_type, entity_id, entity_name, metric, labels, value DOUBLE); "
              "traces(trace_id, span_id, parent_span_id, service, span_name, kind INTEGER [2 = server, 3 = client], "
              "peer_service, start_ns BIGINT, duration_ns BIGINT, status_code INTEGER [2 = error], status_message, pod, "
              "node, namespace, attributes JSON text, events JSON text); "
              "logs(time_ns BIGINT, service, pod, node, namespace, level, severity_text, body); "
              "events(time_ms BIGINT, first_time_ms BIGINT, type, reason, object_kind, object_name, namespace, node, "
              "message, count, source) [K8s events; empty when the dataset has none]")
SQL_EXAMPLE = ("SELECT pod, count(*) AS errors, min(start_ns) AS first_ns FROM traces WHERE status_code = 2 "
               "GROUP BY pod ORDER BY errors DESC")

_TIME = {"type": "string", "description": "ISO 8601 time, e.g. 2025-06-05T20:10:00Z (no zone means UTC). "
                                          "Defaults to the question window."}
TOOL_SCHEMAS = [
    {"name": "get_topology",
     "description": "One entity's neighbours: for a service its callers and callees with span and error counts and "
                    "its pods and their nodes; for a pod its service, node and the other pods on that node, and where "
                    "the cluster inventory is recorded its phase, restarts and why its last container ended (e.g. "
                    "OOMKilled); for a node its pods. The map of the whole system is in the case overview with the "
                    "question.",
     "parameters": {"type": "object", "required": ["entity"], "properties": {
         "entity": {"type": "string", "description": "Entity ID (type:name) or bare name, as the case overview lists it"}}}},
    {"name": "scan_anomalies",
     "description": "List metric series that moved away from their baseline (the 30 minutes before the window), "
                    "ranked by how far they moved, with when the change began. Also reports gaps in the data. "
                    "Says where things changed, not why.",
     "parameters": {"type": "object", "properties": {
         "start": _TIME, "end": _TIME,
         "entity_type": {"type": "string", "description": "Optional filter, e.g. service, pod or node"},
         "limit": {"type": "integer", "description": "Rows per page, default 20"},
         "offset": {"type": "integer", "description": "Rows to skip, default 0"}}}},
    {"name": "query_metrics",
     "description": "Metrics of one entity or of several to compare (e.g. the pods of a service): which metrics "
                    "changed from the baseline and when, and the values of the rest. With metrics=[...] (up to 3) "
                    "also their values over time, from 10 minutes before the window.",
     "parameters": {"type": "object", "required": ["entity"], "properties": {
         "entity": {"anyOf": [{"type": "string"}, {"type": "array", "items": {"type": "string"}}],
                    "description": "Entity ID or name, or a list of up to 5"},
         "metrics": {"type": "array", "items": {"type": "string"}, "description": "Optional metric names (up to 3)"},
         "start": _TIME, "end": _TIME,
         "step": {"type": "string", "enum": ["1m", "5m"], "description": "Time-series resolution (default: automatic)"}}}},
    {"name": "search_logs",
     "description": "Search logs. Default mode 'patterns' groups lines into templates with counts in the window and in "
                    "the baseline, lines per pod, and first/last time seen, largest increases first; mode 'raw' "
                    "returns lines page by page.",
     "parameters": {"type": "object", "properties": {
         "service": {"type": "string"}, "pod": {"type": "string"},
         "keyword": {"type": "string", "description": "Case-insensitive substring"},
         "level": {"type": "string", "description": "e.g. 'error' or 'warn,error': the dataset's "
                                                     "own labels, which some datasets leave unset on error lines"},
         "start": _TIME, "end": _TIME,
         "mode": {"type": "string", "enum": ["patterns", "raw"]},
         "limit": {"type": "integer"}, "offset": {"type": "integer"}}}},
    {"name": "search_events",
     "description": "Kubernetes events (restarts, kills, OOM kills, failed probes, back-offs, scheduling, node "
                    "problems) in the window vs the baseline, grouped by reason and object, warnings first. Some "
                    "datasets record none.",
     "parameters": {"type": "object", "properties": {
         "object": {"type": "string", "description": "Optional: part of a pod, node or deployment name"},
         "reason": {"type": "string", "description": "Optional: e.g. BackOff, Killing, Unhealthy"},
         "type": {"type": "string", "enum": ["Normal", "Warning"]},
         "start": _TIME, "end": _TIME, "limit": {"type": "integer"}, "offset": {"type": "integer"}}}},
    {"name": "query_traces",
     "description": "Summarise spans per route (caller -> callee) and span name: calls per minute, error rate and "
                    "p50/p95 latency in the window vs the baseline, which pods the errors come from and which pods "
                    "answered those calls, when each "
                    "route's first abnormal span ended; routes that stopped being called; error messages (the span's "
                    "status message, or the exception it recorded) and example trace ids.",
     "parameters": {"type": "object", "properties": {
         "service": {"type": "string", "description": "Optional: only spans of this service or calling it"},
         "start": _TIME, "end": _TIME, "limit": {"type": "integer", "description": "Rows per page, default 12"},
         "offset": {"type": "integer", "description": "Rows to skip, default 0"}}}},
    {"name": "get_trace",
     "description": "One trace as a call tree with each span's timing and errors (status message, or the exception it "
                    "recorded).",
     "parameters": {"type": "object", "required": ["trace_id"], "properties": {"trace_id": {"type": "string"}}}},
    {"name": "describe_metrics",
     "description": "What a metric means: one metric's meaning, unit and caveats, or a table of the metrics of "
                    "one entity type. The metric names are in the case overview with the question.",
     "parameters": {"type": "object", "properties": {"entity_type": {"type": "string"}, "metric": {"type": "string"}}}},
    {"name": "query_sql",
     "description": "Read-only SQL (DuckDB) over this case's tables, at most 100 rows back. For questions the other "
                    "tools cannot answer. Tables: " + SQL_SCHEMA + ". Times are UTC epoch (ms for metrics, ns for spans "
                    "and logs); every table also has time_utc, the same time as a UTC timestamp, so it can be "
                    "compared with text: time_utc BETWEEN '2025-06-05 20:10' AND '2025-06-05 20:20'. Example: " + SQL_EXAMPLE,
     "parameters": {"type": "object", "required": ["sql"], "properties": {"sql": {"type": "string"}}}},
    {"name": "submit_answer",
     "description": "Submit the diagnosis and end the investigation.",
     "parameters": {"type": "object", "required": ["root_causes"], "properties": {
         "root_causes": {
             "type": "array", "minItems": 1,
             "description": "One entry per failure: one, unless the question says there were several",
             "items": {"type": "object", "required": ["component", "reason"], "properties": {
                 "component": {"type": "string", "description": "Root-cause entity as a plain name (its ID "
                                                                "without type and namespace; exactly one of the "
                                                                "candidate components when the question lists them): "
                                                                "the service, one pod of several, or a node whose own "
                                                                "resources fail"},
                 "reason": {"type": "string", "description": "The fault type, about 15 words: what failed and how "
                                                             "(exactly one of the candidate reasons when the "
                                                             "question lists them), then the one metric or log "
                                                             "keyword that shows it"},
                 "occurrence_time": {"type": "string", "description": "When it began (ISO 8601), if asked"}}}},
         "evidence": {"type": "array", "items": {"type": "string"},
                      "description": "Short quotes of what the tools showed that support the diagnosis"},
         "explanation": {"type": "string", "description": "How the evidence leads to the root cause(s)"},
         "reasoning_trace": {
             "type": "array", "description": "At most five key steps that led to the conclusion, not every call",
             "items": {"type": "object", "required": ["action", "observation"], "properties": {
                 "action": {"type": "string", "description": "What was queried: the tool and its target"},
                 "observation": {"type": "string", "description": "What it showed, beginning with the metric "
                                                                  "name, log keyword or span name itself, before "
                                                                  "any entity name"}}}}}}},
]


def label_schema(types):
    return {"name": "choose_fault_type",
            "description": "Map each submitted root cause, in the order submitted, to one fault type of the list.",
            "parameters": {"type": "object", "required": ["fault_types"], "properties": {
                "fault_types": {"type": "array", "items": {"type": "string", "enum": list(types)},
                                "description": "One fault type per root cause"}}}}
