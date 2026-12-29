"""Remove traces of the injection machinery from the data an agent will see.

flagd (the feature-flag service the injector drives) is part of our tooling, not of the system under test. Its own
spans carry feature_flag.key / feature_flag.result.variant, so a fault such as "paymentFailure = 50%" could be read
straight off the data. RCA100 t001 has no flagd spans at all. So we drop flagd's spans, metrics and logs, the
calls other services make to it, and every attribute whose key names a feature flag. Text in which a service names
a flag itself is cut ("... Feature Flag Enabled") or, for pure announcement log lines, dropped. Chaos Mesh objects
are dropped from the K8s events, and the chaos-mesh namespace from logs and metrics (a chaos-daemon CPU spike would
point at the target node and the injection time).
"""
import re

import orjson
import pyarrow as pa
import pyarrow.compute as pc

FLAG_KEY = re.compile(r"feature[_.]?flag", re.I)
# OTel Demo 3.1.0 flag names (src/flagd/demo.flagd.json). Some services also name the flag in their own messages,
# e.g. "Error: Product Catalog Fail Feature Flag Enabled" (product-catalog, the error returned to callers) or
# "Warning: FeatureFlag 'kafkaQueueProblems' is activated, overloading queue now." (checkout).
FLAG_NAMES = ["adFailure", "adHighCpu", "adManualGc", "aiRunawayAgent", "aiSlowResponse", "cartFailure",
              "emailMemoryLeak", "emitRawPii", "failedReadinessProbe", "imageSlowLoad", "intlShippingSlowdown",
              "kafkaQueueProblems", "loadGeneratorFloodHomepage", "paymentFailure", "paymentUnreachable",
              "productCatalogFailure", "productCatalogLockContention", "recommendationCacheFailure"]
# Cut from text, keeping the rest of the message ("Error: Product Catalog Fail" is real evidence).
_REDACT = r"(?i)\s*feature ?flag enabled"
# Anything still naming a flag after the cut: log lines are dropped, span text has the words removed.
_MENTION = r"(?i)feature[ _.-]?flag|" + "|".join(FLAG_NAMES)
HIDDEN_SERVICES = ["flagd", "flagd-ui"]
HIDDEN_NAMESPACES = ["chaos-mesh", "rca-chaos"]   # rca-chaos: our stress pods (faults.py)
CHAOS_KINDS = ["PodChaos", "NetworkChaos", "StressChaos", "IOChaos", "DNSChaos", "HTTPChaos", "JVMChaos", "TimeChaos",
               "KernelChaos", "Schedule", "Workflow", "WorkflowNode", "PodNetworkChaos", "PodIOChaos", "PodHttpChaos"]
_CALLS_FLAGD = r'"server\.address":"flagd"|"rpc\.service":"flagd\.|"peer\.service":"flagd"|"span\.name":"flagd\.'


def _strip(x):
    if isinstance(x, dict):
        return {k: _strip(v) for k, v in x.items() if not FLAG_KEY.search(k)}
    if isinstance(x, list):   # also drops span events such as {"name": "feature_flag.evaluation", ...}
        return [_strip(v) for v in x if not (isinstance(v, dict) and FLAG_KEY.search(str(v.get("name", ""))))]
    return x


def _strip_json_column(table, name):
    col = table.column(name)
    if not pc.any(pc.match_substring_regex(col, FLAG_KEY.pattern, ignore_case=True)).as_py():
        return table, 0
    vals, changed = [], 0
    for s in col.to_pylist():
        if s and FLAG_KEY.search(s):
            d = _strip(orjson.loads(s))
            s = orjson.dumps(d, option=orjson.OPT_SORT_KEYS).decode() if d else ""
            changed += 1
        vals.append(s)
    return table.set_column(table.schema.get_field_index(name), name, pa.array(vals, pa.string())), changed


def _drop(table, mask):
    mask = pc.fill_null(mask, False)
    return table.filter(pc.invert(mask)), pc.sum(mask).as_py() or 0


def _redact(t, name, pattern=None):
    col = pc.replace_substring_regex(t.column(name), _REDACT, "")
    if pattern:
        col = pc.replace_substring_regex(col, pattern, "")
    return t.set_column(t.schema.get_field_index(name), name, col)


def spans(t):
    if t.num_rows == 0:
        return t, {}
    mask = pc.or_kleene(pc.is_in(t.column("service"), pa.array(HIDDEN_SERVICES)),
                  pc.or_kleene(pc.starts_with(t.column("span_name"), "flagd."),
                         pc.match_substring_regex(t.column("attributes"), _CALLS_FLAGD)))
    t, dropped = _drop(t, mask)
    t, a = _strip_json_column(t, "attributes")
    t, e = _strip_json_column(t, "events")
    for c in ("status_message", "events", "attributes"):   # after the key strip: error text is copied into attributes
        t = _redact(t, c, _MENTION)
    return t, {"spans_dropped": dropped, "spans_attrs_stripped": a + e}


def logs(t):
    if t.num_rows == 0:
        return t, {}
    mask = pc.or_kleene(pc.is_in(t.column("service"), pa.array(HIDDEN_SERVICES)),
                  pc.is_in(t.column("namespace"), pa.array(HIDDEN_NAMESPACES)))
    t, dropped = _drop(t, mask)
    t = _redact(t, "body")
    t, announced = _drop(t, pc.match_substring_regex(t.column("body"), _MENTION))
    t, a = _strip_json_column(t, "attributes")
    # e.g. shipping logs an event named "shipping.feature_flag.evaluated" whose body is empty
    t, evaluated = _drop(t, pc.match_substring_regex(t.column("attributes"), _MENTION))
    announced += evaluated
    return t, {"logs_dropped": dropped + announced, "logs_attrs_stripped": a}


def metrics_raw(t):
    if t.num_rows == 0:
        return t, {}
    mask = pc.or_kleene(pc.or_kleene(pc.or_kleene(pc.is_in(t.column("service"), pa.array(HIDDEN_SERVICES)),
                                     pc.is_in(t.column("namespace"), pa.array(HIDDEN_NAMESPACES))),  # chaos-daemon CPU
                         pc.match_substring_regex(t.column("pod"), r"^flagd-")),   # flagd's container metrics
                  pc.or_kleene(pc.match_substring_regex(t.column("metric"), FLAG_KEY.pattern, ignore_case=True),
                         pc.or_kleene(pc.match_substring_regex(t.column("attributes"), _CALLS_FLAGD + r'|"service\.name":"flagd"'),
                                      pc.match_substring_regex(t.column("resource"), r'"k8s\.(deployment|replicaset)\.name":"flagd'))))
    t, dropped = _drop(t, mask)
    t, a = _strip_json_column(t, "attributes")
    t = _redact(t, "attributes", _MENTION)   # e.g. span metrics keep the exception text as a dimension
    return t, {"metric_points_dropped": dropped, "metric_attrs_stripped": a}


def events(t):
    if t.num_rows == 0:
        return t, {}
    mask = pc.or_kleene(pc.or_kleene(pc.is_in(t.column("object_kind"), pa.array(CHAOS_KINDS)),
                                     pc.is_in(t.column("namespace"), pa.array(HIDDEN_NAMESPACES))),
                  pc.or_kleene(pc.match_substring_regex(t.column("source"), "chaos", ignore_case=True),
                         pc.match_substring_regex(t.column("message"), "chaos-mesh|chaos mesh", ignore_case=True)))
    t, dropped = _drop(t, mask)
    return t, {"events_dropped": dropped}
