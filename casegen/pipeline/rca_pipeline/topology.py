"""Build the topology of a window: entities (services, operations, pods, nodes, deployments) and their relations.

Deployment structure comes from the recorder's K8s object snapshots; service-to-service calls come from spans
(a server/consumer span whose parent span belongs to another service). Entity ids are stable and readable:
service:<name>, operation:<service>::<span name>, pod:<ns>/<name>, node:<name>, deployment:<ns>/<name>.
"""
import collections
import re

import orjson


def service_id(name):
    return f"service:{name}"


def operation_id(service, span_name):
    return f"operation:{service}::{span_name}"


def pod_id(ns, name):
    return f"pod:{ns}/{name}"


def node_id(name):
    return f"node:{name}"


def deployment_id(ns, name):
    return f"deployment:{ns}/{name}"


def _latest(records, kind, start_ms, end_ms):
    """Latest pulled snapshot per object uid; pods seen at any time in the window are all kept (replacements)."""
    objs, seen = {}, {}
    for t, k, mode, o in records:
        if k != kind or mode != "pull" or t > end_ms:
            continue
        uid = o.get("metadata", {}).get("uid")
        if not uid:
            continue
        if uid not in objs or t >= objs[uid][0]:
            objs[uid] = (t, o)
        if t >= start_ms:
            seen.setdefault(uid, [t, t])[1] = t
    return {uid: (o, seen.get(uid)) for uid, (t, o) in objs.items()}


def build(records, spans, start_ms, end_ms, namespaces=("otel-demo",)):
    entities, edges = {}, []

    def add(eid, etype, name, **props):
        entities.setdefault(eid, {"id": eid, "type": etype, "name": name, "props": props})

    for o, _ in _latest(records, "Node", start_ms, end_ms).values():
        md, st = o["metadata"], o.get("status", {})
        ip = next((a["address"] for a in st.get("addresses", []) if a.get("type") == "InternalIP"), None)
        add(node_id(md["name"]), "node", md["name"], role=md.get("labels", {}).get("rca/role"), ip=ip,
            allocatable_cpu=st.get("allocatable", {}).get("cpu"), allocatable_memory=st.get("allocatable", {}).get("memory"))

    rs_owner = {}
    for o, _ in _latest(records, "ReplicaSet", start_ms, end_ms).values():
        md = o["metadata"]
        dep = next((r["name"] for r in md.get("ownerReferences", []) if r.get("kind") == "Deployment"), None)
        if dep:
            rs_owner[(md.get("namespace"), md["name"])] = dep

    for o, _ in _latest(records, "Deployment", start_ms, end_ms).values():
        md = o["metadata"]
        if md.get("namespace") in namespaces:
            add(deployment_id(md["namespace"], md["name"]), "deployment", md["name"], namespace=md["namespace"],
                replicas=o.get("spec", {}).get("replicas"))

    pod_service = {}
    for o, seen in _latest(records, "Pod", start_ms, end_ms).values():
        md, spec = o["metadata"], o.get("spec", {})
        ns = md.get("namespace")
        if ns not in namespaces or seen is None:
            continue
        rs = next((r["name"] for r in md.get("ownerReferences", []) if r.get("kind") == "ReplicaSet"), None)
        dep = rs_owner.get((ns, rs))
        app = md.get("labels", {}).get("app.kubernetes.io/name")
        pid = pod_id(ns, md["name"])
        cs = o.get("status", {}).get("containerStatuses", [])
        last_term = sorted({c.get("lastState", {}).get("terminated", {}).get("reason") for c in cs} - {None})
        add(pid, "pod", md["name"], namespace=ns, node=spec.get("nodeName"), app=app, deployment=dep,
            phase=o.get("status", {}).get("phase"), first_seen_ms=seen[0], last_seen_ms=seen[1],
            restarts=sum(int(c.get("restartCount", 0)) for c in cs),
            last_termination_reasons=last_term)            # e.g. ["OOMKilled"]; OOM kills are not K8s Events
        if spec.get("nodeName"):
            edges.append({"src": node_id(spec["nodeName"]), "dst": pid, "relation": "hosts"})
        if dep:
            edges.append({"src": deployment_id(ns, dep), "dst": pid, "relation": "manages"})
        pod_service[md["name"]] = app

    deployments = {e["name"] for e in entities.values() if e["type"] == "deployment"}

    # Services and operations from spans; calls from cross-service parent/child span pairs, plus calls to
    # uninstrumented datastores / brokers (they emit no spans) recognised from client/producer span attributes.
    svc = spans.column("service").to_pylist()
    sid = spans.column("span_id").to_pylist()
    psid = spans.column("parent_span_id").to_pylist()
    kind = spans.column("kind").to_pylist()
    name = spans.column("span_name").to_pylist()
    status = spans.column("status_code").to_pylist()
    pods = spans.column("pod").to_pylist()
    attrs_col = spans.column("attributes").to_pylist()
    owner = dict(zip(sid, svc))
    has_child = set(psid)
    calls = collections.Counter()
    errors = collections.Counter()
    ops = collections.Counter()
    svc_pods = collections.defaultdict(set)
    for s, i, p, k, n, st, pod, a in zip(svc, sid, psid, kind, name, status, pods, attrs_col):
        if s is None:
            continue
        if pod:
            svc_pods[s].add(pod)
        if k in (2, 5):                       # server / consumer span = an operation of this service
            ops[(s, n)] += 1
            caller = owner.get(p)
            if caller and caller != s:
                calls[(caller, s)] += 1
                errors[(caller, s)] += st == 2
            if k == 5:                        # consumers are linked to the producer only through the broker
                target = _datastore(n, orjson.loads(a) if a else {}, deployments)
                if target and target != s:
                    calls[(s, target)] += 1
                    errors[(s, target)] += st == 2
        elif k in (3, 4) and i not in has_child:   # client / producer span leaving the instrumented services
            target = _datastore(n, orjson.loads(a) if a else {}, deployments)
            if target and target != s:
                calls[(s, target)] += 1
                errors[(s, target)] += st == 2
    for s in sorted(set(x for x in svc if x) | {b for _, b in calls}):
        add(service_id(s), "service", s)
    for (s, n), cnt in ops.items():
        oid = operation_id(s, n)
        add(oid, "operation", f"{s}::{n}", service=s, span_name=n)
        edges.append({"src": service_id(s), "dst": oid, "relation": "contains", "spans": cnt})
    for (a, b), cnt in sorted(calls.items()):
        edges.append({"src": service_id(a), "dst": service_id(b), "relation": "calls", "spans": cnt,
                      "error_spans": errors[(a, b)]})
    for s, ps in svc_pods.items():
        deps = {entities.get(pod_id(namespaces[0], p), {}).get("props", {}).get("deployment") for p in ps}
        for d in sorted(x for x in deps if x):
            edges.append({"src": service_id(s), "dst": deployment_id(namespaces[0], d), "relation": "runs_as"})

    counts = collections.Counter(e["type"] for e in entities.values())
    rel = collections.Counter(e["relation"] for e in edges)
    return {"window": {"start_ms": start_ms, "end_ms": end_ms}, "entities": sorted(entities.values(), key=lambda e: e["id"]),
            "edges": edges, "stats": {"entities_by_type": dict(counts), "edges_by_relation": dict(rel)}}


def _norm(x):
    return re.sub(r":\d+$", "", str(x)).strip().lower().replace("_", "-")


def _datastore(span_name, a, deployments):
    """Name of the datastore / broker deployment a leaf client or producer span talks to, if recognisable."""
    if "messaging.destination.name" in a or a.get("messaging.system"):
        cand = [a.get("messaging.system") or "kafka", a.get("server.address")]
    elif any(k.startswith("db.") for k in a):
        host = re.search(r"Host=([^;]+)", str(a.get("db.npgsql.data_source", "")))
        cand = [a.get("server.address"), host and host[1], a.get("db.namespace"), span_name]
    else:
        return None
    for c in cand:
        if c and _norm(c) in deployments:
            return _norm(c)
    return None
