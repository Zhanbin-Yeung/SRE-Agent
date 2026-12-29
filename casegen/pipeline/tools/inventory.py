"""Summarize what the recorder captured in the last N minutes (metric names/types/labels, span/log/k8s counts).

    ~/casegen/venv/bin/python tools/inventory.py [minutes=10]
"""
import collections
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from rca_pipeline.recorder import attrs, iter_window  # noqa: E402

minutes = int(sys.argv[1]) if len(sys.argv) > 1 else 10
end = int(time.time() * 1000)
start = end - minutes * 60_000

print(f"=== metrics (last {minutes} min) ===")
mstat = {}
for b in iter_window("metrics", start, end):
    for rm in b.get("resourceMetrics", []):
        rattr = attrs(rm.get("resource", {}).get("attributes"))
        src = rattr.get("service.name") or ("k8s.node" if "k8s.node.name" in rattr else "?")
        for sm in rm.get("scopeMetrics", []):
            scope = sm.get("scope", {}).get("name", "")
            for m in sm.get("metrics", []):
                kind = next(k for k in ("gauge", "sum", "histogram", "exponentialHistogram", "summary") if k in m)
                st = mstat.setdefault(m["name"], {"kind": kind, "unit": m.get("unit", ""), "n": 0, "scope": scope,
                                                  "src": collections.Counter(), "rkeys": set(), "dkeys": set()})
                dps = m[kind].get("dataPoints", [])
                st["n"] += len(dps)
                st["src"][src] += len(dps)
                st["rkeys"].update(rattr)
                for dp in dps[:3]:
                    st["dkeys"].update(attrs(dp.get("attributes")))
by_scope = collections.defaultdict(list)
for name, st in mstat.items():
    by_scope[st["scope"].split("/")[-1] or "?"].append(name)
for scope in sorted(by_scope):
    names = sorted(by_scope[scope])
    print(f"-- scope {scope}: {len(names)} metrics")
    for n in names[:60]:
        st = mstat[n]
        print(f"   {n:55} {st['kind']:9} {st['unit']:8} pts={st['n']:6} dp_keys={sorted(st['dkeys'])[:6]} src={dict(st['src'].most_common(2))}")

print(f"\n=== traces ===")
spans, svc, kinds, status = 0, collections.Counter(), collections.Counter(), collections.Counter()
rkeys, akeys = collections.Counter(), collections.Counter()
for b in iter_window("traces", start, end):
    for rs in b.get("resourceSpans", []):
        ra = attrs(rs.get("resource", {}).get("attributes"))
        rkeys.update(ra.keys())
        for ss in rs.get("scopeSpans", []):
            for s in ss.get("spans", []):
                if not (start * 1_000_000 <= int(s["startTimeUnixNano"]) < end * 1_000_000):
                    continue
                spans += 1
                svc[ra.get("service.name")] += 1
                kinds[s.get("kind")] += 1
                status[s.get("status", {}).get("code", 0)] += 1
                akeys.update(attrs(s.get("attributes")).keys())
print(f"spans={spans}  per service={dict(svc.most_common())}")
print(f"kinds={dict(kinds)}  status codes={dict(status)}")
print(f"resource keys={[k for k, _ in rkeys.most_common(25)]}")
print(f"top span attribute keys={[k for k, _ in akeys.most_common(25)]}")

print("\n=== node identity of host/kubelet metrics (latest value per node) ===")
latest = collections.defaultdict(dict)
for b in iter_window("metrics", end - 120_000, end):
    for rm in b.get("resourceMetrics", []):
        ra = attrs(rm.get("resource", {}).get("attributes"))
        for sm in rm.get("scopeMetrics", []):
            for m in sm.get("metrics", []):
                if m["name"] in ("system.cpu.time", "k8s.node.cpu.usage", "k8s.node.memory.working_set"):
                    kind = next(k for k in ("gauge", "sum") if k in m)
                    tot = sum(float(dp.get("asDouble", dp.get("asInt", 0))) for dp in m[kind]["dataPoints"])
                    latest[m["name"]][ra.get("k8s.node.name")] = round(tot, 2)
for name, per_node in latest.items():
    print(f"  {name:30} {per_node}")

print(f"\n=== logs ===")
logs, lsvc, sev, body = 0, collections.Counter(), collections.Counter(), collections.Counter()
for b in iter_window("logs", start, end):
    for rl in b.get("resourceLogs", []):
        ra = attrs(rl.get("resource", {}).get("attributes"))
        for sl in rl.get("scopeLogs", []):
            for r in sl.get("logRecords", []):
                logs += 1
                lsvc[ra.get("service.name")] += 1
                sev[r.get("severityText") or r.get("severityNumber")] += 1
                body[next(iter(r.get("body") or {}), "empty")] += 1
print(f"records={logs}  per service={dict(lsvc.most_common())}")
print(f"severity={dict(sev.most_common(8))}  body types={dict(body)}")
