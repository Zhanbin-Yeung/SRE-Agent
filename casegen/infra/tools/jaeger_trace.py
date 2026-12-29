# Print the PlaceOrder request subtree of a recent checkout trace from Jaeger.
# Usage on the VM: kubectl -n otel-demo port-forward svc/jaeger 16686:16686 & python3 jaeger_trace.py
import json, urllib.request, urllib.parse, sys
import os
base = os.environ.get("JAEGER", "http://localhost:16686/jaeger/ui") + "/api/traces?"
q = {"service": "checkout", "limit": 30, "lookback": "1h"}
data = json.load(urllib.request.urlopen(base + urllib.parse.urlencode(q), timeout=30))["data"]
data = [t for t in data if any(s["operationName"].endswith("PlaceOrder") for s in t["spans"])]
data.sort(key=lambda t: -len(t["spans"]))
tr = data[0]
procs, spans = tr["processes"], {s["spanID"]: s for s in tr["spans"]}
print("checkout traces with PlaceOrder:", len(data), "| chosen trace spans:", len(tr["spans"]))
kids = {}
for s in tr["spans"]:
    parent = next((r["spanID"] for r in s.get("references", []) if r["refType"] == "CHILD_OF"), None)
    kids.setdefault(parent if parent in spans else None, []).append(s)
def is_err(s):
    return any(t["key"] in ("error", "otel.status_code") and str(t["value"]).lower() in ("true", "error") for t in s["tags"])
def show(pid, depth):
    for s in sorted(kids.get(pid, []), key=lambda s: s["startTime"]):
        svc = procs[s["processID"]]["serviceName"]
        print("  " * depth + f"[{svc}] {s['operationName']}  {s['duration'] / 1000:.1f}ms" + ("  <-- ERROR" if is_err(s) else ""))
        show(s["spanID"], depth + 1)
# Print only the top-level request subtree that contains PlaceOrder.
parent_of = {}
for pid, cs in kids.items():
    for c in cs:
        parent_of[c["spanID"]] = pid
po = next(s for s in tr["spans"] if s["operationName"].endswith("PlaceOrder") and procs[s["processID"]]["serviceName"] == "checkout")
top = po["spanID"]
while parent_of.get(top) is not None and parent_of.get(parent_of[top]) is not None:
    top = parent_of[top]
root = spans[top]
print(f"[{procs[root['processID']]['serviceName']}] {root['operationName']}  {root['duration'] / 1000:.1f}ms")
show(top, 1)
