"""Small helpers for talking to the kind cluster from the VM: kubectl, Prometheus and flagd (via the API server
proxy, so no port-forward is needed), and pod health."""
import datetime
import json
import subprocess
import time
import urllib.parse

NS = "otel-demo"


def now_ms():
    return int(time.time() * 1000)


def iso(ms):
    return datetime.datetime.fromtimestamp(ms / 1000, datetime.timezone.utc).isoformat(timespec="milliseconds")


def kubectl(*args, stdin=None, check=True):
    r = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


def _proxy(service, port, path):
    return f"/api/v1/namespaces/{NS}/services/{service}:{port}/proxy{path}"


def prom(expr):
    """Instant PromQL query -> list of (labels, value)."""
    out = kubectl("get", "--raw", _proxy("prometheus", 9090, "/api/v1/query?" + urllib.parse.urlencode({"query": expr})))
    return [(r["metric"], float(r["value"][1])) for r in json.loads(out)["data"]["result"]]


def entry_error_rate(window="5m"):
    """Share of frontend-proxy server spans with error status over the last `window` (None if no traffic)."""
    sel = 'service_name="frontend-proxy",span_kind="SPAN_KIND_SERVER"'
    rows = prom(f"sum by (status_code) (rate(traces_span_metrics_calls_total{{{sel}}}[{window}]))")
    total = sum(v for _, v in rows)
    err = sum(v for m, v in rows if m.get("status_code") == "STATUS_CODE_ERROR")
    return err / total if total else None


def entry_error_window(seconds):
    """Max and mean of the entry error rate (2-minute rate: span metrics are scraped about once a minute) over the
    last `seconds` in 30 s steps: close to the test G7 applies
    to a case's baseline, so an injection never starts on a baseline G7 would reject."""
    sel = 'service_name="frontend-proxy",span_kind="SPAN_KIND_SERVER"'
    ratio = (f'(sum(rate(traces_span_metrics_calls_total{{{sel},status_code="STATUS_CODE_ERROR"}}[2m])) or vector(0))'
             f' / sum(rate(traces_span_metrics_calls_total{{{sel}}}[2m]))')
    out = []
    for agg in ("max_over_time", "avg_over_time"):
        rows = prom(f"{agg}(({ratio})[{int(seconds)}s:30s])")
        out.append(rows[0][1] if rows else None)
    return tuple(out)


def ofrep_all(context=None):
    """Evaluate every flag in flagd (with an optional targeting context) -> {flag: (value, variant)}."""
    out = kubectl("create", "--raw", _proxy("flagd", 8016, "/ofrep/v1/evaluate/flags"), "-f", "-",
                  stdin=json.dumps({"context": context or {}}))
    return {f["key"]: (f.get("value"), f.get("variant")) for f in json.loads(out)["flags"]}


def ts_ms(s):
    """ISO time from the K8s API (always UTC, "Z" suffix) -> epoch ms."""
    return int(datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000) if s else None


def pod_health(ns=NS):
    """Per pod: ready flag, restart count and the latest container start time (epoch ms)."""
    pods = json.loads(kubectl("-n", ns, "get", "pods", "-o", "json"))["items"]
    out = {}
    for p in pods:
        cs = p.get("status", {}).get("containerStatuses", [])
        starts = [ts_ms(c.get("state", {}).get("running", {}).get("startedAt")) for c in cs]
        out[p["metadata"]["name"]] = {
            "phase": p.get("status", {}).get("phase"),
            "ready": bool(cs) and all(c.get("ready") for c in cs),
            "restarts": sum(int(c.get("restartCount", 0)) for c in cs),
            "last_start_ms": max((s for s in starts if s), default=None),
            "node": p.get("spec", {}).get("nodeName"),
        }
    return out
