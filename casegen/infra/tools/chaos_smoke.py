"""Smoke-test Chaos Mesh in the kind cluster: pod-kill, CPU stress and network delay, each verified with data.

Run on the VM (starts its own Prometheus port-forward):
    python3 chaos_smoke.py
Prints one result line per test and writes ~/casegen/experiments/chaos_smoke/<UTC timestamp>.json.
"""
import datetime
import json
import os
import subprocess
import time
import urllib.parse
import urllib.request

NS = "otel-demo"
PROM = "http://localhost:9090/api/v1/query?"


def sh(*args, stdin=None):
    return subprocess.run(args, input=stdin, capture_output=True, text=True, check=True).stdout


def apply(obj):
    sh("kubectl", "apply", "-f", "-", stdin=json.dumps(obj))


def delete(kind, name):
    sh("kubectl", "-n", NS, "delete", kind, name, "--ignore-not-found", "--wait=true")


def chaos(kind, name, spec):
    return {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": kind, "metadata": {"name": name, "namespace": NS},
            "spec": {"selector": {"namespaces": [NS], "labelSelectors": spec.pop("labels")}, **spec}}


def injected(kind, name):
    st = json.loads(sh("kubectl", "-n", NS, "get", kind, name, "-o", "json")).get("status", {})
    return {c["type"]: c["status"] for c in st.get("conditions", [])}


def prom(expr):
    res = json.load(urllib.request.urlopen(PROM + urllib.parse.urlencode({"query": expr}), timeout=30))["data"]["result"]
    return float(res[0]["value"][1]) if res else None


def pod(app):
    p = json.loads(sh("kubectl", "-n", NS, "get", "pods", "-l", f"app.kubernetes.io/name={app}", "-o", "json"))["items"][0]
    return p["metadata"]["name"], p["spec"]["nodeName"]


def test_pod_kill():
    before, node = pod("ad")
    apply(chaos("PodChaos", "smoke-pod-kill", {"labels": {"app.kubernetes.io/name": "ad"}, "action": "pod-kill", "mode": "one"}))
    time.sleep(45)
    cond = injected("podchaos", "smoke-pod-kill")
    after, _ = pod("ad")
    events = sh("kubectl", "-n", NS, "get", "events", "--field-selector", f"involvedObject.name={before}", "-o", "json")
    reasons = sorted({e["reason"] for e in json.loads(events)["items"]})
    delete("podchaos", "smoke-pod-kill")
    return {"test": "pod-kill ad", "pod_before": before, "pod_after": after, "replaced": before != after,
            "events_on_old_pod": reasons, "conditions": cond}


CPU = 'sum(rate(container_cpu_usage_seconds_total{pod=~"currency-.*",container!=""}[2m]))'   # cores


def test_cpu_stress():
    base = prom(CPU)
    apply(chaos("StressChaos", "smoke-cpu", {"labels": {"app.kubernetes.io/name": "currency"}, "mode": "one",
                                            "stressors": {"cpu": {"workers": 1, "load": 90}}, "duration": "180s"}))
    time.sleep(130)   # the 2m rate window is then almost entirely inside the fault
    during = prom(CPU)
    cond = injected("stresschaos", "smoke-cpu")
    delete("stresschaos", "smoke-cpu")
    return {"test": "cpu stress currency (1 worker, 90%)", "cpu_cores_before": base, "cpu_cores_during": during,
            "conditions": cond}


_SEL = 'service_name="checkout",span_kind="SPAN_KIND_CLIENT",span_name="oteldemo.CurrencyService/Convert"'
LAT = (f'sum(rate(traces_span_metrics_duration_milliseconds_sum{{{_SEL}}}[2m])) / '
       f'sum(rate(traces_span_metrics_duration_milliseconds_count{{{_SEL}}}[2m]))')   # mean client latency, ms


def test_network_delay():
    base = prom(LAT)
    apply(chaos("NetworkChaos", "smoke-delay", {"labels": {"app.kubernetes.io/name": "currency"}, "mode": "all",
                                               "action": "delay", "delay": {"latency": "200ms", "jitter": "0ms"},
                                               "duration": "180s"}))
    time.sleep(130)
    during = prom(LAT)
    cond = injected("networkchaos", "smoke-delay")
    delete("networkchaos", "smoke-delay")
    return {"test": "network delay currency (+200ms)", "checkout_to_currency_ms_before": base,
            "checkout_to_currency_ms_during": during, "conditions": cond}


def main():
    pf = subprocess.Popen(["kubectl", "-n", NS, "port-forward", "svc/prometheus", "9090:9090"],
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    time.sleep(4)
    results = []
    try:
        for t in (test_pod_kill, test_cpu_stress, test_network_delay):
            started = datetime.datetime.now(datetime.timezone.utc).isoformat()
            r = t()
            r["started_utc"] = started
            print(json.dumps(r), flush=True)
            results.append(r)
            time.sleep(60)   # let the system recover before the next test
    finally:
        pf.terminate()
    out = os.path.expanduser(datetime.datetime.now(datetime.timezone.utc).strftime("~/casegen/experiments/chaos_smoke/%Y%m%dT%H%M%SZ.json"))
    os.makedirs(os.path.dirname(out), exist_ok=True)
    json.dump(results, open(out, "w"), indent=1)
    print("DONE", out, flush=True)


if __name__ == "__main__":
    main()
