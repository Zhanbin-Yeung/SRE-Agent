"""Step the OTel Demo load generator through user-count levels and record health at each level.

Run on the VM while `kubectl -n otel-demo port-forward deploy/load-generator 8089:8089` is active:
    python3 load_ramp.py 20,50,100,150
Writes ~/casegen/experiments/load_ramp/<UTC timestamp>/{samples.jsonl,summary.json}.
Users are only ever increased: Locust 2.44 got stuck in "spawning" when lowering the user count at runtime,
so the final level is left running; set the steady level with LOCUST_USERS and restart the load generator instead.
"""
import datetime
import json
import os
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

LOCUST = "http://localhost:8089"
CLUSTER = os.environ.get("CLUSTER_NAME", "rca")
NODES = sorted(subprocess.run(["kind", "get", "nodes", "--name", CLUSTER], capture_output=True, text=True,
                              check=True).stdout.split())
SPAWN_RATE, SETTLE_S, SAMPLES, INTERVAL_S = 5, 60, 8, 30


def get(path):
    return json.load(urllib.request.urlopen(LOCUST + path, timeout=30))


def reset_stats():
    urllib.request.urlopen(LOCUST + "/stats/reset", timeout=30).read()  # returns plain text "ok"


def swarm(users):
    body = urllib.parse.urlencode({"user_count": users, "spawn_rate": SPAWN_RATE}).encode()
    urllib.request.urlopen(urllib.request.Request(LOCUST + "/swarm", data=body), timeout=30).read()


def mib(s):
    m = re.match(r"([0-9.]+)\s*([KMG]i?B)", s)
    return float(m[1]) * {"KiB": 1 / 1024, "MiB": 1, "GiB": 1024, "KB": 1 / 1000, "MB": 1, "GB": 1000}[m[2]]


def node_stats():
    out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *NODES],
                         capture_output=True, text=True, check=True).stdout
    return {j["Name"]: {"cpu_pct": float(j["CPUPerc"].rstrip("%")), "mem_mib": round(mib(j["MemUsage"].split(" / ")[0]))}
            for j in map(json.loads, out.splitlines())}


def restarts():
    pods = json.loads(subprocess.run(["kubectl", "-n", "otel-demo", "get", "pods", "-o", "json"],
                                     capture_output=True, text=True, check=True).stdout)["items"]
    return {p["metadata"]["labels"].get("app.kubernetes.io/name", p["metadata"]["name"]):
            sum(c.get("restartCount", 0) for c in p["status"].get("containerStatuses", [])) for p in pods}


def endpoint(stats, method, name_prefix, duration):
    rows = [s for s in stats if s["method"] == method and s["name"].startswith(name_prefix)]
    n = sum(s["num_requests"] for s in rows)
    if not n:
        return None
    return {"per_min": round(n / duration * 60, 1), "failures": sum(s["num_failures"] for s in rows),
            "p50_ms": max(s["median_response_time"] for s in rows),
            "p95_ms": max(s["response_time_percentile_0.95"] for s in rows)}


def main():
    levels = [int(x) for x in sys.argv[1].split(",")]
    assert levels == sorted(levels), "levels must be increasing (see module docstring)"
    out_dir = os.path.expanduser(datetime.datetime.now(datetime.timezone.utc).strftime("~/casegen/experiments/load_ramp/%Y%m%dT%H%M%SZ"))
    os.makedirs(out_dir)
    restarts_before = restarts()
    summary = []
    with open(f"{out_dir}/samples.jsonl", "w") as f:
        for users in levels:
            swarm(users)
            time.sleep(users / SPAWN_RATE + SETTLE_S)
            reset_stats()
            t0 = time.time()
            node_samples = []
            for i in range(SAMPLES):
                time.sleep(INTERVAL_S)
                d, ns = get("/stats/requests"), node_stats()
                node_samples.append(ns)
                f.write(json.dumps({"ts_ms": int(time.time() * 1000), "users": users, "user_count": d["user_count"],
                                    "current_rps": d["total_rps"], "fail_per_s": d["total_fail_per_sec"], "nodes": ns}) + "\n")
                f.flush()
            d, dur = get("/stats/requests"), time.time() - t0
            agg = next(s for s in d["stats"] if s["name"] == "Aggregated")
            summary.append({
                "users": users, "user_count": d["user_count"], "duration_s": round(dur),
                "rps": round(agg["num_requests"] / dur, 2), "failures": agg["num_failures"],
                "p50_ms": agg["median_response_time"], "p95_ms": agg["response_time_percentile_0.95"],
                "p99_ms": agg["response_time_percentile_0.99"],
                "checkout": endpoint(d["stats"], "POST", "/api/checkout", dur),
                "add_to_cart": endpoint(d["stats"], "POST", "/api/cart", dur),
                "product_page": endpoint(d["stats"], "GET", "/api/products/", dur),
                "errors": d["errors"][:5],
                "node_cpu_pct": {n: {"mean": round(sum(s[n]["cpu_pct"] for s in node_samples) / len(node_samples), 1),
                                     "max": max(s[n]["cpu_pct"] for s in node_samples)} for n in NODES},
                "node_mem_mib_max": {n: max(s[n]["mem_mib"] for s in node_samples) for n in NODES},
            })
            print(json.dumps(summary[-1]), flush=True)
    restarts_after = restarts()
    result = {"levels": summary, "restarts_during": {k: restarts_after.get(k, 0) - v for k, v in restarts_before.items()
                                                     if restarts_after.get(k, 0) != v}}
    json.dump(result, open(f"{out_dir}/summary.json", "w"), indent=1)
    print("DONE", out_dir, flush=True)


if __name__ == "__main__":
    main()
