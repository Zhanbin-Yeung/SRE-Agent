"""Fault injectors (docs/pipeline.md). A fault is built from a catalog entry (fault_catalog.yaml), a target
and an intensity value. apply() and revert() return timing records in UTC epoch ms; root() names the root-cause
entity the injection actually hit (a pod or the services on a node are only known at injection time).

  flagd        rewrite the flag file flagd watches (an emptyDir shared with flagd-ui), confirm through OFREP
  chaos-mesh   create a Chaos Mesh object from the catalog template, wait for AllInjected; delete it to revert
  scale        kubectl scale a deployment, then restore its replica count
  resources    kubectl set resources on a deployment (rolls the pod), then restore the original resources
  node-pause   docker pause a kind worker node container (the whole machine freezes); unpause to revert
  node-stress  a stress-ng pod pinned to a worker node in the hidden namespace rca-chaos (a noisy neighbour)
  patch        JSON-patch a Deployment / Service (bad command, huge requests, thread-pool env, wrong targetPort)
  schedule     a Chaos Mesh Schedule repeating a short experiment (a pod that keeps getting killed)
  traffic      extra requests to one URL from a pod in rca-chaos (a hot product)
"""
import copy
import json
import subprocess
import time
import uuid
from pathlib import Path

import yaml

from . import cluster

CATALOG = Path(__file__).resolve().parent.parent / "fault_catalog.yaml"
FLAG_FILE = "/app/data/demo.flagd.json"
CHAOS_NS = "rca-chaos"          # our own helper pods; scrubbed from the data like chaos-mesh
STRESS_IMAGE = "ghcr.io/chaos-mesh/chaos-daemon:v2.8.5"   # ships /usr/bin/stress-ng and is cached on every worker
CHAOS_KINDS = ["podchaos", "networkchaos", "stresschaos", "iochaos", "dnschaos", "httpchaos", "jvmchaos", "schedule"]


def load_catalog(path=CATALOG):
    return yaml.safe_load(Path(path).read_text())


def _wait(cond, timeout_s, what, poll_s=0.5):
    deadline = time.time() + timeout_s
    while True:
        r = cond()
        if r:
            return r
        if time.time() > deadline:
            raise RuntimeError(f"timed out after {timeout_s}s waiting for {what}")
        time.sleep(poll_s)


def _fill(obj, vars_):
    """Substitute {placeholders} in a template; a string that is exactly "{value}" keeps the value's type."""
    if isinstance(obj, dict):
        return {k: _fill(v, vars_) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_fill(v, vars_) for v in obj]
    if isinstance(obj, str):
        if obj.startswith("{") and obj.endswith("}") and obj[1:-1] in vars_:
            return vars_[obj[1:-1]]
        return obj.format(**vars_)
    return obj


def _pods_of(app):
    out = json.loads(cluster.kubectl("-n", cluster.NS, "get", "pods", "-l", f"app.kubernetes.io/name={app}", "-o", "json"))
    return [(p["metadata"]["name"], p["spec"].get("nodeName")) for p in out["items"]
            if not p["metadata"].get("deletionTimestamp")]


def _services_on(node):
    out = json.loads(cluster.kubectl("-n", cluster.NS, "get", "pods", "--field-selector", f"spec.nodeName={node}",
                                     "-o", "json"))
    return sorted({p["metadata"]["labels"].get("app.kubernetes.io/name") for p in out["items"]} - {None})


# ---------------------------------------------------------------- flagd

def pristine_flags():
    out = cluster.kubectl("-n", cluster.NS, "get", "cm", "flagd-config", "-o", r"jsonpath={.data.demo\.flagd\.json}")
    return json.loads(out)


def flag_values(doc):
    """Value each flag resolves to without targeting context: the value of its default variant."""
    return {k: f["variants"][f["defaultVariant"]] for k, f in doc["flags"].items()}


def _same(a, b):
    return isinstance(a, bool) == isinstance(b, bool) and a == b


def flags_mismatch(expected, context=None):
    cur = cluster.ofrep_all(context)
    return {k: {"expected": v, "actual": cur.get(k, (None,))[0]} for k, v in expected.items()
            if not _same(cur.get(k, (None,))[0], v)}


def _write_flags(doc, expected=None, context=None, timeout_s=30):
    data = json.dumps(doc, indent=2) + "\n"
    t0 = cluster.now_ms()
    cluster.kubectl("-n", cluster.NS, "exec", "-i", "deploy/flagd", "-c", "flagd-ui", "--",
                    "sh", "-c", f"cat > {FLAG_FILE}", stdin=data)
    t1 = cluster.now_ms()
    expected = expected or flag_values(doc)
    _wait(lambda: not flags_mismatch(expected, context), timeout_s, "flagd to load the flag file")
    return {"t_apply_ms": t0, "t_start_ms": t1, "t_confirmed_ms": cluster.now_ms()}


class Fault:
    """Common interface. Subclasses set self.root_entity / self.root_services during apply()."""

    def __init__(self, name, spec, target, value):
        self.name, self.spec, self.target, self.value = name, spec, target, value
        self.root_entity, self.root_services, self.affected = None, [], {}

    def params(self):
        return {"target": self.target, "value": self.value}

    def root(self):
        return {"entity_id": self.root_entity, "level": self.spec["level"], "services": self.root_services,
                "affected": self.affected}


class FlagdFault(Fault):
    def params(self):
        return {"flag": self.spec["flag"], "target": self.target, "value": self.value}

    def apply(self):
        doc = copy.deepcopy(pristine_flags())
        f = doc["flags"][self.spec["flag"]]
        expected, context = flag_values(doc), self.spec.get("confirm_context")
        if "targeting_on" in self.spec:     # e.g. productCatalogFailure: only one product id fails
            f["targeting"] = self.spec["targeting_on"]
            expected = {self.spec["flag"]: f["variants"]["on"]}
            variant = "targeting"
        else:
            variant = next((k for k, v in f["variants"].items() if _same(v, self.value)), None)
            if variant is None:
                variant = f"inject-{self.value}"
                f["variants"][variant] = self.value
            f["defaultVariant"] = variant
            expected = flag_values(doc)
        rec = {"variant": variant, **_write_flags(doc, expected, context)}
        self.root_services = [self.target]
        self.affected = {"pods": [f"pod:{cluster.NS}/{p}" for p, _ in _pods_of(self.target)]}
        self.root_entity = (self.affected["pods"][0] if self.spec["level"] == "pod" and self.affected["pods"]
                            else f"service:{self.target}")
        return rec

    def revert(self):
        doc = pristine_flags()
        context = self.spec.get("confirm_context")
        expected = {self.spec["flag"]: flag_values(doc)[self.spec["flag"]]} if context else None
        rec = _write_flags(doc, expected, context)
        if self.spec.get("restart_after"):
            # e.g. a memory or cache leak stays in the process after the flag is off: restart it so the next
            # injection starts from a clean baseline (the restart is a container start, so the runner then waits)
            cluster.kubectl("-n", cluster.NS, "rollout", "restart", "deploy", self.target)
            cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", self.target, "--timeout=300s", check=False)
            rec["restarted"] = self.target
        return rec


# ---------------------------------------------------------------- Chaos Mesh

class ChaosMeshFault(Fault):
    def _object(self):
        self.obj_name = f"rca-{uuid.uuid4().hex[:8]}"
        spec = _fill(copy.deepcopy(self.spec["spec"]), {"value": self.value, "target": self.target})
        spec.setdefault("selector", {"namespaces": [cluster.NS],
                                     "labelSelectors": {"app.kubernetes.io/name": self.target}})
        spec["duration"] = f"{int(self.spec.get('safety_duration_s', 1800))}s"   # ends by itself if we die
        return {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": self.spec["kind"],
                "metadata": {"name": self.obj_name, "namespace": cluster.NS}, "spec": spec}

    def _status(self):
        out = cluster.kubectl("-n", cluster.NS, "get", self.spec["kind"].lower(), self.obj_name, "-o", "json", check=False)
        return json.loads(out) if out.strip() else None

    def apply(self):
        obj = self._object()
        t0 = cluster.now_ms()
        cluster.kubectl("apply", "-f", "-", stdin=json.dumps(obj))

        def injected():
            st = (self._status() or {}).get("status", {})
            cond = {c["type"]: c["status"] for c in st.get("conditions", [])}
            return st if cond.get("AllInjected") == "True" else None
        st = _wait(injected, 90, f"{self.spec['kind']} {self.obj_name} to be injected")
        t1 = cluster.now_ms()
        recs = st.get("experiment", {}).get("containerRecords", [])
        pods = sorted({"/".join(r["id"].split("/")[:2]) for r in recs if r.get("id")})
        # the earliest Apply event recorded by chaos-daemon is when the fault actually started
        applied = [e.get("timestamp") for r in recs for e in r.get("events", []) if e.get("operation") == "Apply"]
        t_applied = min((cluster.ts_ms(x) for x in applied if x), default=None)
        self.affected = {"pods": [f"pod:{p}" for p in pods], "chaos_object": f"{self.spec['kind']}/{self.obj_name}"}
        self.root_services = [self.target]
        self.root_entity = (self.affected["pods"][0] if self.spec["level"] == "pod" and self.affected["pods"]
                            else f"service:{self.target}")
        if "root" in self.spec:   # injected on the caller's side, but the root cause is elsewhere (e.g. the database)
            self.root_entity, self.root_services = self.spec["root"], [self.spec["root"].split(":", 1)[1]]
        return {"t_apply_ms": t0, "t_start_ms": t_applied or t1, "t_confirmed_ms": t1, "object": self.obj_name}

    def revert(self):
        t0 = cluster.now_ms()
        cluster.kubectl("-n", cluster.NS, "delete", self.spec["kind"].lower(), self.obj_name, "--wait=true",
                        "--timeout=120s", check=False)
        _wait(lambda: self._status() is None, 150, f"{self.obj_name} to be removed")
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


class ScheduleFault(ChaosMeshFault):
    """A Chaos Mesh Schedule that re-runs a short experiment every `value` seconds (e.g. container-kill: a pod that
    keeps restarting). Schedules have no AllInjected condition: the fault starts at the first lastScheduleTime."""

    def _object(self):
        self.obj_name = f"rca-{uuid.uuid4().hex[:8]}"
        child = _fill(copy.deepcopy(self.spec["spec"]), {"value": self.value, "target": self.target})
        child.setdefault("selector", {"namespaces": [cluster.NS],
                                      "labelSelectors": {"app.kubernetes.io/name": self.target}})
        kind = self.spec["schedule_type"]                       # e.g. PodChaos -> field podChaos
        spec = {"schedule": f"@every {self.value}s", "concurrencyPolicy": "Forbid", "historyLimit": 1,
                "type": kind, kind[0].lower() + kind[1:]: child}
        return {"apiVersion": "chaos-mesh.org/v1alpha1", "kind": "Schedule",
                "metadata": {"name": self.obj_name, "namespace": cluster.NS}, "spec": spec}

    def apply(self):
        obj = self._object()
        pods = _pods_of(self.target)
        t0 = cluster.now_ms()
        cluster.kubectl("apply", "-f", "-", stdin=json.dumps(obj))
        # Chaos Mesh 2.8 keeps the last schedule time in status.time (events say "update lastScheduleTime")
        st = _wait(lambda: (self._status() or {}).get("status", {}).get("time"), 120, f"Schedule {self.obj_name} to fire")
        self.affected = {"pods": [f"pod:{cluster.NS}/{p}" for p, _ in pods], "chaos_object": f"Schedule/{self.obj_name}"}
        self.root_services = [self.target]
        self.root_entity = (self.affected["pods"][0] if self.spec["level"] == "pod" and pods
                            else f"service:{self.target}")
        return {"t_apply_ms": t0, "t_start_ms": cluster.ts_ms(st) or cluster.now_ms(), "object": self.obj_name}


# ---------------------------------------------------------------- kubectl

class ScaleFault(Fault):
    def apply(self):
        dep = json.loads(cluster.kubectl("-n", cluster.NS, "get", "deploy", self.target, "-o", "json"))
        self.original = dep["spec"]["replicas"]
        self.affected = {"pods": [f"pod:{cluster.NS}/{p}" for p, _ in _pods_of(self.target)],
                         "original_replicas": self.original}
        t0 = cluster.now_ms()
        cluster.kubectl("-n", cluster.NS, "scale", "deploy", self.target, f"--replicas={self.value}")
        t1 = cluster.now_ms()
        self.root_entity, self.root_services = f"deployment:{cluster.NS}/{self.target}", [self.target]
        return {"t_apply_ms": t0, "t_start_ms": t1}

    def revert(self):
        t0 = cluster.now_ms()
        cluster.kubectl("-n", cluster.NS, "scale", "deploy", self.target, f"--replicas={self.original}")
        cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", self.target, "--timeout=300s", check=False)
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


class ResourcesFault(Fault):
    """Set a container resource (e.g. limits.cpu=100m). The Deployment rolls a new pod; the fault starts once the
    rollout is done and the old pod is gone."""

    def apply(self):
        dep = json.loads(cluster.kubectl("-n", cluster.NS, "get", "deploy", self.target, "-o", "json"))
        c = dep["spec"]["template"]["spec"]["containers"][0]
        self.container, self.original = c["name"], copy.deepcopy(c.get("resources", {}))
        res = copy.deepcopy(self.original)
        kind, _, key = self.spec["resource"].partition(".")        # e.g. limits.cpu
        res.setdefault(kind, {})[key] = str(self.value)
        if kind == "limits" and key in res.get("requests", {}):
            res["requests"].pop(key)                                 # request must not exceed the new limit
        t0 = cluster.now_ms()
        self._patch(res)
        cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", self.target, "--timeout=300s")
        t1 = cluster.now_ms()
        pods = _pods_of(self.target)
        self.affected = {"pods": [f"pod:{cluster.NS}/{p}" for p, _ in pods], "original_resources": self.original}
        self.root_entity, self.root_services = f"deployment:{cluster.NS}/{self.target}", [self.target]
        return {"t_apply_ms": t0, "t_start_ms": t1}

    def _patch(self, res):
        patch = {"spec": {"template": {"spec": {"containers": [{"name": self.container, "resources": res}]}}}}
        cluster.kubectl("-n", cluster.NS, "patch", "deploy", self.target, "--type=strategic", "-p", json.dumps(patch))

    def revert(self):
        t0 = cluster.now_ms()
        # a strategic merge cannot delete keys we added, so replace the whole resources block
        patch = [{"op": "replace", "path": "/spec/template/spec/containers/0/resources", "value": self.original}]
        cluster.kubectl("-n", cluster.NS, "patch", "deploy", self.target, "--type=json", "-p", json.dumps(patch))
        cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", self.target, "--timeout=300s", check=False)
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


class PatchFault(Fault):
    """Change a Deployment or Service with a JSON patch and put it back afterwards. Catalog fields:
      kind      deploy | svc
      patch     JSON patch ops ("{value}" filled in), plus two shorthands on the first container:
                {op: set_env, name, value} and {op: set_resource, resource: requests.cpu, value}
      recreate  switch the Deployment to the Recreate strategy during the fault, so the old pod goes away at once
                (with the default rolling update a broken new pod never replaces the working one)
      wait      unavailable (no available replica) | rollout (new pod ready) | none: when the fault has started
    """

    def _get(self):
        return json.loads(cluster.kubectl("-n", cluster.NS, "get", self.spec["kind"], self.target, "-o", "json"))

    @staticmethod
    def _at(obj, path):
        for part in path.strip("/").split("/"):
            if isinstance(obj, list):
                obj = obj[int(part)]
            elif isinstance(obj, dict) and part in obj:
                obj = obj[part]
            else:
                return None
        return copy.deepcopy(obj)

    def _ops(self, obj):
        c0 = "/spec/template/spec/containers/0"
        ops = []
        for op in _fill(copy.deepcopy(self.spec["patch"]), {"value": self.value, "target": self.target}):
            if op["op"] == "set_env":
                env = [e for e in (self._at(obj, f"{c0}/env") or []) if e["name"] != op["name"]]
                ops.append({"op": "add", "path": f"{c0}/env", "value": env + [{"name": op["name"], "value": str(op["value"])}]})
            elif op["op"] == "set_resource":
                res = self._at(obj, f"{c0}/resources") or {}
                kind, _, key = op["resource"].partition(".")
                res.setdefault(kind, {})[key] = str(op["value"])
                ops.append({"op": "add", "path": f"{c0}/resources", "value": res})
            else:
                ops.append(op)
        if self.spec.get("recreate"):
            ops.append({"op": "replace", "path": "/spec/strategy", "value": {"type": "Recreate"}})
        return ops

    def _patch(self, ops):
        cluster.kubectl("-n", cluster.NS, "patch", self.spec["kind"], self.target, "--type=json", "-p", json.dumps(ops))

    def _wait(self, mode):
        if self.spec["kind"] != "deploy" or mode == "none":
            return
        if mode == "rollout":
            cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", self.target, "--timeout=300s")
            return
        _wait(lambda: not self._get().get("status", {}).get("availableReplicas"), 300,
              f"{self.target} to have no available replica")

    def apply(self):
        obj = self._get()
        ops = self._ops(obj)
        self.original = [(o["path"], self._at(obj, o["path"])) for o in ops]
        self.affected = {"pods": [f"pod:{cluster.NS}/{p}" for p, _ in _pods_of(self.target)], "patch": ops}
        t0 = cluster.now_ms()
        self._patch(ops)
        self._wait(self.spec.get("wait", "none"))
        t1 = cluster.now_ms()
        self.root_services = [self.target]
        self.root_entity = (f"deployment:{cluster.NS}/{self.target}" if self.spec["level"] == "deployment"
                            else f"service:{self.target}")
        return {"t_apply_ms": t0, "t_start_ms": t1}

    def revert(self):
        t0 = cluster.now_ms()
        back = [{"op": "remove", "path": p} if v is None else {"op": "add", "path": p, "value": v}
                for p, v in reversed(self.original)]
        self._patch(back)
        if self.spec["kind"] == "deploy":
            cluster.kubectl("-n", cluster.NS, "rollout", "status", "deploy", self.target, "--timeout=300s", check=False)
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


# ---------------------------------------------------------------- nodes

def _docker(*args):
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout


class NodePauseFault(Fault):
    """Freeze a whole kind worker (kubelet, containerd and every pod on it). Kept short (catalog duration) so the
    node controller does not evict its pods (default tolerationSeconds 300)."""

    def apply(self):
        self.root_services = _services_on(self.target)
        t0 = cluster.now_ms()
        _docker("pause", self.target)
        t1 = cluster.now_ms()
        self.root_entity, self.affected = f"node:{self.target}", {"services_on_node": self.root_services}
        return {"t_apply_ms": t0, "t_start_ms": t1}

    def revert(self):
        t0 = cluster.now_ms()
        _docker("unpause", self.target)
        _wait(lambda: '"True"' in cluster.kubectl("get", "node", self.target, "-o",
                                                  'jsonpath="{.status.conditions[?(@.type=="Ready")].status}"'),
              300, f"{self.target} Ready", poll_s=2)
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


class NodeStressFault(Fault):
    """stress-ng in a pod pinned to the node, outside the app namespace and without limits: the node's 2 CPUs are
    shared with the app pods, which slow down."""

    def apply(self):
        self.pod = f"stress-{uuid.uuid4().hex[:8]}"
        args = _fill(self.spec["args"], {"value": self.value})
        pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": self.pod, "namespace": CHAOS_NS},
               "spec": {"nodeName": self.target, "restartPolicy": "Never",
                        "tolerations": [{"operator": "Exists"}],
                        "containers": [{"name": "stress", "image": STRESS_IMAGE, "imagePullPolicy": "IfNotPresent",
                                        "command": ["stress-ng"], "args": [str(a) for a in args]}]}}
        if self.spec.get("guaranteed"):
            # requests == limits makes the pod Guaranteed (oom_score_adj -997): the kernel then kills the app pods
            # (Burstable) under memory pressure instead of the stress pod itself
            mem = _fill(self.spec["guaranteed"], {"value": self.value})
            r = {"memory": mem, "cpu": "200m"}
            pod["spec"]["containers"][0]["resources"] = {"requests": r, "limits": r}
        cluster.kubectl("create", "namespace", CHAOS_NS, check=False)
        self.root_services = _services_on(self.target)
        t0 = cluster.now_ms()
        cluster.kubectl("apply", "-f", "-", stdin=json.dumps(pod))
        _wait(lambda: cluster.kubectl("-n", CHAOS_NS, "get", "pod", self.pod, "-o", "jsonpath={.status.phase}")
              == "Running", 120, f"{self.pod} running")
        t1 = cluster.now_ms()
        self.root_entity, self.affected = f"node:{self.target}", {"services_on_node": self.root_services}
        return {"t_apply_ms": t0, "t_start_ms": t1}

    def revert(self):
        t0 = cluster.now_ms()
        cluster.kubectl("-n", CHAOS_NS, "delete", "pod", self.pod, "--wait=true", "--grace-period=0", "--force",
                        check=False)
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


HOTSPOT = """
import os, threading, time, requests
url, rate = os.environ["URL"], float(os.environ["RATE"])
n = max(1, int(rate // 5))
def worker():
    s = requests.Session()
    while True:
        t = time.time()
        try:
            s.get(url, timeout=10)
        except Exception:
            pass
        time.sleep(max(0.0, n / rate - (time.time() - t)))
for _ in range(n):
    threading.Thread(target=worker, daemon=True).start()
while True:
    time.sleep(60)
"""


class TrafficFault(Fault):
    """Extra traffic aimed at one URL (a hot product), from a pod in rca-chaos on the control-plane, through the
    shop's entry like the load generator's users (same python-requests client, so it looks like real users)."""

    def apply(self):
        self.pod = f"traffic-{uuid.uuid4().hex[:8]}"
        env = {"URL": self.spec["url"], "RATE": str(self.value)}
        pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": self.pod, "namespace": CHAOS_NS},
               "spec": {"restartPolicy": "Never", "nodeSelector": {"rca/role": "observability"},
                        "tolerations": [{"operator": "Exists"}],
                        "containers": [{"name": "traffic", "image": self.spec["image"], "imagePullPolicy": "IfNotPresent",
                                        "command": ["python", "-c", HOTSPOT],
                                        "env": [{"name": k, "value": v} for k, v in env.items()]}]}}
        cluster.kubectl("create", "namespace", CHAOS_NS, check=False)
        t0 = cluster.now_ms()
        cluster.kubectl("apply", "-f", "-", stdin=json.dumps(pod))
        _wait(lambda: cluster.kubectl("-n", CHAOS_NS, "get", "pod", self.pod, "-o", "jsonpath={.status.phase}")
              == "Running", 180, f"{self.pod} running")
        self.root_services = [self.target]
        self.root_entity, self.affected = f"service:{self.target}", {"url": self.spec["url"], "rate_per_s": self.value}
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}

    def revert(self):
        t0 = cluster.now_ms()
        cluster.kubectl("-n", CHAOS_NS, "delete", "pod", self.pod, "--wait=true", "--grace-period=0", "--force",
                        check=False)
        return {"t_apply_ms": t0, "t_start_ms": cluster.now_ms()}


INJECTORS = {"flagd": FlagdFault, "chaos-mesh": ChaosMeshFault, "scale": ScaleFault, "resources": ResourcesFault,
             "node-pause": NodePauseFault, "node-stress": NodeStressFault, "patch": PatchFault,
             "schedule": ScheduleFault, "traffic": TrafficFault}


def build(name, catalog, value, target=None):
    spec = catalog[name]
    return INJECTORS[spec["injector"]](name, spec, target or spec["targets"][0], value)


# ---------------------------------------------------------------- environment state

def environment_dirty():
    """What is still perturbed: flags off pristine, Chaos Mesh objects, helper pods, paused or unready nodes.
    Empty list = clean."""
    out = []
    if (bad := flags_mismatch(flag_values(pristine_flags()))):
        out.append(f"flags {sorted(bad)}")
    for kind in CHAOS_KINDS:
        names = cluster.kubectl("-n", cluster.NS, "get", kind, "-o", "name", check=False).split()
        out += names
    helpers = cluster.kubectl("-n", CHAOS_NS, "get", "pods", "-o", "name", check=False).split()
    out += helpers
    paused = [n for n in _docker("ps", "--filter", "status=paused", "--format", "{{.Names}}").split() if n]
    out += [f"paused node {n}" for n in paused]
    nodes = json.loads(cluster.kubectl("get", "nodes", "-o", "json"))["items"]
    out += [f"node {n['metadata']['name']} not Ready" for n in nodes
            if not any(c["type"] == "Ready" and c["status"] == "True" for c in n["status"]["conditions"])]
    return out


def revert_all():
    """Best-effort reset of everything an injector can leave behind (deployments are restored by redeploying the
    chart: bash ~/casegen/infra/04_deploy_otel_demo.sh)."""
    done = [f"flags: {_write_flags(pristine_flags())}"]
    for n in _docker("ps", "--filter", "status=paused", "--format", "{{.Names}}").split():
        _docker("unpause", n)
        done.append(f"unpaused {n}")
    for kind in CHAOS_KINDS:
        cluster.kubectl("-n", cluster.NS, "delete", kind, "--all", "--wait=true", check=False)
    cluster.kubectl("-n", CHAOS_NS, "delete", "pods", "--all", "--grace-period=0", "--force", check=False)
    return done
