"""One service's declared configuration, and the injected faults acting on it, for the runbook's `config` and
`unfault` rungs (executors/runbook.py); runs on the VM, installed under ~/oncall/ next to flags.py.

    restore.py config <service> --save <file>          the service's Deployment spec and Service ports are put
                                                        back to the chart's declared ones (the otel-demo release's
                                                        manifest), the live ones saved to <file> first
    restore.py unfault <service> --save <file>         the Chaos Mesh objects in the namespace whose selector is
                                                        the service, of every kind, are saved to <file> and
                                                        deleted; none: nothing changes
    restore.py put <file>                              what <file> saved is put back: the undo of either
    ... --dry-run                                      says what it would change and changes nothing

Neither looks for what was changed: `config` writes the declared spec whatever is there (an unchanged service gets
what it has), `unfault` removes only what selects the named service. A wrong diagnosis therefore changes nothing that
matters, and whether the alerts recover after the action still says something about the diagnosis.
"""
import json
import subprocess
import sys

NAMESPACE = "otel-demo"
RELEASE = "otel-demo"
LABEL = "app.kubernetes.io/name"
KINDS = ("networkchaos", "httpchaos", "podchaos", "schedule", "stresschaos", "jvmchaos")
KEEP_METADATA = ("name", "namespace", "labels", "annotations")


def kubectl(*args, stdin=None):
    p = subprocess.run(["kubectl", "-n", NAMESPACE, *args], input=stdin, capture_output=True, text=True)
    if p.returncode != 0:
        sys.exit(p.stderr.strip() or f"kubectl {' '.join(args)} failed")
    return p.stdout


def declared_objects():
    """The release's manifest as objects (the chart's declared Deployments, Services, ...)."""
    manifest = subprocess.run(["helm", "get", "manifest", RELEASE, "-n", NAMESPACE], capture_output=True,
                              text=True, check=True).stdout
    # a manifest of many documents comes back as many JSON objects one after another, not as one List
    text, objects, at, decoder = kubectl("create", "--dry-run=client", "-o", "json", "-f", "-", stdin=manifest), [], 0, \
        json.JSONDecoder()
    while at < len(text):
        while at < len(text) and text[at].isspace():
            at += 1
        if at == len(text):
            break
        doc, at = decoder.raw_decode(text, at)
        objects += doc.get("items", [doc])
    return objects


def declared(objects, service):
    """(the Deployment's declared spec, the Service's declared ports or None) of `service`."""
    by_kind = {(o["kind"], o["metadata"]["name"]): o for o in objects}
    deployment = by_kind.get(("Deployment", service))
    if deployment is None:
        raise SystemExit(f"the chart declares no Deployment {service}")
    svc = by_kind.get(("Service", service))
    return deployment["spec"], (svc["spec"]["ports"] if svc else None)


def selects(obj, service):
    """Whether a Chaos Mesh object's own selector is `service` (a Schedule's is its experiment's). A target that
    the object acts against (a partition's other side) is not its selector."""
    spec = obj.get("spec", {})
    if obj.get("kind") == "Schedule":
        kind = spec.get("type", "")
        spec = spec.get(kind[:1].lower() + kind[1:], {})
    return (spec.get("selector") or {}).get("labelSelectors", {}).get(LABEL) == service


def bare(obj):
    """An object as it can be created again: its spec and the metadata a create takes."""
    meta = {k: v for k, v in obj["metadata"].items() if k in KEEP_METADATA}
    return {"apiVersion": obj["apiVersion"], "kind": obj["kind"], "metadata": meta, "spec": obj["spec"]}


def replace_ops(path, value):
    return json.dumps([{"op": "replace", "path": path, "value": value}])


def config(service, save, dry_run):
    """The declared spec is compared, and checked after, as the server makes it (a server-side dry run of the same
    replacement fills the defaults the chart leaves out), so an unchanged service shows no difference."""
    spec, ports = declared(declared_objects(), service)
    live = json.loads(kubectl("get", "deploy", service, "-o", "json"))["spec"]
    live_svc = json.loads(kubectl("get", "svc", service, "-o", "json"))["spec"]["ports"] if ports else None
    want = json.loads(kubectl("patch", "deploy", service, "--type=json", "-p", replace_ops("/spec", spec),
                              "--dry-run=server", "-o", "json"))["spec"]
    want_ports = json.loads(kubectl("patch", "svc", service, "--type=json", "-p", replace_ops("/spec/ports", ports),
                                    "--dry-run=server", "-o", "json"))["spec"]["ports"] if ports else None
    changed = [k for k in want if want[k] != live.get(k)] + (["ports"] if ports and want_ports != live_svc else [])
    print(f"{service}: declared differs in {', '.join(changed) or 'nothing'}")
    if dry_run:
        return
    with open(save, "w") as f:
        json.dump({"action": "config", "service": service, "spec": live, "ports": live_svc}, f)
    # the whole spec replaced, not merged: a field a fault added (a container command, a Recreate strategy) goes
    kubectl("patch", "deploy", service, "--type=json", "-p", replace_ops("/spec", spec))
    if ports:
        kubectl("patch", "svc", service, "--type=json", "-p", replace_ops("/spec/ports", ports))
    now = json.loads(kubectl("get", "deploy", service, "-o", "json"))["spec"]
    left = [k for k in want if want[k] != now.get(k)]
    if ports and json.loads(kubectl("get", "svc", service, "-o", "json"))["spec"]["ports"] != want_ports:
        left.append("ports")
    print(f"{service}: now as declared" if not left else f"{service}: still differs in {', '.join(left)}")


def unfault(service, save, dry_run):
    """Every kind, not the one a diagnosed fault type would name: which mechanism an injection used is what the
    service-level diagnosis is least sure of, and the one taking the action knows the service, not the mechanism."""
    found = [o for kind in KINDS for o in json.loads(kubectl("get", kind, "-o", "json"))["items"]
             if selects(o, service)]
    print(f"injections selecting {service}: "
          f"{', '.join(o['kind'] + '/' + o['metadata']['name'] for o in found) or 'none'}")
    if dry_run:
        return
    with open(save, "w") as f:      # also when none: its undo then puts nothing back, as nothing was taken
        json.dump({"action": "unfault", "service": service, "objects": [bare(o) for o in found]}, f)
    for o in found:
        kubectl("delete", o["kind"].lower(), o["metadata"]["name"], "--wait=true", "--timeout=120s")


def put(save):
    d = json.load(open(save))
    if d["action"] == "config":
        kubectl("patch", "deploy", d["service"], "--type=json", "-p", replace_ops("/spec", d["spec"]))
        if d["ports"]:
            kubectl("patch", "svc", d["service"], "--type=json", "-p", replace_ops("/spec/ports", d["ports"]))
    else:
        for o in d["objects"]:
            kubectl("create", "-f", "-", stdin=json.dumps(o))
    print(f"put back {d['action']} of {d['service']}")


def main(argv):
    dry_run = "--dry-run" in argv
    args = [a for a in argv if a != "--dry-run"]
    save = args[args.index("--save") + 1] if "--save" in args else None
    if save:
        args = args[:args.index("--save")] + args[args.index("--save") + 2:]
    what = args[0]
    if what in ("config", "unfault") and not dry_run and not save:
        raise SystemExit(f"{what} needs --save <file> (its undo) or --dry-run")
    if what == "config":
        config(args[1], save, dry_run)
    elif what == "unfault":
        unfault(args[1], save, dry_run)
    elif what == "put":
        put(args[1])
    else:
        raise SystemExit(__doc__)


if __name__ == "__main__":
    main(sys.argv[1:])
