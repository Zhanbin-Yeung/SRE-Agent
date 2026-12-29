"""The shop's feature flags, for the runbook's flag rungs (executors/runbook.py); runs on the VM, installed under
~/oncall/ next to alerts_stream.py.

flagd serves the flags from a file in its Pod, which starts as a copy of the ConfigMap's declared file. A service's
switches are rolled back by replacing those flags' whole definitions in the served file with the declared ones,
leaving every other flag as it is: an action on one service must not change another's. The whole definition, not
one field, because a flag can be switched by its default variant or by a targeting rule.

    flags.py show <flag> ...                    the declared definitions (reads the ConfigMap; changes nothing)
    flags.py restore <flag> ... --save <file>   the served definitions are saved to <file>, then replaced by the
                                                declared ones
    flags.py put <file>                         the saved definitions are written back: the undo
"""
import json
import subprocess
import sys
from pathlib import Path

NAMESPACE = "otel-demo"
FLAG_FILE = "/app/data/demo.flagd.json"


def restored(served, declared, names):
    """(the served document with `names` as declared, what those flags were before). A flag the declared file does
    not have is removed; one the served file did not have is saved as None."""
    doc = json.loads(json.dumps(served))
    before = {}
    for name in names:
        before[name] = doc["flags"].get(name)
        if name in declared["flags"]:
            doc["flags"][name] = declared["flags"][name]
        else:
            doc["flags"].pop(name, None)
    return doc, before


def put_back(served, before):
    """The served document with the saved definitions back in place."""
    doc = json.loads(json.dumps(served))
    for name, definition in before.items():
        if definition is None:
            doc["flags"].pop(name, None)
        else:
            doc["flags"][name] = definition
    return doc


def kubectl(*args, stdin=None):
    p = subprocess.run(["kubectl", "-n", NAMESPACE, *args], input=stdin, capture_output=True, text=True, timeout=60)
    if p.returncode != 0:
        sys.exit(f"kubectl {' '.join(args[:4])}: {p.stderr.strip()[-300:]}")
    return p.stdout


def declared_flags():
    return json.loads(kubectl("get", "cm", "flagd-config", "-o", r"jsonpath={.data.demo\.flagd\.json}"))


def served_flags():
    return json.loads(kubectl("exec", "deploy/flagd", "-c", "flagd-ui", "--", "cat", FLAG_FILE))


def write(doc):
    """Write the served file (flagd reloads it on change) and read it back: the write truncates first."""
    kubectl("exec", "-i", "deploy/flagd", "-c", "flagd-ui", "--", "sh", "-c", f"cat > {FLAG_FILE}",
            stdin=json.dumps(doc, indent=2) + "\n")
    if served_flags() != doc:
        sys.exit("the served flag file is not what was written")


def main(argv):
    command, args = argv[0], argv[1:]
    if command == "show":
        declared = declared_flags()
        print(json.dumps({n: declared["flags"].get(n) for n in args}, indent=2))
    elif command == "restore":
        names, save = args[:args.index("--save")], Path(args[args.index("--save") + 1]).expanduser()
        doc, before = restored(served_flags(), declared_flags(), names)
        save.parent.mkdir(parents=True, exist_ok=True)
        save.write_text(json.dumps(before))
        write(doc)
        changed = [n for n in names if before[n] != doc["flags"].get(n)]
        print(f"restored {', '.join(names)}; changed: {', '.join(changed) or 'none (already as declared)'}")
    elif command == "put":
        before = json.loads(Path(args[0]).expanduser().read_text())
        write(put_back(served_flags(), before))
        print(f"put back {', '.join(before)}")
    else:
        sys.exit(f"unknown command {command}")


if __name__ == "__main__":
    main(sys.argv[1:])
