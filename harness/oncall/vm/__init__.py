"""The VM that runs the shop: the execution environment of the live Source and the mitigation Executor (the
prototype's execution environment, where Executors and Sources run their commands).

Everything goes over SSH with the key this box already holds: `run` for a command (the whitelisted kubectl
commands, the telemetry export), `stream` for a command that keeps printing (the alert stream), `put` to install a
script, `fetch` to bring an exported telemetry window back. The connection is configured by environment variables (ONCALL_VM_HOST, ONCALL_VM_USER, ONCALL_VM_KEY) with
the project's defaults.

    alerts_stream.py  the process the live Source keeps running on the VM: the monitoring rules evaluated as the
                    recorder writes, each tick's alert records printed as they exist (installed under ~/oncall/ there)
    flags.py        the script the runbook's flag rungs run there: one service's switches back to their declared
                    definitions, and the way back (installed beside it)
    restore.py      the script the runbook's config and unfault rungs run there: one service's declared Deployment
                    and Service back, or the injected fault on it removed, and the way back (installed beside it)
"""
import os
import subprocess
from pathlib import Path

HOST = os.environ.get("ONCALL_VM_HOST")         # the generation VM (casegen/): its address and user, and the key
USER = os.environ.get("ONCALL_VM_USER")
KEY = os.environ.get("ONCALL_VM_KEY", str(Path.home() / ".ssh" / "id_ed25519"))
REMOTE_DIR = "~/oncall"
PIPELINE_DIR = "~/casegen/pipeline"             # the case-generation code on the VM, under one ~/casegen folder
PYTHON = "~/casegen/venv/bin/python"


class VM:
    def __init__(self, host=HOST, user=USER, key=KEY):
        if not host or not user:
            raise RuntimeError("set ONCALL_VM_HOST and ONCALL_VM_USER (and ONCALL_VM_KEY) to reach the VM")
        self.host, self.user, self.key = host, user, key

    def _ssh(self):
        return ["ssh", "-i", self.key, "-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
                "-o", "StrictHostKeyChecking=accept-new", f"{self.user}@{self.host}"]

    def run(self, cmd, timeout_s=120):
        """(exit code, combined output) of a shell command on the VM."""
        try:
            p = subprocess.run(self._ssh() + [cmd], capture_output=True, text=True, timeout=timeout_s)
        except subprocess.TimeoutExpired:
            return 124, f"timed out after {timeout_s}s"
        return p.returncode, (p.stdout + p.stderr)

    def stream(self, cmd):
        """A command on the VM whose output is read as it comes (stdout and stderr as one text stream). Keep-alives
        notice a dead connection within a minute; closing it ends the command at its next write."""
        return subprocess.Popen(self._ssh()[:1] + ["-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3"]
                                + self._ssh()[1:] + [cmd], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                stdin=subprocess.DEVNULL, text=True, bufsize=1)

    def put(self, local, remote):
        p = subprocess.run(["scp", "-i", self.key, "-o", "BatchMode=yes", str(local), f"{self.user}@{self.host}:{remote}"],
                           capture_output=True, text=True, timeout=120)
        return p.returncode, p.stdout + p.stderr

    def fetch(self, remote_dir, local_dir):
        """Copy a directory from the VM to `local_dir` (whose name must match the remote directory's)."""
        local_dir = Path(local_dir)
        assert local_dir.name == remote_dir.rstrip("/").rsplit("/", 1)[-1], "fetch keeps the directory's name"
        local_dir.parent.mkdir(parents=True, exist_ok=True)
        p = subprocess.run(["scp", "-i", self.key, "-o", "BatchMode=yes", "-r", "-q",
                            f"{self.user}@{self.host}:{remote_dir}", str(local_dir.parent)],
                           capture_output=True, text=True, timeout=900)
        return p.returncode, p.stdout + p.stderr

    def install(self):
        """Put the VM-side scripts under ~/oncall on the VM."""
        self.run(f"mkdir -p {REMOTE_DIR} {REMOTE_DIR}/exports {REMOTE_DIR}/undo")
        here = Path(__file__).resolve().parent
        for name in ("alerts_stream.py", "flags.py", "restore.py"):
            code, out = self.put(here / name, f"{REMOTE_DIR}/{name}")
            if code != 0:
                break
        return code, out
