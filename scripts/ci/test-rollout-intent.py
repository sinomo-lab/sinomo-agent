#!/usr/bin/env python3
"""Exercise release coordinator recovery using only private data roots and binaries."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import tempfile
import time


def wait_for(read, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = read()
        if value:
            return value
        time.sleep(0.3)
    raise RuntimeError(f"deadline waiting for {read}")


class Node:
    def __init__(self, root, name, host, ports, binary):
        self.name = name
        self.root = root / name
        self.root.mkdir()
        self.host = host
        self.main, self.shadow = ports
        self.address = f"{host}:{self.main}"
        self.binary = binary
        self.process = None
        self.env = dict(os.environ, SINOMO_DATA_DIR=str(self.root), SINOMO_DISABLE_IROH="1",
                        SINOMO_DAEMON_ADVERTISE_HOST=host, SINOMO_DAEMON_WORKER_THREADS="4",
                        SINOMO_SHADOW_MAIN_HOST="0.0.0.0", SINOMO_SHADOW_MAIN_PORT=str(self.main),
                        SINOMO_SHADOW_START_DELAY_MS="0", SINOMO_SHADOW_MAIN_BINARY=str(binary))
        self.env.pop("SINOMO_INSTALL_DIR", None)

    def run(self, *args, check=True):
        return subprocess.run([self.binary, *args], env=self.env, capture_output=True,
                              text=True, timeout=120, check=check)

    def start(self):
        # Use the installed executable after a successful handoff.
        installed = self.root / "bin" / "sinomo"
        shadow = self.root / "bin" / "sinomo-shadow"
        if installed.exists():
            self.env["SINOMO_SHADOW_MAIN_BINARY"] = str(installed)
        with (self.root / "fixture.log").open("ab") as log:
            self.process = subprocess.Popen(
                [shadow if shadow.exists() else self.binary, "daemon", "shadow", "run",
                 "--host", "0.0.0.0", "--port", str(self.shadow), "--no-port-fallback"],
                env=self.env, stdout=log, stderr=log, start_new_session=True)
        wait_for(self.status)

    def status(self):
        result = self.run("rollout", "diagnostics", "--json", "--target", f"127.0.0.1:{self.main}", check=False)
        if result.returncode:
            return None
        return json.loads(result.stdout)["targets"][0]["runtime"]

    def stop(self):
        if self.process is None:
            return
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait(timeout=10)
        self.process = None
        # A handoff can detach a replacement from the original process group.
        # Linux pidfds fence PID reuse; match the private root before signalling.
        marker = os.fsencode(f"SINOMO_DATA_DIR={self.root}")
        for proc in Path("/proc").glob("[0-9]*"):
            try:
                fd = os.pidfd_open(int(proc.name))
            except (ProcessLookupError, PermissionError):
                continue
            try:
                if marker in (proc / "environ").read_bytes().split(b"\0"):
                    signal.pidfd_send_signal(fd, signal.SIGKILL)
            except (FileNotFoundError, PermissionError, ProcessLookupError):
                pass
            finally:
                os.close(fd)



def digest(path):
    with path.open("rb") as reader:
        return hashlib.file_digest(reader, "sha256").hexdigest()


def exercise(binary, root):
    # Service RPC needs an advertised LAN address even when nodes share a host.
    host = socket.gethostbyname(socket.gethostname())
    if host.startswith("127."):
        raise RuntimeError("run this release fixture inside a container with a private LAN address")
    reserved = [socket.socket() for _ in range(6)]
    for sock in reserved:
        sock.bind((host, 0))
    ports = [sock.getsockname()[1] for sock in reserved]
    for sock in reserved:
        sock.close()
    owner, first, second = nodes = [
        Node(root, name, host, ports[i:i+2], binary)
        for name, i in [("owner", 0), ("first", 2), ("second", 4)]
    ]
    runner = None
    try:
        owner.run("cluster", "init", "--name", "rollout-release-fixture")
        owner.start()
        for node in nodes[1:]:
            invite = root / (node.name + ".invite")
            owner.run("cluster", "invite", "--introducer", owner.address, "--output", str(invite))
            node.start()
            node.run("cluster", "join", "--name", node.name, str(invite))
            wait_for(lambda: (node.status() or {}).get("cluster"))
        first_id, second_id = [node.status()["cluster"]["node_id"] for node in nodes[1:]]
        for node_id in (first_id, second_id):
            wait_for(lambda: owner.run("cluster", "promote", node_id, check=False).returncode == 0)
        second.stop()
        args = ["rollout", "cluster", "--binary", str(binary), "--skip-native-modules",
                "--target", first_id, "--target", second_id]
        with (root / "initial.log").open("wb") as log:
            runner = subprocess.Popen([binary, *args], env=owner.env, stdout=log, stderr=log)
        wait_for(lambda: list((first.root / "rollout/staged/uploads").glob("*/activation-started.sobj")))
        runner.kill()
        runner.wait(timeout=10)
        # The receiver has claimed activation and the original reply is lost.
        # Resume reconciles that claim even with the other member still offline.
        result = owner.run("rollout", "resume", check=False)
        (root / "resume.log").write_text(result.stdout + result.stderr)
        if not result.returncode:
            raise RuntimeError("expected one deferred member")
        def first_verified():
            plan, = json.loads(owner.run("rollout", "status", "--json").stdout)
            phases = {m["node"]: m["phase"] for m in plan["members"]}
            return plan if phases == {first_id: "verified", second_id: "awaiting-inventory"} else None

        # An interrupted coordinator can return pending while the receiver is
        # restarting. Observe the journal without dispatching another request.
        plan = wait_for(first_verified, 120)
        generation = first.status()["started_at"]
        second.start()

        def settled():
            report, = json.loads(owner.run("rollout", "status", "--id", plan["id"], "--json").stdout)
            return report if report["state"] == "settled" else None

        report = wait_for(settled, 180)
        owner.run("rollout", "verify", "--id", plan["id"])
        assert first.status()["started_at"] == generation
        for node in nodes[1:]:
            assert digest(node.root / "bin/sinomo") == digest(binary)
        artifacts = owner.root / "rollout/coordinator/artifacts"
        assert sum(p.stat().st_size for p in artifacts.glob("*") if p.is_file()) == 0
        # Both members are inventoried for the second plan. Remove the second
        # one only after the first receiver owns its new activation claim.
        with (root / "after-inventory.log").open("wb") as log:
            runner = subprocess.Popen([binary, *args], env=owner.env, stdout=log, stderr=log)
            def new_claim():
                active = json.loads(owner.run("rollout", "status", "--json").stdout)
                if not active:
                    return None
                rollout_id = active[0]["id"]
                claim = first.root / "rollout/staged/uploads" / f"{rollout_id}-{first_id}" / "activation-started.sobj"
                return rollout_id if claim.is_file() else None
            new_id = wait_for(new_claim)
            second.stop()
            assert runner.wait(timeout=180) != 0
        pending, = json.loads(owner.run("rollout", "status", "--id", new_id, "--json").stdout)
        phases = {m["node"]: m["phase"] for m in pending["members"]}
        assert phases == {first_id: "verified", second_id: "ready-to-upload"}, phases
        generation = first.status()["started_at"]
        second.start()
        plan = pending
        after_inventory = wait_for(settled, 180)
        owner.run("rollout", "verify", "--id", new_id)
        assert first.status()["started_at"] == generation
        for node in nodes[1:]:
            for name in ("sinomo","sinomo-shadow"):
                assert digest(node.root / "bin" / name) == digest(binary)
        assert not list(artifacts.iterdir())
        return {"before_inventory":report, "after_inventory":after_inventory}
    finally:
        if runner and runner.poll() is None:
            runner.kill()
            runner.wait(timeout=10)
        for node in reversed(nodes):
            node.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=args.output) as scratch:
        root = Path(scratch).resolve()
        try:
            result = exercise(args.cli.resolve(), root)
            (args.output / "acceptance.json").write_text(json.dumps(result, indent=2))
        finally:
            for log in root.rglob("*.log"):
                if log.name in ("fixture.log", "initial.log", "after-inventory.log", "resume.log"):
                    shutil.copyfile(log, args.output / f"{log.parent.name}-{log.name}")


if __name__ == "__main__":
    main()
