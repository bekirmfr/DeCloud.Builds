#!/usr/bin/env python3
"""Starts the image the way the node agent does and runs the node agent's checks.

Usage: ./test.py <system-vm-amd64.qcow2> <dht-node program>

The virtual hardware follows the domain XML in the node agent's LibvirtVmManager.
This script plays the node agent on port 5100. Needs qemu-system-x86_64,
qemu-img and genisoimage; uses KVM when it is there.
"""
import base64
import hashlib
import json
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MEMORY_MB = 128  # what the DHT VM gets
MIN_AVAILABLE_MB = 40  # must be left once the program runs
KVM = os.access("/dev/kvm", os.R_OK | os.W_OK)
START_TIMEOUT = 60 if KVM else 180


def key() -> str:
    return base64.b64encode(os.urandom(32)).decode()


STATE = json.dumps({
    "ed25519PrivateKeyBase64": key(),
    "wireGuardPrivateKey": key(),
    "authToken": "test",
}).encode()


class NodeAgent(BaseHTTPRequestHandler):
    program = b""

    def do_GET(self):
        body = {"/program": self.program, "/api/obligations/dht/state": STATE}.get(self.path)
        # Everything else is "not ready yet", such as the relay config.
        self.send_response(200 if body else 202)
        self.send_header("Content-Length", str(len(body or b"")))
        self.end_headers()
        self.wfile.write(body or b"")

    def log_message(self, *args):
        pass


class Vm:
    def __init__(self, folder: pathlib.Path, name: str, image: str, sha256: str):
        self.log = folder / f"{name}.log"
        self.log.touch()
        disk, seed, self.agent_path = folder / f"{name}.qcow2", folder / f"{name}.iso", folder / f"{name}.sock"
        subprocess.run(["qemu-img", "create", "-q", "-f", "qcow2", "-F", "qcow2",
                        "-b", os.path.abspath(image), disk, "2G"], check=True)
        settings = folder / name
        settings.mkdir()
        (settings / "meta-data").write_text(f"instance-id: {name}\n")
        # NOT_RUN: a value must stay text, whatever it contains.
        (settings / "user-data").write_text(f"""#cloud-config
decloud_env: |
  PROGRAM_URL=http://10.0.2.2:5100/program
  PROGRAM_SHA256={sha256}
  DHT_LISTEN_PORT=4001
  DHT_API_PORT=5080
  DHT_DATA_DIR=/var/lib/decloud-dht
  DECLOUD_STANDALONE=1
  DECLOUD_NODE_ID=node
  DECLOUD_VM_ID=vm
  GOMEMLIMIT=64MiB
  NOT_RUN=a b $(touch /run/injected) `touch /run/injected` ; touch /run/injected

packages:
  - qemu-guest-agent
""")
        subprocess.run(["genisoimage", "-quiet", "-output", seed, "-volid", "cidata", "-joliet", "-rock",
                        settings / "user-data", settings / "meta-data"], check=True)
        accel = ["-accel", "kvm", "-cpu", "host"] if KVM else ["-accel", "tcg", "-cpu", "max"]
        self.qemu = subprocess.Popen([
            "qemu-system-x86_64", "-machine", "q35", *accel, "-smp", "1", "-m", str(MEMORY_MB),
            "-device", "pcie-root-port,id=r1,chassis=1", "-device", "pcie-root-port,id=r2,chassis=2",
            "-device", "pcie-root-port,id=r3,chassis=3", "-device", "pcie-root-port,id=r4,chassis=4",
            "-drive", f"file={disk},if=none,id=disk,format=qcow2",
            "-device", "virtio-blk-pci,drive=disk,bus=r1,bootindex=1",
            "-drive", f"file={seed},if=none,id=seed,format=raw,readonly=on", "-device", "ide-cd,drive=seed,bus=ide.0",
            "-netdev", "user,id=net", "-device", "virtio-net-pci,netdev=net,bus=r2",
            "-device", "virtio-serial-pci,bus=r3",
            "-chardev", f"socket,id=agent,path={self.agent_path},server=on,wait=off",
            "-device", "virtserialport,chardev=agent,name=org.qemu.guest_agent.0",
            "-device", "virtio-rng-pci,bus=r4", "-vga", "qxl",
            "-device", "i6300esb", "-watchdog-action", "reset",
            "-display", "none", "-monitor", "none", "-serial", f"file:{self.log}",
        ])
        self.agent = None

    def ask(self, command: str, **arguments):
        """One call to the guest agent; None when it does not answer."""
        try:
            if self.agent is None:
                s = socket.socket(socket.AF_UNIX)
                s.settimeout(5)
                s.connect(str(self.agent_path))
                self.agent = s.makefile("rw")
            self.agent.write(json.dumps({"execute": command, "arguments": arguments}) + "\n")
            self.agent.flush()
            return json.loads(self.agent.readline())["return"]
        except (OSError, ValueError, KeyError):
            self.agent = None
            return None

    def run(self, path: str, *args: str) -> tuple[int, str]:
        """Runs a command in the VM, the way the node agent's checks do."""
        started = self.ask("guest-exec", **{"path": path, "arg": list(args), "capture-output": True})
        deadline = time.time() + 20
        while started and time.time() < deadline:
            status = self.ask("guest-exec-status", pid=started["pid"])
            if status and status["exited"]:
                return status.get("exitcode", -1), base64.b64decode(status.get("out-data", "")).decode()
            time.sleep(0.2)
        return -1, ""

    def sh(self, script: str) -> tuple[int, str]:
        return self.run("/bin/bash", "-c", script)

    def wait_for(self, what: str, check) -> None:
        deadline = time.time() + START_TIMEOUT
        while time.time() < deadline:
            if check():
                return
            if self.qemu.poll() is not None:
                break
            time.sleep(1)
        raise AssertionError(f"timed out: {what}\n--- console ---\n{self.log.read_text(errors='replace')[-4000:]}")

    def stop(self):
        self.qemu.kill()
        self.qemu.wait()


def ok(condition, what: str):
    if not condition:
        raise AssertionError(what)
    print(f"ok: {what}", flush=True)


def test_healthy(vm: Vm):
    began = time.time()
    vm.wait_for("set-up marker", lambda: vm.sh("test -f /var/lib/cloud/instance/boot-finished")[0] == 0)
    curl = ("/usr/bin/curl", "-s", "-m", "5", "--fail-with-body")
    vm.wait_for("/health", lambda: vm.run(*curl, "http://localhost:5080/health")[0] == 0)
    ok(True, f"set up and healthy after {time.time() - began:.0f} s")
    ok(vm.run(*curl, "http://localhost:5080/health/mesh")[0] == 0, "/health/mesh answers")

    ok(vm.sh("test ! -e /run/injected")[0] == 0, "settings are not run as commands")
    ok(vm.sh("ip link add wg-test type wireguard && ip link del wg-test")[0] == 0, "WireGuard is there")
    ok(vm.sh("test -c /dev/watchdog && pidof watchdog")[0] == 0, "watchdog is running")
    ok(vm.sh("pidof udhcpc && pidof ntpd")[0] == 0, "address renewal and clock are running")
    ok(vm.sh("test ! -e /proc/modules")[0] == 0, "kernel cannot load modules")

    before = vm.sh("pidof program")[1]
    vm.sh("kill -9 $(pidof program)")
    vm.wait_for("restart of the program", lambda: vm.sh("pidof program")[1] not in ("", before))
    vm.wait_for("/health after a restart", lambda: vm.run(*curl, "http://localhost:5080/health")[0] == 0)
    ok(True, "a program that dies is started again")

    available = int(vm.sh("awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo")[1])
    ok(available >= MIN_AVAILABLE_MB, f"{available} of {MEMORY_MB} MB left (at least {MIN_AVAILABLE_MB})")

    vm.ask("guest-shutdown", mode="powerdown")
    vm.qemu.wait(timeout=60)
    ok(True, "shuts down when asked")


def test_wrong_program(vm: Vm):
    vm.wait_for("refusal", lambda: "not the expected one" in vm.log.read_text(errors="replace"))
    vm.wait_for("guest agent", lambda: vm.ask("guest-ping") is not None)
    ok(vm.sh("pidof program || test -e /var/lib/cloud/instance/boot-finished")[0] != 0,
       "a program with the wrong checksum never runs, and the VM does not report ready")


def main():
    image, program = sys.argv[1:]
    NodeAgent.program = pathlib.Path(program).read_bytes()
    server = ThreadingHTTPServer(("127.0.0.1", 5100), NodeAgent)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    good = hashlib.sha256(NodeAgent.program).hexdigest()
    print(f"KVM: {'yes' if KVM else 'no'}", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        for test, sha256 in ((test_healthy, good), (test_wrong_program, "0" * 64)):
            vm = Vm(pathlib.Path(folder), test.__name__, image, sha256)
            try:
                test(vm)
            finally:
                vm.stop()


if __name__ == "__main__":
    main()
