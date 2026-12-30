#!/usr/bin/env python3
"""Starts the image the way the node agent does and runs the node agent's checks.

Usage: ./test.py <system-vm-amd64.qcow2> <dht-node program> <relay-node program> <blockstore-node program>

The virtual hardware follows the domain XML in the node agent's LibvirtVmManager.
This script plays the node agent on port 5100. Needs qemu-system-x86_64,
qemu-img and genisoimage; uses KVM when it is there. As root, on a kernel with
WireGuard, and with wireguard-tools, the relay gets real connections.
As root, the block store also gets a data disk from a Debian VM.

BLOCKS and CUTS change how many blocks the block store gets and how many times its
power is cut.
"""
import base64
import hashlib
import json
import os
import pathlib
import random
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MEMORY_MB = 128  # what the DHT and relay VMs get
STORE_MEMORY_MB = 192
MIN_AVAILABLE_MB = 40  # must be left once the program runs
KVM = os.access("/dev/kvm", os.R_OK | os.W_OK)
START_TIMEOUT = 180  # without KVM, or on a slow disk
RELAY_PEERS = 150
RELAY_TOKEN = STORE_TOKEN = "secret-token"
BLOCKS = int(os.environ.get("BLOCKS", 1000))
CUTS = int(os.environ.get("CUTS", 20))
STORE_PORT = 5090
STORE_DIR = "/var/lib/decloud-blockstore"
MIB = 1024 * 1024
WIREGUARD = os.geteuid() == 0 and subprocess.run(
    "ip link add wgtest type wireguard && ip link del wgtest", shell=True, capture_output=True).returncode == 0


def key() -> str:
    return base64.b64encode(os.urandom(32)).decode()


STATE = json.dumps({
    "ed25519PrivateKeyBase64": key(),
    "wireGuardPrivateKey": key(),
    "relaySubnet": "10.20.4.0/24",
    "authToken": RELAY_TOKEN,
    "storageQuotaBytes": 10 * 1024 * MIB,
}).encode()

DHT = """
  DHT_LISTEN_PORT=4001
  DHT_API_PORT=5080
  DHT_DATA_DIR=/var/lib/decloud-dht
  DECLOUD_STANDALONE=1
  GOMEMLIMIT=64MiB"""
RELAY = f"""
  RELAY_DATA_DIR=/var/lib/decloud-relay
  RELAY_CAPACITY=50
  RELAY_PUBLIC_IP=198.51.100.1
  HOST_MACHINE_ID=machine
  ORCHESTRATOR_URL=http://10.0.2.2:5100
  ORCHESTRATOR_IP=10.0.2.2
  ORCHESTRATOR_PORT=51821
  ORCHESTRATOR_PUBLIC_KEY={key()}
  GOMEMLIMIT=64MiB"""


STORE = f"""
  BLOCKSTORE_LISTEN_PORT=5001
  BLOCKSTORE_API_PORT={STORE_PORT}
  BLOCKSTORE_DISK_DIR={STORE_DIR}
  BLOCKSTORE_NODE_ID=node
  BLOCKSTORE_VM_ID=vm
  ORCHESTRATOR_URL=http://192.0.2.1
  DECLOUD_VM_NAME=store-1
  DECLOUD_STANDALONE=1
  GOMEMLIMIT=96MiB"""


class NodeAgent(BaseHTTPRequestHandler):
    programs: dict = {}
    calls: list = []

    def do_GET(self):
        body = self.programs.get(self.path) or (STATE if self.path.endswith("/state") else None)
        # Everything else is "not ready yet", such as the relay config.
        self.send_response(200 if body else 202)
        self.send_header("Content-Length", str(len(body or b"")))
        self.end_headers()
        self.wfile.write(body or b"")

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.calls.append(self.path)
        self.send_response(200)
        self.end_headers()

    def log_message(self, *args):
        pass


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Vm:
    def __init__(self, folder: pathlib.Path, name: str, image: str, program: str, sha256: str, env: str,
                 memory: int = MEMORY_MB, data: pathlib.Path | None = None, slow: str = ""):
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
  PROGRAM_URL=http://10.0.2.2:5100{program}
  PROGRAM_SHA256={sha256}{env}
  DECLOUD_NODE_ID=node
  DECLOUD_VM_ID=vm
  NOT_RUN=a b $(touch /run/injected) `touch /run/injected` ; touch /run/injected

packages:
  - qemu-guest-agent
""")
        subprocess.run(["genisoimage", "-quiet", "-output", seed, "-volid", "cidata", "-joliet", "-rock",
                        settings / "user-data", settings / "meta-data"], check=True)
        self.memory = memory
        data_disk = [
            "-device", "pcie-root-port,id=r5,chassis=5",
            "-drive", f"file={data},if=none,id=data,format={data.suffix[1:]}{slow}",
            "-device", "virtio-blk-pci,drive=data,bus=r5,serial=decloud-data",
        ] if data else []
        self.port = free_port()
        accel = ["-accel", "kvm", "-cpu", "host"] if KVM else ["-accel", "tcg", "-cpu", "max"]
        self.command = [
            "qemu-system-x86_64", "-machine", "q35", *accel, "-smp", "1", "-m", str(memory),
            "-device", "pcie-root-port,id=r1,chassis=1", "-device", "pcie-root-port,id=r2,chassis=2",
            "-device", "pcie-root-port,id=r3,chassis=3", "-device", "pcie-root-port,id=r4,chassis=4",
            "-drive", f"file={disk},if=none,id=disk,format=qcow2{slow}",
            "-device", "virtio-blk-pci,drive=disk,bus=r1,bootindex=1",
            "-drive", f"file={seed},if=none,id=seed,format=raw,readonly=on", "-device", "ide-cd,drive=seed,bus=ide.0",
            "-netdev", f"user,id=net,hostfwd=udp:127.0.0.1:51820-:51820,"
            f"hostfwd=tcp:127.0.0.1:{self.port}-:{STORE_PORT}", "-device", "virtio-net-pci,netdev=net,bus=r2",
            "-device", "virtio-serial-pci,bus=r3",
            "-chardev", f"socket,id=agent,path={self.agent_path},server=on,wait=off",
            "-device", "virtserialport,chardev=agent,name=org.qemu.guest_agent.0",
            "-device", "virtio-rng-pci,bus=r4", "-vga", "qxl",
            "-device", "i6300esb", "-watchdog-action", "reset",
            "-display", "none", "-monitor", "none", "-serial", f"file:{self.log}",
            *data_disk,
        ]
        self.start()

    def start(self):
        self.agent = None
        self.qemu = subprocess.Popen(self.command)

    def ask(self, command: str, **arguments):
        """One call to the guest agent; None when it does not answer."""
        try:
            if self.agent is None:
                s = socket.socket(socket.AF_UNIX)
                s.settimeout(5)
                s.connect(str(self.agent_path))
                self.agent = s.makefile("rw")
                # Skip answers to questions from before a restart.
                number = int.from_bytes(os.urandom(4))
                self.agent.write(json.dumps({"execute": "guest-sync", "arguments": {"id": number}}) + "\n")
                self.agent.flush()
                while json.loads(self.agent.readline()).get("return") != number:
                    pass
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


CURL = ("/usr/bin/curl", "-s", "-m", "5", "--fail-with-body")


def wait_until_healthy(vm: Vm, port: int):
    began = time.time()
    vm.wait_for("set-up marker", lambda: vm.sh("test -f /var/lib/cloud/instance/boot-finished")[0] == 0)
    vm.wait_for("/health", lambda: vm.run(*CURL, f"http://localhost:{port}/health")[0] == 0)
    ok(True, f"set up and healthy after {time.time() - began:.0f} s")


def check_memory(vm: Vm, when: str):
    available = int(vm.sh("awk '/MemAvailable/ {print int($2 / 1024)}' /proc/meminfo")[1])
    ok(available >= MIN_AVAILABLE_MB, f"{when}: {available} of {vm.memory} MB left (at least {MIN_AVAILABLE_MB})")


def check_confined(vm: Vm, data: str):
    """What someone who takes over the program could do."""
    ok(vm.sh("stat -c %U /proc/$(pidof program)")[1].strip() == "program", "the program does not run as root")
    # NET_BIND_SERVICE is right 10 and NET_ADMIN 12.
    rights = vm.sh("grep -E 'Cap(Eff|Bnd)|NoNewPrivs' /proc/$(pidof program)/status")[1].split()
    ok(rights == ["CapEff:", "0000000000001400", "CapBnd:", "0000000000001400", "NoNewPrivs:", "1"], "it has two rights and can get no more")
    ok(vm.sh("touch /etc/x || touch /usr/x || touch /boot/x")[0] != 0, "not even root writes to the system disk")
    writable = vm.sh("setpriv --reuid program --regid program --clear-groups bash -c '"
                     "find / /var /run -xdev -type d 2>/dev/null | while read -r d; do [ -w \"$d\" ] && echo \"$d\"; done'")[1].split()
    others = [d for d in writable if not d.startswith(data)]
    ok(data in writable and set(others) <= {"/tmp", "/var/tmp"}, f"the program writes only to its own folder and the temporary ones ({others})")


def test_dht(vm: Vm):
    wait_until_healthy(vm, 5080)
    ok(vm.run(*CURL, "http://localhost:5080/health/mesh")[0] == 0, "/health/mesh answers")
    check_confined(vm, "/var/lib/decloud-dht")

    ok(vm.sh("test ! -e /run/injected")[0] == 0, "settings are not run as commands")
    ok(vm.sh("ip link add wg-test type wireguard && ip link del wg-test")[0] == 0, "WireGuard is there")
    ok(vm.sh("test -c /dev/watchdog && pidof watchdog")[0] == 0, "watchdog is running")
    ok(vm.sh("pidof udhcpc && pidof ntpd")[0] == 0, "address renewal and clock are running")
    ok(vm.sh("test ! -e /proc/modules")[0] == 0, "kernel cannot load modules")

    before = vm.sh("pidof program")[1]
    vm.sh("kill -9 $(pidof program)")
    vm.wait_for("restart of the program", lambda: vm.sh("pidof program")[1] not in ("", before))
    vm.wait_for("/health after a restart", lambda: vm.run(*CURL, "http://localhost:5080/health")[0] == 0)
    ok(True, "a program that dies is started again")

    check_memory(vm, "DHT")
    test_frozen_vm(vm, 5080)

    vm.ask("guest-shutdown", mode="powerdown")
    vm.qemu.wait(timeout=60)
    ok(True, "shuts down when asked")


def boot_id(vm: Vm) -> str:
    return vm.sh("cat /proc/sys/kernel/random/boot_id")[1]


def test_frozen_vm(vm: Vm, port: int):
    """Nothing in the VM runs any more, so nothing feeds the watchdog."""
    first = boot_id(vm)
    began = time.time()
    vm.ask("guest-exec", path="/bin/sh", arg=["-c", "kill -STOP -1"])
    vm.wait_for("freeze", lambda: vm.ask("guest-ping") is None)
    vm.wait_for("restart by the watchdog", lambda: boot_id(vm) not in ("", first))
    wait_until_healthy(vm, port)
    ok(True, f"a frozen VM was back by itself after {time.time() - began:.0f} s")


def relay_status(vm: Vm) -> dict:
    return json.loads(vm.run(*CURL, "http://localhost:8080/api/relay/wireguard")[1])


def test_relay(vm: Vm):
    wait_until_healthy(vm, 8080)
    check_confined(vm, "/var/lib/decloud-relay")
    ok(vm.run(*CURL, "http://localhost:80/api/relay/status")[0] == 0, "status on port 80")
    vm.wait_for("start messages", lambda: len(NodeAgent.calls) >= 2)
    ok(NodeAgent.calls == ["/api/relay/nat-ready", "/api/relay/register-callback"], "the host and the orchestrator are told")
    check_memory(vm, "relay, no nodes")

    public = json.loads(vm.run(*CURL, "http://localhost:8080/api/relay/status")[1])["wireguard_public_key"]
    post = f"curl -sf -H 'Authorization: Bearer {RELAY_TOKEN}' http://localhost:8080/api/relay"
    commands, clients = [], []
    for n in range(RELAY_PEERS):
        private = key()
        peer = subprocess.run(["wg", "pubkey"], input=private, capture_output=True, text=True, check=True).stdout.strip() if WIREGUARD else key()
        commands.append(f"""{post}/add-peer -d '{{"public_key": "{peer}", "allowed_ips": "10.20.4.{n + 1}/32"}}' >/dev/null || exit 1""")
        clients.append((f"wgt{n}", private))
    for start in range(0, RELAY_PEERS, 25):
        ok(vm.sh("\n".join(commands[start:start + 25]))[0] == 0, f"nodes {start + 1} to {start + 25} added")
    ok(vm.sh(f"""{post}/add-port-forward -d '{{"public_port": 40001, "tunnel_ip": "10.20.4.1", "tunnel_port": 40001, "protocol": "both"}}'""")[0] == 0,
       "a custom port can be opened")
    if WIREGUARD:
        try:
            for name, private in clients:
                subprocess.run(["bash", "-ec", f"""ip link add {name} type wireguard
wg set {name} private-key <(echo {private}) peer {public} endpoint 127.0.0.1:51820 persistent-keepalive 5
ip link set {name} up"""], check=True)
            vm.wait_for("connections", lambda: sum(p["latest_handshake"] > 0 for p in relay_status(vm)["peers"]) == RELAY_PEERS)
            check_memory(vm, f"relay, {RELAY_PEERS} nodes connected")
        finally:
            for name, _ in clients:
                subprocess.run(["ip", "link", "del", name], capture_output=True)
    else:
        print("skipped: real connections (needs root and WireGuard)", flush=True)
        check_memory(vm, f"relay, {RELAY_PEERS} nodes known")

    # As the watchdog does it: no shutdown, only the disk is left.
    before = relay_status(vm)["peer_count"]
    first = boot_id(vm)
    vm.ask("guest-exec", path="/sbin/reboot", arg=["-f"])
    vm.wait_for("restart", lambda: boot_id(vm) not in ("", first))
    wait_until_healthy(vm, 8080)
    ok(relay_status(vm)["peer_count"] == before == RELAY_PEERS + 1, "all nodes are known again after a hard restart")


def refused(vm: Vm, message: str):
    vm.wait_for("refusal", lambda: message in vm.log.read_text(errors="replace"))
    vm.wait_for("guest agent", lambda: vm.ask("guest-ping") is not None)
    return vm.sh("pidof program || test -e /var/lib/cloud/instance/boot-finished")[0] != 0


def test_wrong_program(vm: Vm):
    ok(refused(vm, "not the expected one"),
       "a program with the wrong checksum never runs, and the VM does not report ready")


class Blocks:
    """The node agent's side of the block store: what the store confirmed must stay."""

    def __init__(self):
        self.confirmed: dict[str, str] = {}  # name: SHA256

    def request(self, vm: Vm, path: str, data: bytes | None = None) -> bytes:
        request = urllib.request.Request(f"http://127.0.0.1:{vm.port}{path}", data=data,
                                         headers={"Authorization": f"Bearer {STORE_TOKEN}"})
        with urllib.request.urlopen(request, timeout=30) as answer:
            return answer.read()

    def write(self, vm: Vm, size: int):
        data = os.urandom(size)
        name = json.loads(self.request(vm, "/blocks?owner=vm-1&manifestVersion=1", data))["cid"]
        self.confirmed[name] = hashlib.sha256(data).hexdigest()

    def write_many(self, vm: Vm, count: int, size: int):
        try:
            with ThreadPoolExecutor(8) as pool:
                for _ in pool.map(lambda _: self.write(vm, size), range(count)):
                    pass
        except OSError as e:
            time.sleep(10)  # init starts a program again that ended
            raise AssertionError(f"the store broke off: {e}\n--- console ---\n{vm.log.read_text(errors='replace')[-4000:]}") from e

    def write_until_power_cut(self, vm: Vm):
        def writer():
            while True:
                try:
                    self.write(vm, random.choice((4096, 65536, MIB)))
                except (OSError, ValueError):  # ValueError: cut off in the answer
                    return
        before = len(self.confirmed)
        with ThreadPoolExecutor(8) as pool:
            for _ in range(8):
                pool.submit(writer)
            while len(self.confirmed) == before and vm.qemu.poll() is None:
                time.sleep(0.01)
            time.sleep(random.uniform(0, 2))
            vm.stop()

    def check(self, vm: Vm, what: str):
        def intact(block):
            name, sha256 = block
            try:
                return hashlib.sha256(self.request(vm, f"/blocks/{name}")).hexdigest() == sha256
            except urllib.error.HTTPError:
                return False
        with ThreadPoolExecutor(8) as pool:
            lost = list(pool.map(intact, self.confirmed.items())).count(False)
        ok(lost == 0, f"{what}: {len(self.confirmed)} confirmed blocks, {lost} lost or changed")


def test_blockstore(folder: pathlib.Path, image: str, sha256: str):
    vms: list[Vm] = []

    def start(name: str, data: pathlib.Path | None, slow: str = "") -> Vm:
        if vms:
            vms[-1].stop()
        vms.append(Vm(folder, name, image, "/blockstore", sha256, STORE, STORE_MEMORY_MB, data, slow))
        return vms[-1]

    def copy(name: str) -> pathlib.Path:
        """The data disk as a raw file, to change single bytes in it."""
        raw = folder / f"{name}.raw"
        subprocess.run(["qemu-img", "convert", "-O", "raw", data, raw], check=True)
        return raw

    try:
        data = folder / "data.qcow2"
        subprocess.run(["qemu-img", "create", "-q", "-f", "qcow2", data, "10G"], check=True)
        # ORCHESTRATOR_URL leads nowhere: a store must come up without the internet.
        vm = start("store", data)
        wait_until_healthy(vm, STORE_PORT)
        ok(vm.run(*CURL, f"http://localhost:{STORE_PORT}/health/mesh")[0] == 0, "/health/mesh answers")
        check_confined(vm, STORE_DIR)
        ok(vm.sh("cat /proc/sys/net/ipv4/tcp_congestion_control")[1].strip() == "bbr", "copies stay fast on long, shaky routes (BBR)")
        ok("store-1" in vm.run(*CURL, "http://localhost:8080/")[1], "the dashboard is there")
        ok(vm.run(*CURL, "http://localhost:8080/stats")[0] == 0 and vm.run(*CURL, "http://localhost:8080/owners")[0] != 0,
           "it shows what the page needs and nothing else")
        ok(vm.run(*CURL, f"http://localhost:{STORE_PORT}/manifests")[0] != 0, "being in the VM gives no rights")

        blocks = Blocks()
        blocks.write_many(vm, 100, 4096)
        blocks.write_many(vm, 100, MIB)
        check_memory(vm, "block store, 100 blocks of 1 MB")

        for cut in range(1, CUTS + 1):
            blocks.write_until_power_cut(vm)
            vm.start()
            wait_until_healthy(vm, STORE_PORT)
            blocks.check(vm, f"power cut {cut} while writing")
        check_memory(vm, "block store after a restart")

        vm.stop()
        subprocess.run(["qemu-img", "resize", "-q", data, "12G"], check=True)
        vm = start("store-replaced", data)
        wait_until_healthy(vm, STORE_PORT)
        blocks.check(vm, "VM replaced")
        ok(int(vm.sh(f"df -m {STORE_DIR} | awk 'END {{print $2}}'")[1]) > 11000, "a larger data disk is used in full")

        # Like the VPS disk in the evening: a few answers per second.
        vm = start("store-slow", data, slow=",throttling.iops-total=40,throttling.bps-total=2000000")
        wait_until_healthy(vm, STORE_PORT)
        blocks.write(vm, MIB)
        ok(True, "works on a slow disk")
        vm.stop()

        raw = copy("damaged")
        # The way back to a Debian VM: its tools must accept the disk as this VM left it.
        first, second = (subprocess.run(["e2fsck", mode, raw], capture_output=True).returncode for mode in ("-fy", "-fn"))
        ok(first < 4 and second == 0, "the disk tools of this machine can use the disk too")
        with open(raw, "r+b") as f:
            f.seek(1024)
            f.write(bytes(1024))  # the main superblock
        vm = start("store-damaged", raw)
        wait_until_healthy(vm, STORE_PORT)
        blocks.check(vm, "damaged disk repaired")
        vm.stop()

        with open(raw, "r+b") as f:
            for group in (0, 1, 3, 5, 7, 9, 25, 27, 49, 81):  # all copies of the superblock
                f.seek(group * 128 * MIB)
                f.write(b"x" * 8192)
        vm = start("store-destroyed", raw)
        ok(refused(vm, "cannot repair the data disk"), "a disk beyond repair is not used, and the VM does not report ready")
        vm.stop()
        with open(raw, "rb") as f:
            ok(f.read(8192) == b"x" * 8192, "and it is not formatted")
        raw.unlink()

        ok(refused(start("store-no-disk", None), "no data disk"), "a missing data disk is noticed")

        many = folder / "many.qcow2"
        subprocess.run(["qemu-img", "create", "-q", "-f", "qcow2", many, "10G"], check=True)
        vm = start("store-many", many)
        wait_until_healthy(vm, STORE_PORT)
        blocks = Blocks()
        began = time.time()
        blocks.write_many(vm, BLOCKS, 4096)
        ok(True, f"{BLOCKS} blocks stored in {time.time() - began:.0f} s")
        check_memory(vm, f"block store, {BLOCKS} blocks")
        vm.stop()
        vm.start()
        wait_until_healthy(vm, STORE_PORT)
        check_memory(vm, f"block store, {BLOCKS} blocks, after a restart")

        if os.geteuid() == 0:
            # As Debian 12 formats it and its store leaves it: all files belong to root.
            debian, files = folder / "debian.raw", folder / "files"
            content = os.urandom(MIB)
            digest = hashlib.sha256(content).digest()
            # CIDv1, raw, SHA-256; the file name is the hash in base 32.
            name = "b" + base64.b32encode(bytes([1, 0x55, 0x12, 32]) + digest).decode().lower().rstrip("=")
            file = base64.b32encode(bytes([0x12, 32]) + digest).decode().rstrip("=")
            block = files / "blocks" / file[-3:-1] / f"{file}.data"
            block.parent.mkdir(parents=True)
            block.write_bytes(content)
            (files / "blocks" / "SHARDING").write_text("/repo/flatfs/shard/v1/next-to-last/2\n")
            subprocess.run(["truncate", "-s", "10G", debian], check=True)
            subprocess.run(["mkfs.ext4", "-q", "-m", "0", "-O", "^orphan_file,^metadata_csum_seed", "-d", files, debian], check=True)
            vm = start("store-debian", debian)
            wait_until_healthy(vm, STORE_PORT)
            blocks = Blocks()
            blocks.confirmed[name] = hashlib.sha256(content).hexdigest()
            blocks.write(vm, MIB)
            blocks.check(vm, "disk from a Debian VM")
    finally:
        for vm in vms:
            vm.stop()


def main():
    image, dht, relay, store = sys.argv[1:]
    NodeAgent.programs = {"/dht": pathlib.Path(dht).read_bytes(), "/relay": pathlib.Path(relay).read_bytes(),
                          "/blockstore": pathlib.Path(store).read_bytes()}
    server = ThreadingHTTPServer(("127.0.0.1", 5100), NodeAgent)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    sha256 = lambda program: hashlib.sha256(NodeAgent.programs[program]).hexdigest()
    print(f"KVM: {'yes' if KVM else 'no'}", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        for test, program, expected, env in ((test_dht, "/dht", sha256("/dht"), DHT), (test_relay, "/relay", sha256("/relay"), RELAY),
                                             (test_wrong_program, "/dht", "0" * 64, DHT)):
            vm = Vm(pathlib.Path(folder), test.__name__, image, program, expected, env)
            try:
                test(vm)
            finally:
                vm.stop()
        test_blockstore(pathlib.Path(folder), image, sha256("/blockstore"))


if __name__ == "__main__":
    main()
