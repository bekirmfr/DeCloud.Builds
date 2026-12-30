#!/usr/bin/env python3
"""Runs the relay program and relay-api.py side by side in a small network.

Usage, as root: ./test.py <relay-node program>

  1. Same requests to both, same answers. Where they differ on purpose, the
     request says why.
  2. Real traffic through the new one: between peers, to a custom port, and the
     ways that must be closed.
  3. Restart: peers and custom ports are back.
  4. Load: 150 peers, all connected, and the memory that takes.

The network is made of Linux network namespaces on one bridge, like the host's
virbr0. Needs iproute2, nftables, iptables, wireguard-tools and, where the kernel
has no WireGuard, wireguard-go as `wireguard`. The new program runs as an
ordinary user with only the two rights it needs.
"""
import base64
import hashlib
import hmac
import http.client
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = pathlib.Path(__file__).resolve().parent
HOST, OLD, NEW, ORCHESTRATOR = "192.168.122.1", "192.168.122.10", "192.168.122.20", "192.168.122.30"
INTERNET = "203.0.113.9"
TOKEN, MACHINE_ID, VM_ID, NODE_ID = "relay-token", "machine-id", "vm-1", "node-1"
SUBNET = 4  # nodes are in 10.20.4.x, their system VMs in 10.20.5.x
PEERS = 150
MAX_MEMORY_MB = 40  # for the program with 150 peers
KERNEL_WIREGUARD = subprocess.run(
    "ip link add wgtest type wireguard && ip link del wgtest", shell=True, capture_output=True).returncode == 0
# wireguard-go only listens to root. There the program is root without its powers.
USER = 65534 if KERNEL_WIREGUARD else 0

processes: list[subprocess.Popen] = []


def sh(command: str, check=True) -> str:
    done = subprocess.run(["bash", "-c", command], capture_output=True, text=True)
    if check and done.returncode:
        raise AssertionError(f"{command}\n{done.stdout}{done.stderr}")
    return done.stdout.strip()


def ok(condition, what: str):
    if not condition:
        raise AssertionError(what)
    print(f"ok: {what}", flush=True)


def eventually(check, what: str, seconds=20):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if check():
            return ok(True, what)
        time.sleep(0.3)
    ok(False, what)


def new_key() -> tuple[str, str]:
    private = sh("wg genkey")
    return private, sh(f"echo {private} | wg pubkey")


# ── The network ──────────────────────────────────────────────────────────────

def add_machine(name: str, address: str):
    sh(f"""ip netns add {name}
ip link add {name}-br type veth peer name eth0 netns {name}
ip link set {name}-br master br0 up
ip -n {name} addr add {address}/24 dev eth0
ip -n {name} link set lo up
ip -n {name} link set eth0 up
ip -n {name} route add default via {HOST}""")


def start(name: str, command: str, log: pathlib.Path, **env) -> subprocess.Popen:
    p = subprocess.Popen(["ip", "netns", "exec", name, "bash", "-c", command],
                         stdout=log.open("a"), stderr=subprocess.STDOUT, env={**os.environ, **env})
    processes.append(p)
    return p


def add_client(name: str, interface: str, private: str, address: str, server: str, server_key: str, port=0):
    """A WireGuard client in a namespace, like a node behind NAT."""
    if KERNEL_WIREGUARD:
        sh(f"ip -n {name} link add {interface} type wireguard")
    else:
        sh(f"ip netns exec {name} wireguard {interface}")
    sh(f"""ip netns exec {name} wg set {interface} private-key <(echo {private}) {f"listen-port {port}" if port else ""} \
  peer {server_key} endpoint {server}:51820 allowed-ips 10.20.0.0/16 persistent-keepalive 25
ip -n {name} addr add {address}/32 dev {interface}
ip -n {name} link set {interface} mtu 1220 up
ip -n {name} route add 10.20.0.0/16 dev {interface}""")


class Host(BaseHTTPRequestHandler):
    """The node agent and the orchestrator."""
    state = b""
    calls: list = []

    def do_GET(self):
        self.reply(200, self.state if self.path == "/api/obligations/relay/state" else b"host")

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        # The first call fails, as when the other side is still starting.
        first = not any(path == self.path for path, *_ in self.calls)
        self.calls.append((self.path, self.headers["X-Relay-Token"], body))
        self.reply(200 if not first or self.path.endswith("nat-ready") else 503, b"{}")

    def reply(self, code: int, body: bytes):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


# ── Requests ─────────────────────────────────────────────────────────────────

def ask(address: str, method: str, path: str, body=None, token=TOKEN, port=8080):
    c = http.client.HTTPConnection(address, port, timeout=5)
    headers = {"Authorization": f"Bearer {token}"} if token is not None else {}
    data = body if isinstance(body, (str, type(None))) else json.dumps(body)
    try:
        c.request(method, path, data, headers)
        r = c.getresponse()
        text = r.read()
        kind = r.headers["Content-Type"], r.headers["Cache-Control"]
    finally:
        c.close()
    if kind[0] and kind[0].startswith("application/json"):
        return r.status, kind, json.loads(text)
    return r.status, kind, text


# Differ between two machines or two moments, so only their presence counts.
VOLATILE = {"timestamp", "uptime_seconds", "cpu_percent", "memory_percent", "endpoint", "latest_handshake", "rx_bytes",
            "tx_bytes", "registration_age_seconds", "added_at", "age_seconds", "last_run", "total_runs", "message"}


# Another relay's network. The old one knew only relays with a /24.
OTHER_RELAY, OTHER_RELAY_OLD = "10.20.8.0/23", "10.20.8.0/24"


def comparable(v, key=""):
    if key in VOLATILE:
        return "..."
    if v == OTHER_RELAY_OLD:
        return OTHER_RELAY
    if isinstance(v, dict):
        return {k: comparable(x, k) for k, x in v.items()}
    if isinstance(v, list):
        return sorted((comparable(x) for x in v), key=lambda x: json.dumps(x, sort_keys=True))
    return v


def same(what: str, method: str, path: str, body=None, token=TOKEN, differs="", port=8080):
    """Asks both. With `differs`, the codes must be the two given there."""
    for_old = {**body, "allowed_ips": OTHER_RELAY_OLD} if isinstance(body, dict) and body.get("allowed_ips") == OTHER_RELAY else body
    old, new = ask(OLD, method, path, for_old, token, port), ask(NEW, method, path, body, token, port)
    if differs:
        old_code, new_code, why = differs
        return ok((old[0], new[0]) == (old_code, new_code), f"{what}: {old_code} is now {new_code}, {why}")
    a, b = ([r[0], r[1], comparable(r[2])] for r in (old, new))
    if a != b:
        raise AssertionError(f"{what}: different answers\nold: {a}\nnew: {b}")
    ok(True, f"{what}: same answer ({new[0]})")


def state_of(address: str) -> dict:
    return ask(address, "GET", "/api/relay/wireguard")[2]


def compare():
    reads = ["/health", "/api/relay/status", "/api/relay/wireguard", "/api/relay/cleanup/stats", "/api/relay/relay-peers",
             "/", "/index.html", "/static/dashboard.js", "/static/dashboard.css", "/static/none.js", "/nothing"]

    def read_all(when: str):
        for path in reads:
            same(f"{when}, GET {path}", "GET", path, token=None)

    read_all("empty")
    for token in (None, "", "wrong", TOKEN + "x"):
        same(f"POST with token {token!r}", "POST", "/api/relay/add-peer", {}, token=token)
    same("POST to nowhere", "POST", "/api/relay/nothing", {})

    node, vm, again, relay = (new_key()[1] for _ in range(4))
    add = "/api/relay/add-peer"
    a_node = {"public_key": node, "allowed_ips": f"10.20.{SUBNET}.2/32", "persistent_keepalive": 25,
              "description": "CGNAT node a", "parent_node_id": "node-2"}
    a_vm = {"public_key": vm, "allowed_ips": f"10.20.{SUBNET}.200/32", "description": "dht-1",
            "peer_type": "system-vm", "parent_node_id": NODE_ID}
    same("empty body", "POST", add)
    same("broken JSON", "POST", add, "{")
    same("missing field", "POST", add, {"public_key": node})
    same("no address", "POST", add, {"public_key": node, "allowed_ips": "/32"})
    same("bad key", "POST", add, {"public_key": "x", "allowed_ips": f"10.20.{SUBNET}.2/32"},
         differs=(500, 400, "it is the caller's mistake"))
    same("add a node", "POST", add, a_node)
    same("add it again", "POST", add, a_node)
    same("add a system VM", "POST", add, a_vm)
    same("add a node without details", "POST", add, {"public_key": again, "allowed_ips": f"10.20.{SUBNET}.4/32"})
    same("fill in its parent", "POST", add, {"public_key": again, "allowed_ips": f"10.20.{SUBNET}.4/32", "parent_node_id": "node-4"})
    read_all("with peers")

    renewed = new_key()[1]
    same("same address, new key", "POST", add, {**a_node, "public_key": renewed})
    same("the old key is out", "GET", "/api/relay/wireguard")

    r = {"public_key": relay, "endpoint": "198.51.100.7:51820", "allowed_ips": OTHER_RELAY, "relay_id": "relay-8"}
    same("add a relay", "POST", "/api/relay/add-relay-peer", r)
    same("relay with one address", "POST", "/api/relay/add-relay-peer", {**r, "allowed_ips": "10.20.8.1/32"})
    same("relay without a field", "POST", "/api/relay/add-relay-peer", {"public_key": relay})
    read_all("with a relay")
    same("cleanup", "POST", "/api/relay/cleanup", {})
    same("remove an unknown relay", "POST", "/api/relay/remove-relay-peer", {"public_key": node})
    same("remove the relay", "POST", "/api/relay/remove-relay-peer", {"public_key": relay})
    same("remove a peer", "POST", "/api/relay/remove-peer", {"public_key": again})
    same("remove it again", "POST", "/api/relay/remove-peer", {"public_key": again})
    same("remove without a key", "POST", "/api/relay/remove-peer", {"x": 1})

    f = {"public_port": 40001, "tunnel_ip": f"10.20.{SUBNET}.2", "tunnel_port": 40001, "protocol": "both"}
    forward = "/api/relay/add-port-forward"
    same("open a port", "POST", forward, f)
    same("open without a field", "POST", forward, {"public_port": 40001})
    same("open for another protocol", "POST", forward, {**f, "protocol": "icmp"})
    same("open to elsewhere", "POST", forward, {**f, "tunnel_ip": "8.8.8.8"})
    same("close with the target", "POST", "/api/relay/remove-port-forward", f)
    same("close as the node agent does", "POST", "/api/relay/remove-port-forward", {"public_port": 40001, "protocol": "both"},
         differs=(400, 200, "so a closed port is really closed"))
    same("open one of the relay's own ports", "POST", forward, {**f, "public_port": 51820},
         differs=(200, 400, "it would cut the relay off"))
    same("close all ports", "POST", "/api/relay/flush-port-forwards")
    same("the end", "GET", "/api/relay/wireguard")

    same("take the orchestrator's address", "POST", add, {"public_key": again, "allowed_ips": "10.20.0.1/32"},
         differs=(200, 400, "a node may only have an address of this relay"))
    ok("10.20.0.1/32" in [p["allowed_ips"] for p in state_of(NEW)["peers"]], "the orchestrator is still connected to the new one")

    # Known bug of the old one: it says yes and keeps the old address.
    for address in (OLD, NEW):
        ask(address, "POST", add, {**a_vm, "allowed_ips": f"10.20.{SUBNET}.201/32"})
    has = [f"10.20.{SUBNET}.201/32" in [p["allowed_ips"] for p in state_of(a)["peers"]] for a in (OLD, NEW)]
    ok(has == [False, True], "a known VM that asks for a new address now gets it")

    ok(ask(NEW, "GET", "/api/relay/status", port=80)[0] == 200, "status on port 80, where the node agent reads it")


# ── Traffic ──────────────────────────────────────────────────────────────────

def add_node(relay_key: str, name: str, address: str, ip: str) -> str:
    """A machine with a tunnel to the new relay and a web server."""
    add_machine(name, address)
    private, public = new_key()
    ask(NEW, "POST", "/api/relay/add-peer", {"public_key": public, "allowed_ips": f"{ip}/32", "persistent_keepalive": 25})
    add_client(name, f"wg-{name}", private, ip, NEW, relay_key)
    return public


def curl(name: str, url: str) -> str:
    return sh(f"ip netns exec {name} curl -s -m 3 {url} || echo NO-ANSWER")


def traffic(relay_key: str, folder: pathlib.Path):
    one, two, relay = f"10.20.{SUBNET}.11", f"10.20.{SUBNET + 1}.12", f"10.20.{SUBNET}.254"
    first = add_node(relay_key, "first", "192.168.122.41", one)
    add_node(relay_key, "second", "192.168.122.42", two)
    for name in ("first", "second"):
        page = folder / name
        page.mkdir()
        (page / "index.html").write_text(f"{name}\n")
        start(name, f"exec python3 -m http.server --directory {page} 45000", folder / f"{name}.log")

    eventually(lambda: curl("first", f"http://{two}:45000") == "second", "nodes reach each other through the relay")
    eventually(lambda: curl("orch", f"http://{one}:45000") == "first", "the orchestrator reaches a node")
    ok('"healthy"' in curl("orch", f"http://{relay}:8080/health"), "the orchestrator reaches the relay's API")
    ok(all('"Forbidden"' in curl("first", f"http://{relay}:{p}/api/relay/wireguard") for p in (80, 8080)),
       "a node can't read who else is connected")
    peers = {p["public_key"]: p for p in state_of(NEW)["peers"]}
    ok(peers[first]["latest_handshake"] > time.time() - 60 and peers[first]["rx_bytes"] > 0, "handshake and traffic are shown")
    ok(peers[first]["endpoint"].startswith("192.168.122.41:"), "the node's address is shown")

    port = {"public_port": 45000, "tunnel_ip": one, "tunnel_port": 45000, "protocol": "tcp"}
    ok(curl("host", f"http://{NEW}:45000") == "NO-ANSWER", "a port that nobody opened is closed")
    ask(NEW, "POST", "/api/relay/add-port-forward", port)
    ok(curl("host", f"http://{NEW}:45000") == "first", "a custom port reaches its node")
    ok(curl("first", f"http://{two}:45000") == "second", "traffic between nodes ignores custom ports")
    ask(NEW, "POST", "/api/relay/add-port-forward", {**port, "tunnel_ip": two})
    ok(curl("host", f"http://{NEW}:45000") == "second", "a port that is given to another node goes there")
    ask(NEW, "POST", "/api/relay/remove-port-forward", {"public_port": 45000, "protocol": "tcp"})
    ok(curl("host", f"http://{NEW}:45000") == "NO-ANSWER", "a removed port is closed")
    ask(NEW, "POST", "/api/relay/add-port-forward", port)

    # Ways that are closed. restart() shows that only the firewall closes them.
    sh(f"""ip -n first route add {INTERNET} dev wg-first
ip -n first route add {HOST} dev wg-first
ip netns exec first wg set wg-first peer {relay_key} allowed-ips 0.0.0.0/0
ip route add 10.20.0.0/16 via {NEW}""")
    start("new", f"exec python3 -m http.server --directory {folder / 'second'} 5200", folder / "closed.log")
    ok(not open_ways(), "no way from the tunnel to the internet, the host or other ports of the relay")


def open_ways() -> list[str]:
    asked = {"internet": f"http://{INTERNET}:5100", "host": f"http://{HOST}:5100", "relay": f"http://10.20.{SUBNET}.254:5200"}
    return [name for name, url in asked.items() if curl("first", url) != "NO-ANSWER"]


def restart(relay_key: str, folder: pathlib.Path, program: str, orchestrator_key: str, p: subprocess.Popen) -> subprocess.Popen:
    before = comparable(state_of(NEW)["peers"])
    p.kill()
    p.wait()
    ok(curl("host", f"http://{NEW}:45000") == "first", "traffic goes on while the program is down")
    sh("ip netns exec new nft flush ruleset")
    ok(open_ways() == ["internet", "host", "relay"], "without the firewall those ways would be open")
    # A restart of the VM: nothing is left but the disk.
    if KERNEL_WIREGUARD:
        sh("ip -n new link del wg-relay-server")
    else:
        for peer in sh("ip netns exec new wg show wg-relay-server peers").split():
            sh(f"ip netns exec new wg set wg-relay-server peer {peer} remove")
    p = start_new(folder, program, orchestrator_key)
    eventually(lambda: answers(NEW), "the relay is back")
    ok(comparable(state_of(NEW)["peers"]) == before, "with all its peers")
    for name in ("first", "second"):  # nodes notice within two minutes; do not wait for that
        sh(f"""ip netns exec {name} wg set wg-{name} peer {relay_key} remove
ip netns exec {name} wg set wg-{name} peer {relay_key} endpoint {NEW}:51820 allowed-ips 10.20.0.0/16 persistent-keepalive 25""")
    eventually(lambda: curl("host", f"http://{NEW}:45000") == "first", "with its custom ports")
    eventually(lambda: sum(c[0].endswith("nat-ready") for c in Host.calls) == 2, "and it tells the host again")
    return p


# ── Load ─────────────────────────────────────────────────────────────────────

def memory_mb(pid: int) -> int:
    fields = pathlib.Path(f"/proc/{pid}/status").read_text()
    return int(fields.split("VmRSS:")[1].split()[0]) // 1024


def load(relay_key: str, pid: int):
    before = memory_mb(pid)
    add_machine("many", "192.168.122.50")
    # With the kernel's WireGuard every peer is a real client. Without it, that
    # many would need more CPU than the relay itself.
    clients = PEERS if KERNEL_WIREGUARD else 10
    for n in range(PEERS):
        private, public = new_key()
        address = f"10.20.{SUBNET}.{20 + n}"
        code, _, _ = ask(NEW, "POST", "/api/relay/add-peer", {"public_key": public, "allowed_ips": f"{address}/32"})
        if code != 200:
            raise AssertionError(f"peer {n}: HTTP {code}")
        if n < clients:
            if KERNEL_WIREGUARD:
                sh(f"ip -n many link add wg{n} type wireguard")
            else:
                sh(f"ip netns exec many wireguard wg{n}")
            sh(f"""ip netns exec many wg set wg{n} private-key <(echo {private}) peer {relay_key} \
  endpoint {NEW}:51820 allowed-ips 10.20.0.0/16 persistent-keepalive 25
ip -n many addr add {address}/32 dev wg{n}
ip -n many link set wg{n} up""")
    ours = {f"10.20.{SUBNET}.{20 + n}/32" for n in range(clients)}
    connected = lambda: sum(p["latest_handshake"] > 0 and p["allowed_ips"] in ours for p in state_of(NEW)["peers"])
    eventually(lambda: connected() == clients, f"{PEERS} more peers, {clients} of them real and connected", 60)
    began = time.time()
    for _ in range(200):
        ask(NEW, "GET", "/api/relay/wireguard")
    took = (time.time() - began) / 200 * 1000
    after = memory_mb(pid)
    ok(after <= MAX_MEMORY_MB, f"program uses {after} MB with {PEERS + 5} peers (with a few: {before} MB); peer list in {took:.0f} ms")
    ok(curl("first", f"http://10.20.{SUBNET + 1}.12:45000") == "second", "traffic still flows")


# ── Set-up ───────────────────────────────────────────────────────────────────

def start_old(folder: pathlib.Path, private: str, orchestrator_key: str):
    """Today's relay, set up by hand the way its cloud-init does. Both relays have
    the same key, so only the new one may talk to the orchestrator's WireGuard."""
    metadata = {"relay_id": VM_ID, "relay_name": "relay-test", "region": "test", "max_capacity": 5, "node_id": NODE_ID, "api_token": TOKEN}
    (folder / "relay-metadata.json").write_text(json.dumps(metadata))
    (folder / "wg-relay-server.conf").write_text(f"""[Interface]
Address = 10.20.{SUBNET}.254/24
PrivateKey = {private}
ListenPort = 51820
MTU = 1220
[Peer]
PublicKey = {orchestrator_key}
Endpoint = {INTERNET}:51820
AllowedIPs = 10.20.0.1/32
PersistentKeepalive = 25
""")
    # Its fixed paths are private to it, in a mount namespace.
    start("old", f"""exec unshare -m bash -ec '
mkdir -p /etc/wireguard /etc/decloud /opt/decloud-relay /run/wireguard
for d in /etc/wireguard /etc/decloud /opt/decloud-relay /var/log /run/wireguard; do mount -t tmpfs tmpfs $d; done
cp {folder}/wg-relay-server.conf /etc/wireguard; cp {folder}/relay-metadata.json /etc/decloud
mkdir /opt/decloud-relay/static; cp {HERE}/assets/dashboard.* /opt/decloud-relay/static
wg-quick up wg-relay-server
exec python3 {HERE}/assets/relay-api.py'""", folder / "old.log",
          RELAY_HEALTH_COLDSTART_SEC="0", WG_QUICK_USERSPACE_IMPLEMENTATION="wireguard")


def start_new(folder: pathlib.Path, program: str, orchestrator_key: str) -> subprocess.Popen:
    rights = "+net_admin,+net_bind_service"
    return start("new", f"exec setpriv --reuid {USER} --regid {USER} --clear-groups --no-new-privs --bounding-set=-all,{rights} "
                 f"--inh-caps=-all,{rights} --ambient-caps=-all,{rights} {program}", folder / "new.log",
                 DECLOUD_NODE_ID=NODE_ID, DECLOUD_VM_ID=VM_ID, DECLOUD_VM_NAME="relay-test", DECLOUD_REGION="test",
                 RELAY_CAPACITY="5", RELAY_PUBLIC_IP="198.51.100.1", HOST_MACHINE_ID=MACHINE_ID,
                 RELAY_DATA_DIR=str(folder / "data"), ORCHESTRATOR_URL=f"http://{HOST}:5100", ORCHESTRATOR_IP=ORCHESTRATOR,
                 ORCHESTRATOR_PORT="51820", ORCHESTRATOR_PUBLIC_KEY=orchestrator_key, GOMEMLIMIT="64MiB")


def answers(address: str) -> bool:
    try:
        return ask(address, "GET", "/health")[0] == 200
    except OSError:
        return False


def announced(relay_key: str, private: str):
    sign = lambda secret, text: base64.b64encode(hmac.new(secret.encode(), text.encode(), hashlib.sha256).digest()).decode()
    eventually(lambda: len(Host.calls) >= 3, "the host, then the orchestrator are told, again after a failure", 45)
    ok(Host.calls[0] == ("/api/relay/nat-ready", sign(MACHINE_ID, f"{VM_ID}:{NEW}"), {"vmId": VM_ID, "vmIp": NEW}),
       "the message to the host is right")
    ok(Host.calls[2] == ("/api/relay/register-callback", sign(private, f"{NODE_ID}:{VM_ID}"), {
        "nodeId": NODE_ID, "relayVmId": VM_ID, "wireGuardPublicKey": relay_key, "wireGuardEndpoint": "198.51.100.1:51820",
        "relaySubnet": SUBNET, "tunnelIp": f"10.20.{SUBNET}.254"}), "the message to the orchestrator is right")


def run(program: str, folder: pathlib.Path):
    private, relay_key = new_key()
    orchestrator_private, orchestrator_key = new_key()
    Host.state = json.dumps({"wireGuardPrivateKey": private, "wireGuardPublicKey": relay_key,
                             "relaySubnet": f"10.20.{SUBNET}.0/23", "authToken": TOKEN}).encode()
    sh(f"""ip link set lo up; ip link add br0 type bridge; ip addr add {HOST}/24 dev br0; ip link set br0 up
ip addr add {INTERNET}/32 dev lo; ip netns attach host $$""")
    threading.Thread(target=ThreadingHTTPServer(("", 5100), Host).serve_forever, daemon=True).start()
    for name, address in (("old", OLD), ("new", NEW), ("orch", ORCHESTRATOR)):
        add_machine(name, address)
    add_client("orch", "wg-orch", orchestrator_private, "10.20.0.1", NEW, relay_key, port=51820)

    (folder / "data").mkdir()
    os.chown(folder / "data", USER, USER)
    folder.chmod(0o755)
    if not KERNEL_WIREGUARD:
        sh("ip netns exec new wireguard wg-relay-server")
    start_old(folder, private, orchestrator_key)
    p = start_new(folder, program, orchestrator_key)
    for name, address in (("old", OLD), ("new", NEW)):
        eventually(lambda: answers(address), f"{name} relay answers")

    compare()
    traffic(relay_key, folder)
    announced(relay_key, private)

    p = restart(relay_key, folder, program, orchestrator_key, p)
    load(relay_key, p.pid)
    p.terminate()
    ok(p.wait(10) == 0, "stops when asked")


def main():
    if os.environ.get("RELAY_TEST_INSIDE") != "1":
        # Everything happens in namespaces that vanish with the test.
        program = os.path.abspath(sys.argv[1])
        command = ["unshare", "--net", "--mount", "--pid", "--fork", "--kill-child", "--mount-proc",
                   sys.executable, str(HERE / "test.py"), program]
        sys.exit(subprocess.run(command, env={**os.environ, "RELAY_TEST_INSIDE": "1"}).returncode)
    sh("mkdir -p /run/netns /run/wireguard; mount -t tmpfs tmpfs /run/netns; mount -t tmpfs tmpfs /run/wireguard")
    print(f"WireGuard: {'kernel' if KERNEL_WIREGUARD else 'wireguard-go'}", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        folder = pathlib.Path(folder)
        try:
            run(sys.argv[1], folder)
        except BaseException:
            for log in sorted(folder.glob("*.log")):
                print(f"--- {log.name} ---\n{log.read_text(errors='replace')[-3000:]}")
            raise


if __name__ == "__main__":
    main()
