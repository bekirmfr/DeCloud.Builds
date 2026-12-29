package mesh

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

// fakeAgent plays the node agent.
type fakeAgent struct {
	*httptest.Server
	relay       string // wg-config answer; "" = 202, relay not assigned
	key         string
	enrollCode  int
	enrollments []map[string]string
}

func newFakeAgent(t *testing.T) (*fakeAgent, *Agent) {
	key, err := wgtypes.GeneratePrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeAgent{key: key.String(), enrollCode: http.StatusOK}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/obligations/dht/state":
			json.NewEncoder(w).Encode(map[string]string{
				"ed25519PrivateKeyBase64": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
				"wireGuardPrivateKey":     f.key,
				"authToken":               "secret",
			})
		case "/api/obligations/dht/wg-config":
			if f.relay == "" {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			io.WriteString(w, f.relay)
		case "/api/relay/wg-mesh-enroll":
			var body map[string]string
			json.NewDecoder(r.Body).Decode(&body)
			f.enrollments = append(f.enrollments, body)
			w.WriteHeader(f.enrollCode)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.Close)
	return f, NewAgent("dht", f.URL)
}

type fakeTunnel struct {
	configured []relayConfig
	handshake  time.Time
	err        error
}

func (f *fakeTunnel) configure(_ wgtypes.Key, c relayConfig) error {
	f.configured = append(f.configured, c)
	return f.err
}

func (f *fakeTunnel) lastHandshake() (time.Time, error) { return f.handshake, nil }

const relayA = `{"relayEndpoint":"1.2.3.4:51820","relayPublicKey":"A","relayApiUrl":"http://x","tunnelIp":"10.20.1.7/24","mtu":1300}`

func newTestMesh(t *testing.T) (*VM, *fakeAgent, *fakeTunnel, *time.Time) {
	f, agent := newFakeAgent(t)
	f.relay = relayA
	tun := &fakeTunnel{}
	now := time.Unix(1_000_000, 0)
	m := &VM{Agent: agent, tunnel: tun, NodeID: "node", ID: "vm", AdvertiseIP: "10.20.1.7", now: func() time.Time { return now }}
	return m, f, tun, &now
}

func mustStep(t *testing.T, m *VM, want time.Duration) {
	t.Helper()
	wait, restart := m.step(context.Background())
	if restart != "" || wait != want {
		t.Fatalf("step = %v, %q; want %v and no restart", wait, restart, want)
	}
}

func TestMeshJoinsOnceWhileHandshakesAreFresh(t *testing.T) {
	m, f, tun, now := newTestMesh(t)
	for i := 0; i < 10; i++ {
		mustStep(t, m, checkInterval)
		*now = now.Add(checkInterval)
		tun.handshake = *now
	}
	if len(f.enrollments) != 1 || len(tun.configured) != 1 {
		t.Fatalf("%d enrollments, %d configurations; want 1 and 1", len(f.enrollments), len(tun.configured))
	}
	key, _ := wgtypes.ParseKey(f.key)
	got := f.enrollments[0]
	for k, want := range map[string]string{
		"public_key":     key.PublicKey().String(),
		"allowed_ips":    "10.20.1.7/32",
		"description":    "dht-vm",
		"peer_type":      "system-vm",
		"parent_node_id": "node",
	} {
		if got[k] != want {
			t.Errorf("%s = %q, want %q", k, got[k], want)
		}
	}
}

func TestMeshJoinsAgainWhenRelayForgetsUs(t *testing.T) {
	m, f, _, now := newTestMesh(t)
	mustStep(t, m, checkInterval)
	*now = now.Add(handshakeStale)
	mustStep(t, m, checkInterval)
	if len(f.enrollments) != 1 {
		t.Fatal("joined again before the relay had time to answer")
	}
	*now = now.Add(time.Second)
	mustStep(t, m, checkInterval)
	if len(f.enrollments) != 2 {
		t.Fatalf("%d enrollments, want 2", len(f.enrollments))
	}
}

func TestMeshRetriesUntilRelayAccepts(t *testing.T) {
	m, f, _, _ := newTestMesh(t)
	f.enrollCode = http.StatusBadGateway
	mustStep(t, m, retryInterval)
	f.enrollCode = http.StatusOK
	mustStep(t, m, checkInterval)
	if len(f.enrollments) != 2 {
		t.Fatalf("%d enrollments, want 2", len(f.enrollments))
	}
}

func TestMeshFollowsRelayChange(t *testing.T) {
	m, f, tun, _ := newTestMesh(t)
	mustStep(t, m, checkInterval)
	f.relay = strings.Replace(relayA, "1.2.3.4", "5.6.7.8", 1)
	mustStep(t, m, checkInterval)
	if n := len(tun.configured); n != 2 || tun.configured[1].RelayEndpoint != "5.6.7.8:51820" {
		t.Fatalf("configured %+v", tun.configured)
	}
}

func TestMeshRestartsForNewAddress(t *testing.T) {
	m, f, tun, _ := newTestMesh(t)
	f.relay = strings.Replace(relayA, "10.20.1.7", "10.20.2.7", 1)
	if _, restart := m.step(context.Background()); restart == "" {
		t.Fatal("no restart for a new tunnel address")
	}
	if len(tun.configured) != 0 {
		t.Fatal("tunnel changed before the restart")
	}
}

func TestMeshWaitsForRelayAndSurvivesAgentRestart(t *testing.T) {
	m, f, tun, now := newTestMesh(t)
	f.relay = ""
	mustStep(t, m, retryInterval)
	if len(tun.configured) != 0 {
		t.Fatal("tunnel set up without a relay")
	}
	f.relay = relayA
	mustStep(t, m, checkInterval)
	f.Close()
	tun.handshake = *now
	mustStep(t, m, checkInterval)
	if len(tun.configured) != 1 {
		t.Fatal("tunnel touched while the node agent was away")
	}
}

func TestMeshRetriesWhenTunnelFails(t *testing.T) {
	m, f, tun, _ := newTestMesh(t)
	tun.err = errors.New("no wireguard")
	mustStep(t, m, retryInterval)
	if len(f.enrollments) != 0 {
		t.Fatal("enrolled without a tunnel")
	}
}

func TestIncompleteIdentityIsRefused(t *testing.T) {
	f, agent := newFakeAgent(t)
	f.key = ""
	if _, err := agent.State(context.Background()); err == nil {
		t.Fatal("accepted an identity without a WireGuard key")
	}
}

func TestPeerAddr(t *testing.T) {
	answer := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/system-vms/dht/peer-info" || answer == "" {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, answer)
	}))
	defer srv.Close()
	agent := NewAgent("blockstore", srv.URL)
	if got, err := agent.PeerAddr(context.Background(), "dht"); err == nil {
		t.Errorf("address of a VM that isn't there: %s", got)
	}
	answer = `{"peerId":"x","ipAddress":"192.168.122.5","port":4001}`
	if got, err := agent.PeerAddr(context.Background(), "dht"); got != "/ip4/192.168.122.5/tcp/4001/p2p/x" {
		t.Errorf("PeerAddr = %q, %v", got, err)
	}
}

func TestJoin(t *testing.T) {
	_, agent := newFakeAgent(t)
	var body map[string]string
	var token string
	orch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/dht/join" {
			http.NotFound(w, r)
			return
		}
		token = r.Header.Get("X-DHT-Token")
		json.NewDecoder(r.Body).Decode(&body)
		io.WriteString(w, `{"success":true,"bootstrapPeers":["/ip4/10.20.1.8/tcp/4001/p2p/x"],"peerIdRegistered":true}`)
	}))
	defer orch.Close()

	vm := &VM{Agent: agent, NodeID: "node", ID: "vm", AdvertiseIP: "10.20.1.7"}
	peers, err := vm.Join(context.Background(), orch.URL, "peer")
	if err != nil || len(peers) != 1 {
		t.Fatalf("join = %v, %v", peers, err)
	}
	// printf 'node:vm' | openssl dgst -sha256 -hmac secret -binary | base64
	if want := "+YxXCZl+FKD0p4IbbrtyACojw7ucZ54QNVZuGqt+/Wk="; token != want {
		t.Errorf("token = %q, want %q", token, want)
	}
	if body["nodeId"] != "node" || body["vmId"] != "vm" || body["peerId"] != "peer" || body["advertiseIp"] != "10.20.1.7" {
		t.Errorf("body = %v", body)
	}

	body = nil
	for _, ip := range []string{"", "192.168.122.5"} {
		vm.AdvertiseIP = ip
		if _, err := vm.Join(context.Background(), orch.URL, "peer"); err == nil || body != nil {
			t.Errorf("joined with address %q", ip)
		}
	}
}

func TestDashboardAnswersOnlyItsNodeAndTheOrchestrator(t *testing.T) {
	h := ownNodeOnly(netip.MustParseAddr("192.168.122.1"), http.NotFoundHandler())
	for from, want := range map[string]int{
		"127.0.0.1:4000": 404, "192.168.122.1:4000": 404, "[::ffff:192.168.122.1]:4000": 404, "10.20.0.1:4000": 404,
		"192.168.122.7:4000": 403, "10.20.3.2:4000": 403, "203.0.113.9:4000": 403, "": 403,
	} {
		r := httptest.NewRequest("GET", "/health", nil)
		r.RemoteAddr = from
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Errorf("from %q = %d, want %d", from, w.Code, want)
		}
	}
}
