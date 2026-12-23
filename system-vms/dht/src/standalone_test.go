package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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

func newFakeAgent(t *testing.T) (*fakeAgent, *nodeAgent) {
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
	return f, &nodeAgent{baseURL: f.URL, client: f.Client()}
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

func newTestMesh(t *testing.T) (*mesh, *fakeAgent, *fakeTunnel, *time.Time) {
	f, agent := newFakeAgent(t)
	f.relay = relayA
	tun := &fakeTunnel{}
	now := time.Unix(1_000_000, 0)
	m := &mesh{agent: agent, tunnel: tun, nodeID: "node", vmID: "vm", advertiseIP: "10.20.1.7", now: func() time.Time { return now }}
	return m, f, tun, &now
}

func mustStep(t *testing.T, m *mesh, want time.Duration) {
	t.Helper()
	wait, restart := m.step(context.Background())
	if restart != "" || wait != want {
		t.Fatalf("step = %v, %q; want %v and no restart", wait, restart, want)
	}
}

func TestMeshJoinsOnceWhileHandshakesAreFresh(t *testing.T) {
	m, f, tun, now := newTestMesh(t)
	for i := 0; i < 10; i++ {
		mustStep(t, m, meshInterval)
		*now = now.Add(meshInterval)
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
	mustStep(t, m, meshInterval)
	*now = now.Add(handshakeStale)
	mustStep(t, m, meshInterval)
	if len(f.enrollments) != 1 {
		t.Fatal("joined again before the relay had time to answer")
	}
	*now = now.Add(time.Second)
	mustStep(t, m, meshInterval)
	if len(f.enrollments) != 2 {
		t.Fatalf("%d enrollments, want 2", len(f.enrollments))
	}
}

func TestMeshRetriesUntilRelayAccepts(t *testing.T) {
	m, f, _, _ := newTestMesh(t)
	f.enrollCode = http.StatusBadGateway
	mustStep(t, m, meshRetry)
	f.enrollCode = http.StatusOK
	mustStep(t, m, meshInterval)
	if len(f.enrollments) != 2 {
		t.Fatalf("%d enrollments, want 2", len(f.enrollments))
	}
}

func TestMeshFollowsRelayChange(t *testing.T) {
	m, f, tun, _ := newTestMesh(t)
	mustStep(t, m, meshInterval)
	f.relay = strings.Replace(relayA, "1.2.3.4", "5.6.7.8", 1)
	mustStep(t, m, meshInterval)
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
	mustStep(t, m, meshRetry)
	if len(tun.configured) != 0 {
		t.Fatal("tunnel set up without a relay")
	}
	f.relay = relayA
	mustStep(t, m, meshInterval)
	f.Close()
	tun.handshake = *now
	mustStep(t, m, meshInterval)
	if len(tun.configured) != 1 {
		t.Fatal("tunnel touched while the node agent was away")
	}
}

func TestMeshRetriesWhenTunnelFails(t *testing.T) {
	m, f, tun, _ := newTestMesh(t)
	tun.err = errors.New("no wireguard")
	mustStep(t, m, meshRetry)
	if len(f.enrollments) != 0 {
		t.Fatal("enrolled without a tunnel")
	}
}

func TestIncompleteIdentityIsRefused(t *testing.T) {
	f, agent := newFakeAgent(t)
	f.key = ""
	if _, err := agent.state(context.Background()); err == nil {
		t.Fatal("accepted an identity without a WireGuard key")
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

	s := &standalone{cfg: Config{NodeID: "node", AdvertiseIP: "10.20.1.7"}, vmID: "vm", agent: agent}
	peers, err := s.join(context.Background(), orch.Client(), orch.URL, "peer")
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
		s.cfg.AdvertiseIP = ip
		if _, err := s.join(context.Background(), orch.Client(), orch.URL, "peer"); err == nil || body != nil {
			t.Errorf("joined with address %q", ip)
		}
	}
}

func TestDashboard(t *testing.T) {
	t.Setenv("DECLOUD_VM_NAME", "dht-1")
	api := http.NewServeMux()
	api.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "api "+r.URL.Path) })
	h := newDashboard(Config{NodeID: "node", Region: "eu"}, "vm", api)

	for _, c := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"GET", "/", 200, "<!DOCTYPE html>"},
		{"GET", "/index.html", 200, "<!DOCTYPE html>"},
		{"GET", "/static/dashboard.css", 200, "{"},
		{"GET", "/static/dashboard.js", 200, "'dht-1'"},
		{"GET", "/static/../dashboard.go", 404, "File not found"},
		{"GET", "/static/", 404, "File not found"},
		{"GET", "/health", 200, "api /health"},
		{"GET", "/providers/abc", 200, "api /providers/abc"},
		{"POST", "/diagnostics", 200, "api /diagnostics"},
		{"POST", "/connect", 404, "Not Found"},
		{"POST", "/publish", 404, "Not Found"},
		{"DELETE", "/health", 404, "Not Found"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(c.method, c.path, nil))
		if w.Code != c.code || !strings.Contains(w.Body.String(), c.body) {
			t.Errorf("%s %s = %d %.80q", c.method, c.path, w.Code, w.Body)
		}
		if strings.Contains(w.Body.String(), "__VM_ID__") {
			t.Errorf("%s: placeholder left in", c.path)
		}
	}
}

func TestDashboardFilesMatchAssets(t *testing.T) {
	for _, name := range []string{"dashboard.html", "dashboard.css", "dashboard.js"} {
		want, err := os.ReadFile("../assets/" + name)
		if err != nil {
			t.Fatal(err)
		}
		got, err := dashboardFiles.ReadFile("dashboard/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("dashboard/%s differs from ../assets/%s", name, name)
		}
	}
}
