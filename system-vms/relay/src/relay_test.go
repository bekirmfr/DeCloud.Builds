package main

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

// ../test.py checks the program as a whole, on real tunnels and against
// relay-api.py. These tests are for what it cannot wait for or cannot break.

type fakeTunnel struct {
	peers map[wgtypes.Key]wgtypes.Peer
	err   error
}

func (f *fakeTunnel) device() (*wgtypes.Device, error) {
	d := &wgtypes.Device{}
	for _, p := range f.peers {
		d.Peers = append(d.Peers, p)
	}
	return d, f.err
}

func (f *fakeTunnel) change(peers ...wgtypes.PeerConfig) error {
	if f.err != nil {
		return f.err
	}
	for _, p := range peers {
		if p.Remove {
			delete(f.peers, p.PublicKey)
		} else {
			f.peers[p.PublicKey] = wgtypes.Peer{PublicKey: p.PublicKey, AllowedIPs: p.AllowedIPs}
		}
	}
	return nil
}

func newKey(t *testing.T) wgtypes.Key {
	t.Helper()
	k, err := wgtypes.GeneratePrivateKey()
	if err != nil {
		t.Fatal(err)
	}
	return k.PublicKey()
}

func newTestRelay(t *testing.T) (*relay, *fakeTunnel, *time.Time) {
	now := time.Now()
	tun := &fakeTunnel{peers: map[wgtypes.Key]wgtypes.Peer{}}
	r := newRelay(config{Capacity: 2}, identity{subnet: 4, token: "secret"}, tun, loadState(t.TempDir()))
	r.now = func() time.Time { return now }
	r.started = now
	r.firewall = func([]forward) error { return nil }
	orchestrator := newKey(t)
	tun.peers[orchestrator] = wgtypes.Peer{PublicKey: orchestrator}
	return r, tun, &now
}

func add(t *testing.T, r *relay, typ, ip string) wgtypes.Key {
	t.Helper()
	key := newKey(t)
	if _, err := r.addPeer(key, &peer{Type: typ, AllowedIPs: netip.MustParsePrefix(ip)}); err != nil {
		t.Fatal(err)
	}
	return key
}

func TestCleanup(t *testing.T) {
	r, tun, now := newTestRelay(t)
	handshake := func(key wgtypes.Key) {
		p := tun.peers[key]
		p.LastHandshakeTime = *now
		tun.peers[key] = p
	}
	sweep := func(want ...wgtypes.Key) {
		t.Helper()
		before := len(tun.peers)
		result, err := r.cleanup(true)
		if err != nil {
			t.Fatal(err)
		}
		if len(result.removed) != len(want) || before-len(tun.peers) != len(want) || len(tun.peers) != len(r.state.Peers)+1 {
			t.Fatalf("removed %v, want %d", result.removed, len(want))
		}
		for _, key := range want {
			if r.state.Peers[key] != nil {
				t.Errorf("%s is still there", short(key))
			}
		}
	}

	live, joining := add(t, r, typeNode, "10.20.4.2/32"), add(t, r, typeNode, "10.20.4.3/32")
	quietVM, brokenVM := add(t, r, typeSystemVM, "10.20.4.200/32"), add(t, r, typeSystemVM, "10.20.4.201/32")
	add(t, r, typeRelay, "10.20.8.0/23")
	handshake(live)
	handshake(quietVM)

	*now = now.Add(joinGrace - time.Second)
	sweep()
	*now = now.Add(time.Second)
	sweep(joining) // never connected
	*now = now.Add(staleAfter - joinGrace)
	sweep()
	*now = now.Add(time.Second)
	sweep(live) // silent for too long
	*now = now.Add(systemVMGrace)
	sweep(brokenVM) // the quiet one and the relay stay
	*now = now.Add(100 * systemVMGrace)
	sweep()
}

// After a restart of the VM no peer has a handshake yet.
func TestCleanupGivesTimeAfterARestart(t *testing.T) {
	r, tun, now := newTestRelay(t)
	key := add(t, r, typeNode, "10.20.4.2/32")
	*now = now.Add(24 * time.Hour)
	again := newRelay(r.cfg, r.id, tun, loadState(strings.TrimSuffix(r.state.path, "/state.json")))
	again.now, again.started = r.now, *now
	if again.state.Peers[key] == nil {
		t.Fatal("the peer was not saved")
	}
	if result, _ := again.cleanup(true); len(result.removed) != 0 || len(result.new) != 1 {
		t.Errorf("cleanup = %+v, want the peer to get time to connect", result)
	}
}

// What the relay says it has must be what the tunnel and the firewall have.
func TestFailedChangesChangeNothing(t *testing.T) {
	r, tun, _ := newTestRelay(t)
	key := add(t, r, typeNode, "10.20.4.2/32")
	if err := r.setForwards([]string{"tcp"}, 40000, forward{Protocol: "tcp", Port: 40000}); err != nil {
		t.Fatal(err)
	}
	tun.err = errors.New("broken")
	r.firewall = func([]forward) error { return tun.err }

	if _, err := r.addPeer(newKey(t), &peer{Type: typeNode, AllowedIPs: netip.MustParsePrefix("10.20.4.2/32")}); err == nil {
		t.Error("addPeer hid the failure")
	}
	if _, err := r.removePeer(key, func(*peer) bool { return true }); err == nil {
		t.Error("removePeer hid the failure")
	}
	if err := r.flushForwards(); err == nil {
		t.Error("flushForwards hid the failure")
	}
	if len(r.state.Peers) != 1 || r.state.Peers[key] == nil || len(r.state.Forwards) != 1 {
		t.Errorf("state changed: %+v", r.state)
	}
	w := httptest.NewRecorder()
	newAPI(r, hostIP).ServeHTTP(w, fromHost("GET", "/health"))
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("/health = %d without a tunnel, want 503", w.Code)
	}
}

func fromHost(method, path string) *http.Request {
	r := httptest.NewRequest(method, path, nil)
	r.RemoteAddr = "192.168.122.1:4000"
	return r
}

var hostIP = netip.MustParseAddr("192.168.122.1")

func TestHealthNeedsTheOrchestrator(t *testing.T) {
	r, tun, _ := newTestRelay(t)
	clear(tun.peers)
	w := httptest.NewRecorder()
	newAPI(r, hostIP).ServeHTTP(w, fromHost("GET", "/health"))
	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("/health = %d, want 503", w.Code)
	}
}

// Other nodes are in the same network as the Orchestrator. They may change something
// with the token, but not read who else is here.
func TestOnlyItsNodeAndTheOrchestratorMayRead(t *testing.T) {
	r, _, _ := newTestRelay(t)
	for from, want := range map[string]int{
		"127.0.0.1:4000": 200, "192.168.122.1:4000": 200, "[::ffff:192.168.122.1]:4000": 200, "10.20.0.1:4000": 200,
		"192.168.122.7:4000": 403, "10.20.4.2:4000": 403, "203.0.113.9:4000": 403, "": 403,
	} {
		for _, path := range []string{"/", "/health", "/static/dashboard.js", "/api/relay/wireguard", "/api/relay/status"} {
			req := httptest.NewRequest("GET", path, nil)
			req.RemoteAddr = from
			w := httptest.NewRecorder()
			newAPI(r, hostIP).ServeHTTP(w, req)
			if w.Code != want {
				t.Errorf("GET %s from %q = %d, want %d", path, from, w.Code, want)
			}
		}
	}
	req := httptest.NewRequest("POST", "/api/relay/flush-port-forwards", nil)
	req.RemoteAddr = "10.20.4.2:4000"
	req.Header.Set("Authorization", "Bearer "+r.id.token)
	w := httptest.NewRecorder()
	newAPI(r, hostIP).ServeHTTP(w, req)
	if w.Code != 200 {
		t.Errorf("a node with the token got %d", w.Code)
	}
}

func TestNoTokenMeansNoChanges(t *testing.T) {
	r, _, _ := newTestRelay(t)
	r.id.token = ""
	for _, header := range []string{"", "Bearer ", "Bearer x"} {
		req := httptest.NewRequest("POST", "/api/relay/flush-port-forwards", nil)
		req.Header.Set("Authorization", header)
		w := httptest.NewRecorder()
		newAPI(r, hostIP).ServeHTTP(w, req)
		if w.Code != http.StatusUnauthorized {
			t.Errorf("%q: HTTP %d, want 401", header, w.Code)
		}
	}
}

func TestForwardsPerProtocol(t *testing.T) {
	r, _, _ := newTestRelay(t)
	a, b := netip.MustParseAddrPort("10.20.4.2:1"), netip.MustParseAddrPort("10.20.4.3:1")
	both := []string{"tcp", "udp"}
	r.setForwards(both, 40000, forward{"tcp", 40000, a}, forward{"udp", 40000, a})
	r.setForwards([]string{"tcp"}, 40000, forward{"tcp", 40000, b})
	r.setForwards(both, 40001)
	if want := []forward{{"udp", 40000, a}, {"tcp", 40000, b}}; !slices.Equal(r.state.Forwards, want) {
		t.Errorf("forwards = %v, want %v", r.state.Forwards, want)
	}
}

func TestAddresses(t *testing.T) {
	r, _, _ := newTestRelay(t)
	for s, good := range map[string]bool{
		"10.20.4.2/32": true, "10.20.4.2": true, " 10.20.4.253/32 ": true,
		"10.20.5.1/32": true, "10.20.5.254/32": true, "10.20.5.0/32": false, "10.20.5.255/32": false, "10.20.3.2/32": false,
		"10.20.4.0/24": false, "10.20.4.254/32": false, "10.20.4.255/32": false, "10.20.4.0/32": false,
		"10.20.6.2/32": false, "10.20.0.1/32": false, "0.0.0.0/0": false, "": false, "::1/128": false,
	} {
		if _, err := r.ownPeerIP(s); (err == nil) != good {
			t.Errorf("ownPeerIP(%q): %v", s, err)
		}
	}
	for s, good := range map[string]bool{
		"10.20.6.0/23": true, "10.20.6.0/24": false, "10.20.7.0/23": false,
		"10.20.4.0/23": false, "10.20.0.0/23": false, "10.20.0.0/16": false, "10.21.4.0/23": false, "10.20.6.1/23": false,
	} {
		if _, err := r.relayNetwork(s); (err == nil) != good {
			t.Errorf("relayNetwork(%q): %v", s, err)
		}
	}
	for s, want := range map[string]byte{"4": 4, "10.20.4.0": 4, "10.20.248.0/24": 248, "10.20.254.0/23": 254, "5": 0, "10.20.5.0/23": 0, "0": 0, "10.20.0.0/23": 0, "10.21.4.0": 0, "256": 0, "": 0, "null": 0} {
		if got, err := parseSubnet(s); got != want || (err == nil) != (want != 0) {
			t.Errorf("parseSubnet(%q) = %d, %v", s, got, err)
		}
	}
}

func TestUnreadableStateIsNotFatal(t *testing.T) {
	r, _, _ := newTestRelay(t)
	add(t, r, typeNode, "10.20.4.2/32")
	if err := os.WriteFile(r.state.path, []byte(`{"peers": {"x"`), 0o600); err != nil {
		t.Fatal(err)
	}
	if s := loadState(strings.TrimSuffix(r.state.path, "/state.json")); len(s.Peers) != 0 {
		t.Errorf("peers = %v", s.Peers)
	}
}

func TestDashboardFilesMatchAssets(t *testing.T) {
	for _, name := range []string{"dashboard.html", "dashboard.css", "dashboard.js"} {
		embedded, err := dashboardFiles.ReadFile("dashboard/" + name)
		if err != nil {
			t.Fatal(err)
		}
		asset, err := os.ReadFile("../assets/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(embedded, asset) {
			t.Errorf("%s differs from ../assets/%s; copy it over", name, name)
		}
	}
}

func TestSelfCheckEndsAHangingRelay(t *testing.T) {
	r, _, _ := newTestRelay(t)
	srv := httptest.NewServer(newAPI(r, hostIP))
	defer srv.Close()
	ended := make(chan error, 1)
	go func() { ended <- checkSelf(t.Context(), srv.URL+"/health", 10*time.Millisecond) }()

	select {
	case err := <-ended:
		t.Fatalf("a healthy relay ended: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	r.mu.Lock() // as if something never let go of it
	defer r.mu.Unlock()
	select {
	case err := <-ended:
		if err == nil {
			t.Fatal("ended without a reason")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a hanging relay kept running")
	}
}
