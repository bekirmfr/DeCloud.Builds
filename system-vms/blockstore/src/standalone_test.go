package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"decloud-mesh"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

func TestDashboard(t *testing.T) {
	t.Setenv("DECLOUD_VM_NAME", "store-1")
	api := http.NewServeMux()
	api.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "api "+r.URL.Path) })
	h := newDashboard(Config{NodeID: "node", VMID: "vm", AdvertiseIP: "10.20.1.7"}, api)

	for _, c := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"GET", "/", 200, "<!DOCTYPE html>"},
		{"GET", "/index.html", 200, "10.20.1.7"},
		{"GET", "/static/dashboard.css", 200, "{"},
		{"GET", "/static/dashboard.js", 200, "'store-1'"},
		{"GET", "/static/../main.go", 404, "File not found"},
		{"GET", "/static/", 404, "File not found"},
		{"GET", "/health", 200, "api /health"},
		{"GET", "/stats", 200, "api /stats"},
		{"GET", "/manifests", 200, "api /manifests"},
		{"GET", "/diagnostics", 200, "api /diagnostics"},
		{"GET", "/owners", 404, "Not Found"},
		{"GET", "/blocks/x", 404, "Not Found"},
		{"GET", "/manifests/x", 404, "Not Found"},
		{"POST", "/manifests", 404, "Not Found"},
		{"POST", "/blocks", 404, "Not Found"},
		{"POST", "/connect", 404, "Not Found"},
		{"POST", "/gc", 404, "Not Found"},
		{"DELETE", "/health", 404, "Not Found"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(c.method, c.path, nil))
		if w.Code != c.code || !strings.Contains(w.Body.String(), c.body) {
			t.Errorf("%s %s = %d %.80q", c.method, c.path, w.Code, w.Body)
		}
		for _, placeholder := range []string{"__VM_", "__NODE_", "__BLOCKSTORE_"} {
			if strings.Contains(w.Body.String(), placeholder) {
				t.Errorf("%s: placeholder %s left in", c.path, placeholder)
			}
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

// There are no scripts in a standalone VM, so being in it gives no rights.
func TestStandaloneGivesLocalCallersNothing(t *testing.T) {
	n := &BlockNode{cfg: Config{AuthToken: testToken, Standalone: true}}
	h := n.guard(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	for what := range localMay {
		method, path, _ := strings.Cut(what, " ")
		r := httptest.NewRequest(method, path, nil)
		r.RemoteAddr = "127.0.0.1:4000"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden {
			t.Errorf("%s: HTTP %d", what, w.Code)
		}
	}
}

// The seed must give the same peer ID whether it comes from the node agent or, as in the
// Debian VM, from a file: other stores and the orchestrator know the store by it.
func TestIdentityFromNodeAgent(t *testing.T) {
	seed := bytes.Repeat([]byte{7}, 32)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, IdentityKeyFile), seed, 0600); err != nil {
		t.Fatal(err)
	}
	fromFile, err := loadIdentity(Config{StorageDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	fromAgent, err := loadIdentity(Config{StorageDir: t.TempDir(), Seed: seed})
	if err != nil {
		t.Fatal(err)
	}
	if !fromFile.Equals(fromAgent) {
		t.Error("different identities")
	}
	if _, err := loadIdentity(Config{Seed: seed[:31]}); err == nil {
		t.Error("accepted a short seed")
	}
}

// joinLoop finds the DHT VM of this node through the node agent, and other stores through
// the orchestrator.
func TestJoinLoop(t *testing.T) {
	remote := startStore(t, Config{})
	// The DHT VMs of this node and of another one.
	var dhts []host.Host
	for range 2 {
		h, err := libp2p.New(libp2p.ListenAddrStrings("/ip4/127.0.0.1/tcp/0"))
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		dhts = append(dhts, h)
	}
	local := dhts[0]
	joined := make(chan map[string]string, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/obligations/blockstore/state":
			json.NewEncoder(w).Encode(map[string]any{
				"ed25519PrivateKeyBase64": base64.StdEncoding.EncodeToString(make([]byte, 32)),
				"wireGuardPrivateKey":     "key", "authToken": testToken,
			})
		case "/api/system-vms/dht/peer-info":
			port, _ := local.Addrs()[0].ValueForProtocol(multiaddr.P_TCP)
			fmt.Fprintf(w, `{"peerId":%q,"ipAddress":"127.0.0.1","port":%s}`, local.ID(), port)
		case "/api/blockstore/join":
			var body map[string]string
			json.NewDecoder(r.Body).Decode(&body)
			if r.Header.Get("X-BlockStore-Token") == "" {
				t.Error("joined without a token")
			}
			joined <- body
			json.NewEncoder(w).Encode(map[string]any{"success": true, "peerIdRegistered": true, "bootstrapPeers": []string{fmt.Sprintf("%s/p2p/%s", remote.host.Addrs()[0], remote.host.ID())}})
		case "/api/blockstore/guests":
			rec := httptest.NewRecorder()
			orchestrator.Config.Handler.ServeHTTP(rec, r)
			var list guestAnswer
			json.NewDecoder(rec.Body).Decode(&list)
			for _, h := range dhts {
				list.PeerIDs = append(list.PeerIDs, h.ID().String())
			}
			json.NewEncoder(w).Encode(list)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	n := startStore(t, Config{OrchestratorURL: srv.URL, NodeID: "node", VMID: "vm"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.joinLoop(ctx, &mesh.VM{Agent: mesh.NewAgent("blockstore", srv.URL), NodeID: "node", ID: "vm", AdvertiseIP: "10.20.1.7"})

	if body := <-joined; body["peerId"] != n.host.ID().String() || body["advertiseIp"] != "10.20.1.7" {
		t.Errorf("join = %v", body)
	}
	connected := func() string {
		for _, h := range []host.Host{local, remote.host} {
			if len(n.host.Network().ConnsToPeer(h.ID())) == 0 {
				return "missing " + h.ID().String()
			}
		}
		if got := readExpectedPeers(n.cfg.StorageDir); got != 1 {
			return fmt.Sprintf("expected peers = %d", got)
		}
		return ""
	}
	eventually(t, "connected to both", connected)

	// The connection with the only other store breaks. The DHT VMs don't make up for it.
	if err := n.host.Connect(ctx, peer.AddrInfo{ID: dhts[1].ID(), Addrs: dhts[1].Addrs()}); err != nil {
		t.Fatal(err)
	}
	n.host.Network().ClosePeer(remote.host.ID())
	eventually(t, "connected again", connected)
}
