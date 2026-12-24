package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

func hostID(s *testStore) peer.ID { return s.host.ID() }

// Every request of the HTTP API, for everyone who can call it.
func TestWhoMayDoWhat(t *testing.T) {
	data := block(1, "a")
	name := cidOf(data).String()
	const nobody, script, node = 1, 2, 3 // each may do what the one before it may
	for _, tc := range []struct {
		method, path string
		from         int
	}{
		{"GET", "/version", nobody}, {"GET", "/health", nobody}, {"GET", "/health/mesh", nobody},
		{"GET", "/stats", nobody}, {"POST", "/blocks/has", nobody},
		{"POST", "/connect", script}, {"GET", "/diagnostics", script}, {"GET", "/manifests", script},
		{"GET", "/owners", node}, {"GET", "/owners/" + testVM, node}, {"DELETE", "/owners/" + testVM, node},
		{"GET", "/blocks/" + name, node}, {"DELETE", "/blocks/" + name, node}, {"POST", "/blocks", node},
		{"POST", "/manifests", node}, {"GET", "/manifests/x", node}, {"POST", "/gc", node},
		{"POST", "/confirmed/" + testVM, node},
		{"DELETE", "/health", node}, {"POST", "//blocks", node}, {"GET", "/blocks/has/../" + name, node}, {"GET", "/anything", node},
	} {
		n := &BlockNode{cfg: Config{AuthToken: testToken}}
		ask := func(from, header string) bool {
			passed := false
			r := httptest.NewRequest(tc.method, tc.path, nil)
			r.RemoteAddr = from
			if header != "" {
				r.Header.Set("Authorization", header)
			}
			r.Header.Set("X-Forwarded-For", "127.0.0.1") // means nothing
			w := httptest.NewRecorder()
			n.guard(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { passed = true })).ServeHTTP(w, r)
			if !passed && w.Code != http.StatusForbidden {
				t.Errorf("%s %s: HTTP %d", tc.method, tc.path, w.Code)
			}
			return passed
		}
		check := func(who string, got, want bool) {
			if got != want {
				t.Errorf("%s %s by %s: let through %v, want %v", tc.method, tc.path, who, got, want)
			}
		}
		check("a stranger", ask("10.20.1.9:4000", ""), tc.from == nobody)
		check("a customer VM with a wrong key", ask("192.168.122.77:4000", "Bearer guess"), tc.from == nobody)
		check("the node without its key", ask("192.168.122.1:4000", ""), tc.from == nobody)
		check("a script in this VM", ask("127.0.0.1:4000", ""), tc.from <= script)
		check("the node", ask("192.168.122.1:4000", "Bearer "+testToken), true)

		n.cfg.AuthToken = "" // a store without a key
		check("anyone, store has no key", ask("192.168.122.1:4000", "Bearer "), tc.from == nobody)
	}
}

// A store that isn't on the list gets no connection, no messages through and no data.
func TestUninvitedStore(t *testing.T) {
	stores := startStores(t, 2)
	data := disk(20, "one")
	stores[0].report(t, 1, 0, 1, data)
	eventually(t, "first copy", func() string { return copies(stores[1:], data, 1, 1) })

	// It lets everybody in itself, and knows where the others are.
	stranger := launchStore(t, Config{}, true)
	stranger.guests.set([]string{hostID(stores[0]).String(), hostID(stores[1]).String()})
	for _, s := range stores {
		stranger.host.Peerstore().AddAddrs(hostID(s), s.host.Addrs(), time.Hour)
		if _, err := stranger.fetchFrom(context.Background(), hostID(s).String(), cidOf(data[0])); err == nil {
			t.Error("the stranger got a block")
		}
	}
	// It claims to host the VM, with a newer and empty list: "delete everything".
	stranger.report(t, 99, 98, 1, disk(1, "evil"))
	time.Sleep(5 * HeartbeatInterval)
	for _, s := range stores {
		s.syncAll(context.Background())
		for _, p := range s.host.Network().Peers() {
			if p == hostID(stranger) {
				t.Error("the stranger is connected")
			}
		}
		for _, other := range s.liveStores() {
			if other.id == hostID(stranger).String() {
				t.Error("the stranger counts as a store")
			}
		}
	}
	if p := copies(stores, data, 2, 2); p != "" {
		t.Error("blocks were deleted: ", p)
	}

	// Invited, it gets in without a restart of the others.
	orchestrator.invite(hostID(stranger).String())
	eventually(t, "an invited store gets in", func() string {
		if _, err := stranger.fetchFrom(context.Background(), hostID(stores[0]).String(), cidOf(data[0])); err != nil {
			return err.Error()
		}
		return ""
	})
	// Taken off the list, it is put out when the list is asked for again.
	orchestrator.remove(hostID(stranger).String())
	eventually(t, "a removed store is put out", func() string {
		stores[0].guests.has("nobody") // asks for a new list
		if _, err := stranger.fetchFrom(context.Background(), hostID(stores[0]).String(), cidOf(data[1])); err == nil {
			return "still in"
		}
		return ""
	})
}

// A store may read from another one, and nothing else.
func TestStoresOnlyRead(t *testing.T) {
	stores := startStores(t, 2)
	data := disk(5, "one")
	stores[0].report(t, 1, 0, 1, data)
	eventually(t, "first copy", func() string { return copies(stores[1:], data, 1, 1) })
	id := hostID(stores[0]).String()
	for _, tc := range []struct{ method, path string }{
		{"DELETE", "/owners/" + testVM}, {"DELETE", "/blocks/" + cidOf(data[0]).String()}, {"POST", "/blocks?owner=x"},
		{"POST", "/manifests"}, {"POST", "/gc"}, {"POST", "/connect"}, {"GET", "/diagnostics"}, {"POST", "/confirmed/" + testVM},
	} {
		if _, err := stores[1].askStore(context.Background(), tc.method, id, tc.path, []byte("{}")); err == nil || err.Error() != "HTTP 403" {
			t.Errorf("%s %s: %v", tc.method, tc.path, err)
		}
	}
	if p := copies(stores, data, 2, 2); p != "" {
		t.Error(p)
	}
}

// Without the orchestrator, known stores go on, also after a restart.
func TestOrchestratorAway(t *testing.T) {
	stores := startStores(t, 2)
	eventually(t, "both have the list", func() string {
		for _, s := range stores {
			if !s.guests.has(hostID(stores[0])) || !s.guests.has(hostID(stores[1])) {
				return "not yet"
			}
		}
		return ""
	})
	for i, s := range stores {
		s.stop()
		cfg := s.cfg
		cfg.OrchestratorURL = "http://127.0.0.1:1"
		stores[i] = startStore(t, cfg, stores[:i]...)
	}
	data := disk(20, "one")
	stores[0].report(t, 1, 0, 1, data)
	eventually(t, "first copy", func() string { return copies(stores[1:], data, 1, 1) })

	// A store that never got a list lets nobody in.
	first := launchStore(t, Config{OrchestratorURL: "http://127.0.0.1:1"}, true, stores...)
	if len(first.host.Network().Peers()) != 0 {
		t.Error("connected without a list")
	}
}

// The real server on its real port, as a VM on the bridge or in the mesh sees it.
func TestOpenPort(t *testing.T) {
	s := startStore(t, Config{})
	s.report(t, 1, 0, 1, disk(3, "one"))
	req, _ := http.NewRequest(http.MethodDelete, s.url+"/owners/"+testVM, bytes.NewReader(nil))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Errorf("delete without the key: HTTP %d", resp.StatusCode)
	}
	if p := copies([]*testStore{s}, disk(3, "one"), 1, 1); p != "" {
		t.Error(p)
	}
}
