package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Real stores on this machine: libp2p, gossip, HTTP API and disk, only with short intervals.

const testVM = "vm-1"

type testStore struct {
	*BlockNode
	stop func()
	url  string
}

const testToken = "token of the node"

// testOrchestrator sends the guest list: the stores and VMs it was told about.
type testOrchestrator struct {
	*httptest.Server
	mu      sync.Mutex
	stores  []guestStore
	vms     map[string]guestVM
	deleted []string
	confirm bool // the stores' own confirmations count
	away    bool
}

var orchestrator = func() *testOrchestrator {
	o := &testOrchestrator{vms: make(map[string]guestVM)}
	o.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.away {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /api/blockstore/guests":
			answer := guestAnswer{Stores: o.stores, StoresConfirm: o.confirm}
			for _, s := range o.stores {
				answer.PeerIDs = append(answer.PeerIDs, s.PeerID)
			}
			for _, vm := range o.vms {
				if vm.isSnapshot() {
					answer.Snapshots = append(answer.Snapshots, vm)
				} else {
					answer.VMs = append(answer.VMs, vm)
				}
			}
			json.NewEncoder(w).Encode(answer)
		case "POST /api/blockstore/deleted-vms":
			var asked []string
			json.NewDecoder(r.Body).Decode(&asked)
			asked = slices.DeleteFunc(asked, func(id string) bool { return !slices.Contains(o.deleted, id) })
			json.NewEncoder(w).Encode(map[string]any{"vmIds": asked})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	return o
}()

// invite: every store has its own owner and place.
func (o *testOrchestrator) invite(id string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stores = append(o.stores, guestStore{PeerID: id, Owner: len(o.stores), Place: len(o.stores)})
}

func (o *testOrchestrator) remove(id string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.stores = slices.DeleteFunc(o.stores, func(s guestStore) bool { return s.PeerID == id })
}

// place gives the VM to the node of a store. Its copies may be anywhere, or only with the
// given stores.
func (o *testOrchestrator) place(vmId string, on *testStore, copies int, only ...*testStore) {
	o.mu.Lock()
	defer o.mu.Unlock()
	vm := guestVM{VMID: vmId, Host: on.id(), Copies: copies}
	for _, s := range only {
		i := slices.IndexFunc(o.stores, func(g guestStore) bool { return g.PeerID == s.id() })
		vm.Places = append(vm.Places, o.stores[i].Place)
	}
	o.vms[vmId] = vm
	o.deleted = slices.DeleteFunc(o.deleted, func(id string) bool { return id == vmId })
}

// move announces that the VM will move to the node of a store.
func (o *testOrchestrator) move(vmId string, to *testStore, copies int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	vm := o.vms[vmId]
	vm.Next, vm.Copies = to.id(), copies
	o.vms[vmId] = vm
}

func (o *testOrchestrator) unlist(vmId string, deleted bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	delete(o.vms, vmId)
	if deleted {
		o.deleted = append(o.deleted, vmId)
	}
}

func (s *testStore) id() string { return s.host.ID().String() }

func idOf(t *testing.T, storageDir string) string {
	priv, err := loadIdentity(Config{StorageDir: storageDir})
	if err != nil {
		t.Fatal(err)
	}
	id, err := peer.IDFromPrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	return id.String()
}

func freePort(t *testing.T) int {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func startStore(t *testing.T, cfg Config, peers ...*testStore) *testStore {
	t.Helper()
	return launchStore(t, cfg, false, peers...)
}

func launchStore(t *testing.T, cfg Config, uninvited bool, peers ...*testStore) *testStore {
	t.Helper()
	cfg.AdvertiseIP = "127.0.0.1"
	if cfg.APIPort == 0 {
		cfg.APIPort, cfg.ListenPort = freePort(t), freePort(t)
	}
	if cfg.StorageBytes == 0 {
		cfg.StorageBytes = 1 << 30
	}
	if cfg.StorageDir == "" {
		cfg.StorageDir = t.TempDir()
		seed := make([]byte, 32)
		rand.Read(seed)
		if err := os.WriteFile(filepath.Join(cfg.StorageDir, IdentityKeyFile), seed, 0600); err != nil {
			t.Fatal(err)
		}
		if !uninvited {
			orchestrator.invite(idOf(t, cfg.StorageDir))
		}
	}
	if cfg.OrchestratorURL == "" {
		cfg.OrchestratorURL = orchestrator.URL
	}
	cfg.AuthToken = testToken
	cfg.BootstrapPeers = nil
	for _, p := range peers {
		cfg.BootstrapPeers = append(cfg.BootstrapPeers, fmt.Sprintf("%s/p2p/%s", p.host.Addrs()[0], p.host.ID()))
	}
	ctx, cancel := context.WithCancel(context.Background())
	n, err := setup(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := n.start(ctx); err != nil {
		t.Fatal(err)
	}
	s := &testStore{BlockNode: n, url: fmt.Sprintf("http://127.0.0.1:%d", cfg.APIPort)}
	s.stop = func() { cancel(); n.host.Close(); n.working.Wait(); n.disk.Close() }
	t.Cleanup(func() { s.stop() })
	eventually(t, "HTTP API", func() string {
		resp, err := http.Get(s.url + "/health")
		if err != nil {
			return err.Error()
		}
		resp.Body.Close()
		return ""
	})
	if !uninvited { // blockstore-bootstrap-poll.sh repeats this too
		eventually(t, "connected", func() string {
			var err error
			others, connected := 0, 0
			for _, p := range peers {
				if p.host.ID() == s.host.ID() { // it restarted itself
					continue
				}
				others++
				if err = s.host.Connect(ctx, peer.AddrInfo{ID: p.host.ID(), Addrs: p.host.Addrs()}); err != nil {
					continue
				}
				if len(p.host.Network().ConnsToPeer(s.host.ID())) > 0 {
					connected++
				} else { // the other side refused, this one doesn't know yet
					s.host.Network().ClosePeer(p.host.ID())
				}
			}
			if connected < others {
				return fmt.Sprintf("%d of %d, last error %v", connected, others, err)
			}
			return ""
		})
	}
	return s
}

func startStores(t *testing.T, count int) []*testStore {
	stores := make([]*testStore, 0, count)
	for i := 0; i < count; i++ {
		stores = append(stores, startStore(t, Config{}, stores...))
	}
	return stores
}

// restart brings a store back with the same identity, with or without its data.
func (s *testStore) restart(t *testing.T, wiped bool, peers ...*testStore) *testStore {
	s.stop()
	if wiped {
		for _, sub := range []string{BlocksSubdir, OwnersSubdir, DagsSubdir} {
			if err := os.RemoveAll(filepath.Join(s.cfg.StorageDir, sub)); err != nil {
				t.Fatal(err)
			}
		}
	}
	return startStore(t, s.cfg, peers...)
}

func (s *testStore) post(t *testing.T, path string, body []byte) (int, []byte) {
	t.Helper()
	client := http.Client{Timeout: 20 * time.Second}
	req, _ := http.NewRequest(http.MethodPost, s.url+path, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var answer bytes.Buffer
	answer.ReadFrom(resp.Body)
	return resp.StatusCode, answer.Bytes()
}

// block i of a test disk with the given content.
func block(i int, content string) []byte {
	return bytes.Repeat([]byte(fmt.Sprintf("%06d %s ", i, content)), 500)
}

func disk(count int, content string) [][]byte {
	blocks := make([][]byte, count)
	for i := range blocks {
		blocks[i] = block(i, content)
	}
	return blocks
}

// report does what the node agent does for a new version of a VM's disk.
func (s *testStore) report(t *testing.T, version, confirmed, copies int, disk [][]byte) {
	t.Helper()
	orchestrator.place(testVM, s, copies)
	s.claim(t, version, confirmed, copies, disk)
}

// claim: the same, whatever the orchestrator thinks of it.
func (s *testStore) claim(t *testing.T, version, confirmed, copies int, disk [][]byte) {
	t.Helper()
	cids, places := make([]string, len(disk)), make(map[int64]string)
	for i, data := range disk {
		cids[i] = cidOf(data).String()
		places[int64(i)*BlockSizeBytes] = cids[i]
		if has, _ := s.bstore.Has(context.Background(), cidOf(data)); has {
			continue
		}
		if status, answer := s.post(t, fmt.Sprintf("/blocks?owner=%s&manifestVersion=%d", testVM, version), data); status != 200 {
			t.Fatalf("push: %d %s", status, answer)
		}
	}
	orchestratorSays := &confirmed
	if confirmed < 0 { // it is away
		orchestratorSays = nil
	}
	body, _ := json.Marshal(ResourceManifest{RootCid: fmt.Sprintf("bafyreitest%06d", version), ResourceType: ResourceTypeVMOverlay,
		ResourceID: testVM, Version: version, ChunkCIDs: cids, AllBlocks: true, ConfirmedVersion: orchestratorSays, ReplicationFactor: copies,
		ChunkMap: places, BlockSizeKB: 1024})
	if status, answer := s.post(t, "/manifests", body); status != 200 {
		t.Fatalf("manifest: %d %s", status, answer)
	}
}

func eventually(t *testing.T, what string, check func() string) {
	t.Helper()
	var problem string
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		if problem = check(); problem == "" {
			return
		}
	}
	t.Fatalf("%s: %s", what, problem)
}

// copies reports blocks that fewer than `min` or more than `max` of the stores hold.
func copies(stores []*testStore, disk [][]byte, min, max int) string {
	wrong := make(map[int]int)
	for _, data := range disk {
		held := 0
		for _, s := range stores {
			if has, _ := s.bstore.Has(context.Background(), cidOf(data)); has {
				held++
			}
		}
		if held < min || held > max {
			wrong[held]++
		}
	}
	if len(wrong) == 0 {
		return ""
	}
	return fmt.Sprintf("want %d to %d copies of %d blocks, but (copies:blocks) %v", min, max, len(disk), wrong)
}

// wholeCopies: `want` stores have the whole disk, and the others none of it.
func wholeCopies(stores []*testStore, disk [][]byte, want int) string {
	whole := 0
	for _, s := range stores {
		if copies([]*testStore{s}, disk, 1, 1) == "" {
			whole++
		} else if p := copies([]*testStore{s}, disk, 0, 0); p != "" {
			return "a store has a part of the disk: " + p
		}
	}
	if whole != want {
		return fmt.Sprintf("%d whole copies, want %d", whole, want)
	}
	return ""
}

func TestNetwork(t *testing.T) {
	for _, tc := range []struct{ stores, copies int }{{2, 1}, {3, 1}, {3, 2}, {10, 1}, {10, 3}} {
		t.Run(fmt.Sprintf("%d stores, %d copies", tc.stores, tc.copies), func(t *testing.T) {
			stores := startStores(t, tc.stores)
			host, others := stores[0], stores[1:]
			v1, v2 := disk(80, "one"), append(disk(40, "one"), disk(80, "two")[40:]...)
			v3 := append(disk(40, "one"), disk(80, "three")[40:]...)

			host.report(t, 1, 0, tc.copies, v1)
			// Two stores can each take a block while they learn of each other, so more is fine.
			eventually(t, "first copy", func() string { return copies(others, v1, tc.copies, tc.stores) })

			host.report(t, 2, 1, tc.copies, v2)
			eventually(t, "second version", func() string { return copies(others, v2, tc.copies, tc.stores) })
			if p := copies(others, v1, tc.copies, tc.stores); p != "" {
				t.Fatal("the confirmed version is damaged: ", p)
			}

			host.report(t, 3, 2, tc.copies, v3)
			eventually(t, "third version", func() string { return copies(others, v3, tc.copies, tc.stores) })
			eventually(t, "outdated blocks are deleted", func() string { return copies(stores, v1[40:], 0, 0) })
			if p := copies(others, v2, tc.copies, tc.stores); p != "" {
				t.Fatal("the confirmed version is damaged: ", p)
			}

			eventually(t, "each copy is whole on one store", func() string { return wholeCopies(others, v3, tc.copies) })

			others[0] = others[0].restart(t, true, stores[0], stores[tc.stores-1])
			eventually(t, "a wiped store is filled again", func() string { return copies(others, v3, tc.copies, tc.stores) })

			if tc.stores-2 >= tc.copies { // enough stores are left
				others[1].stop()
				left := append([]*testStore{others[0]}, others[2:]...)
				eventually(t, "others make up for a lost store", func() string { return copies(left, v3, tc.copies, tc.stores) })

				// Now the VM's own node goes, and then one more. The copies must not depend on it.
				if len(left)-1 >= tc.copies && tc.copies > 1 {
					host.stop()
					left[0].stop()
					left = left[1:]
					eventually(t, "copies survive without the VM's node", func() string { return copies(left, v3, tc.copies, tc.stores) })
				}
			}
		})
	}
}

func TestFullStorePassesBlocksOn(t *testing.T) {
	host, order := startOrdered(t, 3, 1)
	next := order[1]
	order[0].stop()
	cfg := order[0].cfg
	cfg.StorageBytes = 300_000
	small := startStore(t, cfg, host, next)
	data := disk(200, "one") // 11 bytes × 500 × 200 = 1.1 MB
	host.report(t, 1, 0, 1, data)

	eventually(t, "every block has a copy", func() string { return copies([]*testStore{next, small}, data, 1, 2) })
	if !small.isFull() || small.usedPercent() > 100 {
		t.Errorf("small store is at %.0f%%", small.usedPercent())
	}
	small.post(t, "/gc", nil)
	if p := copies([]*testStore{next, small}, data, 1, 2); p != "" {
		t.Error("cleanup deleted the only copy: ", p)
	}
}

func TestCleanupDeletesOnlySpareCopies(t *testing.T) {
	stores := startStores(t, 3)
	data := disk(100, "one")
	stores[0].report(t, 1, 0, 1, data)
	eventually(t, "first copy", func() string { return copies(stores[1:], data, 1, 2) })
	for _, s := range stores[1:] { // both have everything
		for _, b := range data {
			s.post(t, "/blocks?owner="+testVM, b)
		}
	}
	// Both now have far too little room and clean up at the same time.
	for i := 1; i <= 2; i++ {
		cfg := stores[i].cfg
		cfg.StorageBytes = 100
		stores[i].stop()
		stores[i] = startStore(t, cfg, stores[:i]...)
	}
	eventually(t, "one copy is left", func() string { return copies(stores[1:], data, 1, 1) })
	for _, s := range stores[1:] {
		if status, _ := s.post(t, "/gc", nil); status != 200 {
			t.Fatal("cleanup: ", status)
		}
	}
	if p := copies(stores[1:], data, 1, 1); p != "" {
		t.Error(p)
	}
}

func TestSizesAfterRestart(t *testing.T) {
	s := startStore(t, Config{})
	s.report(t, 1, 0, 1, disk(50, "one"))
	before := s.usedBytes()
	s = s.restart(t, false)
	if after := s.usedBytes(); before == 0 || after != before {
		t.Errorf("%d bytes before, %d after the restart", before, after)
	}
}

// A confirmed block, and whose it is, must be on the disk and not only in memory: a sudden
// stop takes the rest.
func TestConfirmedBlockIsOnDisk(t *testing.T) {
	s := startStore(t, Config{})
	if code, body := s.post(t, "/blocks?owner="+testVM, block(1, "a")); code != http.StatusOK {
		t.Fatalf("HTTP %d %s", code, body)
	}
	files, _ := filepath.Glob(filepath.Join(s.cfg.StorageDir, BlocksSubdir, "*", "*.data"))
	if len(files) != 1 {
		t.Fatalf("block files: %v", files)
	}
	for _, name := range append(files, s.owners.path(testVM)) {
		f, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		// cachestat(2), Linux 6.5: which pages of the file are still to be written?
		var all struct{ offset, length uint64 } // zero length: to the end
		var pages struct{ cached, dirty, writing, evicted, recentlyEvicted uint64 }
		const cachestat = 451
		if _, _, errno := syscall.Syscall6(cachestat, f.Fd(), uintptr(unsafe.Pointer(&all)),
			uintptr(unsafe.Pointer(&pages)), 0, 0, 0); errno != 0 {
			t.Skipf("cachestat: %v", errno)
		}
		if pages.dirty+pages.writing > 0 {
			t.Errorf("%s: %d pages are not on the disk yet", name, pages.dirty+pages.writing)
		}
	}
}

// damage changes a block on the store's disk behind its back.
func (s *testStore) damage(t *testing.T, data []byte) {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join(s.cfg.StorageDir, BlocksSubdir, "*", "*.data"))
	for _, name := range files {
		if content, err := os.ReadFile(name); err == nil && bytes.Equal(content, data) {
			if err := os.WriteFile(name, append([]byte{^data[0]}, data[1:]...), 0644); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("no file has the block")
}

// A damaged block helps nobody, so the store that finds it must not say any longer that it
// has it. Then it comes back: from the node agent, or from another store.
func TestDamagedBlockIsReplaced(t *testing.T) {
	content := disk(20, "one")
	host := startStore(t, Config{})
	host.report(t, 1, 0, 1, content)
	keeper := startStore(t, Config{}, host)
	both := []*testStore{host, keeper}
	eventually(t, "copied", func() string { return wholeCopies(both, content, 2) })

	refused := func(from, to *testStore, data []byte) {
		from.damage(t, data)
		if _, err := to.fetchFrom(context.Background(), from.id(), cidOf(data)); err == nil {
			t.Fatal("got a damaged block")
		}
	}
	refused(host, keeper, content[3])
	if p := copies([]*testStore{host}, content[3:4], 0, 0); p != "" {
		t.Error(p)
	}
	host.report(t, 2, 0, 1, content) // sends what its store doesn't have
	refused(keeper, host, content[5])
	eventually(t, "replaced", func() string {
		for _, s := range both {
			for _, data := range content {
				if _, err := s.bstore.Get(context.Background(), cidOf(data)); err != nil {
					return err.Error()
				}
			}
			if !slices.Contains(s.owners.list(testVM), cidOf(content[5]).String()) {
				return "not listed"
			}
		}
		return ""
	})
}

// The node that rebuilds a lost VM gets each block straight from the store with the copy.
// Bitswap, which gives up on a slow line, is not needed for it.
func TestRebuildElsewhere(t *testing.T) {
	lost, order := startOrdered(t, 3, 1)
	keeper, target := order[0], order[1]
	content := disk(20, "one")
	lost.report(t, 1, 0, 1, content)
	eventually(t, "copied", func() string { return wholeCopies([]*testStore{keeper}, content, 1) })
	target.bsExch.Close()
	orchestrator.place(testVM, target, 1)
	eventually(t, "known here", func() string {
		if vm, _ := target.guests.vm(testVM); vm.Host != target.id() {
			return "still on the lost node"
		}
		return ""
	})

	for _, data := range content {
		w := httptest.NewRecorder()
		target.getBlock(w, httptest.NewRequest(http.MethodGet, "/", nil), cidOf(data), testVM, false)
		if w.Code != http.StatusOK || !bytes.Equal(w.Body.Bytes(), data) {
			t.Fatalf("HTTP %d", w.Code)
		}
	}
}

// A disk that doesn't answer must not make a store look dead.
func TestHealthDoesNotNeedTheDisk(t *testing.T) {
	s := startStore(t, Config{})
	if code, body := s.post(t, "/blocks", block(1, "a")); code != http.StatusOK {
		t.Fatalf("HTTP %d %s", code, body)
	}
	// Gone in one step: the store still writes there, so deleting the folder
	// file by file could fail.
	if err := os.Rename(s.cfg.StorageDir, s.cfg.StorageDir+".gone"); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	s.handleHealth(w, httptest.NewRequest(http.MethodGet, "/health", nil))
	var health struct{ BlockCount int }
	if err := json.Unmarshal(w.Body.Bytes(), &health); err != nil || health.BlockCount != 1 {
		t.Errorf("health = %d %s", w.Code, w.Body)
	}
}
