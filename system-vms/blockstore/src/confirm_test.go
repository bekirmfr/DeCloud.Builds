package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"net/http"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
)

func (o *testOrchestrator) letStoresConfirm(t *testing.T, yes bool) {
	set := func(yes bool) { o.mu.Lock(); o.confirm = yes; o.mu.Unlock() }
	set(yes)
	t.Cleanup(func() { set(false) })
}

func (o *testOrchestrator) setAway(yes bool) { o.mu.Lock(); o.away = yes; o.mu.Unlock() }

func everyoneKnowsWhoConfirms(t *testing.T, stores []*testStore) {
	t.Helper()
	eventually(t, "everyone knows that stores confirm", func() string {
		for _, s := range stores {
			if !s.guests.doStoresConfirm() {
				return "not yet"
			}
		}
		return ""
	})
}

// confirmed returns the newest confirmation that a store has, as its node would read it.
func (s *testStore) confirmed(t *testing.T, host string) (c confirmation) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, s.url+"/confirmations", nil)
	req.Header.Set("Authorization", "Bearer "+testToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var answer struct {
		Confirmations map[string]*signedConfirmation
	}
	if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
		t.Fatal(resp.StatusCode, err)
	}
	signed := answer.Confirmations[testVM]
	if signed == nil {
		return
	}
	if c, err = signed.open(testVM, host); err != nil {
		t.Fatal(err)
	}
	return
}

func confirmedIs(t *testing.T, stores []*testStore, host string, version, copies int) func() string {
	return func() string {
		for i, s := range stores {
			if c := s.confirmed(t, host); c.Version != version || c.Copies != copies {
				return fmt.Sprintf("store %d has version %d with %d copies, want %d with %d", i, c.Version, c.Copies, version, copies)
			}
		}
		return ""
	}
}

// rebuild puts the disk together from the copy on one store, with nothing but what is there.
func (s *testStore) rebuild(t *testing.T, host string) map[int64][]byte {
	t.Helper()
	get := func(name string) []byte {
		c, err := cid.Decode(name)
		if err != nil {
			t.Fatal(err)
		}
		blk, err := s.bstore.Get(context.Background(), c)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return blk.RawData()
	}
	disk := make(map[int64][]byte)
	for _, list := range s.confirmed(t, host).Lists {
		for _, line := range bytes.Split(bytes.TrimSpace(get(list)), []byte("\n")) {
			var at int64
			var name string
			if _, err := fmt.Sscan(string(line), &at, &name); err != nil {
				t.Fatalf("%q: %v", line, err)
			}
			disk[at] = get(name)
		}
	}
	return disk
}

// Without an orchestrator, versions go on being confirmed, outdated blocks go, and after the
// VM's node is lost each copy is enough to rebuild the disk.
func TestConfirmWithoutOrchestrator(t *testing.T) {
	orchestrator.letStoresConfirm(t, true)
	host, order := startOrdered(t, 4, 2)
	everyoneKnowsWhoConfirms(t, append([]*testStore{host}, order...))
	id := host.id()
	versions := [][][]byte{disk(40, "one"), append(disk(20, "one"), disk(40, "two")[20:]...), append(disk(20, "one"), disk(45, "three")[20:]...)}
	orchestrator.setAway(true)
	defer orchestrator.setAway(false)
	for i, data := range versions {
		host.claim(t, i+1, -1, 2, data)
		eventually(t, "confirmed", confirmedIs(t, append([]*testStore{host}, order[:2]...), id, i+1, 2))
		for _, s := range order[:2] {
			if c := s.confirmed(t, id); c.Blocks != len(data) || c.Holders[order[0].id()] != len(data)+len(c.Lists) || len(c.Holders) != 2 {
				t.Errorf("%+v", c)
			}
		}
	}
	eventually(t, "outdated blocks are deleted", func() string {
		return copies(append([]*testStore{host}, order...), versions[1][20:], 0, 0)
	})
	host.stop()
	for _, s := range order[:2] {
		rebuilt := s.rebuild(t, id)
		for i, data := range versions[2] {
			if !bytes.Equal(rebuilt[int64(i)*BlockSizeBytes], data) {
				t.Fatalf("block %d is wrong", i)
			}
		}
		if len(rebuilt) != len(versions[2]) {
			t.Errorf("%d blocks", len(rebuilt))
		}
	}
}

// An earlier node agent doesn't say where the blocks belong. The orchestrator then can't learn
// of a version afterwards, so while it is away nothing older may go.
func TestConfirmationWithoutLists(t *testing.T) {
	for _, tc := range []struct {
		lists []string
		known bool
	}{{nil, false}, {[]string{"a"}, true}} {
		statement, _ := json.Marshal(confirmation{Version: 2, Lists: tc.lists})
		h := hostedVM{Version: 3, FirstVersion: 1, LastVersion: map[string]int{"old": 1},
			Confirmation: &signedConfirmation{Statement: statement}}
		if _, known := h.oldest(true); known != tc.known {
			t.Errorf("%v: known %v", tc.lists, known)
		}
		h.forget(true)
		if _, kept := h.LastVersion["old"]; kept == tc.known {
			t.Errorf("%v: kept %v", tc.lists, kept)
		}
	}
}

// As long as the orchestrator rebuilds from the version that it confirmed itself, that one
// stays, however many newer ones the stores confirm.
func TestOrchestratorsVersionStays(t *testing.T) {
	host, order := startOrdered(t, 3, 1)
	versions := [][][]byte{disk(20, "one"), disk(20, "two"), disk(20, "three")}
	for i, data := range versions {
		host.report(t, i+1, min(i, 1), 1, data)
		eventually(t, "confirmed", confirmedIs(t, []*testStore{host, order[0]}, host.id(), i+1, 1))
	}
	time.Sleep(2 * SyncInterval)
	if p := copies(order[:1], versions[0], 1, 1); p != "" {
		t.Error(p)
	}
	host.report(t, 4, 3, 1, versions[2])
	eventually(t, "then it goes", func() string { return copies(order[:1], versions[0], 0, 0) })
}

func TestTooFewStores(t *testing.T) {
	stores := startStores(t, 3)
	host, others := stores[0], stores[1:]
	host.report(t, 1, 0, 3, disk(20, "one"))
	eventually(t, "confirmed with what there is", confirmedIs(t, stores, host.id(), 1, 2))
	third := startStore(t, Config{}, stores...)
	eventually(t, "a third store makes it complete", confirmedIs(t, append(others, host, third), host.id(), 1, 3))
}

// Blocks that no store may keep, or that nobody has, are not confirmed.
func TestNotConfirmed(t *testing.T) {
	host, order := startOrdered(t, 3, 1)
	orchestrator.place(testVM, host, 1, host) // copies are allowed nowhere else
	everyoneKnows(t, append(order, host))
	host.claim(t, 1, 0, 1, disk(20, "one"))
	order[1].claim(t, 9, 0, 1, disk(20, "evil")) // the VM doesn't run there
	time.Sleep(3 * SyncInterval)
	for _, s := range append(order, host) {
		if c := s.confirmed(t, s.id()); c.Version != 0 {
			t.Errorf("%+v", c)
		}
	}
}

func TestForgedConfirmation(t *testing.T) {
	stores := startStores(t, 2)
	a, b := stores[0], stores[1]
	good, err := a.sign(confirmation{VMID: testVM, Version: 5, Host: a.id()})
	if err != nil {
		t.Fatal(err)
	}
	if c, err := good.open(testVM, a.id()); err != nil || c.Version != 5 {
		t.Fatal(c, err)
	}
	changed := &signedConfirmation{bytes.Replace(good.Statement, []byte(":5"), []byte(":6"), 1), good.Signature}
	others, _ := b.sign(confirmation{VMID: testVM, Version: 9, Host: a.id()})
	raw, _ := a.host.Peerstore().PrivKey(a.host.ID()).Sign(good.Statement)
	for name, s := range map[string]*signedConfirmation{
		"changed afterwards": changed, "signed by another store": others, "nothing": {},
		"a signature for something else": {good.Statement, raw},
	} {
		if _, err := s.open(testVM, a.id()); err == nil {
			t.Error("accepted: ", name)
		}
	}
	if _, err := good.open("vm-2", a.id()); err == nil {
		t.Error("accepted for another VM")
	}
	meta := ownerMetadata{Confirmation: good}
	older, _ := a.sign(confirmation{VMID: testVM, Version: 4, Host: a.id()})
	a.takeConfirmation(guestVM{VMID: testVM, Host: a.id()}, older, &meta)
	if meta.Confirmation != good {
		t.Error("an older one replaced it")
	}
}

func TestCountHeld(t *testing.T) {
	holders := make(map[string]int)
	copies := countHeld([]string{"a", "b", "c"}, map[string]ownerAnswer{
		"keeps two":    {CIDs: []string{"a", "b", "outdated"}},
		"may delete b": {CIDs: []string{"a", "b"}, Spare: []string{"b"}},
		"claims it":    {CIDs: []string{"a", "b", "c"}, Hosting: true},
	}, holders)
	if !maps.Equal(copies, map[string]int{"a": 2, "b": 1}) || !maps.Equal(holders, map[string]int{"keeps two": 2, "may delete b": 1}) {
		t.Error(copies, holders)
	}
}

func TestBlockLists(t *testing.T) {
	const size = BlockSizeBytes
	name := cidOf([]byte("x")).String()
	places := make(map[int64]string)
	for i := int64(0); i < 2*blocksPerList+1; i++ {
		places[i*size] = name
	}
	before, err := blockLists(places, size)
	if err != nil || len(before) != 3 {
		t.Fatal(len(before), err)
	}
	for _, l := range before {
		if len(l.RawData()) > 1<<20 {
			t.Errorf("%d bytes", len(l.RawData()))
		}
	}
	delete(places, 5*size) // zeros now
	after, _ := blockLists(places, size)
	if after[0].Cid() == before[0].Cid() || after[1].Cid() != before[1].Cid() || after[2].Cid() != before[2].Cid() {
		t.Error("a change in the first part must change the first list, and only that one")
	}
}

// Readers who come now and then always end up with the list as it is.
func TestOnlyChangesAreSent(t *testing.T) {
	stores := startStores(t, 2)
	asked, reader := stores[0], stores[1]
	random := rand.New(rand.NewSource(1))
	now := marks{}
	answer := func() ownerAnswer { a := ownerAnswer{VMId: testVM}; now.writeTo(&a); return a }
	known := knownList{id: "none", marks: marks{}}
	sent, whole := 0, 0
	for round := 0; round < 400; round++ {
		for i := 0; i < random.Intn(20); i++ {
			c := fmt.Sprint("block-", random.Intn(500))
			if mark := "-hso"[random.Intn(4)]; mark == markGone {
				delete(now, c)
			} else {
				now[c] = mark
			}
		}
		a := answer()
		asked.answerChanges(map[string][]string{"list": {known.id}, "state": {fmt.Sprint(known.state)}}, &a)
		if random.Intn(3) == 0 {
			continue // this answer got lost
		}
		news := marksOf(a)
		if !a.Changes {
			known.marks = marks{}
			whole++
		}
		sent += len(news) + len(a.Gone)
		maps.Copy(known.marks, news)
		for _, c := range a.Gone {
			delete(known.marks, c)
		}
		known.id, known.state = a.List, a.State
		if !maps.Equal(known.marks, now) || known.marks.sum() != a.Sum {
			t.Fatalf("round %d: the lists differ", round)
		}
	}
	if whole != 1 || sent > 400*25 {
		t.Errorf("%d whole lists, %d entries sent", whole, sent)
	}

	// The same between two stores, with a wrong memory and after a restart.
	orchestrator.place(testVM, asked, 1)
	data := disk(30, "one")
	asked.report(t, 1, 0, 1, data)
	eventually(t, "copied", func() string { return copies(stores[1:], data, 1, 1) })
	check := func(what string, asked *testStore) {
		t.Helper()
		a, err := reader.readList(context.Background(), asked.id(), testVM)
		if err != nil || len(a.CIDs) != 31 || !a.Hosting { // with the block list
			t.Errorf("%s: %d blocks, %v", what, len(a.CIDs), err)
		}
	}
	check("twice", asked)
	reader.listsMu.Lock()
	for _, l := range reader.knownLists {
		for _, c := range slices.Collect(maps.Keys(l.marks))[:3] {
			delete(l.marks, c)
		}
	}
	reader.listsMu.Unlock()
	check("wrong memory", asked)
	check("after a restart", asked.restart(t, false, reader))
}

// What a store reads about its VMs must depend on them, not on the size of the network.
func TestTrafficStaysFlat(t *testing.T) {
	const vmsPerStore, blocksPerVM, changed = 3, 60, 4
	sizes := []int{5, 15}
	if os.Getenv("BLOCKSTORE_TEST_LARGE") != "" { // takes 10 minutes with -race
		sizes = []int{10, 30}
	}
	perStore := make(map[int]int64)
	for _, count := range sizes {
		stores := startStores(t, count)
		name := func(i, k int) string { return fmt.Sprintf("vm-%d-%d-%d", count, i, k) }
		orchestrator.mu.Lock()
		for i, s := range stores {
			for k := 0; k < vmsPerStore; k++ {
				orchestrator.vms[name(i, k)] = guestVM{VMID: name(i, k), Host: s.id(), Copies: 1}
			}
		}
		orchestrator.mu.Unlock()
		eventually(t, "everyone has the list", func() string {
			for _, s := range stores {
				if _, ok := s.guests.vm(name(count-1, vmsPerStore-1)); !ok || len(s.liveStores()) < count-1 {
					return "not yet"
				}
			}
			return ""
		})
		report := func(version int) {
			for i, s := range stores {
				for k := 0; k < vmsPerStore; k++ {
					places := make(map[int64]string)
					for b := 0; b < blocksPerVM; b++ {
						content := name(i, k)
						if b < changed {
							content += fmt.Sprint(" version ", version)
						}
						data := block(b, content)
						places[int64(b)*BlockSizeBytes] = cidOf(data).String()
						if version == 1 || b < changed {
							s.post(t, fmt.Sprintf("/blocks?owner=%s&manifestVersion=%d", name(i, k), version), data)
						}
					}
					body, _ := json.Marshal(ResourceManifest{RootCid: fmt.Sprintf("root-%s-%06d", name(i, k), version),
						ResourceType: ResourceTypeVMOverlay, ResourceID: name(i, k), Version: version, AllBlocks: true,
						ChunkCIDs: slices.Collect(maps.Values(places)), ChunkMap: places, BlockSizeKB: 1024,
						ConfirmedVersion: new(int), ReplicationFactor: 1})
					s.post(t, "/manifests", body)
				}
			}
			eventually(t, fmt.Sprintf("version %d is confirmed", version), func() string {
				for i, s := range stores {
					for k := 0; k < vmsPerStore; k++ {
						s.hostedMu.Lock()
						c := s.hosted[name(i, k)].Confirmation.read()
						s.hostedMu.Unlock()
						if c.Version != version {
							return fmt.Sprintf("%s has %d", name(i, k), c.Version)
						}
					}
				}
				return ""
			})
		}
		read := func() (sum int64) {
			for _, s := range stores {
				s.mu.RLock()
				sum += s.diag.ListBytes
				s.mu.RUnlock()
			}
			return
		}
		report(1)
		first := read()
		start := time.Now()
		for version := 2; version <= 4; version++ {
			report(version)
		}
		rounds := int64(time.Since(start)/SyncInterval) + 3
		perStore[count] = (read() - first) / int64(count) / rounds
		t.Logf("%d stores: %d bytes each for the first version, then %d bytes a round", count, first/int64(count), perStore[count])
		orchestrator.mu.Lock()
		clear(orchestrator.vms)
		orchestrator.mu.Unlock()
		for _, s := range stores {
			s.stop()
		}
	}
	if perStore[sizes[1]] > perStore[sizes[0]]*3/2 {
		t.Errorf("bytes per store and round: %v", perStore)
	}
}
