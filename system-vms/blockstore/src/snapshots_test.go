package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/ipfs/go-cid"
)

// Each test has its own: an id that was deleted once stays deleted.
const testSnapshot, testSnapshot2, testSnapshot3 = "snap-1", "snap-2", "snap-3"

// takeSnapshot does what a node agent does: it says what the snapshot consists of, brings the
// blocks that are missing, and gets the lists.
func (s *testStore) takeSnapshot(t *testing.T, id string, disk [][]byte) (lists []string, brought int) {
	t.Helper()
	places, content := make(map[int64]string), make(map[string][]byte)
	for i, data := range disk {
		name := cidOf(data).String()
		places[int64(i)*BlockSizeBytes], content[name] = name, data
	}
	claim, _ := json.Marshal(map[string]any{"chunkMap": places, "blockSizeKb": BlockSizeBytes / 1024})
	for range 2 {
		status, body := s.post(t, "/snapshots/"+id, claim)
		var answer struct{ Missing, Lists []string }
		if status != http.StatusOK || json.Unmarshal(body, &answer) != nil {
			t.Fatalf("HTTP %d: %s", status, body)
		}
		if len(answer.Missing) == 0 {
			return answer.Lists, brought
		}
		for _, name := range answer.Missing {
			if status, _ := s.post(t, "/blocks?owner="+id, content[name]); status != http.StatusOK {
				t.Fatal("HTTP ", status)
			}
			brought++
		}
	}
	t.Fatal("still missing")
	return
}

// list puts a snapshot of testVM on the guest list. host: nil once the VM is gone.
func (o *testOrchestrator) list(id string, lists []string, host *testStore, copies int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	snap := guestVM{VMID: id, Of: testVM, Lists: lists, Copies: copies, Places: o.vms[testVM].Places}
	if host != nil {
		snap.Host = host.id()
	}
	o.vms[id] = snap
}

// wholeSnapshots checks which stores say that they have all of a snapshot.
func wholeSnapshots(id string, stores []*testStore, want ...*testStore) func() string {
	return func() string {
		for i, s := range stores {
			meta, _ := s.loadOwnerMeta(id)
			c, err := meta.Confirmation.openOrNot(id, s.id())
			wanted := false
			for _, w := range want {
				wanted = wanted || w.id() == s.id()
			}
			if wanted && err != nil || !wanted && meta.Confirmation != nil {
				return fmt.Sprintf("store %d: wanted %v, has %+v, %v", i, wanted, c, err)
			}
		}
		return ""
	}
}

func (s *signedConfirmation) openOrNot(id, host string) (confirmation, error) {
	if s == nil {
		return confirmation{}, fmt.Errorf("nothing signed")
	}
	return s.open(id, host)
}

func (s *testStore) readSnapshot(t *testing.T, lists []string) (disk [][]byte) {
	t.Helper()
	get := func(name string) []byte {
		c, _ := cid.Decode(name)
		blk, err := s.bstore.Get(context.Background(), c)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return blk.RawData()
	}
	for _, list := range lists {
		for _, line := range bytes.Split(bytes.TrimSpace(get(list)), []byte("\n")) {
			_, name, _ := bytes.Cut(line, []byte(" "))
			disk = append(disk, get(string(name)))
		}
	}
	return
}

func sameDisk(t *testing.T, got, want [][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d blocks, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("block %d is wrong", i)
		}
	}
}

// A snapshot stays whatever happens to the VM, shares its blocks, and goes when it is deleted.
func TestSnapshot(t *testing.T) {
	orchestrator.letStoresConfirm(t, true)
	host, order := startOrdered(t, 4, 1)
	all := append([]*testStore{host}, order...)
	everyoneKnowsWhoConfirms(t, all)
	t.Cleanup(func() { orchestrator.unlist(testSnapshot, false) })

	old := disk(30, "old")
	host.report(t, 1, 0, 1, old)
	eventually(t, "copied", confirmedIs(t, []*testStore{host, order[0]}, host.id(), 1, 1))
	lists, brought := host.takeSnapshot(t, testSnapshot, old)
	if brought != 0 {
		t.Errorf("%d blocks were sent again", brought)
	}
	orchestrator.list(testSnapshot, lists, host, 1)
	host.guests.ask() // as the node does; the others hear of it from this store
	eventually(t, "kept where the VM's copy is", wholeSnapshots(testSnapshot, all, order[0]))

	// The VM goes on, its own old blocks are outdated.
	host.report(t, 2, 1, 1, disk(30, "new"))
	eventually(t, "next version", confirmedIs(t, []*testStore{host, order[0]}, host.id(), 2, 1))
	host.report(t, 3, 2, 1, disk(30, "new"))
	eventually(t, "one copy of the snapshot", func() string { return copies(all, old, 1, 1) })
	sameDisk(t, order[0].readSnapshot(t, lists), old)

	// The VM is deleted, and then its store and the one with the snapshot's copy are lost.
	orchestrator.unlist(testVM, true)
	orchestrator.list(testSnapshot, lists, nil, 1)
	for _, s := range all {
		s.guests.ask()
	}
	eventually(t, "the VM is gone", func() string { return copies(all, disk(30, "new"), 0, 0) })
	orchestrator.list(testSnapshot, lists, nil, 2)
	for _, s := range all {
		s.guests.ask()
	}
	eventually(t, "two copies", func() string { return copies(all, old, 2, 2) })
	order[0].stop()
	left := []*testStore{host, order[1], order[2]}
	eventually(t, "copied again after a loss", func() string { return copies(left, old, 2, 2) })

	orchestrator.unlist(testSnapshot, true)
	for _, s := range left {
		s.guests.ask()
	}
	eventually(t, "deleted", func() string { return copies(left, old, 0, 0) })
}

// A VM without copies: its blocks are brought for the snapshot. A block that is damaged later
// comes back from another store, and meanwhile the store doesn't claim to have it all.
func TestSnapshotOfVMWithoutCopies(t *testing.T) {
	orchestrator.unlist(testVM, false) // of an earlier test, with its rules
	stores := startStores(t, 3)
	host := stores[0]
	t.Cleanup(func() { orchestrator.unlist(testSnapshot2, false) })
	data := disk(20, "snapshot")
	lists, brought := host.takeSnapshot(t, testSnapshot2, data)
	if brought != len(data) {
		t.Errorf("%d blocks brought", brought)
	}
	time.Sleep(2 * SyncInterval) // not listed yet, and not deleted either
	if p := copies(stores[:1], data, 1, 1); p != "" {
		t.Fatal(p)
	}
	orchestrator.list(testSnapshot2, lists, host, 2)
	host.guests.ask()
	eventually(t, "two copies elsewhere", wholeSnapshots(testSnapshot2, stores, stores[1:]...))
	eventually(t, "and none here", func() string { return copies(stores[:1], data, 0, 0) })

	stores[1].damage(t, data[3])
	c := cidOf(data[3])
	if _, err := stores[1].bstore.Get(context.Background(), c); err == nil {
		t.Fatal("not damaged")
	}
	stores[1].dropDamaged(context.Background(), c)
	eventually(t, "repaired", func() string { return copies(stores[1:], data, 2, 2) })
	eventually(t, "and whole again", wholeSnapshots(testSnapshot2, stores, stores[1:]...))
}

// The copy that is left is never deleted: not when the VM comes to its node, nor when the
// location rules allow it nowhere.
func TestLastSnapshotCopyStays(t *testing.T) {
	orchestrator.unlist(testVM, false)
	stores := startStores(t, 2)
	t.Cleanup(func() { orchestrator.unlist(testSnapshot3, false) })
	data := disk(20, "snapshot")
	lists, _ := stores[0].takeSnapshot(t, testSnapshot3, data)
	orchestrator.list(testSnapshot3, lists, stores[0], 1)
	stores[0].guests.ask()
	eventually(t, "copied", wholeSnapshots(testSnapshot3, stores, stores[1]))
	stores[0].stop()
	orchestrator.remove(stores[0].id())
	orchestrator.list(testSnapshot3, lists, stores[1], 1)
	stores[1].guests.ask()
	time.Sleep(4 * SyncInterval)
	sameDisk(t, stores[1].readSnapshot(t, lists), data)

	orchestrator.mu.Lock()
	snap := orchestrator.vms[testSnapshot3]
	snap.Places = []int{}
	orchestrator.vms[testSnapshot3] = snap
	orchestrator.mu.Unlock()
	stores[1].guests.ask()
	time.Sleep(4 * SyncInterval)
	sameDisk(t, stores[1].readSnapshot(t, lists), data)
}
