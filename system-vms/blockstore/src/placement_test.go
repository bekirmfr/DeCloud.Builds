package main

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// everyoneKnows waits until all have the newest list and have heard of each other.
func everyoneKnows(t *testing.T, stores []*testStore) {
	t.Helper()
	orchestrator.mu.Lock()
	want := orchestrator.vms[testVM]
	orchestrator.mu.Unlock()
	eventually(t, "everyone has the list", func() string {
		for _, s := range stores {
			vm, _ := s.guests.vm(testVM)
			if !reflect.DeepEqual(vm, want) || len(s.liveStores()) < len(stores)-1 {
				return "not yet"
			}
			for _, o := range stores {
				if !s.guests.knowsStore(o.id()) {
					return "not yet"
				}
			}
		}
		return ""
	})
}

// startOrdered returns the store on the VM's node, and the others in the order in which
// they come for the VM.
func startOrdered(t *testing.T, count, copies int) (host *testStore, order []*testStore) {
	stores := startStores(t, count)
	host = stores[0]
	orchestrator.place(testVM, host, copies)
	everyoneKnows(t, stores)
	vm, _ := host.guests.vm(testVM)
	for _, s := range host.guests.order(vm, host.liveStores()) {
		i := slices.IndexFunc(stores, func(o *testStore) bool { return o.id() == s.id })
		order = append(order, stores[i])
	}
	return
}

// A registered store says that the VM runs on its node, with a newer list.
func TestFalseClaim(t *testing.T) {
	host, order := startOrdered(t, 4, 1)
	data, evil := disk(40, "one"), disk(40, "evil")
	host.report(t, 1, 0, 1, data)
	eventually(t, "first copy", func() string { return wholeCopies(order, data, 1) })

	order[2].claim(t, 99, 98, 1, evil)
	time.Sleep(3 * SyncInterval)
	if p := copies(append(order, host), data, 2, 2); p != "" {
		t.Error("the VM's copies changed: ", p)
	}
	if p := copies(order[:2], evil, 0, 0); p != "" {
		t.Error("others copied it: ", p)
	}
}

func TestMovedVM(t *testing.T) {
	old, order := startOrdered(t, 4, 1)
	keeper, target := order[0], order[1]
	v1, v2 := disk(40, "one"), append(disk(40, "one")[:20], disk(40, "two")[20:]...)
	old.report(t, 1, 0, 1, v1)
	old.report(t, 2, 1, 1, v1)
	eventually(t, "first copy", func() string { return wholeCopies(order, v1, 1) })

	// On its way: the new node has nothing yet, the old one still reports.
	orchestrator.place(testVM, target, 1)
	time.Sleep(3 * SyncInterval)
	if p := copies([]*testStore{keeper}, v1, 1, 1); p != "" {
		t.Fatal("blocks were lost during the move: ", p)
	}
	target.report(t, 3, 2, 1, v2)
	target.report(t, 4, 3, 1, v2)
	eventually(t, "copies follow the new node", func() string { return wholeCopies([]*testStore{old, keeper, order[2]}, v2, 1) })
	eventually(t, "blocks of the old one are gone", func() string {
		return copies([]*testStore{old, keeper, order[2]}, v1[20:], 0, 0)
	})
	if _, hosting := old.hostedAnswer(testVM); hosting {
		t.Error("the old node still speaks for the VM")
	}
}

// Before a VM moves, its new node gets a whole copy, whatever the order and the rules say.
// The copies that it has already stay where they are.
func TestMovingVM(t *testing.T) {
	host, order := startOrdered(t, 5, 1)
	orchestrator.letStoresConfirm(t, true)
	keeper, target := order[0], order[3]
	v1, v2 := disk(40, "one"), append(disk(40, "one")[:20], disk(40, "two")[20:]...)
	orchestrator.place(testVM, host, 1, host, keeper)
	host.report(t, 1, 0, 1, v1)
	eventually(t, "first copy", func() string { return copies([]*testStore{keeper}, v1, 1, 1) })

	orchestrator.move(testVM, target, 1)
	host.claim(t, 2, 0, 1, v2)
	both := []*testStore{keeper, target}
	eventually(t, "the old and the new place have it", func() string { return copies(both, v2, 2, 2) })
	if p := copies(order[1:3], v2, 0, 0); p != "" {
		t.Error("others got it too: ", p)
	}
	eventually(t, "only the one that stays is confirmed", func() string {
		a, _ := host.hostedAnswer(testVM)
		c := a.Confirmation.read()
		if all := c.Blocks + len(c.Lists); c.Version != 2 || c.Copies != 1 || len(c.Holders) != 1 || c.Holders[keeper.id()] != all {
			return fmt.Sprintf("%+v", c)
		}
		return ""
	})

	orchestrator.place(testVM, host, 1, host, keeper) // called off
	eventually(t, "the copy for the move is gone", func() string { return copies([]*testStore{target}, v2, 0, 0) })
	if p := copies([]*testStore{keeper}, v2, 1, 1); p != "" {
		t.Error("the other one suffered: ", p)
	}
}

// A VM without copies gets one for the move only.
func TestMovingVMWithoutCopies(t *testing.T) {
	stores := startStores(t, 4)
	orchestrator.letStoresConfirm(t, true)
	host, target := stores[0], stores[1]
	orchestrator.place(testVM, host, 0)
	orchestrator.move(testVM, target, 0)
	everyoneKnows(t, stores)
	data := disk(40, "one")
	host.claim(t, 1, 0, 1, data)
	eventually(t, "the new place has it", func() string { return copies(stores[1:2], data, 1, 1) })
	if p := copies(stores[2:], data, 0, 0); p != "" {
		t.Error("others got it too: ", p)
	}
	eventually(t, "it is confirmed", func() string {
		a, _ := host.hostedAnswer(testVM)
		if c := a.Confirmation.read(); c.Version != 1 || c.Holders[target.id()] != c.Blocks+len(c.Lists) {
			return fmt.Sprintf("%+v", c)
		}
		return ""
	})
}

func TestDeletedVM(t *testing.T) {
	host, order := startOrdered(t, 3, 2)
	data := disk(20, "one")
	host.report(t, 1, 0, 2, data)
	eventually(t, "first copies", func() string { return wholeCopies(order, data, 2) })

	orchestrator.unlist(testVM, false) // the list has a gap
	time.Sleep(3 * GuestListInterval)
	if p := copies(append(order, host), data, 3, 3); p != "" {
		t.Fatal("a VM that is only missing on the list lost blocks: ", p)
	}
	order[1].stop()
	orchestrator.unlist(testVM, true)
	eventually(t, "copies are deleted", func() string { return copies([]*testStore{host, order[0]}, data, 0, 0) })
	order[1] = order[1].restart(t, false, host, order[0])
	eventually(t, "copies on a store that was off are deleted", func() string { return copies(order[1:], data, 0, 0) })
}

func TestLocationRules(t *testing.T) {
	host, order := startOrdered(t, 5, 2)
	data := disk(40, "one")
	forbidden, allowed := order[:2], order[2:] // the first two would get it
	orchestrator.place(testVM, host, 2, host, allowed[0])
	everyoneKnows(t, append([]*testStore{host}, order...))
	host.claim(t, 1, 0, 2, data)
	eventually(t, "the only allowed store has a copy", func() string { return copies(allowed[:1], data, 1, 1) })
	if p := copies(append(forbidden, allowed[1]), data, 0, 0); p != "" {
		t.Error("blocks got to a place where they may not be: ", p)
	}
	// The rules change: the copy moves, and leaves the old place.
	orchestrator.place(testVM, host, 1, host, forbidden[0])
	eventually(t, "the copy moved", func() string { return copies(forbidden[:1], data, 1, 1) })
	eventually(t, "the old place is empty", func() string { return copies(allowed[:1], data, 0, 0) })
}

// An allowed store that is full must not send blocks on to forbidden ones.
func TestLocationRulesWhenFull(t *testing.T) {
	host, order := startOrdered(t, 3, 1)
	cfg := order[1].cfg
	cfg.StorageBytes = 100_000
	order[1].stop()
	small := startStore(t, cfg, host, order[0])
	data := disk(100, "one") // 550 kB
	orchestrator.place(testVM, host, 1, host, small)
	everyoneKnows(t, []*testStore{host, order[0], small})
	host.claim(t, 1, 0, 1, data)
	eventually(t, "the allowed store is full", func() string {
		if !small.isFull() {
			return "not yet"
		}
		return ""
	})
	time.Sleep(3 * SyncInterval)
	if p := copies(order[:1], data, 0, 0); p != "" {
		t.Error(p)
	}
}

// A store that comes first joins. It takes the VM over, and there is a whole copy all the time.
func TestNewStoreTakesOver(t *testing.T) {
	host, order := startOrdered(t, 4, 1)
	first, second := order[0], order[1]
	first.stop()
	data := disk(60, "one")
	host.report(t, 1, 0, 1, data)
	eventually(t, "a copy without it", func() string { return copies([]*testStore{second}, data, 1, 1) })

	first = startStore(t, first.cfg, host, second, order[2])
	eventually(t, "it took over", func() string {
		if p := copies([]*testStore{first, second}, data, 1, 2); p != "" {
			t.Fatal("a block had no copy for a moment: ", p)
		}
		if p := copies([]*testStore{first}, data, 1, 1); p != "" {
			return p
		}
		return copies([]*testStore{second, order[2]}, data, 0, 0)
	})
}

// Two stores with different lists, each of which says that the other one has to keep the
// VM. Whoever is second to give a block up must notice.
func TestStoresThatDisagree(t *testing.T) {
	for round := 0; round < 3; round++ {
		host, order := startOrdered(t, 3, 1)
		data := disk(30, "one")
		host.report(t, 1, 0, 1, data)
		eventually(t, "first copy", func() string { return copies(order, data, 1, 2) })
		for _, s := range order {
			for _, b := range data {
				s.post(t, "/blocks?owner="+testVM, b)
			}
		}
		for i, s := range order { // each has the owner of the VM's node in its own list, so it comes last
			cfg := s.cfg
			cfg.OrchestratorURL = "http://127.0.0.1:1"
			s.stop()
			order[i] = startStore(t, cfg, append([]*testStore{host}, order[:i]...)...)
			list := guestAnswer{VMs: []guestVM{{VMID: testVM, Host: host.id(), Copies: 1}}}
			for owner, o := range []*testStore{host, order[0], order[1]} {
				list.PeerIDs = append(list.PeerIDs, o.id())
				if o.id() == s.id() {
					owner = 0
				}
				list.Stores = append(list.Stores, guestStore{PeerID: o.id(), Owner: owner})
			}
			order[i].guests.set(list)
		}
		for until := time.Now().Add(3 * time.Second); time.Now().Before(until); time.Sleep(20 * time.Millisecond) {
			for _, s := range order {
				s.requestSync()
			}
			if p := copies(order, data, 1, 2); p != "" {
				t.Fatal(p)
			}
		}
		for _, s := range append(order, host) {
			s.stop()
		}
	}
}

// A slow line can break the gossip streams so often that gossip gives up on a store for
// good. Its connection still works, so the copying must go on.
func TestCopyWithoutGossip(t *testing.T) {
	stores := startStores(t, 2)
	host, other := stores[0], stores[1]
	orchestrator.place(testVM, host, 1)
	everyoneKnows(t, stores)
	knows := func(s, o *testStore) bool {
		return slices.Contains(s.pubsub.ListPeers(GossipSubPresenceTopic), o.host.ID())
	}
	silent := 0 // rounds in a row: between two attempts it looks the same
	eventually(t, "gossip gives up", func() string {
		for _, c := range host.host.Network().ConnsToPeer(other.host.ID()) {
			for _, s := range c.GetStreams() {
				if strings.HasPrefix(string(s.Protocol()), "/meshsub/") {
					s.Reset()
				}
			}
		}
		if silent++; knows(host, other) || knows(other, host) {
			silent = 0
		}
		if silent < 10 {
			return "not yet"
		}
		return ""
	})
	time.Sleep(5 * HeartbeatInterval) // for the old heartbeats to expire
	if knows(host, other) || knows(other, host) {
		t.Fatal("gossip came back, so this tests nothing")
	}

	data := disk(10, "one")
	host.claim(t, 1, 0, 1, data)
	eventually(t, "the other store has it", func() string { return copies(stores[1:], data, 1, 1) })
}
