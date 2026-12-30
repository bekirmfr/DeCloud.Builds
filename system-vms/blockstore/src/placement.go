package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"slices"
	"time"

	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

// ═══════════════════════════════════════════════════════════════════
// Which stores are alive
// ═══════════════════════════════════════════════════════════════════

// HeartbeatInterval is a variable for the tests only. Three missed heartbeats mean that
// a store is gone, unless it is still connected: gossip gives up on a store for good after
// a few broken streams, as a slow line can cause, although the connection still works.
var HeartbeatInterval = 60 * time.Second

// presenceHeartbeat is published on the presence topic by every block store.
type presenceHeartbeat struct {
	PeerID string `json:"peerId"`
	Addr   string `json:"addr"`           // where its libp2p port can be reached
	Full   bool   `json:"full,omitempty"` // takes no blocks of other nodes' VMs now
}

// store is one live block store, as this one knows it.
type store struct {
	id   string
	full bool
	seen time.Time
}

// startPresence joins the presence topic. Only block stores do, DHT nodes don't.
func (n *BlockNode) startPresence(ctx context.Context) error {
	topic, err := n.pubsub.Join(GossipSubPresenceTopic)
	if err != nil {
		return err
	}
	sub, err := topic.Subscribe()
	if err != nil {
		return err
	}
	go n.sendHeartbeats(ctx, topic)
	go n.receiveHeartbeats(ctx, sub)
	return nil
}

func (n *BlockNode) sendHeartbeats(ctx context.Context, topic *pubsub.Topic) {
	wait := 2 * time.Second // for the first connections
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		wait = HeartbeatInterval
		hb, _ := json.Marshal(presenceHeartbeat{
			PeerID: n.host.ID().String(),
			Addr:   fmt.Sprintf("/ip4/%s/tcp/%d", n.cfg.AdvertiseIP, n.cfg.ListenPort),
			Full:   n.isFull(),
		})
		_ = topic.Publish(ctx, hb)
		if n.dropSilentStores() {
			n.requestSync()
		}
	}
}

func (n *BlockNode) receiveHeartbeats(ctx context.Context, sub *pubsub.Subscription) {
	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			return
		}
		var hb presenceHeartbeat
		// GetFrom is the signed sender: nobody can speak for another store.
		if msg.ReceivedFrom == n.host.ID() || json.Unmarshal(msg.Data, &hb) != nil ||
			hb.PeerID != msg.GetFrom().String() {
			continue
		}
		addr, err := multiaddr.NewMultiaddr(hb.Addr)
		if err != nil {
			continue
		}
		// For a store this one has no connection with yet.
		n.host.Peerstore().AddAddr(msg.GetFrom(), addr, 3*HeartbeatInterval)
		n.storesMu.Lock()
		_, known := n.stores[hb.PeerID]
		n.stores[hb.PeerID] = store{id: hb.PeerID, full: hb.Full, seen: time.Now()}
		n.storesMu.Unlock()
		if !known {
			log.Printf("Block store %s at %s joined", cidShort(hb.PeerID), hb.Addr)
			n.requestSync()
		}
	}
}

func (n *BlockNode) dropSilentStores() bool {
	n.storesMu.Lock()
	defer n.storesMu.Unlock()
	dropped := false
	for id, s := range n.stores {
		if time.Since(s.seen) > 3*HeartbeatInterval && !n.connected(id) {
			log.Printf("Block store %s is gone", cidShort(id))
			delete(n.stores, id)
			dropped = true
		}
	}
	return dropped
}

func (n *BlockNode) connected(id string) bool {
	p, err := peer.Decode(id)
	return err == nil && n.host.Network().Connectedness(p) == network.Connected
}

func (n *BlockNode) self() store { return store{id: n.host.ID().String(), full: n.isFull()} }

// liveStores returns the other live stores. A connected one counts before its first
// heartbeat too, or a store that just started would think it is alone and take everything.
func (n *BlockNode) liveStores() []store {
	n.storesMu.Lock()
	defer n.storesMu.Unlock()
	result := make([]store, 0, len(n.stores))
	for _, s := range n.stores {
		result = append(result, s)
	}
	for _, p := range n.host.Network().Peers() { // DHT VMs are among them
		if id := p.String(); n.stores[id].id == "" && n.guests.knowsStore(id) {
			result = append(result, store{id: id})
		}
	}
	return result
}

// ═══════════════════════════════════════════════════════════════════
// Which stores keep a VM
// ═══════════════════════════════════════════════════════════════════
//
// Each copy of a VM sits whole on one store. Every store sorts all live stores by a number
// made from the VM and the store. The first ones with room keep a copy each. All stores
// get the same order from the same guest list, so nobody has to hand out copies.

// order returns the stores that may keep a copy of a VM, the first choice first. Not the
// one on the VM's own node, which is lost together with the VM, and none that breaks the
// customer's location rules. Stores of an owner who has one before them come last.
//
// A snapshot goes where the VM's copies are, whose blocks it shares. The store on the VM's own
// node can keep it too, but only when there is no other.
//
// The store that the VM is moving to comes before all, whatever the rules say: they are about
// where the VM may be until then.
func (g *guestList) order(vm guestVM, live []store) (order []store) {
	type candidate struct {
		store
		owner int
		rank  [32]byte
	}
	var all []candidate
	var last []store
	sortedBy := vm.VMID
	if vm.isSnapshot() {
		sortedBy = vm.Of
	}
	owners := make(map[int]bool)
	g.mu.RLock()
	if host, ok := g.stores[vm.Host]; ok {
		owners[host.Owner] = true
	}
	for _, s := range live {
		known, ok := g.stores[s.id]
		if ok && s.id == vm.Next && s.id != vm.Host {
			s.full = false // nobody else can take its place
			order = append(order, s)
			continue
		}
		if !ok || !vm.allows(known) {
			continue
		}
		if s.id != vm.Host {
			all = append(all, candidate{s, known.Owner, sha256.Sum256([]byte(sortedBy + "/" + s.id))})
		} else if vm.isSnapshot() {
			last = []store{s}
		}
	}
	g.mu.RUnlock()
	slices.SortFunc(all, func(a, b candidate) int { return bytes.Compare(a.rank[:], b.rank[:]) })

	first := make([]store, 0, len(all))
	var sameOwner []store
	for _, c := range all {
		if owners[c.owner] {
			sameOwner = append(sameOwner, c.store)
		} else {
			owners[c.owner] = true
			first = append(first, c.store)
		}
	}
	return slices.Concat(order, first, sameOwner, last)
}

// copiesIn returns how many copies there are to be, with the one for the node that the VM is
// moving to if its store is there.
func (vm guestVM) copiesIn(order []store) int {
	if len(order) > 0 && order[0].id == vm.Next {
		return vm.Copies + 1
	}
	return vm.Copies
}

// front returns the stores that keep the VM: up to the last of the first `copies` with
// room. A full one among them keeps what it has, and the next ones take the rest.
func front(order []store, copies int) []store {
	if copies < 1 {
		return nil
	}
	withRoom := 0
	for i, s := range order {
		if !s.full {
			withRoom++
		}
		if withRoom == copies {
			return order[:i+1]
		}
	}
	return order
}

// needed: does `me` have to keep a block? Not if enough stores before it in the order have
// it or will get it.
func needed(order []store, me string, copies int, has func(id string) bool) bool {
	before := 0
	for _, s := range order {
		if s.id == me {
			return before < copies
		}
		if !s.full || has(s.id) {
			before++
		}
	}
	return false
}
