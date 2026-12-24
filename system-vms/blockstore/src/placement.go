package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/ipfs/go-cid"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
)

// ═══════════════════════════════════════════════════════════════════
// Which stores are alive
// ═══════════════════════════════════════════════════════════════════

// HeartbeatInterval is a variable for the tests only. Three missed heartbeats mean that
// a store is gone.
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
	key  [32]byte // place on the hash ring
	full bool
	seen time.Time
}

func storeKey(id string) [32]byte {
	p, err := peer.Decode(id)
	if err != nil {
		return sha256.Sum256([]byte(id))
	}
	return sha256.Sum256([]byte(p))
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
		n.stores[hb.PeerID] = store{id: hb.PeerID, key: storeKey(hb.PeerID), full: hb.Full, seen: time.Now()}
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
		if time.Since(s.seen) > 3*HeartbeatInterval {
			log.Printf("Block store %s is gone", cidShort(id))
			delete(n.stores, id)
			dropped = true
		}
	}
	return dropped
}

// liveStores returns the other live stores. A connected one counts before its first
// heartbeat too, or a store that just started would think it is alone and take everything.
func (n *BlockNode) liveStores() []store {
	n.storesMu.Lock()
	defer n.storesMu.Unlock()
	result := make([]store, 0, len(n.stores))
	for _, s := range n.stores {
		result = append(result, s)
	}
	for _, p := range n.pubsub.ListPeers(GossipSubPresenceTopic) {
		if id := p.String(); n.stores[id].id == "" {
			result = append(result, store{id: id, key: storeKey(id)})
		}
	}
	return result
}

// ═══════════════════════════════════════════════════════════════════
// Which store keeps a block
// ═══════════════════════════════════════════════════════════════════

// closer: is a nearer to the block than b? Every store computes the same order.
func closer(a, b *[32]byte, block *[32]byte) bool {
	for i := range block {
		if x, y := a[i]^block[i], b[i]^block[i]; x != y {
			return x < y
		}
	}
	return false
}

func blockKey(c cid.Cid) [32]byte { return sha256.Sum256(c.Bytes()) }

// storesAhead returns the stores that come before `self` for this block. The store on
// the VM's own node never counts: it is lost together with the VM.
func storesAhead(self [32]byte, others []store, hostID string, c cid.Cid) []store {
	block := blockKey(c)
	var ahead []store
	for _, s := range others {
		if s.id != hostID && closer(&s.key, &self, &block) {
			ahead = append(ahead, s)
		}
	}
	return ahead
}

// isKeeper: a VM's block belongs on the first `copies` stores that have room.
func isKeeper(self [32]byte, others []store, hostID string, c cid.Cid, copies int) bool {
	withRoom := 0
	for _, s := range storesAhead(self, others, hostID, c) {
		if !s.full {
			withRoom++
		}
	}
	return withRoom < max(copies, 1)
}
