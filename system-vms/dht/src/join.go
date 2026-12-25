package main

import (
	"context"
	"log"
	"os"
	"strconv"
	"time"

	"decloud-mesh"
)

const (
	joinRetry    = 15 * time.Second  // while this node has no DHT peers
	joinInterval = 300 * time.Second // while it has
	dialTimeout  = 60 * time.Second
)

// joinLoop registers this node's peer ID with the Orchestrator and connects to
// the peers it returns. It asks at least once after each start, and again
// whenever the routing table is empty. The routing table is what counts, not the
// number of connections: block stores connect too, but are not DHT peers.
func joinLoop(ctx context.Context, vm *mesh.VM, state *NodeState) {
	url := os.Getenv("ORCHESTRATOR_URL")
	registered := false
	for {
		wait := joinRetry
		if registered && state.dht.RoutingTable().Size() > 0 {
			wait = joinInterval
		} else if peers, err := vm.Join(ctx, url, state.host.ID().String()); err != nil {
			log.Printf("join: %v", err)
		} else {
			registered = true
			// /health/mesh reads this file to tell "alone by design" from "cut off".
			if err := os.WriteFile(expectedPeersFile, []byte(strconv.Itoa(len(peers))), 0o644); err != nil {
				log.Printf("join: %v", err)
			}
			dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
			_, connected := connectPeers(dialCtx, state, peers)
			cancel()
			log.Printf("join: registered, connected to %d of %d peer(s)", connected, len(peers))
		}
		if !mesh.Sleep(ctx, wait) {
			return
		}
	}
}
