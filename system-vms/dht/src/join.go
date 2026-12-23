package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	joinRetry    = 15 * time.Second  // while this node has no DHT peers
	joinInterval = 300 * time.Second // while it has
	joinTimeout  = 10 * time.Second
	dialTimeout  = 60 * time.Second
)

// joinLoop registers this node's peer ID with the Orchestrator and connects to
// the peers it returns. It asks at least once after each start, and again
// whenever the routing table is empty. The routing table is what counts, not the
// number of connections: block stores connect too, but are not DHT peers.
func (s *standalone) joinLoop(ctx context.Context, state *NodeState) {
	url := os.Getenv("ORCHESTRATOR_URL")
	client := &http.Client{Timeout: joinTimeout}
	registered := false
	for {
		wait := joinRetry
		if registered && state.dht.RoutingTable().Size() > 0 {
			wait = joinInterval
		} else if peers, err := s.join(ctx, client, url, state.host.ID().String()); err != nil {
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
		if !sleep(ctx, wait) {
			return
		}
	}
}

// join makes one POST /api/dht/join call and returns the peers to connect to.
func (s *standalone) join(ctx context.Context, client *http.Client, url, peerID string) ([]string, error) {
	// Only a mesh address is reachable by other nodes.
	ip, err := netip.ParseAddr(s.cfg.AdvertiseIP)
	if err != nil || !meshNetwork.Contains(ip) {
		return nil, fmt.Errorf("no mesh address yet (%q)", s.cfg.AdvertiseIP)
	}
	id, err := s.agent.state(ctx)
	if err != nil {
		return nil, fmt.Errorf("auth token: %w", err)
	}
	body, err := json.Marshal(map[string]string{
		"nodeId":      s.cfg.NodeID,
		"vmId":        s.vmID,
		"peerId":      peerID,
		"advertiseIp": s.cfg.AdvertiseIP,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(url, "/")+"/api/dht/join", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-DHT-Token", joinToken(id.AuthToken, s.cfg.NodeID, s.vmID))
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Orchestrator returned HTTP %d", resp.StatusCode)
	}
	var answer struct {
		BootstrapPeers []string `json:"bootstrapPeers"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxAgentAnswer)).Decode(&answer); err != nil {
		return nil, fmt.Errorf("Orchestrator answer: %w", err)
	}
	return answer.BootstrapPeers, nil
}

// joinToken proves that this VM holds the DHT obligation's secret.
func joinToken(secret, nodeID, vmID string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(nodeID + ":" + vmID))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
