package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/netip"
	"time"

	"github.com/libp2p/go-libp2p/core/crypto"
)

// Standalone mode runs a DHT VM with this program alone: no Python, nginx,
// systemd timers or shell scripts. The program then does what these did:
//
//	identity fetch (cloud-init), wg-config-fetch.sh,
//	wg-mesh-enroll.sh + its watchdog, decloud-env-watcher.sh  → standalone.go, mesh.go
//	dht-bootstrap-poll.sh                                     → join.go
//	dht-dashboard.py                                          → dashboard.go
//
// It is off unless DECLOUD_STANDALONE=1, so the same binary keeps working in
// the Debian VM, where the scripts still do these jobs.
const standaloneEnv = "DECLOUD_STANDALONE"

const (
	identityRetry  = 10 * time.Second
	nodeAgentPort  = 5100
	dashboardAddr  = ":8080"
	maxAgentAnswer = 1 << 20
)

// obligationState is the part of the node agent's DHT state used here.
type obligationState struct {
	Ed25519PrivateKeyBase64 string `json:"ed25519PrivateKeyBase64"`
	WireGuardPrivateKey     string `json:"wireGuardPrivateKey"`
	AuthToken               string `json:"authToken"`
}

// relayConfig says which relay this VM reaches the mesh through, and with which
// tunnel address. The node agent derives it from the current relay assignment.
type relayConfig struct {
	RelayEndpoint  string `json:"relayEndpoint"`
	RelayPublicKey string `json:"relayPublicKey"`
	TunnelIP       string `json:"tunnelIp"` // "10.20.x.y" or "10.20.x.y/24"
	MTU            int    `json:"mtu"`
}

// tunnelPrefix returns the tunnel address, as a /32 when no prefix length is given.
func (c relayConfig) tunnelPrefix() (netip.Prefix, error) {
	if p, err := netip.ParsePrefix(c.TunnelIP); err == nil {
		return p, nil
	}
	a, err := netip.ParseAddr(c.TunnelIP)
	if err != nil {
		return netip.Prefix{}, fmt.Errorf("tunnel IP %q: %w", c.TunnelIP, err)
	}
	return netip.PrefixFrom(a, a.BitLen()), nil
}

var errRelayPending = errors.New("relay not assigned yet")

// nodeAgent is a client for the node agent on the host, which the VM reaches at
// its default gateway.
type nodeAgent struct {
	baseURL string
	client  *http.Client
}

func newNodeAgent() (*nodeAgent, error) {
	gateway, err := defaultGateway()
	if err != nil {
		return nil, fmt.Errorf("no default gateway: %w", err)
	}
	return &nodeAgent{
		baseURL: fmt.Sprintf("http://%s:%d", gateway, nodeAgentPort),
		client:  &http.Client{Timeout: 10 * time.Second},
	}, nil
}

func (a *nodeAgent) do(ctx context.Context, method, path string, body, out any) (int, error) {
	var payload io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		payload = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, a.baseURL+path, payload)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || out == nil {
		return resp.StatusCode, nil
	}
	return resp.StatusCode, json.NewDecoder(io.LimitReader(resp.Body, maxAgentAnswer)).Decode(out)
}

func (a *nodeAgent) state(ctx context.Context) (obligationState, error) {
	var s obligationState
	code, err := a.do(ctx, http.MethodGet, "/api/obligations/dht/state", nil, &s)
	switch {
	case err != nil:
		return s, err
	case code != http.StatusOK:
		return s, fmt.Errorf("node agent returned HTTP %d", code)
	case s.Ed25519PrivateKeyBase64 == "" || s.WireGuardPrivateKey == "" || s.AuthToken == "":
		return s, errors.New("node agent returned an incomplete identity")
	}
	return s, nil
}

func (a *nodeAgent) relay(ctx context.Context) (relayConfig, error) {
	var c relayConfig
	code, err := a.do(ctx, http.MethodGet, "/api/obligations/dht/wg-config", nil, &c)
	switch {
	case err != nil:
		return c, err
	case code == http.StatusAccepted:
		return c, errRelayPending
	case code != http.StatusOK:
		return c, fmt.Errorf("node agent returned HTTP %d", code)
	case c.RelayEndpoint == "" || c.RelayPublicKey == "":
		return c, errors.New("node agent returned an incomplete relay config")
	}
	_, err = c.tunnelPrefix()
	return c, err
}

// enroll asks the relay, through the node agent, to accept this VM's tunnel key.
// The node agent holds the relay's token; the VM does not, so there is no direct
// way to the relay to fall back to.
func (a *nodeAgent) enroll(ctx context.Context, publicKey string, ip netip.Addr, nodeID, vmID string) error {
	code, err := a.do(ctx, http.MethodPost, "/api/relay/wg-mesh-enroll", map[string]string{
		"public_key":     publicKey,
		"allowed_ips":    netip.PrefixFrom(ip, ip.BitLen()).String(),
		"description":    "dht-" + vmID,
		"peer_type":      "system-vm",
		"parent_node_id": nodeID,
	}, nil)
	if err != nil {
		return err
	}
	if code != http.StatusOK {
		return fmt.Errorf("node agent returned HTTP %d", code)
	}
	return nil
}

// standalone holds what the VM-level jobs share.
type standalone struct {
	cfg   Config
	vmID  string
	agent *nodeAgent
	mesh  *mesh
}

// newStandalone waits for the node's identity and reads the relay config once,
// so that the libp2p host starts with the right key and advertised address.
//
// Unlike the default mode it never makes up a key: a peer ID that the node agent
// does not know would join the network as a stranger. While it waits, /health
// does not answer, and the node agent decides when that has lasted too long.
func newStandalone(ctx context.Context, cfg *Config) (*standalone, crypto.PrivKey, error) {
	for {
		s, key, err := loadStandalone(ctx, cfg)
		if err == nil {
			return s, key, nil
		}
		log.Printf("Waiting for this node's identity: %v", err)
		if !sleep(ctx, identityRetry) {
			return nil, nil, ctx.Err()
		}
	}
}

func loadStandalone(ctx context.Context, cfg *Config) (*standalone, crypto.PrivKey, error) {
	agent, err := newNodeAgent()
	if err != nil {
		return nil, nil, err
	}
	id, err := agent.state(ctx)
	if err != nil {
		return nil, nil, err
	}
	key, err := decodeIdentity(id.Ed25519PrivateKeyBase64)
	if err != nil {
		return nil, nil, err
	}

	// Without a relay yet, start anyway: the mesh loop restarts the program once
	// the address is known.
	cfg.AdvertiseIP = ""
	if relay, err := agent.relay(ctx); err == nil {
		p, _ := relay.tunnelPrefix() // checked by relay()
		cfg.AdvertiseIP = p.Addr().String()
	} else {
		log.Printf("Starting without a tunnel address: %v", err)
	}

	s := &standalone{cfg: *cfg, vmID: envOrDefault("DECLOUD_VM_ID", ""), agent: agent}
	s.mesh = &mesh{
		agent:       agent,
		tunnel:      wgTunnel{name: meshInterface},
		nodeID:      cfg.NodeID,
		vmID:        s.vmID,
		advertiseIP: cfg.AdvertiseIP,
		now:         time.Now,
	}
	return s, key, nil
}

// start runs the VM-level jobs in the background. The returned channel gets a
// reason when the program must restart, because libp2p takes its advertised
// address only at start. The VM's init starts it again.
func (s *standalone) start(ctx context.Context, state *NodeState, api http.Handler) <-chan string {
	restart := make(chan string, 1)
	go serveDashboard(dashboardAddr, newDashboard(s.cfg, s.vmID, api))
	go func() {
		// First try to bring the tunnel up, so that the first join can reach peers.
		wait, reason := s.mesh.step(ctx)
		go s.joinLoop(ctx, state)
		for reason == "" && sleep(ctx, wait) {
			wait, reason = s.mesh.step(ctx)
		}
		if reason != "" {
			restart <- reason
		}
	}()
	return restart
}

// sleep waits for d and reports false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
