package mesh

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"
)

const (
	identityRetry  = 10 * time.Second
	joinTimeout    = 10 * time.Second
	nodeAgentPort  = 5100
	maxAgentAnswer = 1 << 20
)

// State is what the node agent keeps for this role across VMs.
type State struct {
	Ed25519PrivateKeyBase64 string `json:"ed25519PrivateKeyBase64"`
	WireGuardPrivateKey     string `json:"wireGuardPrivateKey"`
	AuthToken               string `json:"authToken"`
	// StorageQuotaBytes is only there for the block store.
	StorageQuotaBytes int64 `json:"storageQuotaBytes"`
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

// Agent is a client for the node agent on the host, which the VM reaches at its
// default gateway.
type Agent struct {
	role    string // "dht" or "blockstore"
	baseURL string
	client  *http.Client
}

// NewAgent returns a client for the node agent at baseURL.
func NewAgent(role, baseURL string) *Agent {
	return &Agent{role: role, baseURL: baseURL, client: &http.Client{Timeout: 10 * time.Second}}
}

func (a *Agent) do(ctx context.Context, method, path string, body, out any) (int, error) {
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

func (a *Agent) State(ctx context.Context) (State, error) {
	var s State
	code, err := a.do(ctx, http.MethodGet, "/api/obligations/"+a.role+"/state", nil, &s)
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

// PeerAddr returns the libp2p address of the system VM with this role on this node.
func (a *Agent) PeerAddr(ctx context.Context, role string) (string, error) {
	var p struct {
		PeerID string `json:"peerId"`
		IP     string `json:"ipAddress"`
		Port   int    `json:"port"`
	}
	code, err := a.do(ctx, http.MethodGet, "/api/system-vms/"+role+"/peer-info", nil, &p)
	if err != nil {
		return "", err
	}
	if code != http.StatusOK || p.PeerID == "" || p.IP == "" || p.Port == 0 {
		return "", fmt.Errorf("no address of the %s VM yet (HTTP %d)", role, code)
	}
	return fmt.Sprintf("/ip4/%s/tcp/%d/p2p/%s", p.IP, p.Port, p.PeerID), nil
}

func (a *Agent) relay(ctx context.Context) (relayConfig, error) {
	var c relayConfig
	code, err := a.do(ctx, http.MethodGet, "/api/obligations/"+a.role+"/wg-config", nil, &c)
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
func (a *Agent) enroll(ctx context.Context, publicKey string, ip netip.Addr, nodeID, vmID string) error {
	code, err := a.do(ctx, http.MethodPost, "/api/relay/wg-mesh-enroll", map[string]string{
		"public_key":     publicKey,
		"allowed_ips":    netip.PrefixFrom(ip, ip.BitLen()).String(),
		"description":    a.role + "-" + vmID,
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

// Join registers this VM's peer ID with the Orchestrator at url and returns the
// peers to connect to.
func (m *VM) Join(ctx context.Context, url, peerID string) ([]string, error) {
	// Only a mesh address is reachable by other nodes.
	ip, err := netip.ParseAddr(m.AdvertiseIP)
	if err != nil || !Network.Contains(ip) {
		return nil, fmt.Errorf("no mesh address yet (%q)", m.AdvertiseIP)
	}
	id, err := m.Agent.State(ctx)
	if err != nil {
		return nil, fmt.Errorf("auth token: %w", err)
	}
	body, err := json.Marshal(map[string]string{
		"nodeId":      m.NodeID,
		"vmId":        m.ID,
		"peerId":      peerID,
		"advertiseIp": m.AdvertiseIP,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		strings.TrimRight(url, "/")+"/api/"+m.Agent.role+"/join", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-"+m.Agent.role+"-Token", joinToken(id.AuthToken, m.NodeID, m.ID))
	resp, err := (&http.Client{Timeout: joinTimeout}).Do(req)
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

// joinToken proves that this VM holds the role's secret.
func joinToken(secret, nodeID, vmID string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(nodeID + ":" + vmID))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}

// defaultGateway reads the default route from /proc/net/route.
func defaultGateway() (string, error) {
	f, err := os.Open("/proc/net/route")
	if err != nil {
		return "", err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Scan() // skip header
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) >= 3 && fields[1] == "00000000" {
			b, err := hex.DecodeString(fields[2])
			if err != nil || len(b) < 4 {
				continue
			}
			return fmt.Sprintf("%d.%d.%d.%d", b[3], b[2], b[1], b[0]), nil
		}
	}
	return "", fmt.Errorf("default gateway not found")
}
