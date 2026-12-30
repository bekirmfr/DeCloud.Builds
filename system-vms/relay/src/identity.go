package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/vishvananda/netlink"
	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

const (
	nodeAgentPort  = 5100
	identityRetry  = 10 * time.Second
	maxAgentAnswer = 1 << 20
)

// identity is who this relay is. The node agent keeps it, so that a replacement
// VM is the same relay: same key, same subnet, same token.
type identity struct {
	key    wgtypes.Key
	token  string // what callers of the API's POST routes must show
	subnet byte   // x in 10.20.x.0/23, always even
}

// subnetBits: a relay has two blocks of 256 addresses. Nodes and the relay are in
// the first, the system VMs of those nodes in the second (RelaySubnetLayout in
// DeCloud.Shared).
const subnetBits = 23

func (id identity) network() netip.Prefix {
	return netip.PrefixFrom(netip.AddrFrom4([4]byte{10, 20, id.subnet, 0}), subnetBits)
}

func (id identity) tunnelIP() netip.Addr {
	return netip.AddrFrom4([4]byte{10, 20, id.subnet, 254})
}

// nodeAgent is a client for the node agent on the host, which the VM reaches at
// its default gateway.
type nodeAgent struct {
	baseURL string
	host    netip.Addr
	localIP string // this VM's address as the host sees it
	client  *http.Client
}

func newNodeAgent() (*nodeAgent, error) {
	routes, err := netlink.RouteList(nil, netlink.FAMILY_V4)
	if err != nil {
		return nil, err
	}
	for _, r := range routes {
		if r.Gw == nil || (r.Dst != nil && !r.Dst.IP.IsUnspecified()) {
			continue
		}
		addr := net.JoinHostPort(r.Gw.String(), strconv.Itoa(nodeAgentPort))
		// A UDP "connection" sends nothing; it only picks the local address.
		c, err := net.Dial("udp", addr)
		if err != nil {
			return nil, err
		}
		defer c.Close()
		host, _ := netip.AddrFromSlice(r.Gw)
		return &nodeAgent{
			baseURL: "http://" + addr,
			host:    host.Unmap(),
			localIP: c.LocalAddr().(*net.UDPAddr).IP.String(),
			client:  &http.Client{Timeout: 10 * time.Second},
		}, nil
	}
	return nil, errors.New("no default gateway, so no node agent")
}

// waitForIdentity asks until the node agent has the identity. Meanwhile /health
// does not answer, and the node agent decides when that has lasted too long.
func (a *nodeAgent) waitForIdentity(ctx context.Context) (identity, error) {
	for {
		id, err := a.identity(ctx)
		if err == nil {
			return id, nil
		}
		log.Printf("Waiting for this relay's identity: %v", err)
		if !sleep(ctx, identityRetry) {
			return identity{}, ctx.Err()
		}
	}
}

func (a *nodeAgent) identity(ctx context.Context) (identity, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.baseURL+"/api/obligations/relay/state", nil)
	if err != nil {
		return identity{}, err
	}
	resp, err := a.client.Do(req)
	if err != nil {
		return identity{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return identity{}, fmt.Errorf("node agent returned HTTP %d", resp.StatusCode)
	}
	var state struct {
		Key    string          `json:"wireGuardPrivateKey"`
		Subnet json.RawMessage `json:"relaySubnet"`
		Token  string          `json:"authToken"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxAgentAnswer)).Decode(&state); err != nil {
		return identity{}, err
	}
	id := identity{token: state.Token}
	if id.token == "" {
		return id, errors.New("identity has no API token")
	}
	if id.key, err = wgtypes.ParseKey(state.Key); err != nil {
		return id, fmt.Errorf("WireGuard key: %w", err)
	}
	id.subnet, err = parseSubnet(strings.Trim(string(state.Subnet), `"`))
	return id, err
}

// parseSubnet accepts "4", "10.20.4.0" and "10.20.4.0/23", also with the /24 of an
// identity from before. Subnet 0 is the orchestrator's own, and an odd one is the
// second half of another.
func parseSubnet(s string) (byte, error) {
	number := s
	if parts := strings.Split(s, "."); len(parts) == 4 && parts[0] == "10" && parts[1] == "20" {
		number = parts[2]
	}
	n, err := strconv.ParseUint(number, 10, 8)
	if err != nil || n == 0 || n%2 != 0 {
		return 0, fmt.Errorf("relay subnet %q is not usable", s)
	}
	return byte(n), nil
}
