package main

import (
	"errors"
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/vishvananda/netlink"
	"golang.zx2c4.com/wireguard/wgctrl"
	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

const (
	tunnelName = "wg-relay-server"
	tunnelPort = 51820
	tunnelMTU  = 1220
	keepalive  = 25 * time.Second
)

var (
	meshNetwork    = netip.MustParsePrefix("10.20.0.0/16")
	orchestratorIP = netip.MustParsePrefix("10.20.0.1/32")
)

// tunnel is the relay's WireGuard interface.
type tunnel interface {
	device() (*wgtypes.Device, error)
	// change adds, changes and removes peers in one step.
	change(...wgtypes.PeerConfig) error
}

type wgTunnel struct{ wg *wgctrl.Client }

func (t wgTunnel) device() (*wgtypes.Device, error) { return t.wg.Device(tunnelName) }

func (t wgTunnel) change(peers ...wgtypes.PeerConfig) error {
	return t.wg.ConfigureDevice(tunnelName, wgtypes.Config{Peers: peers})
}

func orchestratorPeer(cfg config) (wgtypes.PeerConfig, error) {
	key, err := wgtypes.ParseKey(cfg.OrchestratorPublicKey)
	if err != nil {
		return wgtypes.PeerConfig{}, fmt.Errorf("orchestrator key: %w", err)
	}
	endpoint, err := net.ResolveUDPAddr("udp", cfg.OrchestratorEndpoint)
	if err != nil {
		return wgtypes.PeerConfig{}, fmt.Errorf("orchestrator endpoint: %w", err)
	}
	return peerConfig(key, orchestratorIP, endpoint, keepalive), nil
}

func peerConfig(key wgtypes.Key, ips netip.Prefix, endpoint *net.UDPAddr, keepalive time.Duration) wgtypes.PeerConfig {
	return wgtypes.PeerConfig{
		PublicKey:                   key,
		Endpoint:                    endpoint,
		PersistentKeepaliveInterval: &keepalive,
		ReplaceAllowedIPs:           true,
		AllowedIPs:                  []net.IPNet{ipNet(ips)},
	}
}

func removePeer(key wgtypes.Key) wgtypes.PeerConfig {
	return wgtypes.PeerConfig{PublicKey: key, Remove: true}
}

// setUpTunnel creates the interface, or brings the one a previous run left in
// line. Connected peers stay connected.
func setUpTunnel(id identity, orchestrator wgtypes.PeerConfig, saved *state) (tunnel, error) {
	link, err := netlink.LinkByName(tunnelName)
	if errors.As(err, new(netlink.LinkNotFoundError)) {
		attrs := netlink.NewLinkAttrs()
		attrs.Name = tunnelName
		if err := netlink.LinkAdd(&netlink.Wireguard{LinkAttrs: attrs}); err != nil {
			return nil, fmt.Errorf("create %s: %w", tunnelName, err)
		}
		link, err = netlink.LinkByName(tunnelName)
	}
	if err != nil {
		return nil, err
	}

	wg, err := wgctrl.New()
	if err != nil {
		return nil, err
	}
	t := wgTunnel{wg}
	wanted := map[wgtypes.Key]wgtypes.PeerConfig{orchestrator.PublicKey: orchestrator}
	for key, p := range saved.Peers {
		if wanted[key], err = p.config(key); err != nil {
			return nil, err
		}
	}
	dev, err := t.device()
	if err != nil {
		return nil, err
	}
	var peers []wgtypes.PeerConfig
	for _, p := range dev.Peers {
		if _, ok := wanted[p.PublicKey]; !ok {
			peers = append(peers, removePeer(p.PublicKey))
		}
	}
	for _, p := range wanted {
		peers = append(peers, p)
	}
	port := tunnelPort
	if err := wg.ConfigureDevice(tunnelName, wgtypes.Config{PrivateKey: &id.key, ListenPort: &port, Peers: peers}); err != nil {
		return nil, fmt.Errorf("configure %s: %w", tunnelName, err)
	}

	if err := netlink.LinkSetMTU(link, tunnelMTU); err != nil {
		return nil, fmt.Errorf("MTU: %w", err)
	}
	addr := ipNet(netip.PrefixFrom(id.tunnelIP(), subnetBits))
	if err := netlink.AddrReplace(link, &netlink.Addr{IPNet: &addr}); err != nil {
		return nil, fmt.Errorf("address: %w", err)
	}
	if err := netlink.LinkSetUp(link); err != nil {
		return nil, err
	}
	// One route for the orchestrator and the other relays' subnets. WireGuard
	// itself drops what belongs to no peer.
	mesh := ipNet(meshNetwork)
	if err := netlink.RouteReplace(&netlink.Route{LinkIndex: link.Attrs().Index, Scope: netlink.SCOPE_LINK, Dst: &mesh}); err != nil {
		return nil, fmt.Errorf("route: %w", err)
	}
	return t, nil
}

func ipNet(p netip.Prefix) net.IPNet {
	return net.IPNet{IP: p.Addr().AsSlice(), Mask: net.CIDRMask(p.Bits(), p.Addr().BitLen())}
}
