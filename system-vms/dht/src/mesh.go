package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/netip"
	"os"
	"time"

	"github.com/vishvananda/netlink"
	"golang.zx2c4.com/wireguard/wgctrl"
	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

const (
	meshInterface = "wg-mesh"
	meshKeepalive = 25 * time.Second
	defaultMTU    = 1220

	meshRetry    = 15 * time.Second
	meshInterval = 60 * time.Second

	// A tunnel with a 25 s keepalive renews its handshake about every 2 minutes.
	// Without one for 3 minutes, the relay no longer knows this VM.
	handshakeStale = 180 * time.Second
)

var meshNetwork = netip.MustParsePrefix("10.20.0.0/16")

// tunnel is the WireGuard interface to the relay.
type tunnel interface {
	configure(key wgtypes.Key, c relayConfig) error
	// lastHandshake is the zero time when there has been none.
	lastHandshake() (time.Time, error)
}

// mesh keeps this VM connected to the relay's WireGuard mesh.
type mesh struct {
	agent       *nodeAgent
	tunnel      tunnel
	nodeID      string
	vmID        string
	advertiseIP string // the address libp2p was started with
	now         func() time.Time

	current relayConfig // the relay the tunnel is set up for
	joined  time.Time   // when the relay last accepted us; zero = not joined
}

// step brings the tunnel in line with the node agent's relay config and joins
// again when the relay has stopped answering. It returns how long to wait before
// the next step, or a reason to restart the program.
func (m *mesh) step(ctx context.Context) (wait time.Duration, restart string) {
	relay, err := m.agent.relay(ctx)
	switch {
	case err == nil:
		p, _ := relay.tunnelPrefix() // checked by relay()
		if ip := p.Addr().String(); ip != m.advertiseIP {
			return 0, fmt.Sprintf("tunnel address changed from %q to %s", m.advertiseIP, ip)
		}
	case m.current == relayConfig{}:
		log.Printf("mesh: %v", err)
		return meshRetry, ""
	default:
		// The node agent may be restarting. Keep the tunnel we have.
		relay = m.current
	}

	if relay == m.current && !m.joined.IsZero() && !m.stale() {
		return meshInterval, ""
	}
	if err := m.join(ctx, relay); err != nil {
		log.Printf("mesh: join failed: %v", err)
		m.joined = time.Time{}
		return meshRetry, ""
	}
	m.joined = m.now()
	log.Printf("mesh: joined through relay %s as %s", relay.RelayEndpoint, m.advertiseIP)
	return meshInterval, ""
}

// stale reports that the relay has not answered since well after we joined.
func (m *mesh) stale() bool {
	last, err := m.tunnel.lastHandshake()
	if err != nil {
		log.Printf("mesh: tunnel unreadable: %v", err)
		return true
	}
	if last.Before(m.joined) {
		last = m.joined // give a new tunnel the same time to answer
	}
	return m.now().Sub(last) > handshakeStale
}

func (m *mesh) join(ctx context.Context, relay relayConfig) error {
	// Read the key each time, so that a new key takes effect on the next join.
	id, err := m.agent.state(ctx)
	if err != nil {
		return err
	}
	key, err := wgtypes.ParseKey(id.WireGuardPrivateKey)
	if err != nil {
		return fmt.Errorf("WireGuard key: %w", err)
	}
	if err := m.tunnel.configure(key, relay); err != nil {
		return err
	}
	m.current = relay
	p, err := relay.tunnelPrefix()
	if err != nil {
		return err
	}
	return m.agent.enroll(ctx, key.PublicKey().String(), p.Addr(), m.nodeID, m.vmID)
}

// wgTunnel is a tunnel on the kernel's WireGuard.
type wgTunnel struct{ name string }

func (t wgTunnel) configure(key wgtypes.Key, c relayConfig) error {
	relayKey, err := wgtypes.ParseKey(c.RelayPublicKey)
	if err != nil {
		return fmt.Errorf("relay key: %w", err)
	}
	endpoint, err := net.ResolveUDPAddr("udp", c.RelayEndpoint)
	if err != nil {
		return fmt.Errorf("relay endpoint: %w", err)
	}
	prefix, err := c.tunnelPrefix()
	if err != nil {
		return err
	}
	addr, err := netlink.ParseAddr(prefix.String())
	if err != nil {
		return err
	}
	mtu := c.MTU
	if mtu == 0 {
		mtu = defaultMTU
	}

	link := &netlink.Wireguard{LinkAttrs: netlink.LinkAttrs{Name: t.name}}
	if err := netlink.LinkAdd(link); err != nil && !errors.Is(err, os.ErrExist) {
		return fmt.Errorf("create %s: %w", t.name, err)
	}
	dev, err := netlink.LinkByName(t.name)
	if err != nil {
		return err
	}

	wg, err := wgctrl.New()
	if err != nil {
		return err
	}
	defer wg.Close()
	keepalive := meshKeepalive
	if err := wg.ConfigureDevice(t.name, wgtypes.Config{
		PrivateKey:   &key,
		ReplacePeers: true,
		Peers: []wgtypes.PeerConfig{{
			PublicKey:                   relayKey,
			Endpoint:                    endpoint,
			PersistentKeepaliveInterval: &keepalive,
			AllowedIPs:                  []net.IPNet{ipNet(meshNetwork)},
		}},
	}); err != nil {
		return fmt.Errorf("configure %s: %w", t.name, err)
	}

	if err := netlink.LinkSetMTU(dev, mtu); err != nil {
		return fmt.Errorf("MTU: %w", err)
	}
	// After a restart for a new address, the interface still has the old one.
	old, err := netlink.AddrList(dev, netlink.FAMILY_V4)
	if err != nil {
		return err
	}
	for _, a := range old {
		if !a.Equal(*addr) {
			if err := netlink.AddrDel(dev, &a); err != nil {
				return fmt.Errorf("remove address %s: %w", a.IPNet, err)
			}
		}
	}
	if err := netlink.AddrReplace(dev, addr); err != nil {
		return fmt.Errorf("address: %w", err)
	}
	if err := netlink.LinkSetUp(dev); err != nil {
		return err
	}
	dst := ipNet(meshNetwork)
	if err := netlink.RouteReplace(&netlink.Route{
		LinkIndex: dev.Attrs().Index,
		Scope:     netlink.SCOPE_LINK,
		Dst:       &dst,
	}); err != nil {
		return fmt.Errorf("route: %w", err)
	}
	return nil
}

func (t wgTunnel) lastHandshake() (time.Time, error) {
	wg, err := wgctrl.New()
	if err != nil {
		return time.Time{}, err
	}
	defer wg.Close()
	dev, err := wg.Device(t.name)
	if err != nil {
		return time.Time{}, err
	}
	if len(dev.Peers) == 0 {
		return time.Time{}, nil
	}
	return dev.Peers[0].LastHandshakeTime, nil
}

func ipNet(p netip.Prefix) net.IPNet {
	return net.IPNet{IP: p.Addr().AsSlice(), Mask: net.CIDRMask(p.Bits(), p.Addr().BitLen())}
}
