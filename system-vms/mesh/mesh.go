// Package mesh is what the program of a system VM behind the relay (DHT, block
// store) does for the VM itself: it asks the node agent who it is, keeps the
// tunnel to the relay, joins its network at the Orchestrator and serves its
// dashboard. There are no scripts, timers or web server in these VMs.
package mesh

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
	interfaceName = "wg-mesh"
	keepalive     = 25 * time.Second
	defaultMTU    = 1220

	retryInterval = 15 * time.Second
	checkInterval = 60 * time.Second

	// A tunnel with a 25 s keepalive renews its handshake about every 2 minutes.
	// Without one for 3 minutes, the relay no longer knows this VM.
	handshakeStale = 180 * time.Second
)

// Network holds the addresses of all nodes and system VMs.
var Network = netip.MustParsePrefix("10.20.0.0/16")

// tunnel is the WireGuard interface to the relay.
type tunnel interface {
	configure(key wgtypes.Key, c relayConfig) error
	// lastHandshake is the zero time when there has been none.
	lastHandshake() (time.Time, error)
}

// VM is this VM's place in the mesh.
type VM struct {
	Agent  *Agent
	NodeID string
	ID     string
	// AdvertiseIP is the tunnel address that libp2p was started with; empty when
	// there was no relay yet.
	AdvertiseIP string

	tunnel tunnel
	now    func() time.Time

	current relayConfig // the relay the tunnel is set up for
	joined  time.Time   // when the relay last accepted us; zero = not joined
}

// Start waits for the node's identity and reads the relay config once, so that
// the program's libp2p host starts with the right key and address.
//
// It never makes up a key: a peer ID that the node agent does not know would join
// the network as a stranger. While it waits, /health does not answer, and the node
// agent decides when that has lasted too long.
func Start(ctx context.Context, role, nodeID, vmID string) (*VM, State, error) {
	for {
		vm, state, err := start(ctx, role, nodeID, vmID)
		if err == nil {
			return vm, state, nil
		}
		log.Printf("Waiting for this node's identity: %v", err)
		if !Sleep(ctx, identityRetry) {
			return nil, State{}, ctx.Err()
		}
	}
}

func start(ctx context.Context, role, nodeID, vmID string) (*VM, State, error) {
	gateway, err := defaultGateway()
	if err != nil {
		return nil, State{}, fmt.Errorf("no default gateway: %w", err)
	}
	agent := NewAgent(role, fmt.Sprintf("http://%s:%d", gateway, nodeAgentPort))
	state, err := agent.State(ctx)
	if err != nil {
		return nil, State{}, err
	}
	vm := &VM{Agent: agent, NodeID: nodeID, ID: vmID, tunnel: wgTunnel{name: interfaceName}, now: time.Now}
	// Without a relay yet, start anyway: KeepTunnel ends once the address is known.
	if relay, err := agent.relay(ctx); err == nil {
		p, _ := relay.tunnelPrefix() // checked by relay()
		vm.AdvertiseIP = p.Addr().String()
	} else {
		log.Printf("Starting without a tunnel address: %v", err)
	}
	return vm, state, nil
}

// KeepTunnel keeps the tunnel up. It calls ready after the first try, so that the
// program can reach others from then on. It returns a reason when the program must
// restart, because libp2p takes its address only at start; the VM's init starts it
// again. It returns "" when ctx ends.
func (m *VM) KeepTunnel(ctx context.Context, ready func()) string {
	wait, restart := m.step(ctx)
	ready()
	for restart == "" && Sleep(ctx, wait) {
		wait, restart = m.step(ctx)
	}
	return restart
}

// Sleep waits for d and reports false when ctx ended first.
func Sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// step brings the tunnel in line with the node agent's relay config and joins
// again when the relay has stopped answering. It returns how long to wait before
// the next step, or a reason to restart the program.
func (m *VM) step(ctx context.Context) (wait time.Duration, restart string) {
	relay, err := m.Agent.relay(ctx)
	switch {
	case err == nil:
		p, _ := relay.tunnelPrefix() // checked by relay()
		if ip := p.Addr().String(); ip != m.AdvertiseIP {
			return 0, fmt.Sprintf("tunnel address changed from %q to %s", m.AdvertiseIP, ip)
		}
	case m.current == relayConfig{}:
		log.Printf("mesh: %v", err)
		return retryInterval, ""
	default:
		// The node agent may be restarting. Keep the tunnel we have.
		relay = m.current
	}

	if relay == m.current && !m.joined.IsZero() && !m.stale() {
		return checkInterval, ""
	}
	if err := m.join(ctx, relay); err != nil {
		log.Printf("mesh: join failed: %v", err)
		m.joined = time.Time{}
		return retryInterval, ""
	}
	m.joined = m.now()
	log.Printf("mesh: joined through relay %s as %s", relay.RelayEndpoint, m.AdvertiseIP)
	return checkInterval, ""
}

// stale reports that the relay has not answered since well after we joined.
func (m *VM) stale() bool {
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

func (m *VM) join(ctx context.Context, relay relayConfig) error {
	// Read the key each time, so that a new key takes effect on the next join.
	id, err := m.Agent.State(ctx)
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
	return m.Agent.enroll(ctx, key.PublicKey().String(), p.Addr(), m.NodeID, m.ID)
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
	every := keepalive
	if err := wg.ConfigureDevice(t.name, wgtypes.Config{
		PrivateKey:   &key,
		ReplacePeers: true,
		Peers: []wgtypes.PeerConfig{{
			PublicKey:                   relayKey,
			Endpoint:                    endpoint,
			PersistentKeepaliveInterval: &every,
			AllowedIPs:                  []net.IPNet{ipNet(Network)},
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
	dst := ipNet(Network)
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
