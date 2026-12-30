package main

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

const (
	cleanupFirst    = 30 * time.Second
	cleanupInterval = 300 * time.Second
	// A node that has been silent this long is gone.
	staleAfter = 300 * time.Second
	// A peer that just joined gets this long for its first handshake.
	joinGrace = 60 * time.Second
	// System VMs may be quiet, so only one that never connected at all goes.
	systemVMGrace = 3600 * time.Second
)

// relay is the live relay. The tunnel holds exactly the orchestrator and the
// peers in state, and the firewall exactly the forwards in state, because every
// change goes through here, one at a time.
type relay struct {
	cfg     config
	id      identity
	started time.Time
	now     func() time.Time

	mu       sync.Mutex
	tunnel   tunnel
	firewall func([]forward) error
	state    *state
	stats    cleanupStats
}

type cleanupStats struct {
	LastRun          *float64 `json:"last_run"` // Unix time, null before the first run
	TotalRuns        int      `json:"total_runs"`
	TotalRemoved     int      `json:"total_removed"`
	LastRemovedCount int      `json:"last_removed_count"`
	Errors           int      `json:"errors"`
}

func newRelay(cfg config, id identity, t tunnel, s *state) *relay {
	return &relay{cfg: cfg, id: id, started: time.Now(), now: time.Now, tunnel: t, firewall: applyFirewall, state: s}
}

// addPeer adds a node or system VM, or changes one that is known. A peer that
// had the address before goes: it is the same machine with a new key.
// It reports false when there was nothing to change.
func (r *relay) addPeer(key wgtypes.Key, p *peer) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if known := r.state.Peers[key]; known != nil && known.AllowedIPs == p.AllowedIPs {
		// Nodes are added again with every heartbeat.
		if p.Parent == nil || *p.Parent == "" || (known.Parent != nil && *known.Parent == *p.Parent) {
			return false, nil
		}
		known.Parent = p.Parent
		r.state.save()
		return false, nil
	}
	if err := r.setPeer(key, p); err != nil {
		return false, err
	}
	return true, nil
}

func (r *relay) addRelay(key wgtypes.Key, p *peer) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.setPeer(key, p)
}

func (r *relay) setPeer(key wgtypes.Key, p *peer) error {
	change, err := p.config(key)
	if err != nil {
		return err
	}
	var replaced []wgtypes.PeerConfig
	for other, o := range r.state.Peers {
		if other != key && o.AllowedIPs.Overlaps(p.AllowedIPs) {
			replaced = append(replaced, removePeer(other))
		}
	}
	if err := r.tunnel.change(append(replaced, change)...); err != nil {
		return err
	}
	for _, old := range replaced {
		delete(r.state.Peers, old.PublicKey)
		log.Printf("Peer %s takes over %s from %s", short(key), p.AllowedIPs, short(old.PublicKey))
	}
	p.Added = r.now().Unix()
	r.state.Peers[key] = p
	r.state.save()
	log.Printf("Added %s %s as %s (%s)", p.Type, short(key), p.AllowedIPs, p.Description)
	return nil
}

// removePeer removes a peer of the wanted kind and returns it, or nil when there
// was none.
func (r *relay) removePeer(key wgtypes.Key, wanted func(*peer) bool) (*peer, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.state.Peers[key]
	if p == nil || !wanted(p) {
		return nil, nil
	}
	if err := r.tunnel.change(removePeer(key)); err != nil {
		return nil, err
	}
	delete(r.state.Peers, key)
	r.state.save()
	log.Printf("Removed %s %s", p.Type, short(key))
	return p, nil
}

type relayPeerInfo struct {
	PublicKey  string `json:"public_key"`
	RelayID    string `json:"relay_id"`
	Endpoint   string `json:"endpoint"`
	AllowedIPs string `json:"allowed_ips"`
	AddedAt    int64  `json:"added_at"`
	AgeSeconds int64  `json:"age_seconds"`
}

func (r *relay) relays() []relayPeerInfo {
	r.mu.Lock()
	defer r.mu.Unlock()
	list := []relayPeerInfo{}
	for key, p := range r.state.Peers {
		if p.Type == typeRelay {
			list = append(list, relayPeerInfo{short(key), p.RelayID, p.Endpoint, p.AllowedIPs.String(), p.Added, r.now().Unix() - p.Added})
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].AddedAt < list[j].AddedAt })
	return list
}

// ── Port forwards ───────────────────────────────────────────────────────────

// setForwards replaces the forwards of these ports: added are the new ones.
func (r *relay) setForwards(protocols []string, port uint16, added ...forward) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := []forward{}
	for _, f := range r.state.Forwards {
		if f.Port != port || !slices.Contains(protocols, f.Protocol) {
			kept = append(kept, f)
		}
	}
	return r.replaceForwards(append(kept, added...))
}

func (r *relay) flushForwards() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.replaceForwards(nil)
}

func (r *relay) replaceForwards(all []forward) error {
	if err := r.firewall(all); err != nil {
		return err
	}
	r.state.Forwards = all
	r.state.save()
	return nil
}

// ── Status ──────────────────────────────────────────────────────────────────

type peerStatus struct {
	PublicKey       string  `json:"public_key"`
	Endpoint        *string `json:"endpoint"`
	AllowedIPs      *string `json:"allowed_ips"`
	LatestHandshake int64   `json:"latest_handshake"` // 0 when there was none
	RxBytes         int64   `json:"rx_bytes"`
	TxBytes         int64   `json:"tx_bytes"`
	PeerType        string  `json:"peer_type"`
	ParentNodeID    *string `json:"parent_node_id"`
	Description     string  `json:"description"`
	RegistrationAge *int64  `json:"registration_age_seconds"` // null for the orchestrator
}

type tunnelStatus struct {
	Interface      string       `json:"interface"`
	Up             bool         `json:"wireguard_up"`
	RelayID        string       `json:"relay_id"`
	Region         string       `json:"region"`
	PeerCount      int          `json:"peer_count"`
	NodeCount      int          `json:"cgnat_node_count"`
	SystemVMCount  int          `json:"system_vm_count"`
	MaxCapacity    int          `json:"max_capacity"`
	AvailableSlots int          `json:"available_slots"`
	Peers          []peerStatus `json:"peers"`
	Error          string       `json:"error,omitempty"`
}

func (r *relay) status() tunnelStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := tunnelStatus{
		Interface: tunnelName, RelayID: r.cfg.VMID, Region: r.cfg.Region,
		MaxCapacity: r.cfg.Capacity, AvailableSlots: r.cfg.Capacity, Peers: []peerStatus{},
	}
	dev, err := r.tunnel.device()
	if err != nil {
		s.Error = err.Error()
		return s
	}
	s.Up = true
	for _, p := range dev.Peers {
		info := peerStatus{
			PublicKey: p.PublicKey.String(), RxBytes: p.ReceiveBytes, TxBytes: p.TransmitBytes,
			PeerType: typeOrchestrator,
		}
		if !p.LastHandshakeTime.IsZero() {
			info.LatestHandshake = p.LastHandshakeTime.Unix()
		}
		if p.Endpoint != nil {
			endpoint := p.Endpoint.String()
			info.Endpoint = &endpoint
		}
		if len(p.AllowedIPs) > 0 {
			var ips []string
			for _, ip := range p.AllowedIPs {
				ips = append(ips, ip.String())
			}
			joined := strings.Join(ips, ",")
			info.AllowedIPs = &joined
		}
		if known := r.state.Peers[p.PublicKey]; known != nil {
			age := r.now().Unix() - known.Added
			info.PeerType, info.ParentNodeID = known.Type, known.Parent
			info.Description, info.RegistrationAge = known.Description, &age
		}
		switch info.PeerType {
		case typeNode:
			s.NodeCount++
		case typeSystemVM:
			s.SystemVMCount++
		}
		s.Peers = append(s.Peers, info)
	}
	s.PeerCount = len(s.Peers)
	s.AvailableSlots = max(0, s.MaxCapacity-s.NodeCount)
	return s
}

func (r *relay) cleanupStats() (stats cleanupStats, known int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.stats, len(r.state.Peers)
}

// ── Cleanup ─────────────────────────────────────────────────────────────────

// cleaned is what a cleanup did with one peer.
type cleaned struct {
	PublicKey  string `json:"public_key"`
	AllowedIPs string `json:"allowed_ips"`
	Reason     string `json:"reason,omitempty"`
	Handshake  string `json:"handshake,omitempty"`
	AgeSeconds *int64 `json:"age_seconds,omitempty"`
}

type cleanupResult struct{ removed, kept, new []cleaned }

// cleanupLoop returns when the tunnel cannot be read: the program's restart then
// sets it up again.
func (r *relay) cleanupLoop(ctx context.Context) error {
	for wait := cleanupFirst; sleep(ctx, wait); wait = cleanupInterval {
		result, err := r.cleanup(true)
		if err != nil {
			return fmt.Errorf("cleanup: %w", err)
		}
		r.mu.Lock()
		now := float64(r.now().UnixMilli()) / 1000
		r.stats.LastRun = &now
		r.stats.TotalRuns++
		r.stats.TotalRemoved += len(result.removed)
		r.stats.LastRemovedCount = len(result.removed)
		r.mu.Unlock()
	}
	return nil
}

// cleanup removes the peers that are gone. The orchestrator and other relays
// always stay. System VMs stay too, except, when systemVMs is set, those that
// never connected.
func (r *relay) cleanup(systemVMs bool) (cleanupResult, error) {
	result := cleanupResult{removed: []cleaned{}, kept: []cleaned{}, new: []cleaned{}}
	r.mu.Lock()
	defer r.mu.Unlock()
	dev, err := r.tunnel.device()
	if err != nil {
		return result, err
	}
	now := r.now()
	var gone []wgtypes.PeerConfig
	for _, d := range dev.Peers {
		p := r.state.Peers[d.PublicKey]
		if p == nil {
			result.kept = append(result.kept, cleaned{PublicKey: short(d.PublicKey), AllowedIPs: orchestratorIP.String(), Reason: "orchestrator"})
			continue
		}
		c := cleaned{PublicKey: short(d.PublicKey), AllowedIPs: p.AllowedIPs.String()}

		// After a restart of the VM every handshake is gone, so a peer that
		// joined before it gets the same time to connect again.
		since := time.Unix(p.Added, 0)
		if since.Before(r.started) {
			since = r.started
		}
		age := now.Sub(since)
		never := d.LastHandshakeTime.IsZero()
		c.Handshake = "never"
		if !never {
			c.Handshake = fmt.Sprintf("%ds ago", int(now.Sub(d.LastHandshakeTime).Seconds()))
		}

		remove := false
		switch {
		case p.Type == typeRelay:
			c.Handshake, c.Reason = "", "relay_peer"
		case p.Type == typeSystemVM && systemVMs && never && age > systemVMGrace:
			remove, c.Reason = true, "never_connected"
		case p.Type == typeSystemVM:
			c.Handshake, c.Reason = "", "system_vm"
		case age < joinGrace:
			seconds := int64(age.Seconds())
			c.Handshake, c.AgeSeconds = "", &seconds
			result.new = append(result.new, c)
			continue
		default:
			remove = never || now.Sub(d.LastHandshakeTime) > staleAfter
		}
		if remove {
			gone = append(gone, removePeer(d.PublicKey))
			result.removed = append(result.removed, c)
		} else {
			result.kept = append(result.kept, c)
		}
	}
	if len(gone) == 0 {
		return result, nil
	}
	if err := r.tunnel.change(gone...); err != nil {
		return result, err
	}
	for i, g := range gone {
		delete(r.state.Peers, g.PublicKey)
		c := result.removed[i]
		log.Printf("Removed silent peer %s (%s, handshake: %s)", c.PublicKey, c.AllowedIPs, c.Handshake)
	}
	r.state.save()
	return result, nil
}

// short is how a key appears in logs and answers.
func short(key wgtypes.Key) string { return key.String()[:16] + "..." }

// ownPeerIP checks an address for a node or system VM: one address in this
// relay's subnet that is not the relay's own.
func (r *relay) ownPeerIP(s string) (netip.Prefix, error) {
	s = strings.TrimSpace(s)
	if !strings.Contains(s, "/") {
		s += "/32"
	}
	p, err := netip.ParsePrefix(s)
	if err != nil {
		return p, err
	}
	last := p.Addr().AsSlice()
	if !p.IsSingleIP() || !r.id.network().Contains(p.Addr()) || p.Addr() == r.id.tunnelIP() ||
		bytes.HasSuffix(last, []byte{0}) || bytes.HasSuffix(last, []byte{255}) {
		return p, fmt.Errorf("%s is not a free address in %s", s, r.id.network())
	}
	return p, nil
}

// relayNetwork checks the subnet of another relay.
func (r *relay) relayNetwork(s string) (netip.Prefix, error) {
	p, err := netip.ParsePrefix(s)
	if err != nil {
		return p, err
	}
	if p.Bits() != subnetBits || p != p.Masked() || !meshNetwork.Contains(p.Addr()) || p == r.id.network() || p.Contains(orchestratorIP.Addr()) {
		return p, fmt.Errorf("%s is not another relay's subnet (such as 10.20.2.0/23)", s)
	}
	return p, nil
}
