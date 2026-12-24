package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

const (
	typeNode         = "cgnat-node" // the only type that counts toward capacity
	typeSystemVM     = "system-vm"
	typeRelay        = "relay-peer"
	typeOrchestrator = "orchestrator"
)

// peer is a peer that was added over the API.
type peer struct {
	Type        string       `json:"type"`
	AllowedIPs  netip.Prefix `json:"allowed_ips"`
	Endpoint    string       `json:"endpoint,omitempty"` // relays only
	Keepalive   int          `json:"keepalive,omitempty"`
	Parent      *string      `json:"parent_node_id"` // the node a system VM belongs to
	Description string       `json:"description"`
	RelayID     string       `json:"relay_id,omitempty"`
	Added       int64        `json:"added"`
}

func (p *peer) config(key wgtypes.Key) (wgtypes.PeerConfig, error) {
	var endpoint *net.UDPAddr
	if p.Endpoint != "" {
		var err error
		if endpoint, err = net.ResolveUDPAddr("udp", p.Endpoint); err != nil {
			return wgtypes.PeerConfig{}, fmt.Errorf("endpoint %q: %w", p.Endpoint, err)
		}
	}
	return peerConfig(key, p.AllowedIPs, endpoint, time.Duration(p.Keepalive)*time.Second), nil
}

// forward sends a port of this VM to a node: a customer's custom port.
type forward struct {
	Protocol string         `json:"protocol"` // tcp or udp
	Port     uint16         `json:"port"`
	To       netip.AddrPort `json:"to"`
}

// state is what must survive a restart of the program or the VM. All of it was
// given over the API, so a lost file means that nodes join again.
type state struct {
	Peers    map[wgtypes.Key]*peer
	Forwards []forward

	path string
}

// stateFile is state on disk, where a key is text.
type stateFile struct {
	Peers    map[string]*peer `json:"peers"`
	Forwards []forward        `json:"forwards"`
}

func loadState(dir string) *state {
	s := &state{Peers: map[wgtypes.Key]*peer{}, path: filepath.Join(dir, "state.json")}
	data, err := os.ReadFile(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return s
	}
	var f stateFile
	if err == nil {
		err = json.Unmarshal(data, &f)
	}
	if err != nil {
		log.Printf("Starting without the saved peers: %v", err)
		return s
	}
	for text, p := range f.Peers {
		key, err := wgtypes.ParseKey(text)
		if err != nil || p == nil {
			log.Printf("Skipping an unreadable saved peer: %v", err)
			continue
		}
		s.Peers[key] = p
	}
	s.Forwards = f.Forwards
	return s
}

// save replaces the file in one step, so that a crash leaves the old or the new.
func (s *state) save() {
	f := stateFile{Peers: make(map[string]*peer, len(s.Peers)), Forwards: s.Forwards}
	for key, p := range s.Peers {
		f.Peers[key.String()] = p
	}
	if err := writeFile(s.path, f); err != nil {
		// The relay keeps working; only a restart would forget the change.
		log.Printf("Saving the state failed: %v", err)
	}
}

func writeFile(path string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path+".new", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(path+".new", path)
}
