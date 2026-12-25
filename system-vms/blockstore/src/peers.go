package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/ipfs/go-cid"
	"github.com/libp2p/go-libp2p"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/control"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	rcmgr "github.com/libp2p/go-libp2p/p2p/host/resource-manager"
	"github.com/libp2p/go-libp2p/p2p/net/gostream"
	"github.com/multiformats/go-multiaddr"
)

// ═══════════════════════════════════════════════════════════════════
// Who may do what
// ═══════════════════════════════════════════════════════════════════
//
//   the node of this store   everything on the HTTP API, with the store's auth token
//   scripts and dashboard    what localMay lists; nothing more than anyone in a standalone
//   in this VM               program, which has no scripts and serves the dashboard itself
//   other stores             read lists and blocks, over libp2p (serveStores)
//   anyone                   what anyoneMay lists: nothing about a customer's data
//
// libp2p proves the identity of both ends and encrypts everything. A guest list says which
// identities are DeCloud's: the orchestrator issues one to every BlockStore and DHT VM.
// Without a list, or without a token, nobody gets in.

var anyoneMay = map[string]bool{
	"GET /version": true, "GET /health": true, "GET /health/mesh": true, "GET /stats": true,
	// Says which of the given blocks are here. The orchestrator counts copies with it.
	"POST /blocks/has": true,
}

// The dashboard passes requests of its visitors on, so these are the ones it needs itself.
var localMay = map[string]bool{
	"POST /connect": true, "GET /diagnostics": true, "GET /manifests": true,
}

// guard lets a request through if its caller may make it.
func (n *BlockNode) guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		what := r.Method + " " + r.URL.Path
		if anyoneMay[what] || localMay[what] && !n.cfg.Standalone && fromThisVM(r) || n.fromNode(r) {
			next.ServeHTTP(w, r)
			return
		}
		log.Printf("Refused %s from %s", what, r.RemoteAddr)
		http.Error(w, "forbidden", http.StatusForbidden)
	})
}

func (n *BlockNode) fromNode(r *http.Request) bool {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && n.cfg.AuthToken != "" && subtle.ConstantTimeCompare([]byte(token), []byte(n.cfg.AuthToken)) == 1
}

func fromThisVM(r *http.Request) bool {
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// ═══════════════════════════════════════════════════════════════════
// The guest list
// ═══════════════════════════════════════════════════════════════════

const (
	GuestListFile = "guests.json"
	// GuestListInterval: how long an identity that was taken off the list can stay.
	GuestListInterval = 10 * time.Minute
)

// guestListPause is the least time between two requests for the list: strangers who knock
// must not turn into load on the orchestrator. A variable for the tests only.
var guestListPause = 30 * time.Second

// guestList decides which libp2p identities may connect. It is kept on the disk, so known
// stores keep working together while the orchestrator is away.
type guestList struct {
	path   string
	fetch  func(context.Context) ([]string, error)
	mu     sync.RWMutex
	ids    map[peer.ID]struct{}
	wanted chan struct{}
}

func newGuestList(cfg Config) *guestList {
	g := &guestList{path: filepath.Join(cfg.StorageDir, GuestListFile), wanted: make(chan struct{}, 1),
		fetch: func(ctx context.Context) ([]string, error) { return fetchGuests(ctx, cfg) }}
	var saved []string
	if data, err := os.ReadFile(g.path); err == nil && json.Unmarshal(data, &saved) == nil {
		g.set(saved)
	}
	return g
}

func (g *guestList) set(list []string) {
	ids := make(map[peer.ID]struct{}, len(list))
	for _, s := range list {
		if id, err := peer.Decode(s); err == nil {
			ids[id] = struct{}{}
		}
	}
	g.mu.Lock()
	g.ids = ids
	g.mu.Unlock()
}

// has says whether an identity is on the list. One that isn't may be new, so the list is
// asked for again; the other side tries again by itself.
func (g *guestList) has(id peer.ID) bool {
	g.mu.RLock()
	_, ok := g.ids[id]
	g.mu.RUnlock()
	if !ok {
		select {
		case g.wanted <- struct{}{}:
		default:
		}
	}
	return ok
}

func (g *guestList) refresh(ctx context.Context) error {
	list, err := g.fetch(ctx)
	if err != nil {
		return err
	}
	g.set(list)
	data, _ := json.Marshal(list)
	return writeFileAtomic(g.path, data)
}

// keepFresh also ends the connections of those who are no longer on the list.
func (g *guestList) keepFresh(ctx context.Context, h host.Host) {
	for {
		if err := g.refresh(ctx); err != nil {
			log.Printf("Guest list: %v (the last one stays in use)", err)
		}
		for _, p := range h.Network().Peers() {
			if !g.has(p) {
				_ = h.Network().ClosePeer(p)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(guestListPause):
		}
		select {
		case <-ctx.Done():
			return
		case <-g.wanted:
		case <-time.After(GuestListInterval):
		}
	}
}

// fetchGuests asks the orchestrator, with the same proof as when the store joins.
func fetchGuests(ctx context.Context, cfg Config) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	query := url.Values{"nodeId": {cfg.NodeID}, "vmId": {cfg.VMID}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.OrchestratorURL+"/api/blockstore/guests?"+query.Encode(), nil)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, []byte(cfg.AuthToken))
	mac.Write([]byte(cfg.NodeID + ":" + cfg.VMID))
	req.Header.Set("X-BlockStore-Token", base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("orchestrator answered HTTP %d", resp.StatusCode)
	}
	var answer struct {
		PeerIDs []string `json:"peerIds"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, MaxBlockBytes)).Decode(&answer); err != nil {
		return nil, err
	}
	if len(answer.PeerIDs) == 0 { // at least this store is on it
		return nil, fmt.Errorf("orchestrator sent an empty list")
	}
	return answer.PeerIDs, nil
}

// libp2p asks these before and while a connection is made (connmgr.ConnectionGater).

func (g *guestList) InterceptPeerDial(p peer.ID) bool                                { return g.has(p) }
func (g *guestList) InterceptAddrDial(peer.ID, multiaddr.Multiaddr) bool             { return true }
func (g *guestList) InterceptAccept(network.ConnMultiaddrs) bool                     { return true } // identity not known yet
func (g *guestList) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) { return true, 0 }
func (g *guestList) InterceptSecured(_ network.Direction, p peer.ID, at network.ConnMultiaddrs) bool {
	if !g.has(p) {
		log.Printf("Refused %s at %s: not on the guest list", p, at.RemoteMultiaddr())
		return false
	}
	return true
}

// validGossip: DHT VMs pass messages on for others, so the signed author counts, not the
// one it came from.
func (g *guestList) validGossip(_ context.Context, _ peer.ID, msg *pubsub.Message) bool {
	return g.has(msg.GetFrom())
}

// ═══════════════════════════════════════════════════════════════════
// Stores reading from each other: HTTP over libp2p
// ═══════════════════════════════════════════════════════════════════

const storeProtocol = protocol.ID("/decloud/blockstore/http/1.0.0")

// connsPerAddress is libp2p's own limit. A variable for the tests only: there all stores
// have one address.
var connsPerAddress = 8

// roomForGuests: libp2p sizes itself by the memory of the machine, which ends at about 100
// connections in a BlockStore VM, and every store talks to every other one. Its limits for
// connections whose identity isn't known yet stay.
func roomForGuests() (network.ResourceManager, error) {
	limits := rcmgr.PartialLimitConfig{System: rcmgr.ResourceLimits{
		Conns: 4096, ConnsInbound: 4096, ConnsOutbound: 4096,
		Streams: 65536, StreamsInbound: 65536, StreamsOutbound: 65536,
	}}
	defaults := rcmgr.DefaultLimits
	libp2p.SetDefaultServiceLimits(&defaults)
	return rcmgr.NewResourceManager(rcmgr.NewFixedLimiter(limits.Build(defaults.AutoScale())),
		rcmgr.WithLimitPerSubnet([]rcmgr.ConnLimitPerSubnet{{PrefixLength: 32, ConnCount: connsPerAddress}}, nil))
}

func storeClient(h host.Host) *http.Client {
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			name, _, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			id, err := peer.Decode(name)
			if err != nil {
				return nil, err
			}
			ctx, cancel := context.WithTimeout(ctx, StallTimeout)
			defer cancel()
			return gostream.Dial(ctx, h, id, storeProtocol)
		},
		MaxIdleConnsPerHost: GossipSubFetchWorkers,
		IdleConnTimeout:     90 * time.Second,
	}}
}

// serveStores answers other stores. They only read, and only what is here.
func (n *BlockNode) serveStores(ctx context.Context) error {
	listener, err := gostream.Listen(n.host, storeProtocol)
	if err != nil {
		return err
	}
	srv := newHTTPServer(http.HandlerFunc(n.answerStore))
	go func() {
		if err := srv.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Printf("Server for other stores: %v", err)
		}
	}()
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	return nil
}

func (n *BlockNode) answerStore(w http.ResponseWriter, r *http.Request) {
	what := r.Method + " " + r.URL.Path
	if vmId, ok := strings.CutPrefix(what, "GET /owners/"); ok {
		n.getOwner(w, vmId)
	} else if name, ok := strings.CutPrefix(what, "GET /blocks/"); ok {
		c, err := cid.Decode(name)
		if err != nil {
			http.Error(w, "invalid CID", http.StatusBadRequest)
			return
		}
		n.getBlock(w, r, c, "", true)
	} else if what == "GET /owners" {
		n.handleOwnerList(w, r)
	} else if what == "POST /blocks/has" {
		n.handleBlocksHas(w, r)
	} else {
		http.Error(w, "forbidden", http.StatusForbidden)
	}
}
