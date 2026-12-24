// DeCloud Block Store Node
//
// A libp2p node providing content-addressed distributed storage
// for VM disk overlay replication (lazysync) and AI model shard distribution.
//
// Storage:  FlatFS (IPFS-compatible, content-addressed blocks)
// Exchange: Bitswap (block fetching from network peers)
// Routing:  Kademlia DHT client (provider record announce/lookup)
// Events:   GossipSub subscription for `decloud/blockstore/new-blocks`
// API:      HTTP on 0.0.0.0:{BLOCKSTORE_API_PORT}
//
// main.go       start-up, HTTP API, announcements
// placement.go  which stores are alive, and which of them keeps a block
// peers.go      who may do what, and how stores talk to each other
// sync.go       getting the blocks this store has to keep
// owners.go     which blocks belong to which VM, and which are outdated
// space.go      how much room there is, and what may be deleted
package main

import (
	"bufio"
	"context"
	stded25519 "crypto/ed25519"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"decloud-mesh"
	"github.com/ipfs/boxo/bitswap"
	"github.com/ipfs/boxo/bitswap/network/bsnet"
	blockstore "github.com/ipfs/boxo/blockstore"
	blocks "github.com/ipfs/go-block-format"
	"github.com/ipfs/go-cid"
	"github.com/ipfs/go-datastore"
	"github.com/ipfs/go-datastore/mount"
	flatfs "github.com/ipfs/go-ds-flatfs"
	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/multiformats/go-multiaddr"
	"github.com/multiformats/go-multihash"
)

// ═══════════════════════════════════════════════════════════════════
// Constants
// ═══════════════════════════════════════════════════════════════════

// Version is set at build time via -ldflags "-X main.Version=..."
// Defaults to "dev" for local builds.
var Version = "dev"

const (
	GossipSubTopic         = "decloud/blockstore/new-blocks"
	GossipSubVmDelTopic    = "decloud/blockstore/vm-deleted"
	GossipSubPresenceTopic = "decloud/blockstore/presence"
	IdentityKeyFile        = "identity.key"
	PeerIDFile             = "peer-id"
	BlocksSubdir           = "blocks"
	DagsSubdir             = "dags"   // ResourceManifest JSON files
	OwnersSubdir           = "owners" // Per-VM CID owner index files

	// GCHardLimit: percent used at which even this node's own VMs can't write.
	GCHardLimit = 95

	// Block size for storage calculations (matches LazysyncDaemon BlockSizeBytes)
	BlockSizeBytes = 1024 * 1024
	MaxBlockBytes  = 64 * 1024 * 1024

	// Bitswap fetch timeout
	BitswapTimeout = 30 * time.Second

	// Diagnostics ring buffer capacity
	diagLogCap = 300

	// Worker pool size for GossipSub-triggered bitswap fetches.
	// Fixed pool prevents goroutine explosion on large overlay bursts.
	GossipSubFetchWorkers = 4

	// ReannounceWorkers is separate from GossipSubFetchWorkers.
	// DHT provides are lightweight Kademlia round-trips (no data transfer),
	// so more concurrency is appropriate. Under relay stress, dhtProvide()
	// naturally slows down — workers self-throttle via blocking calls.
	ReannounceWorkers = 16
)

const (
	defaultStorageDir     = "/var/lib/decloud-blockstore"
	expectedPeersFile     = "expected-peers"
	coldStartGraceSec     = 60
	expectedPeersFreshSec = 120
	defaultMeshMinPeers   = 1
)

// ═══════════════════════════════════════════════════════════════════
// Diagnostic event log
// ═══════════════════════════════════════════════════════════════════

// DiagEvent is a single timestamped diagnostic event.
type DiagEvent struct {
	TS      string                 `json:"ts"`
	Event   string                 `json:"event"`
	Details map[string]interface{} `json:"details,omitempty"`
}

// DiagLog is a thread-safe fixed-capacity ring buffer (newest overwrites oldest).
type DiagLog struct {
	mu     sync.RWMutex
	events []DiagEvent
	cap    int
	head   int
	count  int
}

func newDiagLog(capacity int) *DiagLog {
	return &DiagLog{cap: capacity, events: make([]DiagEvent, capacity)}
}

func (l *DiagLog) Add(event string, details map[string]interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events[l.head] = DiagEvent{
		TS:      time.Now().UTC().Format(time.RFC3339),
		Event:   event,
		Details: details,
	}
	l.head = (l.head + 1) % l.cap
	if l.count < l.cap {
		l.count++
	}
}

// Snapshot returns events in chronological order (oldest → newest).
func (l *DiagLog) Snapshot() []DiagEvent {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.count == 0 {
		return nil
	}
	result := make([]DiagEvent, l.count)
	if l.count < l.cap {
		copy(result, l.events[:l.count])
	} else {
		for i := 0; i < l.cap; i++ {
			result[i] = l.events[(l.head+i)%l.cap]
		}
	}
	return result
}

// DiagCounters holds aggregate diagnostic counters for the /diagnostics endpoint.
type DiagCounters struct {
	// GossipSub
	GossipSubReceived  int64     `json:"gossipSubReceived"`
	GossipSubPublished int64     `json:"gossipSubPublished"`
	LastGossipSubRxAt  time.Time `json:"lastGossipSubRxAt,omitempty"`
	LastGossipSubTxAt  time.Time `json:"lastGossipSubTxAt,omitempty"`
	// DHT Announce
	DHTAnnounceSuccess int64     `json:"dhtAnnounceSuccess"`
	DHTAnnounceFail    int64     `json:"dhtAnnounceFail"`
	LastAnnounceAt     time.Time `json:"lastAnnounceAt,omitempty"`
	// XOR proximity decisions
	XORAccepted int64 `json:"xorAccepted"`
	XORRejected int64 `json:"xorRejected"`
	// GC
	GCRunCount      int64 `json:"gcRunCount"`
	GCBlocksEvicted int64 `json:"gcBlocksEvicted"`
	GCBytesFreed    int64 `json:"gcBytesFreed"`
	// Reannounce
	ReannounceCount  int64     `json:"reannounceCount"`
	LastReannounceAt time.Time `json:"lastReannounceAt,omitempty"`
}

// ═══════════════════════════════════════════════════════════════════
// Resource types
// ═══════════════════════════════════════════════════════════════════

type ResourceType string

const (
	ResourceTypeVMOverlay     ResourceType = "VMOverlay"
	ResourceTypeModelShard    ResourceType = "ModelShard"
	ResourceTypeLoRAAdapter   ResourceType = "LoRAAdapter"
	ResourceTypeImageTemplate ResourceType = "ImageTemplate"
	ResourceTypeUnknown       ResourceType = "Unknown"
)

// ShardMetadata describes an AI model shard for distributed inference routing.
type ShardMetadata struct {
	ModelName      string `json:"modelName"`
	ModelVersion   string `json:"modelVersion"`
	ShardIndex     int    `json:"shardIndex"`
	TotalShards    int    `json:"totalShards"`
	LayerStart     int    `json:"layerStart"`
	LayerEnd       int    `json:"layerEnd"`
	ParameterCount int64  `json:"parameterCount"`
	QuantBits      int    `json:"quantBits"`
}

// ResourceManifest tracks a stored resource.
type ResourceManifest struct {
	RootCid       string         `json:"rootCid"`
	ResourceType  ResourceType   `json:"resourceType"`
	ResourceID    string         `json:"resourceId"`
	ResourceOwner string         `json:"resourceOwner"`
	Version       int            `json:"version"`
	TotalBytes    int64          `json:"totalBytes"`
	ChunkCIDs     []string       `json:"chunkCids"`
	ShardMeta     *ShardMetadata `json:"shardMeta,omitempty"`
	RegisteredAt  time.Time      `json:"registeredAt"`
	UpdatedAt     time.Time      `json:"updatedAt"`
	// ReplicationFactor is the per-VM RF policy. Carried from the daemon's
	// POST /manifests so the blockstore can persist it locally (owners/{vmId}.meta)
	// and include it in subsequent new-blocks GossipSub announcements. 0 = unset
	// (ephemeral VM or pre-Phase-A daemon); omitted from JSON when zero.
	ReplicationFactor int `json:"replicationFactor,omitempty"`
	// AllBlocks: ChunkCIDs is the whole block list of the version. Earlier node agents
	// send only what changed.
	AllBlocks bool `json:"allBlocks,omitempty"`
	// ConfirmedVersion is the version the orchestrator would rebuild the VM from. 0 if
	// there is none, absent if the node agent could not find out.
	ConfirmedVersion *int `json:"confirmedVersion,omitempty"`
}

// ═══════════════════════════════════════════════════════════════════
// Config
// ═══════════════════════════════════════════════════════════════════

type Config struct {
	StorageDir      string
	ListenPort      int
	APIPort         int
	AdvertiseIP     string
	StorageBytes    int64
	AuthToken       string
	NodeID          string
	VMID            string
	OrchestratorURL string
	BootstrapPeers  []string
	// Standalone: this program is alone in its VM, see standalone.go.
	Standalone bool
	// Seed of the Ed25519 identity; nil: read it from the storage folder.
	Seed []byte
}

func parseConfig() Config {
	return Config{
		StorageDir:      envStr("BLOCKSTORE_DISK_DIR", defaultStorageDir),
		ListenPort:      envInt("BLOCKSTORE_LISTEN_PORT", 5001),
		APIPort:         envInt("BLOCKSTORE_API_PORT", 5090),
		AdvertiseIP:     envStr("BLOCKSTORE_ADVERTISE_IP", ""),
		StorageBytes:    0, // resolved from NodeAgent obligation state in main()
		AuthToken:       envStr("BLOCKSTORE_AUTH_TOKEN", ""),
		NodeID:          envStr("BLOCKSTORE_NODE_ID", ""),
		VMID:            envStr("BLOCKSTORE_VM_ID", ""),
		OrchestratorURL: envStr("ORCHESTRATOR_URL", ""),
		BootstrapPeers:  splitPeers(envStr("BLOCKSTORE_BOOTSTRAP_PEERS", "")),
		Standalone:      os.Getenv(standaloneEnv) == "1",
	}
}

// fetchStorageQuotaFromNodeAgent reads storageQuotaBytes from the NodeAgent
// obligation state endpoint. This is the authoritative source — it matches
// the value computed by the orchestrator at obligation creation time (5% of
// node storage) and survives VM redeployments without label re-injection.
func fetchStorageQuotaFromNodeAgent() (int64, error) {
	gw, err := defaultGateway()
	if err != nil {
		return 0, fmt.Errorf("no default gateway: %w", err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://%s:5100/api/obligations/blockstore/state", gw))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("NodeAgent returned HTTP %d", resp.StatusCode)
	}
	var state struct {
		StorageQuotaBytes int64 `json:"storageQuotaBytes"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&state); err != nil {
		return 0, err
	}
	return state.StorageQuotaBytes, nil
}

// fetchAuthTokenFromNodeAgent fetches the HMAC auth token from the NodeAgent
// obligation state endpoint. This is the authoritative source — the token is
// NOT injected as an env var label (by design) to avoid exposing it in VM metadata.
// Retries for up to 2 minutes to handle NodeAgent startup races.
func fetchAuthTokenFromNodeAgent() (string, error) {
	gw, err := defaultGateway()
	if err != nil {
		return "", fmt.Errorf("no default gateway: %w", err)
	}
	url := fmt.Sprintf("http://%s:5100/api/obligations/blockstore/state", gw)

	client := &http.Client{Timeout: 5 * time.Second}
	for i := 0; i < 24; i++ {
		resp, err := client.Get(url)
		if err == nil && resp.StatusCode == 200 {
			var state struct {
				AuthToken string `json:"authToken"`
			}
			if err := json.NewDecoder(resp.Body).Decode(&state); err == nil {
				resp.Body.Close()
				if state.AuthToken != "" {
					return state.AuthToken, nil
				}
			}
			resp.Body.Close()
		}
		time.Sleep(5 * time.Second)
	}
	return "", fmt.Errorf("auth token not available after 2 minutes")
}

func envStr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func splitPeers(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ═══════════════════════════════════════════════════════════════════
// BlockNode — main node state
// ═══════════════════════════════════════════════════════════════════

type BlockNode struct {
	cfg            Config
	host           host.Host
	dht            *dht.IpfsDHT
	pubsub         *pubsub.PubSub
	newBlocksTopic *pubsub.Topic
	bstore         blockstore.Blockstore
	bsExch         *bitswap.Bitswap

	key [32]byte // place on the hash ring, see placement.go

	// deleteMu: held for writing while blocks are chosen and deleted, for reading while
	// one is stored and noted as needed. Otherwise a block could be deleted because an
	// old version is outdated, just when a new version starts to use it.
	deleteMu sync.RWMutex

	// Blocks on disk
	accessMu    sync.Mutex
	accessTimes map[string]time.Time
	blockSizes  map[string]int64
	used        int64 // sum of blockSizes

	owners   *ownerIndex
	hostedMu sync.Mutex
	hosted   map[string]*hostedVM // VMs on this node

	guests    *guestList
	storeHTTP *http.Client // talks to other stores, see peers.go

	storesMu sync.Mutex
	stores   map[string]store // other block stores, by peer id

	fetches      *fetchQueue
	syncRequests chan struct{}

	// Manifest registry
	manifestsMu sync.RWMutex
	manifests   map[string]*ResourceManifest

	// Counters
	mu              sync.RWMutex
	bitswapReceived uint64

	// Diagnostics
	diagLog   *DiagLog
	diag      DiagCounters
	startTime time.Time
}

func cidShort(s string) string {
	if len(s) <= 12 {
		return s
	}
	return s[:12]
}

// ═══════════════════════════════════════════════════════════════════
// main
// ═══════════════════════════════════════════════════════════════════

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	log.Println("DeCloud Block Store Node starting...")

	cfg := parseConfig()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var vm *mesh.VM
	if cfg.Standalone {
		var err error
		if vm, err = newStandalone(ctx, &cfg); err != nil {
			log.Fatalf("Setup failed: %v", err)
		}
	} else {
		// Resolve storage quota: NodeAgent obligation state → default 10 GB.
		quota, err := fetchStorageQuotaFromNodeAgent()
		if err != nil {
			log.Printf("NodeAgent storage quota unavailable: %v", err)
		}
		cfg.StorageBytes = quota
		// Resolve auth token from NodeAgent obligation state.
		// Intentionally not injected as an env var label — fetched at runtime like the storage quota.
		// Without it nobody could be let in; systemd starts the program again.
		cfg.AuthToken, err = fetchAuthTokenFromNodeAgent()
		if err != nil {
			log.Fatalf("NodeAgent auth token unavailable: %v", err)
		}
	}
	if cfg.StorageBytes <= 0 {
		cfg.StorageBytes = 10 * 1024 * 1024 * 1024
		log.Printf("Storage quota defaulting to 10 GB")
	}

	log.Printf("Config: listenPort=%d apiPort=%d storageBytes=%d nodeID=%s vmID=%s",
		cfg.ListenPort, cfg.APIPort, cfg.StorageBytes, cfg.NodeID, cfg.VMID)

	// Before the libp2p host, which waits for the tunnel. Both channels are nil unless
	// standalone: a nil channel is never ready.
	var tunnelTried, restart <-chan string
	if vm != nil {
		tunnelTried, restart = keepTunnel(ctx, vm)
	}

	node, err := setup(ctx, cfg)
	if err != nil {
		log.Fatalf("Setup failed: %v", err)
	}
	defer node.host.Close()

	if err := node.start(ctx); err != nil {
		log.Fatalf("Start failed: %v", err)
	}

	for _, addr := range node.host.Addrs() {
		log.Printf("Listening: %s/p2p/%s", addr, node.host.ID())
	}
	log.Printf("Block store node ready — peer ID: %s", node.host.ID())
	if vm != nil {
		go mesh.ServeDashboard(newDashboard(cfg, node.api()))
		go func() {
			<-tunnelTried
			node.joinLoop(ctx, vm)
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	select {
	case <-sigCh:
	case reason := <-restart:
		log.Printf("Restarting: %s", reason)
	}

	log.Println("Shutting down block store node...")
	cancel()
	time.Sleep(500 * time.Millisecond)
}

func (n *BlockNode) start(ctx context.Context) error {
	if err := n.loadBlockSizes(ctx); err != nil {
		return fmt.Errorf("read the blocks on disk: %w", err)
	}
	n.loadExistingManifests(ctx)
	go n.guests.keepFresh(ctx, n.host)
	if err := n.serveStores(ctx); err != nil {
		return fmt.Errorf("serve other stores: %w", err)
	}
	n.connectBootstrapPeers(ctx)
	go n.reannounceExistingBlocks(ctx)

	if err := n.startGossipSubSubscription(ctx); err != nil {
		log.Printf("Warning: GossipSub subscription failed: %v", err)
	}
	if err := n.startPresence(ctx); err != nil {
		return fmt.Errorf("join the presence topic: %w", err)
	}
	go n.startVmDeletedSubscription(ctx)
	go n.runSync(ctx)
	n.startHTTPServer(ctx)
	for i := 0; i < GossipSubFetchWorkers; i++ {
		go n.runFetchWorker(ctx)
	}
	return nil
}

// ═══════════════════════════════════════════════════════════════════
// Setup
// ═══════════════════════════════════════════════════════════════════

func setup(ctx context.Context, cfg Config) (*BlockNode, error) {
	for _, sub := range []string{"", BlocksSubdir, DagsSubdir, OwnersSubdir} {
		if err := os.MkdirAll(filepath.Join(cfg.StorageDir, sub), 0755); err != nil {
			return nil, fmt.Errorf("create dir %s: %w", sub, err)
		}
	}

	cfg.StorageBytes = usableBytes(cfg.StorageBytes, cfg.StorageDir)
	log.Printf("Usable storage: %d bytes", cfg.StorageBytes)

	priv, err := loadIdentity(cfg)
	if err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}

	blocksDir := filepath.Join(cfg.StorageDir, BlocksSubdir)
	shardFn, err := flatfs.ParseShardFunc("/repo/flatfs/shard/v1/next-to-last/2")
	if err != nil {
		return nil, fmt.Errorf("shard func: %w", err)
	}
	// true: a block is on the disk before it is confirmed. The node agent never sends a
	// confirmed block again, so one lost in a sudden stop would be missing for good.
	fds, err := flatfs.CreateOrOpen(blocksDir, shardFn, true)
	if err != nil {
		return nil, fmt.Errorf("open flatfs: %w", err)
	}
	// blockstore.NewBlockstore prepends "/blocks/" to all CID keys.
	// FlatFS only supports single-segment keys and rejects path-style keys.
	// Mount flatfs at "/blocks" so the prefix is stripped before reaching flatfs,
	// giving it single-segment keys like "/CIQB23..." it can handle.
	mds := mount.New([]mount.Mount{
		{
			Prefix:    datastore.NewKey("/blocks"),
			Datastore: fds,
		},
	})
	bs := blockstore.NewIdStore(blockstore.NewBlockstore(mds))

	// Wait up to 30s for the WG mesh interface to be assigned the advertise IP.
	if cfg.AdvertiseIP != "" {
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			if isIPOnAnyInterface(cfg.AdvertiseIP) {
				log.Printf("WG mesh interface ready — advertise IP %s is up", cfg.AdvertiseIP)
				break
			}
			log.Printf("Waiting for WG mesh interface (%s)...", cfg.AdvertiseIP)
			time.Sleep(2 * time.Second)
		}
		if !isIPOnAnyInterface(cfg.AdvertiseIP) {
			log.Printf("Warning: advertise IP %s not found on any interface after 30s", cfg.AdvertiseIP)
		}
	}

	guests := newGuestList(cfg)
	resources, err := roomForGuests()
	if err != nil {
		return nil, fmt.Errorf("libp2p limits: %w", err)
	}
	listenAddr := fmt.Sprintf("/ip4/0.0.0.0/tcp/%d", cfg.ListenPort)
	opts := []libp2p.Option{
		libp2p.ListenAddrStrings(listenAddr),
		libp2p.Identity(priv),
		libp2p.ConnectionGater(guests),
		libp2p.ResourceManager(resources),
	}

	if cfg.AdvertiseIP != "" {
		extAddr := fmt.Sprintf("/ip4/%s/tcp/%d", cfg.AdvertiseIP, cfg.ListenPort)
		extMA, maErr := multiaddr.NewMultiaddr(extAddr)
		if maErr == nil {
			opts = append(opts, libp2p.AddrsFactory(func(_ []multiaddr.Multiaddr) []multiaddr.Multiaddr {
				return []multiaddr.Multiaddr{extMA}
			}))
		}
	}

	h, err := libp2p.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("create libp2p host: %w", err)
	}

	log.Printf("libp2p peer ID: %s", h.ID())

	if err := os.WriteFile(filepath.Join(cfg.StorageDir, PeerIDFile),
		[]byte(h.ID().String()), 0644); err != nil {
		log.Printf("Warning: could not write peer-id file: %v", err)
	}

	kadDHT, err := dht.New(h,
		dht.Mode(dht.ModeClient),
		dht.ProtocolPrefix("/decloud"),
	)
	if err != nil {
		return nil, fmt.Errorf("create DHT: %w", err)
	}
	if err := kadDHT.Bootstrap(ctx); err != nil {
		log.Printf("Warning: DHT bootstrap: %v", err)
	}

	bsNet := bsnet.NewFromIpfsHost(h)
	bsExch := bitswap.New(ctx, bsNet, kadDHT, bs)

	ps, err := pubsub.NewGossipSub(ctx, h, pubsub.WithDefaultValidator(guests.validGossip, pubsub.WithValidatorInline(true)))
	if err != nil {
		return nil, fmt.Errorf("create pubsub: %w", err)
	}

	return &BlockNode{
		cfg:          cfg,
		host:         h,
		dht:          kadDHT,
		pubsub:       ps,
		bstore:       bs,
		bsExch:       bsExch,
		accessTimes:  make(map[string]time.Time),
		blockSizes:   make(map[string]int64),
		manifests:    make(map[string]*ResourceManifest),
		key:          storeKey(h.ID().String()),
		owners:       loadOwnerIndex(filepath.Join(cfg.StorageDir, OwnersSubdir)),
		hosted:       loadHosted(filepath.Join(cfg.StorageDir, OwnersSubdir)),
		stores:       make(map[string]store),
		guests:       guests,
		storeHTTP:    storeClient(h),
		fetches:      newFetchQueue(),
		syncRequests: make(chan struct{}, 1),
		diagLog:      newDiagLog(diagLogCap),
		startTime:    time.Now(),
	}, nil
}

// ═══════════════════════════════════════════════════════════════════
// Identity
// ═══════════════════════════════════════════════════════════════════

// loadIdentity loads the Ed25519 peer identity from disk.
//
// The identity file is written by cloud-init at first boot from the NodeAgent
// obligation state's ed25519PrivateKeyBase64 field. If the file is absent,
// malformed, or wrong size, the binary fails fast — there is no fallback,
// no self-creation, no HTTP fetch. cloud-init owns the file lifecycle.
//
// File format: raw 32-byte Ed25519 seed.
//
//	cloud-init writes:  echo "$STATE" | jq -r '.ed25519PrivateKeyBase64' | base64 -d
//	binary expects:     stded25519.SeedSize (32) bytes
//
// This binary expands the seed to the full 64-byte private key via
// stded25519.NewKeyFromSeed before passing it to libp2p, which expects the
// expanded form (matching the format produced by the obligation state's
// HTTP path in earlier versions of this binary).
//
// See P0.9 in UNIFIED_CLOUDINIT_PIPELINE_IMPLEMENTATION_PLAN.md for the
// rationale (one identity-fetch path across all roles, no fallback paths,
// no silent identity divergence on transient failures).
//
// A standalone program got the seed from the node agent itself (cfg.Seed).
func loadIdentity(cfg Config) (crypto.PrivKey, error) {
	seed, source := cfg.Seed, "the node agent"
	if seed == nil {
		source = filepath.Join(cfg.StorageDir, IdentityKeyFile)
		var err error
		if seed, err = os.ReadFile(source); err != nil {
			return nil, fmt.Errorf("read identity: %w", err)
		}
	}
	if len(seed) != stded25519.SeedSize {
		return nil, fmt.Errorf("identity from %s: expected %d-byte seed, got %d bytes",
			source, stded25519.SeedSize, len(seed))
	}
	priv, err := crypto.UnmarshalEd25519PrivateKey(stded25519.NewKeyFromSeed(seed))
	if err != nil {
		return nil, fmt.Errorf("unmarshal Ed25519 key from %s: %w", source, err)
	}
	log.Printf("Loaded BlockStore identity from %s", source)
	return priv, nil
}

// defaultGateway returns the IPv4 address of the default route's next hop.
// Reads /proc/net/route directly (no shell-out). Used by runtime queries to
// the NodeAgent obligation state endpoint (storage quota, auth token).
//
// NOTE: identity loading no longer uses this — see loadIdentity above.
// cloud-init writes the identity file before the binary starts.
func defaultGateway() (string, error) {
	f, err := os.Open("/proc/net/route")
	if err != nil {
		return "", err
	}
	defer f.Close()
	scanner := bufio.NewScanner(f)
	scanner.Scan()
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

// isIPOnAnyInterface checks if ip is assigned to any local network interface.
func isIPOnAnyInterface(ip string) bool {
	ifaces, err := net.Interfaces()
	if err != nil {
		return false
	}
	for _, iface := range ifaces {
		addrs, _ := iface.Addrs()
		for _, addr := range addrs {
			var ifIP net.IP
			switch v := addr.(type) {
			case *net.IPNet:
				ifIP = v.IP
			case *net.IPAddr:
				ifIP = v.IP
			}
			if ifIP != nil && ifIP.String() == ip {
				return true
			}
		}
	}
	return false
}

// ═══════════════════════════════════════════════════════════════════
// Bootstrap peers
// ═══════════════════════════════════════════════════════════════════

// readExpectedPeers reads the expected peer count written by bootstrap-poll.sh or joinLoop.
// Returns -1 (unknown) if the file is missing, unreadable, or stale.
func readExpectedPeers(dir string) int {
	path := filepath.Join(dir, expectedPeersFile)
	info, err := os.Stat(path)
	if err != nil {
		return -1
	}
	if time.Since(info.ModTime()).Seconds() > expectedPeersFreshSec {
		return -1
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return -1
	}
	s := strings.TrimSpace(string(data))
	n, err := strconv.Atoi(s)
	if err != nil {
		return -1
	}
	return n
}

func (n *BlockNode) connectBootstrapPeers(ctx context.Context) {
	if len(n.cfg.BootstrapPeers) == 0 {
		log.Println("No bootstrap peers configured — running as genesis node")
		return
	}
	log.Printf("Connecting to %d bootstrap peer(s)...", len(n.cfg.BootstrapPeers))
	n.connectPeers(ctx, n.cfg.BootstrapPeers)
}

type connectResult struct {
	Addr  string `json:"addr"`
	OK    bool   `json:"ok"`
	Error string `json:"error,omitempty"`
}

// connectPeers connects to those of the peers that aren't connected yet.
func (n *BlockNode) connectPeers(ctx context.Context, addrs []string) (results []connectResult, connected int) {
	results = make([]connectResult, 0, len(addrs))
	for _, addr := range addrs {
		result := connectResult{Addr: addr}
		if err := n.connectPeer(ctx, addr); err != nil {
			log.Printf("Connect to %s: %v", addr, err)
			result.Error = err.Error()
		} else {
			result.OK = true
			connected++
		}
		results = append(results, result)
	}
	return results, connected
}

func (n *BlockNode) connectPeer(ctx context.Context, addr string) error {
	info, err := peer.AddrInfoFromString(addr)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return n.host.Connect(ctx, *info)
}

// ═══════════════════════════════════════════════════════════════════
// GossipSub — new-blocks subscription
// ═══════════════════════════════════════════════════════════════════

type NewBlockAnnouncement struct {
	CID             string `json:"cid"`
	Size            int64  `json:"size"`
	SourceNodeID    string `json:"sourceNodeId"`
	SourcePeerID    string `json:"sourcePeerId"`
	VMId            string `json:"vmId,omitempty"`            // owner VM — set by publisher, used by receiver to build owner index
	ManifestVersion int    `json:"manifestVersion,omitempty"` // lazysync version at publish time — receivers
	// drop announcements where their local version
	// already equals or exceeds this value, avoiding
	// redundant pulls of blocks from stale cycles
	// ReplicationFactor lets receivers persist the RF policy locally on first pull
	// (owners/{vmId}.meta), so they can later participate in RF-aware self-healing
	// (Phase B+) without round-tripping to the orchestrator. 0 = unset (publisher
	// has no meta file yet, or pre-Phase-A peer). Omitted from JSON when zero.
	ReplicationFactor int `json:"replicationFactor,omitempty"`
}

func (n *BlockNode) startGossipSubSubscription(ctx context.Context) error {
	topic, err := n.pubsub.Join(GossipSubTopic)
	if err == nil {
		n.newBlocksTopic = topic
	}
	if err != nil {
		return fmt.Errorf("join gossipsub topic: %w", err)
	}
	sub, err := topic.Subscribe()
	if err != nil {
		return fmt.Errorf("subscribe to topic: %w", err)
	}
	go func() {
		log.Printf("Subscribed to GossipSub topic: %s", GossipSubTopic)
		for {
			msg, err := sub.Next(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("GossipSub receive error: %v", err)
				continue
			}
			if msg.ReceivedFrom == n.host.ID() {
				continue
			}
			var ann NewBlockAnnouncement
			if err := json.Unmarshal(msg.Data, &ann); err != nil {
				continue
			}

			// Track receive in diagnostics
			n.mu.Lock()
			n.diag.GossipSubReceived++
			n.diag.LastGossipSubRxAt = time.Now()
			n.mu.Unlock()
			n.diagLog.Add("gossipsub_receive", map[string]interface{}{
				"cid":    cidShort(ann.CID),
				"size":   ann.Size,
				"source": cidShort(ann.SourceNodeID),
			})

			n.handleNewBlockAnnouncement(ann)
		}
	}()
	return nil
}

// ═══════════════════════════════════════════════════════════════════
// GossipSub — publisher
// ═══════════════════════════════════════════════════════════════════

func (n *BlockNode) publishNewBlock(c cid.Cid, size int64, ownerVMId string, manifestVersion int) {
	topic := n.newBlocksTopic
	if topic == nil {
		return
	}
	// Look up RF from the local meta file. If absent (ephemeral, pre-Phase-A,
	// or the publisher's daemon hasn't sent the first manifest yet) the field
	// stays zero and `omitempty` drops it from the wire — backwards compatible.
	var rf int
	if meta, ok := n.loadOwnerMeta(ownerVMId); ok {
		rf = meta.ReplicationFactor
	}
	ann := NewBlockAnnouncement{
		CID:               c.String(),
		Size:              size,
		SourceNodeID:      n.cfg.NodeID,
		SourcePeerID:      n.host.ID().String(),
		VMId:              ownerVMId,
		ManifestVersion:   manifestVersion,
		ReplicationFactor: rf,
	}
	data, err := json.Marshal(ann)
	if err != nil {
		return
	}
	pubCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pubErr := topic.Publish(pubCtx, data)
	n.mu.Lock()
	n.diag.GossipSubPublished++
	n.diag.LastGossipSubTxAt = time.Now()
	n.mu.Unlock()
	if pubErr != nil {
		n.diagLog.Add("gossipsub_publish_fail", map[string]interface{}{
			"cid":   cidShort(c.String()),
			"error": pubErr.Error(),
		})
	} else {
		n.diagLog.Add("gossipsub_publish", map[string]interface{}{
			"cid":  cidShort(c.String()),
			"size": size,
		})
	}
}

// ═══════════════════════════════════════════════════════════════════
// VM-deleted GossipSub subscription
// ═══════════════════════════════════════════════════════════════════

type VmDeletedEvent struct {
	VmId      string `json:"vmId"`
	NodeId    string `json:"nodeId"`
	Timestamp string `json:"timestamp"`
	Signature string `json:"signature"`
}

func (n *BlockNode) startVmDeletedSubscription(ctx context.Context) {
	topic, err := n.pubsub.Join(GossipSubVmDelTopic)
	if err != nil {
		log.Printf("vm-deleted: failed to join topic: %v", err)
		return
	}
	sub, err := topic.Subscribe()
	if err != nil {
		log.Printf("vm-deleted: failed to subscribe: %v", err)
		return
	}
	log.Printf("Subscribed to GossipSub topic: %s", GossipSubVmDelTopic)

	for {
		msg, err := sub.Next(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("vm-deleted: receive error: %v", err)
			continue
		}
		if msg.ReceivedFrom == n.host.ID() {
			continue
		}
		var evt VmDeletedEvent
		if err := json.Unmarshal(msg.Data, &evt); err != nil {
			log.Printf("vm-deleted: invalid payload: %v", err)
			continue
		}
		if err := n.verifyVmDeletedEvent(evt); err != nil {
			log.Printf("vm-deleted: rejected event for VM %s: %v", evt.VmId, err)
			continue
		}
		go n.deleteOwnerBlocks(ctx, evt.VmId)
	}
}

func (n *BlockNode) verifyVmDeletedEvent(evt VmDeletedEvent) error {
	if evt.VmId == "" || evt.NodeId == "" || evt.Timestamp == "" || evt.Signature == "" {
		return fmt.Errorf("missing required fields")
	}
	ts, err := time.Parse(time.RFC3339, evt.Timestamp)
	if err != nil {
		return fmt.Errorf("invalid timestamp: %w", err)
	}
	diff := time.Since(ts)
	if diff < 0 {
		diff = -diff
	}
	if diff > 5*time.Minute {
		return fmt.Errorf("timestamp too old or too far in future: %v", diff)
	}
	if n.cfg.AuthToken == "" {
		return fmt.Errorf("no auth token configured — cannot verify event")
	}
	message := fmt.Sprintf("%s:%s:%s", evt.VmId, evt.NodeId, evt.Timestamp)
	mac := hmac.New(sha256.New, []byte(n.cfg.AuthToken))
	mac.Write([]byte(message))
	expected := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(evt.Signature), []byte(expected)) {
		return fmt.Errorf("invalid signature")
	}
	return nil
}

// ═══════════════════════════════════════════════════════════════════
// Announcing blocks to the DHT
// ═══════════════════════════════════════════════════════════════════

// liveAnnounceSem bounds concurrent write-path Provide calls. A full-overlay seed
// pushes hundreds of blocks near-simultaneously; an unbounded Provide goroutine per
// block saturates the kad-dht query layer so every walk exhausts its deadline (the
// "context deadline exceeded" announce storm). Overflow is NOT lost — the periodic
// reannounce republishes any block whose live announce slot was unavailable.
var liveAnnounceSem = make(chan struct{}, 8)

// announceToDHT announces a block now if there is a free slot. Otherwise reannouncePass
// does it, instead of a storm of announcements that all run into their deadlines.
func (n *BlockNode) announceToDHT(c cid.Cid) {
	select {
	case liveAnnounceSem <- struct{}{}:
		go func(c cid.Cid) {
			defer func() { <-liveAnnounceSem }()
			announceCtx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			announceErr := n.dhtProvide(announceCtx, c)
			n.mu.Lock()
			if announceErr != nil {
				n.diag.DHTAnnounceFail++
				n.diagLog.Add("dht_announce_fail", map[string]interface{}{
					"cid":   cidShort(c.String()),
					"error": announceErr.Error(),
					"role":  "provide",
				})
			} else {
				n.diag.DHTAnnounceSuccess++
				n.diag.LastAnnounceAt = time.Now()
				n.diagLog.Add("dht_announce", map[string]interface{}{
					"cid":  cidShort(c.String()),
					"role": "provide",
				})
			}
			n.mu.Unlock()
		}(c)
	default:
		n.diagLog.Add("dht_announce_deferred", map[string]interface{}{
			"cid":  cidShort(c.String()),
			"role": "provide",
		})
	}
}

// dhtProvide announces CID c to the DHT with retry backoff.
// Retries handle the race between blockstore and DHT VM startup after
// a NodeAgent restart — the DHT routing table may be empty for the
// first few minutes if the DHT VM boots after the blockstore.
// Max wall time: 3 attempts × 15s timeout + 10s + 20s backoff = ~75s.
func (n *BlockNode) dhtProvide(ctx context.Context, c cid.Cid) error {
	const maxAttempts = 3
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(time.Duration(attempt) * 10 * time.Second):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		announceCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		lastErr = n.dht.Provide(announceCtx, c, true)
		cancel()
		if lastErr == nil {
			return nil
		}
	}
	return lastErr
}

// ═══════════════════════════════════════════════════════════════════
// Storage stats
// ═══════════════════════════════════════════════════════════════════

func (n *BlockNode) blockCount(ctx context.Context) (int, error) {
	ch, err := n.bstore.AllKeysChan(ctx)
	if err != nil {
		return 0, err
	}
	count := 0
	for range ch {
		count++
	}
	return count, nil
}

// ═══════════════════════════════════════════════════════════════════
// Reannounce existing blocks on startup
// ═══════════════════════════════════════════════════════════════════

// reannounceExistingBlocks re-publishes DHT provider records for all locally
// stored blocks after startup. Called after connectBootstrapPeers so the
// routing table has time to populate before Provide() calls are issued.
// Handles: binary restart, DHT VM redeployment, 24h record expiry.
func (n *BlockNode) reannounceExistingBlocks(ctx context.Context) {
	// Warmup so the Kademlia routing table is populated before the first pass.
	select {
	case <-time.After(15 * time.Second):
	case <-ctx.Done():
		return
	}

	// Periodic healer. Republishes provider records that (a) lost their live
	// write-path announce to a seed-burst deferral, (b) failed dhtProvide's retries,
	// (c) expired (~24h DHT record TTL), or (d) were never seen by a peer that
	// rejoined after the original broadcast. One pass now, then every interval.
	const ReannounceInterval = 10 * time.Minute
	ticker := time.NewTicker(ReannounceInterval)
	defer ticker.Stop()

	for {
		n.reannouncePass(ctx)
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// reannouncePass republishes DHT provider records for every locally stored block,
// using a bounded worker pool so a full walk never becomes a Provide storm.
func (n *BlockNode) reannouncePass(ctx context.Context) {
	ch, err := n.bstore.AllKeysChan(ctx)
	if err != nil {
		log.Printf("reannounce: failed to list blocks: %v", err)
		return
	}

	queue := make(chan cid.Cid, GossipSubFetchWorkers)
	var wg sync.WaitGroup
	for i := 0; i < ReannounceWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for c := range queue {
				_ = n.dhtProvide(ctx, c)
			}
		}()
	}
	count := 0
	for c := range ch {
		if ctx.Err() != nil {
			break
		}
		queue <- c
		count++
	}
	close(queue)
	wg.Wait()
	log.Printf("reannounce: complete — %d blocks re-announced to DHT", count)

	n.mu.Lock()
	n.diag.ReannounceCount++
	n.diag.LastReannounceAt = time.Now()
	n.mu.Unlock()
	n.diagLog.Add("reannounce_complete", map[string]interface{}{
		"blocks": count,
	})
}

// ═══════════════════════════════════════════════════════════════════
// Manifest registry
// ═══════════════════════════════════════════════════════════════════

func (n *BlockNode) loadExistingManifests(ctx context.Context) {
	dagsDir := filepath.Join(n.cfg.StorageDir, DagsSubdir)
	entries, err := os.ReadDir(dagsDir)
	if err != nil {
		return
	}
	count := 0
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dagsDir, e.Name()))
		if err != nil {
			continue
		}
		var m ResourceManifest
		if err := json.Unmarshal(data, &m); err != nil {
			continue
		}
		n.manifests[m.RootCid] = &m
		count++
	}
	if count > 0 {
		log.Printf("Loaded %d manifests from disk", count)
	}
}

func (n *BlockNode) saveManifest(m *ResourceManifest) error {
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(n.cfg.StorageDir, DagsSubdir, m.RootCid+".json")
	return os.WriteFile(path, data, 0644)
}

// getSystemDiagnostics reads memory pressure and OOM kill count from /proc.
// Included in the /health response so the VmReadinessMonitor captures it
// in LastSuccessBody — when the VM dies, the pre-crash memory state is
// preserved in the deleted VmRecord's ServicesJson.
func getSystemDiagnostics() map[string]interface{} {
	diag := map[string]interface{}{}

	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			switch {
			case strings.HasPrefix(line, "MemTotal:"):
				diag["memTotalKB"] = parseMemInfoValue(line)
			case strings.HasPrefix(line, "MemAvailable:"):
				diag["memAvailableKB"] = parseMemInfoValue(line)
			}
		}
	}

	if data, err := os.ReadFile("/proc/vmstat"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "oom_kill ") {
				var count int64
				fmt.Sscanf(line, "oom_kill %d", &count)
				diag["oomKills"] = count
			}
		}
	}

	return diag
}

func parseMemInfoValue(line string) int64 {
	fields := strings.Fields(line)
	if len(fields) >= 2 {
		val, _ := strconv.ParseInt(fields[1], 10, 64)
		return val
	}
	return 0
}

// ═══════════════════════════════════════════════════════════════════
// HTTP API
// ═══════════════════════════════════════════════════════════════════

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler:      handler,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 60 * time.Second,
		IdleTimeout:  120 * time.Second,
	}
}

// api has no access rules of its own: guard and the dashboard decide who gets here.
func (n *BlockNode) api() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/version", n.handleVersion)
	mux.HandleFunc("/health", n.handleHealth)
	mux.HandleFunc("/health/mesh", n.handleHealthMesh)
	mux.HandleFunc("/blocks/has", n.handleBlocksHas)
	mux.HandleFunc("/blocks/", n.handleBlock)
	mux.HandleFunc("/blocks", n.handleBlocks)
	mux.HandleFunc("/stats", n.handleStats)
	mux.HandleFunc("/gc", n.handleGC)
	mux.HandleFunc("/connect", n.handleConnect)
	mux.HandleFunc("/manifests/", n.handleManifestByID)
	mux.HandleFunc("/manifests", n.handleManifests)
	mux.HandleFunc("/owners", n.handleOwnerList)
	mux.HandleFunc("/owners/", n.handleOwnerOps)
	mux.HandleFunc("/diagnostics", n.handleDiagnostics)
	mux.HandleFunc("/confirmed/", n.handleConfirmed)
	return mux
}

func (n *BlockNode) startHTTPServer(ctx context.Context) {
	// Bind to all interfaces so the NodeAgent host can reach the API
	// via the virbr0 bridge (192.168.122.x). Customer VMs and the private
	// network reach it too: guard decides who may do what.
	addr := fmt.Sprintf("0.0.0.0:%d", n.cfg.APIPort)
	srv := newHTTPServer(n.guard(n.api()))
	srv.Addr = addr
	go func() {
		log.Printf("HTTP API listening on %s", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	// Self-watchdog: if the HTTP server stops responding, exit so
	// systemd restarts the process — faster than waiting for the
	// node agent to delete and redeploy the entire VM.
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		time.Sleep(10 * time.Second)
		for {
			time.Sleep(30 * time.Second)
			resp, err := client.Get("http://" + addr + "/health")
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				log.Printf("WATCHDOG: self-health-check failed: %v — exiting", err)
				os.Exit(1)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				log.Printf("WATCHDOG: self-health-check returned %d — exiting", resp.StatusCode)
				os.Exit(1)
			}
		}
	}()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()
}

// ── GET /version ──────────────────────────────────────────────────────────────
func (n *BlockNode) handleVersion(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"version": Version})
}

// ── GET /health ──────────────────────────────────────────────────────────────
func (n *BlockNode) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	usedBytes := n.usedBytes()
	count, _ := n.blockCount(ctx)
	bsStat, _ := n.bsExch.Stat()
	n.mu.RLock()
	recv := n.bitswapReceived
	n.mu.RUnlock()
	sent := bsStat.BlocksSent

	peerID := n.host.ID().String()
	if data, err := os.ReadFile(filepath.Join(n.cfg.StorageDir, PeerIDFile)); err == nil {
		peerID = strings.TrimSpace(string(data))
	}

	n.manifestsMu.RLock()
	manifestCount := len(n.manifests)
	n.manifestsMu.RUnlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"status":          "ok",
		"peerId":          peerID,
		"connectedPeers":  len(n.host.Network().Peers()),
		"capacityBytes":   n.cfg.StorageBytes,
		"usedBytes":       usedBytes,
		"usagePercent":    float64(usedBytes) / float64(n.cfg.StorageBytes) * 100,
		"blockCount":      count,
		"manifestCount":   manifestCount,
		"bitswapSent":     sent,
		"bitswapReceived": recv,
		"nodeId":          n.cfg.NodeID,
		"vmId":            n.cfg.VMID,
		"system":          getSystemDiagnostics(),
	})
}

// ── GET /health/mesh ────────────────────────────────────────────────────────
// Mesh connectivity health for the reconciliation matrix.
// 200 = healthy (has peers or isolation is expected). 503 = unhealthy.
func (n *BlockNode) handleHealthMesh(w http.ResponseWriter, r *http.Request) {
	uptime := time.Since(n.startTime)
	peers := len(n.host.Network().Peers())

	meshMinPeers := defaultMeshMinPeers
	if v := os.Getenv("BS_MESH_MIN_PEERS"); v != "" {
		if parsed, err := strconv.Atoi(v); err == nil && parsed >= 0 {
			meshMinPeers = parsed
		}
	}

	expectedPeers := readExpectedPeers(n.cfg.StorageDir)

	healthy := false
	reason := ""

	switch {
	case uptime.Seconds() < coldStartGraceSec:
		healthy = true
		reason = "cold-start grace period"

	case expectedPeers == 0:
		healthy = true
		reason = "no remote peers expected (single-node network)"

	case expectedPeers == -1 && peers <= 1:
		// Unknown expectation and only the local DHT sibling (or nobody).
		// Don't punish — bootstrap-poll may still be initialising.
		healthy = true
		reason = "orchestrator peer expectation unknown — grace"

	case peers >= meshMinPeers:
		healthy = true
		reason = "connected"

	default:
		reason = fmt.Sprintf("connectedPeers=%d (need >=%d)", peers, meshMinPeers)
	}

	resp := map[string]any{
		"healthy":        healthy,
		"connectedPeers": peers,
		"expectedPeers":  expectedPeers,
		"reason":         reason,
	}

	w.Header().Set("Content-Type", "application/json")
	if healthy {
		w.WriteHeader(http.StatusOK)
	} else {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(resp)
}

// ── GET|DELETE /blocks/{cid} ─────────────────────────────────────────────────
func (n *BlockNode) handleBlock(w http.ResponseWriter, r *http.Request) {
	cidStr := strings.TrimPrefix(r.URL.Path, "/blocks/")
	if cidStr == "" {
		http.Error(w, "missing CID", http.StatusBadRequest)
		return
	}
	c, err := cid.Decode(cidStr)
	if err != nil {
		http.Error(w, "invalid CID", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		n.getBlock(w, r, c, r.URL.Query().Get("owner"), false)
	case http.MethodDelete:
		n.deleteBlock(w, r, c)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// ── POST /blocks/has ─────────────────────────────────────────────────────────
// Accepts {"cids":[...]} and returns {"present":[...]} — the subset locally
// stored. Used by the orchestrator's migration pre-flight to verify raw block
// presence independently of ownership metadata, so a target node that received
// blocks via reconstruction (GET /blocks/{cid}?owner=) or any other path is
// correctly detected as holding the data.
func (n *BlockNode) handleBlocksHas(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		CIDs []string `json:"cids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	ctx := r.Context()
	present := make([]string, 0, len(req.CIDs))
	for _, cidStr := range req.CIDs {
		c, err := cid.Decode(cidStr)
		if err != nil {
			continue
		}
		if has, _ := n.bstore.Has(ctx, c); has {
			present = append(present, cidStr)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"present": present})
}

func (n *BlockNode) deleteBlock(w http.ResponseWriter, r *http.Request, c cid.Cid) {
	ctx := r.Context()
	if err := n.bstore.DeleteBlock(ctx, c); err != nil {
		http.Error(w, "delete failed", http.StatusInternalServerError)
		return
	}
	n.forgetBlock(c.String())
	w.WriteHeader(http.StatusNoContent)
}

// ── POST /blocks ─────────────────────────────────────────────────────────────
func (n *BlockNode) handleBlocks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	ctx := r.Context()
	if n.usedPercent() >= GCHardLimit {
		http.Error(w, "storage full", http.StatusInsufficientStorage)
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, MaxBlockBytes))
	if err != nil {
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	mhash, err := multihash.Sum(data, multihash.SHA2_256, -1)
	if err != nil {
		http.Error(w, "hash error", http.StatusInternalServerError)
		return
	}
	c := cid.NewCidV1(cid.Raw, mhash)
	blk, err := blocks.NewBlockWithCid(data, c)
	if err != nil {
		http.Error(w, "block error", http.StatusInternalServerError)
		return
	}
	owner := r.URL.Query().Get("owner")
	manifestVersion, _ := strconv.Atoi(r.URL.Query().Get("manifestVersion")) // 0 if absent
	if err := n.keepBlock(ctx, blk, owner, manifestVersion); err != nil {
		log.Printf("bstore.Put error: %v", err)
		http.Error(w, fmt.Sprintf("store error: %v", err), http.StatusInternalServerError)
		return
	}
	n.announceToDHT(c)

	// Broadcast via GossipSub (with diagnostics tracking inside publishNewBlock)
	go n.publishNewBlock(c, int64(len(data)), owner, manifestVersion)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"cid": c.String()})
}

// ── GET /stats ───────────────────────────────────────────────────────────────
func (n *BlockNode) handleStats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	usedBytes := n.usedBytes()
	count, _ := n.blockCount(ctx)
	bsStat, _ := n.bsExch.Stat()
	n.mu.RLock()
	recv := n.bitswapReceived
	n.mu.RUnlock()
	sent := bsStat.BlocksSent
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"capacityBytes":   n.cfg.StorageBytes,
		"usedBytes":       usedBytes,
		"usagePercent":    float64(usedBytes) / float64(n.cfg.StorageBytes) * 100,
		"blockCount":      count,
		"connectedPeers":  len(n.host.Network().Peers()),
		"bitswapSent":     sent,
		"bitswapReceived": recv,
	})
}

// ── POST /gc ─────────────────────────────────────────────────────────────────
func (n *BlockNode) handleGC(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	freed := n.runGC(r.Context())
	usedBytes := n.usedBytes()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"freedBytes":     freed,
		"remainingBytes": usedBytes,
	})
}

// ── POST /connect ─────────────────────────────────────────────────────────────
func (n *BlockNode) handleConnect(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Peers []string `json:"peers"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}
	results, connected := n.connectPeers(r.Context(), req.Peers)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"results":   results,
		"connected": connected,
		"total":     len(req.Peers),
	})
}

// ── GET /manifests, POST /manifests ──────────────────────────────────────────
func (n *BlockNode) handleManifests(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch r.Method {
	case http.MethodGet:
		n.manifestsMu.RLock()
		list := make([]*ResourceManifest, 0, len(n.manifests))
		inManifests := make(map[string]bool) // keyed by resourceId (vmId)
		for _, m := range n.manifests {
			list = append(list, m)
			inManifests[m.ResourceID] = true
		}
		n.manifestsMu.RUnlock()

		// Synthesize manifests from owner index for VMs whose blocks were
		// pulled via bitswap (remote/receiver nodes). These nodes never
		// receive a POST /manifests call — they build their view locally
		// from the owner index written during bitswap pulls.
		for _, vmId := range n.owners.vmIds() {
			if inManifests[vmId] {
				continue // already have a richer manifest from POST /manifests
			}
			cids := n.owners.list(vmId)
			meta, _ := n.loadOwnerMeta(vmId)
			list = append(list, &ResourceManifest{
				ResourceType: ResourceTypeVMOverlay,
				ResourceID:   vmId,
				Version:      meta.ManifestVersion,
				TotalBytes:   int64(len(cids)) * BlockSizeBytes,
				ChunkCIDs:    cids[max(0, len(cids)-50):],
				RegisteredAt: meta.LastUpdated,
				UpdatedAt:    meta.LastUpdated,
			})
		}

		sort.Slice(list, func(i, j int) bool {
			return list[i].UpdatedAt.After(list[j].UpdatedAt)
		})

		json.NewEncoder(w).Encode(map[string]any{
			"manifests": list,
			"count":     len(list),
		})

	case http.MethodPost:
		var m ResourceManifest
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, "invalid JSON", http.StatusBadRequest)
			return
		}
		if m.RootCid == "" {
			http.Error(w, "rootCid required", http.StatusBadRequest)
			return
		}
		if m.ResourceType == "" {
			m.ResourceType = ResourceTypeUnknown
		}
		if m.ResourceType == ResourceTypeVMOverlay && m.ResourceID != "" && m.ReplicationFactor > 0 {
			n.saveOwnerMeta(m.ResourceID, ownerMetadata{ReplicationFactor: m.ReplicationFactor,
				ManifestVersion: m.Version, HostPeerID: n.host.ID().String()})
			if m.AllBlocks {
				n.setHosted(r.Context(), &m)
			} else {
				n.forgetHosted(m.ResourceID) // an earlier node agent was installed again
			}
		}
		m.ChunkCIDs = m.ChunkCIDs[max(0, len(m.ChunkCIDs)-50):] // for the dashboard

		now := time.Now().UTC()
		n.manifestsMu.Lock()
		if existing, ok := n.manifests[m.RootCid]; ok {
			m.RegisteredAt = existing.RegisteredAt
		} else {
			m.RegisteredAt = now
		}
		m.UpdatedAt = now
		n.manifests[m.RootCid] = &m

		// Evict older versions for the same resourceId — keep only the latest.
		// The map is keyed by rootCid so each lazysync cycle adds a new entry.
		// Without pruning this grows unboundedly (one entry per cycle, forever).
		if m.ResourceID != "" {
			for k, v := range n.manifests {
				if v.ResourceID == m.ResourceID && k != m.RootCid && v.Version < m.Version {
					delete(n.manifests, k)
					_ = os.Remove(filepath.Join(n.cfg.StorageDir, DagsSubdir, k+".json"))
				}
			}
		}
		n.manifestsMu.Unlock()

		if err := n.saveManifest(&m); err != nil {
			log.Printf("Warning: failed to persist manifest %s: %v", m.RootCid[:12], err)
		}

		json.NewEncoder(w).Encode(map[string]any{
			"success": true,
			"rootCid": m.RootCid,
			"version": m.Version,
		})

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

// ── GET /manifests/{rootCid} ─────────────────────────────────────────────────
func (n *BlockNode) handleManifestByID(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	rootCid := strings.TrimPrefix(r.URL.Path, "/manifests/")
	if rootCid == "" {
		http.Error(w, "rootCid required", http.StatusBadRequest)
		return
	}
	n.manifestsMu.RLock()
	m, ok := n.manifests[rootCid]
	n.manifestsMu.RUnlock()
	if !ok {
		http.Error(w, "manifest not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(m)
}

// ── GET /diagnostics ─────────────────────────────────────────────────────────
// Full diagnostic snapshot: event log + aggregate counters + peer details.
// Used by the dashboard's Export feature and for debugging replication issues.
func (n *BlockNode) handleDiagnostics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "GET only", http.StatusMethodNotAllowed)
		return
	}

	bsStat, _ := n.bsExch.Stat()
	n.mu.RLock()
	diag := n.diag // value copy — avoids holding lock during JSON encode
	recv := n.bitswapReceived
	n.mu.RUnlock()
	sent := bsStat.BlocksSent

	// GossipSub topics this node has joined
	topics := n.pubsub.GetTopics()

	// Peer details with addresses
	peers := n.host.Network().Peers()
	peerDetails := make([]map[string]interface{}, 0, len(peers))
	for _, p := range peers {
		addrs := n.host.Network().Peerstore().Addrs(p)
		addrStrs := make([]string, len(addrs))
		for i, a := range addrs {
			addrStrs[i] = a.String()
		}
		peerDetails = append(peerDetails, map[string]interface{}{
			"id":    p.String(),
			"addrs": addrStrs,
		})
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"timestamp":      time.Now().UTC().Format(time.RFC3339),
		"connectedPeers": len(peers),
		"gossipSub": map[string]interface{}{
			"topics":            topics,
			"messagesReceived":  diag.GossipSubReceived,
			"messagesPublished": diag.GossipSubPublished,
			"lastReceivedAt":    diag.LastGossipSubRxAt,
			"lastPublishedAt":   diag.LastGossipSubTxAt,
		},
		"dhtAnnounce": map[string]interface{}{
			"success":          diag.DHTAnnounceSuccess,
			"fail":             diag.DHTAnnounceFail,
			"lastAt":           diag.LastAnnounceAt,
			"reannounceCount":  diag.ReannounceCount,
			"lastReannounceAt": diag.LastReannounceAt,
		},
		"xor": map[string]interface{}{
			"accepted": diag.XORAccepted,
			"rejected": diag.XORRejected,
		},
		"bitswap": map[string]interface{}{
			"received": recv,
			"sent":     sent,
		},
		"gc": map[string]interface{}{
			"runCount":      diag.GCRunCount,
			"blocksEvicted": diag.GCBlocksEvicted,
			"bytesFreed":    diag.GCBytesFreed,
		},
		"peers":    peerDetails,
		"eventLog": n.diagLog.Snapshot(),
	})
}
