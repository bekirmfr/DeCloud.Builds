package main

import (
	"context"
	"embed"
	"encoding/base64"
	"fmt"
	"io/fs"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"decloud-mesh"
)

// Standalone mode runs a block store VM with this program alone: no Python, systemd timers
// or shell scripts. What the VM needs besides the store is in ../../mesh, which the DHT
// uses too.
//
// It is off unless DECLOUD_STANDALONE=1, so the same binary keeps working in the Debian VM,
// where the scripts still do these jobs.
const standaloneEnv = "DECLOUD_STANDALONE"

// Variables for the tests only.
var (
	joinRetry    = 30 * time.Second // while there is no other store, or blocks can't be announced
	joinInterval = 60 * time.Second // otherwise
)

// newStandalone waits for what the node agent keeps for this store and puts it in cfg.
func newStandalone(ctx context.Context, cfg *Config) (*mesh.VM, error) {
	vm, state, err := mesh.Start(ctx, "blockstore", cfg.NodeID, cfg.VMID)
	if err != nil {
		return nil, err
	}
	if cfg.Seed, err = base64.StdEncoding.DecodeString(state.Ed25519PrivateKeyBase64); err != nil {
		return nil, fmt.Errorf("identity: %w", err)
	}
	if state.AuthToken == "" { // nobody could be let in
		return nil, fmt.Errorf("the node agent has no auth token for this store")
	}
	cfg.AuthToken = state.AuthToken
	cfg.StorageBytes = state.StorageQuotaBytes
	cfg.AdvertiseIP = vm.AdvertiseIP
	return vm, nil
}

// keepTunnel keeps the tunnel up in the background. tried is closed after the first try;
// restart gets a reason when the program must restart.
func keepTunnel(ctx context.Context, vm *mesh.VM) (tried, restart <-chan string) {
	t, r := make(chan string), make(chan string, 1)
	go func() {
		if reason := vm.KeepTunnel(ctx, func() { close(t) }); reason != "" {
			r <- reason
		}
	}()
	return t, r
}

// joinLoop keeps this store connected to the DHT VM of its node and to the other stores.
func (n *BlockNode) joinLoop(ctx context.Context, vm *mesh.VM) {
	registered := false
	for {
		// The DHT VM may have been replaced. No answer means that it is still starting.
		if dht, err := vm.Agent.PeerAddr(ctx, "dht"); err == nil {
			n.connectPeers(ctx, []string{dht})
		}
		wait := joinInterval
		if !registered || !n.wellConnected() {
			wait = joinRetry
			if stores, err := vm.Join(ctx, n.cfg.OrchestratorURL, n.host.ID().String()); err != nil {
				log.Printf("join: %v", err)
			} else {
				registered = true
				// /health/mesh reads this file to tell "alone by design" from "cut off".
				path := filepath.Join(n.cfg.StorageDir, expectedPeersFile)
				if err := os.WriteFile(path, []byte(strconv.Itoa(len(stores))), 0o644); err != nil {
					log.Printf("join: %v", err)
				}
				_, connected := n.connectPeers(ctx, stores)
				log.Printf("join: registered, connected to %d of %d store(s)", connected, len(stores))
			}
		}
		if !mesh.Sleep(ctx, wait) {
			return
		}
	}
}

// wellConnected: there is another store, and blocks can be announced. Counting peers would
// mislead: DHT VMs are among them, also those of other nodes.
func (n *BlockNode) wellConnected() bool {
	n.mu.RLock()
	announced, failed := n.diag.DHTAnnounceSuccess, n.diag.DHTAnnounceFail
	n.mu.RUnlock()
	return len(n.liveStores()) > 0 && (announced > 0 || failed == 0)
}

// The dashboard files are copies of ../assets/dashboard.*, which the Debian VM still
// downloads (go:embed cannot reach outside this folder).
// TestDashboardFilesMatchAssets fails when they differ.
//
//go:embed dashboard
var dashboardFiles embed.FS

// dashboardMay is all that the page asks for. Its visitors have not logged in to the store.
var dashboardMay = map[string]bool{
	"GET /health": true, "GET /stats": true, "GET /manifests": true, "GET /diagnostics": true,
}

func newDashboard(cfg Config, api http.Handler) http.Handler {
	files, _ := fs.Sub(dashboardFiles, "dashboard")
	values := strings.NewReplacer(
		"__VM_ID__", orUnknown(cfg.VMID),
		"__VM_NAME__", orUnknown(os.Getenv("DECLOUD_VM_NAME")),
		"__NODE_ID__", orUnknown(cfg.NodeID),
		"__NODE_REGION__", orUnknown(os.Getenv("DECLOUD_REGION")),
		"__BLOCKSTORE_ADVERTISE_IP__", cfg.AdvertiseIP,
	)
	return mesh.Dashboard(files, values, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !dashboardMay[r.Method+" "+r.URL.Path] {
			mesh.NotFound(w, "Not Found")
			return
		}
		api.ServeHTTP(w, r)
	}))
}

func orUnknown(v string) string {
	if v == "" {
		return "unknown"
	}
	return v
}
