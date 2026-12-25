package main

import (
	"context"
	"net/http"

	"decloud-mesh"
	"github.com/libp2p/go-libp2p/core/crypto"
)

// Standalone mode runs a DHT VM with this program alone: no Python, nginx,
// systemd timers or shell scripts. What the VM needs besides the DHT is in
// ../../mesh, which the block store uses too.
//
// It is off unless DECLOUD_STANDALONE=1, so the same binary keeps working in
// the Debian VM, where the scripts still do these jobs.
const standaloneEnv = "DECLOUD_STANDALONE"

// newStandalone waits for the node's identity and sets cfg.AdvertiseIP.
func newStandalone(ctx context.Context, cfg *Config) (*mesh.VM, crypto.PrivKey, error) {
	vm, state, err := mesh.Start(ctx, "dht", cfg.NodeID, envOrDefault("DECLOUD_VM_ID", ""))
	if err != nil {
		return nil, nil, err
	}
	key, err := decodeIdentity(state.Ed25519PrivateKeyBase64)
	if err != nil {
		return nil, nil, err
	}
	cfg.AdvertiseIP = vm.AdvertiseIP
	return vm, key, nil
}

// startStandalone runs the VM-level jobs in the background. The returned channel
// gets a reason when the program must restart.
func startStandalone(ctx context.Context, vm *mesh.VM, cfg Config, state *NodeState, api http.Handler) <-chan string {
	restart := make(chan string, 1)
	go mesh.ServeDashboard(newDashboard(cfg, vm.ID, api))
	go func() {
		if reason := vm.KeepTunnel(ctx, func() { go joinLoop(ctx, vm, state) }); reason != "" {
			restart <- reason
		}
	}()
	return restart
}
