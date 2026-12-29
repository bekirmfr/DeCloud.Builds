// relay-node is the one program of a relay VM: the WireGuard hub that nodes
// behind a carrier's NAT are reached through.
//
// It does the jobs of the Debian relay VM's scripts, services and packages:
//
//	identity fetch, wg-quick           → identity.go, tunnel.go
//	relay-api.py                       → api.go, relay.go, state.go
//	iptables, netfilter-persistent     → firewall.go
//	notify-nat-ready.sh and
//	relay-register-poll.sh             → announce.go
//	nginx (port 80), dashboard files   → api.go
//
// It needs no root: CAP_NET_ADMIN for the tunnel and the firewall, and
// CAP_NET_BIND_SERVICE for port 80.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"
)

// Version is set at build time via -ldflags "-X main.Version=...".
var Version = "dev"

const (
	apiPort = 8080
	// The node agent reads /api/relay/status here (NodeRelayConfigProvider).
	webPort = 80
)

// config is what the settings of the VM say. The WireGuard key and the API token
// are not among them: the program asks the node agent for those (identity.go).
type config struct {
	NodeID, VMID, Name, Region string
	Capacity                   int
	PublicIP                   string
	HostMachineID              string // signs the message to the host (announce.go)
	DataDir                    string

	OrchestratorURL       string
	OrchestratorEndpoint  string // of its WireGuard server
	OrchestratorPublicKey string
}

func loadConfig() config {
	capacity, err := strconv.Atoi(env("RELAY_CAPACITY", "10"))
	if err != nil {
		log.Fatalf("RELAY_CAPACITY: %v", err)
	}
	return config{
		NodeID:                env("DECLOUD_NODE_ID", "unknown"),
		VMID:                  env("DECLOUD_VM_ID", "unknown"),
		Name:                  env("DECLOUD_VM_NAME", "relay-unknown"),
		Region:                env("DECLOUD_REGION", "default"),
		Capacity:              capacity,
		PublicIP:              must("RELAY_PUBLIC_IP"),
		HostMachineID:         must("HOST_MACHINE_ID"),
		DataDir:               env("RELAY_DATA_DIR", "/var/lib/decloud-relay"),
		OrchestratorURL:       must("ORCHESTRATOR_URL"),
		OrchestratorEndpoint:  net.JoinHostPort(must("ORCHESTRATOR_IP"), must("ORCHESTRATOR_PORT")),
		OrchestratorPublicKey: must("ORCHESTRATOR_PUBLIC_KEY"),
	}
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func must(name string) string {
	v := os.Getenv(name)
	if v == "" {
		log.Fatalf("%s is not set", name)
	}
	return v
}

// main stops the program on any failure to set up. The VM's init starts it
// again, and set-up can be repeated: it brings what is there in line.
func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmsgprefix)
	log.SetPrefix("[relay-node] ")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg := loadConfig()
	log.Printf("Starting DeCloud relay %s (node %s, region %s, capacity %d, version %s)",
		cfg.VMID, cfg.NodeID, cfg.Region, cfg.Capacity, Version)

	saved := loadState(cfg.DataDir)
	// The firewall comes before the tunnel, so that nothing is ever open in between.
	if err := applyFirewall(saved.Forwards); err != nil {
		log.Fatalf("Firewall: %v", err)
	}
	agent, err := newNodeAgent()
	if err != nil {
		log.Fatal(err)
	}
	id, err := agent.waitForIdentity(ctx)
	if err != nil {
		return // told to stop
	}
	orchestrator, err := orchestratorPeer(cfg)
	if err != nil {
		log.Fatal(err)
	}
	tun, err := setUpTunnel(id, orchestrator, saved)
	if err != nil {
		log.Fatalf("Tunnel: %v", err)
	}
	r := newRelay(cfg, id, tun, saved)
	log.Printf("Relay is up as %s with %d known peers and %d port forwards",
		id.tunnelIP(), len(saved.Peers), len(saved.Forwards))

	failed := make(chan error, 4)
	api := newAPI(r, agent.host)
	for _, port := range []int{apiPort, webPort} {
		// Listening here, not in serve, so that the announcement below is true.
		l, err := net.Listen("tcp", net.JoinHostPort("", strconv.Itoa(port)))
		if err != nil {
			log.Fatal(err)
		}
		go func() { failed <- serve(l, api) }()
	}
	go announce(ctx, cfg, id, agent)
	go func() { failed <- r.cleanupLoop(ctx) }()
	go func() { failed <- checkSelf(ctx, fmt.Sprintf("http://127.0.0.1:%d/health", apiPort), 30*time.Second) }()

	select {
	case <-ctx.Done():
		log.Print("Stopping")
	case err := <-failed:
		log.Fatal(err)
	}
}

func serve(l net.Listener, h http.Handler) error {
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	return srv.Serve(l)
}

// checkSelf asks for the relay's own health and returns once the answer is bad or
// takes over 5 seconds. The program then ends and init starts it again, long
// before the node agent would replace the VM. The other system VMs do the same.
func checkSelf(ctx context.Context, url string, every time.Duration) error {
	client := &http.Client{Timeout: 5 * time.Second}
	for sleep(ctx, every) {
		resp, err := client.Get(url)
		if err != nil {
			return fmt.Errorf("self-check: %w", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("self-check: %s", resp.Status)
		}
	}
	return ctx.Err()
}

// sleep waits for d and reports false when ctx ended first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
