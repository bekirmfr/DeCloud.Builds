package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"

	"golang.zx2c4.com/wireguard/wgctrl/wgtypes"
)

// The dashboard files are copies of ../assets/dashboard.*, which the Debian VM
// still downloads (go:embed cannot reach outside this folder).
// TestDashboardFilesMatchAssets fails when they differ.
//
//go:embed dashboard
var dashboardFiles embed.FS

const maxBody = 64 << 10

type api struct{ r *relay }

// newAPI serves the same routes and answers as relay-api.py. Only this VM, its node and the
// Orchestrator may read: the answers name every node here with its public address. Every POST
// needs this relay's token, wherever it comes from; other nodes add their system VMs that way.
func newAPI(r *relay, node netip.Addr) http.Handler {
	a := api{r}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", a.health)
	mux.HandleFunc("GET /api/relay/status", a.status)
	mux.HandleFunc("GET /api/relay/wireguard", func(w http.ResponseWriter, _ *http.Request) { answer(w, 200, r.status()) })
	mux.HandleFunc("GET /api/relay/cleanup/stats", a.stats)
	mux.HandleFunc("GET /api/relay/relay-peers", a.relays)
	mux.HandleFunc("GET /{$}", page("dashboard.html"))
	mux.HandleFunc("GET /index.html", page("dashboard.html"))
	mux.HandleFunc("GET /static/{name}", func(w http.ResponseWriter, req *http.Request) { page(req.PathValue("name"))(w, req) })

	posts := http.NewServeMux()
	posts.HandleFunc("/api/relay/add-peer", a.addPeer)
	posts.HandleFunc("/api/relay/remove-peer", a.removePeer)
	posts.HandleFunc("/api/relay/add-relay-peer", a.addRelay)
	posts.HandleFunc("/api/relay/remove-relay-peer", a.removeRelay)
	posts.HandleFunc("/api/relay/cleanup", a.cleanup)
	posts.HandleFunc("/api/relay/add-port-forward", a.addForward)
	posts.HandleFunc("/api/relay/remove-port-forward", a.removeForward)
	posts.HandleFunc("/api/relay/flush-port-forwards", a.flushForwards)
	posts.HandleFunc("/", notFound)

	mux.HandleFunc("POST /", func(w http.ResponseWriter, req *http.Request) {
		if !a.authorized(req) {
			fail(w, http.StatusUnauthorized, "Unauthorized", "Valid relay API token required")
			return
		}
		req.Body = http.MaxBytesReader(w, req.Body, maxBody)
		posts.ServeHTTP(w, req)
	})
	mux.HandleFunc("/", notFound)
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		from, _ := netip.ParseAddrPort(req.RemoteAddr) // not valid: matches nobody
		a := from.Addr().Unmap()
		if req.Method != http.MethodPost && a != node && a != orchestratorIP.Addr() && !a.IsLoopback() {
			fail(w, http.StatusForbidden, "Forbidden", "Only this relay's node may read this")
			return
		}
		mux.ServeHTTP(w, req)
	})
}

func (a api) authorized(req *http.Request) bool {
	presented, ok := strings.CutPrefix(req.Header.Get("Authorization"), "Bearer ")
	if !ok || a.r.id.token == "" {
		return false
	}
	// Hashed, so that the comparison takes the same time for any length.
	got, want := sha256.Sum256([]byte(strings.TrimSpace(presented))), sha256.Sum256([]byte(a.r.id.token))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1
}

// ── Reading ─────────────────────────────────────────────────────────────────

// health is what the node agent decides on whether to replace this VM: 200 while
// the tunnel is up and has the orchestrator as a peer.
func (a api) health(w http.ResponseWriter, _ *http.Request) {
	s := a.r.status()
	code, status, reason := http.StatusOK, "healthy", "forwarding"
	switch {
	case !s.Up:
		code, status, reason = http.StatusServiceUnavailable, "unhealthy", "wireguard interface down"
	case s.PeerCount == 0:
		code, status, reason = http.StatusServiceUnavailable, "unhealthy", "no wireguard peers, orchestrator peer missing, not forwarding"
	}
	now := a.r.now()
	answer(w, code, map[string]any{
		"status":         status,
		"relay_id":       a.r.cfg.VMID,
		"reason":         reason,
		"wireguard_up":   s.Up,
		"peer_count":     s.PeerCount,
		"uptime_seconds": int(now.Sub(a.r.started).Seconds()),
		"timestamp":      now.Unix(),
	})
}

func (a api) status(w http.ResponseWriter, _ *http.Request) {
	s := a.r.status()
	stats, known := a.r.cleanupStats()
	answer(w, 200, map[string]any{
		"node_id":              a.r.cfg.NodeID,
		"relay_id":             a.r.cfg.VMID,
		"relay_name":           a.r.cfg.Name,
		"region":               a.r.cfg.Region,
		"max_capacity":         s.MaxCapacity,
		"current_load":         s.NodeCount,
		"available_slots":      s.AvailableSlots,
		"total_peers":          s.PeerCount,
		"cgnat_node_count":     s.NodeCount,
		"system_vm_count":      s.SystemVMCount,
		"uptime_seconds":       int(firstNumber("/proc/uptime")),
		"cpu_percent":          cpuPercent(),
		"memory_percent":       memoryPercent(),
		"wireguard_interface":  tunnelName,
		"wireguard_public_key": a.r.id.key.PublicKey().String(),
		"cleanup_config": map[string]any{
			"enabled":                 true,
			"interval_seconds":        cleanupInterval.Seconds(),
			"stale_threshold_seconds": staleAfter.Seconds(),
			"grace_period_seconds":    joinGrace.Seconds(),
		},
		"cleanup_stats": stats,
		"peer_tracking": map[string]any{"tracked_peers": known, "tracking_enabled": true},
	})
}

func (a api) stats(w http.ResponseWriter, _ *http.Request) {
	stats, known := a.r.cleanupStats()
	answer(w, 200, map[string]any{
		"cleanup_enabled":         true,
		"interval_seconds":        cleanupInterval.Seconds(),
		"stale_threshold_seconds": staleAfter.Seconds(),
		"grace_period_seconds":    joinGrace.Seconds(),
		"stats":                   stats,
		"tracked_peers_count":     known,
	})
}

func (a api) relays(w http.ResponseWriter, _ *http.Request) {
	list := a.r.relays()
	answer(w, 200, map[string]any{"relay_id": a.r.cfg.VMID, "relay_peer_count": len(list), "relay_peers": list})
}

func page(name string) http.HandlerFunc {
	contentType, cache := "text/html; charset=utf-8", "no-cache"
	switch {
	case strings.HasSuffix(name, ".css"):
		contentType, cache = "text/css", "public, max-age=3600"
	case strings.HasSuffix(name, ".js"):
		contentType, cache = "application/javascript", "public, max-age=3600"
	}
	return func(w http.ResponseWriter, _ *http.Request) {
		data, err := dashboardFiles.ReadFile("dashboard/" + name)
		if err != nil {
			fail(w, http.StatusNotFound, "Not Found", "File not found: "+name)
			return
		}
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Cache-Control", cache)
		w.Write(data)
	}
}

// firstNumber reads the first number of a /proc file, 0 when it cannot.
func firstNumber(path string) float64 {
	data, _ := os.ReadFile(path)
	first, _, _ := strings.Cut(string(data), " ")
	n, _ := strconv.ParseFloat(first, 64)
	return n
}

// cpuPercent is the share of time since boot that the CPU was not idle.
func cpuPercent() float64 {
	data, _ := os.ReadFile("/proc/stat")
	line, _, _ := strings.Cut(string(data), "\n")
	var total, idle float64
	for i, field := range strings.Fields(line) {
		n, _ := strconv.ParseFloat(field, 64) // field 0 is "cpu"
		total += n
		if i == 4 {
			idle = n
		}
	}
	return percent(total-idle, total)
}

func memoryPercent() float64 {
	data, _ := os.ReadFile("/proc/meminfo")
	kb := map[string]float64{}
	for _, line := range strings.Split(string(data), "\n") {
		if f := strings.Fields(line); len(f) >= 2 {
			kb[f[0]], _ = strconv.ParseFloat(f[1], 64)
		}
	}
	return percent(kb["MemTotal:"]-kb["MemAvailable:"], kb["MemTotal:"])
}

func percent(part, whole float64) float64 {
	if whole == 0 {
		return 0
	}
	return math.Round(part/whole*1000) / 10
}

// ── Changing ────────────────────────────────────────────────────────────────

func (a api) addPeer(w http.ResponseWriter, req *http.Request) {
	var q struct {
		PublicKey   *string `json:"public_key"`
		AllowedIPs  *string `json:"allowed_ips"`
		Description *string `json:"description"`
		Type        string  `json:"peer_type"`
		Parent      *string `json:"parent_node_id"`
		Keepalive   int     `json:"persistent_keepalive"`
	}
	if !read(w, req, &q) || missing(w, field{"public_key", q.PublicKey != nil}, field{"allowed_ips", q.AllowedIPs != nil}) {
		return
	}
	key, ok := publicKey(w, *q.PublicKey)
	if !ok {
		return
	}
	ip, err := a.r.ownPeerIP(*q.AllowedIPs)
	if err != nil {
		fail(w, 400, "Invalid allowed_ips", err.Error())
		return
	}
	if q.Keepalive < 0 || q.Keepalive > math.MaxUint16 {
		fail(w, 400, "Invalid Value", "persistent_keepalive must be 0 to 65535")
		return
	}
	p := &peer{Type: typeNode, AllowedIPs: ip, Keepalive: q.Keepalive, Parent: q.Parent, Description: "CGNAT Node"}
	if q.Type == typeSystemVM {
		p.Type = typeSystemVM
	}
	if q.Description != nil {
		p.Description = *q.Description
	}
	if key.String() == a.r.cfg.OrchestratorPublicKey {
		fail(w, 400, "Invalid public_key", "this is the orchestrator's key")
		return
	}
	changed, err := a.r.addPeer(key, p)
	if err != nil {
		failed(w, "Failed to Add Peer", err)
		return
	}
	result := map[string]any{
		"success":         true,
		"peer_public_key": short(key),
		"allowed_ips":     *q.AllowedIPs,
		"description":     p.Description,
	}
	if changed {
		result["peer_type"], result["parent_node_id"] = p.Type, p.Parent
	} else {
		result["idempotent"] = true
	}
	answer(w, 200, result)
}

func (a api) removePeer(w http.ResponseWriter, req *http.Request) {
	key, ok := readKey(w, req)
	if !ok {
		return
	}
	if _, err := a.r.removePeer(key, func(*peer) bool { return true }); err != nil {
		failed(w, "Failed to Remove Peer", err)
		return
	}
	// Also when there was no such peer: it is gone, as asked.
	answer(w, 200, map[string]any{"success": true, "peer_public_key": short(key)})
}

func (a api) addRelay(w http.ResponseWriter, req *http.Request) {
	var q struct {
		PublicKey  *string `json:"public_key"`
		Endpoint   *string `json:"endpoint"`
		AllowedIPs *string `json:"allowed_ips"`
		RelayID    *string `json:"relay_id"`
	}
	if !read(w, req, &q) || missing(w, field{"public_key", q.PublicKey != nil}, field{"endpoint", q.Endpoint != nil},
		field{"allowed_ips", q.AllowedIPs != nil}, field{"relay_id", q.RelayID != nil}) {
		return
	}
	key, ok := publicKey(w, *q.PublicKey)
	if !ok {
		return
	}
	network, err := a.r.relayNetwork(*q.AllowedIPs)
	if err != nil {
		fail(w, 400, "Invalid AllowedIPs", err.Error())
		return
	}
	// Addresses only: a name would have to be looked up again at every start.
	if _, err := netip.ParseAddrPort(*q.Endpoint); err != nil {
		fail(w, 400, "Invalid Endpoint", err.Error())
		return
	}
	if key.String() == a.r.cfg.OrchestratorPublicKey || key == a.r.id.key.PublicKey() {
		fail(w, 400, "Invalid public_key", "this is not another relay's key")
		return
	}
	err = a.r.addRelay(key, &peer{
		Type: typeRelay, AllowedIPs: network, Endpoint: *q.Endpoint, Keepalive: int(keepalive.Seconds()),
		RelayID: *q.RelayID, Description: "relay-" + *q.RelayID,
	})
	if err != nil {
		failed(w, "Failed to Add Relay Peer", err)
		return
	}
	answer(w, 200, map[string]any{
		"success": true, "peer_public_key": short(key), "relay_id": *q.RelayID,
		"allowed_ips": *q.AllowedIPs, "endpoint": *q.Endpoint, "peer_type": "relay",
	})
}

func (a api) removeRelay(w http.ResponseWriter, req *http.Request) {
	key, ok := readKey(w, req)
	if !ok {
		return
	}
	p, err := a.r.removePeer(key, func(p *peer) bool { return p.Type == typeRelay })
	switch {
	case err != nil:
		failed(w, "Failed to Remove Relay Peer", err)
	case p == nil:
		fail(w, 404, "Relay Peer Not Found", "Public key not found in relay peer registry")
	default:
		answer(w, 200, map[string]any{"success": true, "peer_public_key": short(key), "relay_id": p.RelayID})
	}
}

func (a api) cleanup(w http.ResponseWriter, _ *http.Request) {
	result, err := a.r.cleanup(false)
	if err != nil {
		failed(w, "WireGuard Error", err)
		return
	}
	answer(w, 200, map[string]any{
		"success":           true,
		"removed_count":     len(result.removed),
		"kept_count":        len(result.kept),
		"skipped_new_count": len(result.new),
		"removed":           result.removed,
		"kept":              result.kept,
		"skipped_new":       result.new,
	})
}

type forwardRequest struct {
	PublicPort *int    `json:"public_port"`
	Protocol   *string `json:"protocol"`
	TunnelIP   *string `json:"tunnel_ip"`
	TunnelPort *int    `json:"tunnel_port"`
}

// parse checks what adding and removing have in common.
func (q *forwardRequest) parse(w http.ResponseWriter) (protocols []string, port uint16, ok bool) {
	proto := strings.ToLower(*q.Protocol)
	switch proto {
	case "tcp", "udp":
		protocols = []string{proto}
	case "both":
		protocols = []string{"tcp", "udp"}
	default:
		fail(w, 400, "Invalid Protocol", "Protocol must be tcp, udp, or both")
		return nil, 0, false
	}
	if *q.PublicPort < 1 || *q.PublicPort > math.MaxUint16 {
		fail(w, 400, "Invalid Value", "public_port must be 1 to 65535")
		return nil, 0, false
	}
	return protocols, uint16(*q.PublicPort), true
}

func (q *forwardRequest) response() map[string]any {
	result := map[string]any{"success": true, "public_port": *q.PublicPort, "protocol": strings.ToLower(*q.Protocol)}
	if q.TunnelIP != nil {
		result["tunnel_ip"] = *q.TunnelIP
	}
	if q.TunnelPort != nil {
		result["tunnel_port"] = *q.TunnelPort
	}
	return result
}

func (a api) addForward(w http.ResponseWriter, req *http.Request) {
	var q forwardRequest
	if !read(w, req, &q) || missing(w, field{"public_port", q.PublicPort != nil}, field{"tunnel_ip", q.TunnelIP != nil},
		field{"tunnel_port", q.TunnelPort != nil}, field{"protocol", q.Protocol != nil}) {
		return
	}
	protocols, port, ok := q.parse(w)
	if !ok {
		return
	}
	// A forward comes before the relay's own ports, so it would cut them off.
	if port == webPort || port == apiPort || port == tunnelPort {
		fail(w, 400, "Invalid Value", fmt.Sprintf("the relay uses port %d itself", port))
		return
	}
	if *q.TunnelPort < 1 || *q.TunnelPort > math.MaxUint16 {
		fail(w, 400, "Invalid Value", "tunnel_port must be 1 to 65535")
		return
	}
	ip, err := netip.ParseAddr(*q.TunnelIP)
	if err != nil || !meshNetwork.Contains(ip) {
		fail(w, 400, "Invalid Tunnel IP", "Tunnel IP must be in 10.20.0.0/16 range")
		return
	}
	var added []forward
	for _, proto := range protocols {
		added = append(added, forward{Protocol: proto, Port: port, To: netip.AddrPortFrom(ip, uint16(*q.TunnelPort))})
	}
	if err := a.r.setForwards(protocols, port, added...); err != nil {
		failed(w, "Failed to Add Port Forward", err)
		return
	}
	log.Printf("Port %d (%s) goes to %s", port, *q.Protocol, added[0].To)
	answer(w, 200, q.response())
}

// removeForward needs only the port and the protocol, which is what the node
// agent sends. relay-api.py also wanted the target and so refused every request.
func (a api) removeForward(w http.ResponseWriter, req *http.Request) {
	var q forwardRequest
	if !read(w, req, &q) || missing(w, field{"public_port", q.PublicPort != nil}, field{"protocol", q.Protocol != nil}) {
		return
	}
	protocols, port, ok := q.parse(w)
	if !ok {
		return
	}
	if err := a.r.setForwards(protocols, port); err != nil {
		failed(w, "Failed to Remove Port Forward", err)
		return
	}
	log.Printf("Port %d (%s) is closed", port, *q.Protocol)
	answer(w, 200, q.response())
}

func (a api) flushForwards(w http.ResponseWriter, _ *http.Request) {
	if err := a.r.flushForwards(); err != nil {
		failed(w, "Flush Failed", err)
		return
	}
	log.Print("Closed all forwarded ports")
	answer(w, 200, map[string]any{"success": true, "message": "Port forwarding rules flushed successfully"})
}

// ── Requests and answers ────────────────────────────────────────────────────

// read decodes the request body, and answers the caller when it cannot.
func read(w http.ResponseWriter, req *http.Request, into any) bool {
	if req.ContentLength == 0 {
		fail(w, 400, "Bad Request", "Request body is empty")
		return false
	}
	err := json.NewDecoder(req.Body).Decode(into)
	var wrongType *json.UnmarshalTypeError
	switch {
	case errors.As(err, &wrongType):
		fail(w, 400, "Invalid Value", err.Error())
	case err != nil:
		fail(w, 400, "Invalid JSON", err.Error())
	}
	return err == nil
}

type field struct {
	name  string
	given bool
}

// missing answers the caller and returns true when a needed field is not there.
func missing(w http.ResponseWriter, fields ...field) bool {
	var names []string
	for _, f := range fields {
		if !f.given {
			names = append(names, f.name)
		}
	}
	if len(names) > 0 {
		fail(w, 400, "Missing Required Fields", "Missing fields: "+strings.Join(names, ", "))
	}
	return len(names) > 0
}

func readKey(w http.ResponseWriter, req *http.Request) (wgtypes.Key, bool) {
	var q struct {
		PublicKey *string `json:"public_key"`
	}
	if !read(w, req, &q) {
		return wgtypes.Key{}, false
	}
	if q.PublicKey == nil {
		fail(w, 400, "Missing Field", "public_key is required")
		return wgtypes.Key{}, false
	}
	return publicKey(w, *q.PublicKey)
}

func publicKey(w http.ResponseWriter, s string) (wgtypes.Key, bool) {
	key, err := wgtypes.ParseKey(s)
	if err != nil {
		fail(w, 400, "Invalid public_key", err.Error())
	}
	return key, err == nil
}

func notFound(w http.ResponseWriter, req *http.Request) {
	fail(w, http.StatusNotFound, "Not Found", "Path "+req.URL.Path+" not found")
}

func failed(w http.ResponseWriter, what string, err error) {
	log.Printf("%s: %v", what, err)
	fail(w, http.StatusInternalServerError, what, err.Error())
}

func fail(w http.ResponseWriter, code int, what, message string) {
	answer(w, code, map[string]any{"error": what, "message": message, "status": code})
}

func answer(w http.ResponseWriter, code int, v any) {
	h := w.Header()
	h.Set("Content-Type", "application/json; charset=utf-8")
	h.Set("Cache-Control", "no-cache, no-store, must-revalidate")
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(code)
	e := json.NewEncoder(w)
	e.SetIndent("", "  ")
	e.Encode(v)
}
