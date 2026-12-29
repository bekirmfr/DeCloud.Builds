package mesh

import (
	"encoding/json"
	"io/fs"
	"log"
	"net/http"
	"net/netip"
	"path"
	"strings"
	"time"
)

const dashboardAddr = ":8080"

// orchestrator is the Orchestrator's address in Network. The relay lets only its key use it.
var orchestrator = netip.MustParseAddr("10.20.0.1")

// Dashboard serves the page in files (dashboard.html and what it loads from
// /static/), with the given placeholders filled in. All other requests go to api.
func Dashboard(files fs.FS, placeholders *strings.Replacer, api http.Handler) http.Handler {
	contentTypes := map[string]string{
		".html": "text/html; charset=utf-8",
		".css":  "text/css",
		".js":   "application/javascript",
	}
	file := func(w http.ResponseWriter, name string) {
		data, err := fs.ReadFile(files, name)
		if err != nil {
			NotFound(w, "File not found")
			return
		}
		w.Header().Set("Content-Type", contentTypes[path.Ext(name)])
		w.Write([]byte(placeholders.Replace(string(data))))
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case r.Method == http.MethodGet && (p == "/" || p == "/index.html"):
			file(w, "dashboard.html")
		case r.Method == http.MethodGet && strings.HasPrefix(p, "/static/"):
			file(w, strings.TrimPrefix(p, "/static/"))
		default:
			w.Header().Set("Cache-Control", "no-cache")
			api.ServeHTTP(w, r)
		}
	})
}

// NotFound answers the way the dashboard page expects it.
func NotFound(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	json.NewEncoder(w).Encode(map[string]any{"error": msg, "status": http.StatusNotFound})
}

// ownNodeOnly answers this VM itself, its node (which passes the dashboard on to its
// owner) and the Orchestrator. All other nodes are in the same network and get nothing.
func ownNodeOnly(node netip.Addr, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		from, _ := netip.ParseAddrPort(r.RemoteAddr) // not valid: matches nobody
		if a := from.Addr().Unmap(); a != node && a != orchestrator && !a.IsLoopback() {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		h.ServeHTTP(w, r)
	})
}

// ServeDashboard ends the program when the port cannot be served.
func ServeDashboard(h http.Handler) {
	gateway, err := defaultGateway()
	if err != nil {
		log.Fatalf("Dashboard: %v", err)
	}
	srv := &http.Server{
		Addr:              dashboardAddr,
		Handler:           ownNodeOnly(netip.MustParseAddr(gateway), h),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      40 * time.Second, // the DHT's /providers/ may take 30 s
		IdleTimeout:       120 * time.Second,
	}
	log.Fatalf("Dashboard server failed: %v", srv.ListenAndServe())
}
