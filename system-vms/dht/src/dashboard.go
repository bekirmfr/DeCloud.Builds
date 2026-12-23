package main

import (
	"embed"
	"encoding/json"
	"log"
	"net/http"
	"path"
	"strings"
	"time"
)

// The dashboard files are copies of ../assets/dashboard.*, which the Debian VM
// still downloads (go:embed cannot reach outside this folder).
// TestDashboardFilesMatchAssets fails when they differ.
//
//go:embed dashboard
var dashboardFiles embed.FS

// newDashboard serves the dashboard page and, on the same port, the read side of
// the API: the same routes and answers as dht-dashboard.py.
func newDashboard(cfg Config, vmID string, api http.Handler) http.Handler {
	values := strings.NewReplacer(
		"__VM_ID__", orUnknown(vmID),
		"__VM_NAME__", envOrDefault("DECLOUD_VM_NAME", "unknown"),
		"__DHT_REGION__", orUnknown(cfg.Region),
		"__NODE_ID__", orUnknown(cfg.NodeID),
	)
	contentTypes := map[string]string{
		".html": "text/html; charset=utf-8",
		".css":  "text/css",
		".js":   "application/javascript",
	}
	file := func(w http.ResponseWriter, name string) {
		data, err := dashboardFiles.ReadFile("dashboard/" + name)
		if err != nil {
			dashboardError(w, http.StatusNotFound, "File not found")
			return
		}
		w.Header().Set("Content-Type", contentTypes[path.Ext(name)])
		w.Write([]byte(values.Replace(string(data))))
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		// /connect and /publish change things and stay on localhost. They only
		// take POST, so POST is limited to the read routes the page may use.
		readPost := r.Method == http.MethodPost && (p == "/health" || p == "/peers" || p == "/diagnostics")
		switch {
		case r.Method != http.MethodGet && !readPost:
			dashboardError(w, http.StatusNotFound, "Not Found")
		case p == "/" || p == "/index.html":
			file(w, "dashboard.html")
		case strings.HasPrefix(p, "/static/"):
			file(w, strings.TrimPrefix(p, "/static/"))
		default:
			w.Header().Set("Cache-Control", "no-cache")
			api.ServeHTTP(w, r)
		}
	})
}

func orUnknown(v string) string {
	if v == "" {
		return "unknown"
	}
	return v
}

func dashboardError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]any{"error": msg, "status": code})
}

func serveDashboard(addr string, h http.Handler) {
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      40 * time.Second, // /providers/ may take 30 s
		IdleTimeout:       120 * time.Second,
	}
	log.Fatalf("Dashboard server failed: %v", srv.ListenAndServe())
}
