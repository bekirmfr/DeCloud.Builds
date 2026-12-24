package main

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"

	"decloud-mesh"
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
	files, _ := fs.Sub(dashboardFiles, "dashboard")
	values := strings.NewReplacer(
		"__VM_ID__", orUnknown(vmID),
		"__VM_NAME__", envOrDefault("DECLOUD_VM_NAME", "unknown"),
		"__DHT_REGION__", orUnknown(cfg.Region),
		"__NODE_ID__", orUnknown(cfg.NodeID),
	)
	return mesh.Dashboard(files, values, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// /connect and /publish change things and stay on localhost. They only
		// take POST, so POST is limited to the read routes the page may use.
		p := r.URL.Path
		readPost := r.Method == http.MethodPost && (p == "/health" || p == "/peers" || p == "/diagnostics")
		if r.Method != http.MethodGet && !readPost {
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
