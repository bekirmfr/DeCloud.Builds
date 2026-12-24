package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestDashboard(t *testing.T) {
	t.Setenv("DECLOUD_VM_NAME", "dht-1")
	api := http.NewServeMux()
	api.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "api "+r.URL.Path) })
	h := newDashboard(Config{NodeID: "node", Region: "eu"}, "vm", api)

	for _, c := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"GET", "/", 200, "<!DOCTYPE html>"},
		{"GET", "/index.html", 200, "<!DOCTYPE html>"},
		{"GET", "/static/dashboard.css", 200, "{"},
		{"GET", "/static/dashboard.js", 200, "'dht-1'"},
		{"GET", "/static/../dashboard.go", 404, "File not found"},
		{"GET", "/static/", 404, "File not found"},
		{"GET", "/health", 200, "api /health"},
		{"GET", "/providers/abc", 200, "api /providers/abc"},
		{"POST", "/diagnostics", 200, "api /diagnostics"},
		{"POST", "/connect", 404, "Not Found"},
		{"POST", "/publish", 404, "Not Found"},
		{"DELETE", "/health", 404, "Not Found"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(c.method, c.path, nil))
		if w.Code != c.code || !strings.Contains(w.Body.String(), c.body) {
			t.Errorf("%s %s = %d %.80q", c.method, c.path, w.Code, w.Body)
		}
		if strings.Contains(w.Body.String(), "__VM_ID__") {
			t.Errorf("%s: placeholder left in", c.path)
		}
	}
}

func TestDashboardFilesMatchAssets(t *testing.T) {
	for _, name := range []string{"dashboard.html", "dashboard.css", "dashboard.js"} {
		want, err := os.ReadFile("../assets/" + name)
		if err != nil {
			t.Fatal(err)
		}
		got, err := dashboardFiles.ReadFile("dashboard/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("dashboard/%s differs from ../assets/%s", name, name)
		}
	}
}
