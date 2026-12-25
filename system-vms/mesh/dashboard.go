package mesh

import (
	"encoding/json"
	"io/fs"
	"log"
	"net/http"
	"path"
	"strings"
	"time"
)

const dashboardAddr = ":8080"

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

// ServeDashboard ends the program when the port cannot be served.
func ServeDashboard(h http.Handler) {
	srv := &http.Server{
		Addr:              dashboardAddr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      40 * time.Second, // the DHT's /providers/ may take 30 s
		IdleTimeout:       120 * time.Second,
	}
	log.Fatalf("Dashboard server failed: %v", srv.ListenAndServe())
}
