package api

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"net/http"
	"strings"
)

type StaticServer struct {
	fs           fs.FS
	handler      http.Handler
	assetVersion string
}

// NewStaticServer serves the embedded frontend. HTML is rendered with a
// content-derived query string on the code bundles, so a new build always
// gets a fresh URL even when a CDN caches the old filename for days.
func NewStaticServer(staticFS fs.FS) (http.Handler, error) {
	hasher := sha256.New()
	for _, name := range []string{"app.bundle.js", "style.bundle.css"} {
		if data, err := fs.ReadFile(staticFS, name); err == nil {
			hasher.Write(data)
		}
	}
	version := hex.EncodeToString(hasher.Sum(nil))[:12]

	return &StaticServer{
		fs:           staticFS,
		handler:      http.FileServer(http.FS(staticFS)),
		assetVersion: version,
	}, nil
}

func (s *StaticServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")

	// HTML entry points and code bundles must revalidate: filenames are not
	// content-hashed, so a cached old bundle can run against new markup.
	// Immutable assets (fonts, images) can be cached longer.
	if path == "" || strings.HasSuffix(path, ".html") || strings.HasSuffix(path, ".js") || strings.HasSuffix(path, ".css") {
		w.Header().Set("Cache-Control", "no-cache")
	} else {
		w.Header().Set("Cache-Control", "public, max-age=86400")
	}

	if path == "" {
		path = "index.html"
	}

	if !strings.Contains(path, ".") {
		if _, err := s.fs.Open(path); err != nil {
			if _, err := s.fs.Open(path + ".html"); err == nil {
				path += ".html"
			}
		}
	}

	if strings.HasSuffix(path, ".html") && s.serveHTML(w, path) {
		return
	}

	s.handler.ServeHTTP(w, r)
}

func (s *StaticServer) serveHTML(w http.ResponseWriter, path string) bool {
	body, err := fs.ReadFile(s.fs, path)
	if err != nil {
		return false
	}

	html := string(body)
	html = strings.ReplaceAll(html, "app.bundle.js", "app.bundle.js?v="+s.assetVersion)
	html = strings.ReplaceAll(html, "style.bundle.css", "style.bundle.css?v="+s.assetVersion)

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(html))
	return true
}
