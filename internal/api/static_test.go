package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func TestStaticServer(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	mockFS := fstest.MapFS{
		"style.css": &fstest.MapFile{
			Data:    []byte("body { margin: 0; }"),
			ModTime: now,
		},
		"index.html": &fstest.MapFile{
			Data:    []byte(`<link rel="stylesheet" href="style.bundle.css" /><script src="app.bundle.js"></script><h1>Hello</h1>`),
			ModTime: now,
		},
		"app.bundle.js": &fstest.MapFile{
			Data:    []byte("console.log('bundle')"),
			ModTime: now,
		},
		"style.bundle.css": &fstest.MapFile{
			Data:    []byte("body {}"),
			ModTime: now,
		},
	}
	server, err := NewStaticServer(mockFS)
	if err != nil {
		t.Fatalf("failed to create static server: %v", err)
	}

	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/style.css", nil)
	server.ServeHTTP(w, req)

	resp := w.Result()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}
	if resp.Header.Get("Content-Type") == "" {
		t.Error("expected Content-Type header to be set")
	}
	lastMod := resp.Header.Get("Last-Modified")
	if lastMod == "" {
		t.Error("expected Last-Modified header to be set")
	}

	w2 := httptest.NewRecorder()
	req2 := httptest.NewRequest("GET", "/style.css", nil)
	req2.Header.Set("If-Modified-Since", lastMod)
	server.ServeHTTP(w2, req2)
	resp2 := w2.Result()
	if resp2.StatusCode != http.StatusNotModified {
		t.Errorf("expected 304, got %d", resp2.StatusCode)
	}
}

func TestStaticServerVersionsBundleReferences(t *testing.T) {
	mockFS := fstest.MapFS{
		"index.html": &fstest.MapFile{
			Data: []byte(`<link rel="stylesheet" href="style.bundle.css" /><script src="app.bundle.js"></script>`),
		},
		"app.bundle.js":    &fstest.MapFile{Data: []byte("console.log('bundle')")},
		"style.bundle.css": &fstest.MapFile{Data: []byte("body {}")},
	}

	server, err := NewStaticServer(mockFS)
	if err != nil {
		t.Fatalf("failed to create static server: %v", err)
	}

	for _, target := range []string{"/", "/index.html"} {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
		body := w.Body.String()
		if w.Result().StatusCode != http.StatusOK {
			t.Fatalf("expected 200 for %s, got %d", target, w.Result().StatusCode)
		}
		if !strings.Contains(body, "app.bundle.js?v=") || !strings.Contains(body, "style.bundle.css?v=") {
			t.Errorf("expected versioned bundle references for %s, got %q", target, body)
		}
	}
}
