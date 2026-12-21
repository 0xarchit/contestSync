package api

import (
	"io/fs"
	"net/http"
	"strings"
)

type StaticServer struct {
	fs      fs.FS
	handler http.Handler
}

func NewStaticServer(staticFS fs.FS) (http.Handler, error) {
	return &StaticServer{
		fs:      staticFS,
		handler: http.FileServer(http.FS(staticFS)),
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
		s.handler.ServeHTTP(w, r)
		return
	}

	_, err := s.fs.Open(path)
	if err == nil {
		s.handler.ServeHTTP(w, r)
		return
	}

	if !strings.Contains(path, ".") {
		htmlPath := path + ".html"
		_, err := s.fs.Open(htmlPath)
		if err == nil {
			r.URL.Path = "/" + htmlPath
			s.handler.ServeHTTP(w, r)
			return
		}
	}

	s.handler.ServeHTTP(w, r)
}
