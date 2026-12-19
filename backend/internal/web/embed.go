// Package web embeds the built frontend (frontend/apps/console/dist copied to
// internal/web/dist by the build).
package web

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

//go:embed all:dist
var dist embed.FS

// HasAssets reports whether a built index.html is embedded.
func HasAssets() bool {
	st, err := fs.Stat(dist, "dist/index.html")
	return err == nil && !st.IsDir()
}

// Handler serves the embedded frontend. When index.html is missing it returns
// a clear "frontend not built" response instead of a directory listing.
func Handler() http.Handler {
	if !HasAssets() {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("frontend not built: run `make build-web` and rebuild poold\n"))
		})
	}
	sub, err := fs.Sub(dist, "dist")
	if err != nil {
		return http.NotFoundHandler()
	}
	return &spaHandler{
		fsys:       sub,
		fileServer: http.FileServer(http.FS(sub)),
	}
}

type spaHandler struct {
	fsys       fs.FS
	fileServer http.Handler
}

func (h *spaHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	clean := path.Clean("/" + r.URL.Path)
	name := strings.TrimPrefix(clean, "/")
	if name == "" {
		name = "index.html"
	}
	if f, err := h.fsys.Open(name); err == nil {
		_ = f.Close()
		h.fileServer.ServeHTTP(w, r)
		return
	}
	// SPA fallback for client-side routes (paths without an extension).
	if path.Ext(name) == "" {
		req := r.Clone(r.Context())
		req.URL.Path = "/"
		h.fileServer.ServeHTTP(w, req)
		return
	}
	http.NotFound(w, r)
}
