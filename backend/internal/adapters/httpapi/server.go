// Package httpapi is the HTTP adapter for the generated OpenAPI server. It
// implements every operation in backend/api/openapi.yaml on top of the app
// services, adds bearer authentication, RFC 9457 problem responses, request
// logging, panic recovery, optional CORS and the SSE stream.
package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	gen "github.com/guicaiyue/proxy-pool/backend/api/gen"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
)

// DefaultPingInterval is the SSE keep-alive comment interval.
const DefaultPingInterval = 15 * time.Second

// Deps are the inputs of the HTTP adapter.
type Deps struct {
	// App supplies all use cases. Required.
	App *app.App
	// Clock is the injected clock. Defaults to App.Clock().
	Clock app.Clock
	// AdminToken is the bootstrap bearer token. Empty rejects every
	// authenticated request.
	AdminToken string
	// Logger receives request and error logs. Defaults to slog.Default().
	Logger *slog.Logger
	// Version metadata reported by /healthz, /readyz, /status and
	// /diagnostics. Supplied by cmd (adapters must not import buildinfo).
	Version   string
	Commit    string
	GoVersion string
	// Static serves the embedded frontend (and SPA fallback). Optional.
	Static http.Handler
	// PingInterval overrides the SSE ping cadence (tests use a short one).
	PingInterval time.Duration
	// StartedAt is the process start time used for uptime_s.
	StartedAt time.Time
	// CORSOrigins enables CORS for the listed origins ("*" allows any). CORS is
	// disabled by default; the Vite dev server proxies /api instead.
	CORSOrigins []string
	// DisableRequestLog turns off per-request access logs.
	DisableRequestLog bool
}

// Server implements gen.ServerInterface.
type Server struct {
	app         *app.App
	clock       app.Clock
	adminToken  string
	logger      *slog.Logger
	version     string
	commit      string
	goVersion   string
	static      http.Handler
	ping        time.Duration
	startedAt   time.Time
	corsOrigins []string
	disableLog  bool
	openapiYAML []byte
	openapiErr  error
	handler     http.Handler
}

var _ gen.ServerInterface = (*Server)(nil)

// New builds the HTTP adapter and its middleware chain.
func New(deps Deps) (*Server, error) {
	if deps.App == nil {
		return nil, errors.New("httpapi: app is required")
	}
	if deps.Clock == nil {
		deps.Clock = deps.App.Clock()
	}
	if deps.Clock == nil {
		return nil, errors.New("httpapi: clock is required")
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	ping := deps.PingInterval
	if ping <= 0 {
		ping = DefaultPingInterval
	}
	started := deps.StartedAt
	if started.IsZero() {
		started = deps.Clock.Now()
	}
	s := &Server{
		app:         deps.App,
		clock:       deps.Clock,
		adminToken:  deps.AdminToken,
		logger:      logger,
		version:     deps.Version,
		commit:      deps.Commit,
		goVersion:   deps.GoVersion,
		static:      deps.Static,
		ping:        ping,
		startedAt:   started,
		corsOrigins: append([]string(nil), deps.CORSOrigins...),
		disableLog:  deps.DisableRequestLog,
	}
	s.openapiYAML, s.openapiErr = embeddedOpenAPISpec()

	mux := http.NewServeMux()
	gen.HandlerWithOptions(s, gen.StdHTTPServerOptions{
		BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			s.writeProblem(w, r, bindingError(err))
		},
	})
	if s.static != nil {
		mux.Handle("GET /", s.static)
	}
	var h http.Handler = mux
	h = s.authMiddleware(h)
	h = s.corsMiddleware(h)
	h = s.observe(h)
	s.handler = h
	return s, nil
}

// Handler returns the fully wrapped HTTP handler.
func (s *Server) Handler() http.Handler { return s.handler }

// ServeHTTP lets Server be used directly as a handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// ---- middleware ----

type statusWriter struct {
	http.ResponseWriter
	status      int
	bytes       int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	w.status = code
	w.wroteHeader = true
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	n, err := w.ResponseWriter.Write(b)
	w.bytes += n
	return n, err
}

func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *statusWriter) statusCode() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

// Flush lets the SSE handler flush through the wrapper.
func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *Server) observe(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		trace := newTraceID()
		if trace != "" {
			r = r.WithContext(contextWithTrace(r, trace))
			w.Header().Set("X-Trace-Id", trace)
		}
		sw := &statusWriter{ResponseWriter: w}
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("panic while serving http request",
					"panic", fmt.Sprint(rec),
					"method", r.Method, "path", r.URL.Path, "trace_id", trace)
				if !sw.wroteHeader {
					s.writeProblem(sw, r, app.InternalError("internal error", fmt.Errorf("panic: %v", rec)))
				}
			}
			if s.disableLog {
				return
			}
			args := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"status", sw.statusCode(),
				"bytes", sw.bytes,
				"duration_ms", time.Since(start).Milliseconds(),
				"trace_id", trace,
			}
			if sw.statusCode() >= 500 {
				s.logger.Error("http request", args...)
			} else {
				s.logger.Info("http request", args...)
			}
		}()
		next.ServeHTTP(sw, r)
	})
}

func (s *Server) validBearer(header string) bool {
	if s.adminToken == "" {
		return false
	}
	const prefix = "Bearer "
	if len(header) < len(prefix) || !strings.EqualFold(header[:len(prefix)], prefix) {
		return false
	}
	provided := strings.TrimSpace(header[len(prefix):])
	if provided == "" {
		return false
	}
	want := sha256.Sum256([]byte(s.adminToken))
	got := sha256.Sum256([]byte(provided))
	return subtle.ConstantTimeCompare(want[:], got[:]) == 1
}

// authMiddleware requires a valid bearer token for every /api/ path. /healthz
// and /readyz (and static assets) stay public.
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/api/") {
			next.ServeHTTP(w, r)
			return
		}
		if !s.validBearer(r.Header.Get("Authorization")) {
			s.writeProblem(w, r, &app.Error{Code: app.CodeUnauthenticated, Detail: "missing or invalid bearer token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) originAllowed(origin string) bool {
	if origin == "" {
		return false
	}
	for _, allowed := range s.corsOrigins {
		if allowed == "*" || strings.EqualFold(allowed, origin) {
			return true
		}
	}
	return false
}

func (s *Server) corsMiddleware(next http.Handler) http.Handler {
	if len(s.corsOrigins) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if originAllowed := s.originAllowed(origin); originAllowed {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Add("Vary", "Origin")
			w.Header().Set("Access-Control-Expose-Headers", "Location, ETag, WWW-Authenticate, Retry-After, X-Trace-Id")
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
				allowHeaders := r.Header.Get("Access-Control-Request-Headers")
				if allowHeaders == "" {
					allowHeaders = "Authorization, Content-Type, If-Match, Idempotency-Key, Last-Event-ID"
				}
				w.Header().Set("Access-Control-Allow-Headers", allowHeaders)
				w.Header().Set("Access-Control-Max-Age", "600")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func contextWithTrace(r *http.Request, trace string) context.Context {
	return context.WithValue(r.Context(), traceKey{}, trace)
}

// ---- response helpers ----

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeNoStore(w http.ResponseWriter) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Pragma", "no-cache")
}

func setETag(w http.ResponseWriter, etag string) {
	w.Header().Set("ETag", etag)
}

// ifNoneMatch reports whether an If-None-Match header matches etag (weak
// comparison, comma list supported).
func ifNoneMatch(r *http.Request, etag string) bool {
	inm := r.Header.Get("If-None-Match")
	if inm == "" {
		return false
	}
	strip := func(v string) string {
		v = strings.TrimSpace(v)
		v = strings.TrimPrefix(v, "W/")
		v = strings.TrimPrefix(v, "w/")
		v = strings.Trim(v, "\"")
		return v
	}
	want := strip(etag)
	for _, part := range strings.Split(inm, ",") {
		p := strings.TrimSpace(part)
		if p == "*" || strip(p) == want {
			return true
		}
	}
	return false
}
