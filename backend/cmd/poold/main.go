// Command poold is the single composition root of proxy-pool. Adapters from
// internal/adapters/*, internal/runtime, internal/entry and the app services
// are wired here; port assertions belong in this package.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/geo"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/httpapi"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/probe"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/scheduler"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/source"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/buildinfo"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/entry"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
	"github.com/guicaiyue/proxy-pool/backend/internal/web"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

type config struct {
	ListenAddr     string
	DataDir        string
	AdminToken     string
	AdminTokenFile string
	LogLevel       string
	CORSOrigins    []string
	ShowVersion    bool
	Healthcheck    bool
}

func run(args []string) int {
	fs := flag.NewFlagSet("poold", flag.ContinueOnError)
	var cfg config
	fs.StringVar(&cfg.ListenAddr, "listen", envOr("POOL_LISTEN_ADDR", "127.0.0.1:8080"), "HTTP listen address")
	fs.StringVar(&cfg.DataDir, "data-dir", envOr("POOL_DATA_DIR", "./data"), "data directory")
	fs.StringVar(&cfg.AdminTokenFile, "admin-token-file", os.Getenv("POOL_ADMIN_TOKEN_FILE"), "file containing the admin bearer token")
	fs.StringVar(&cfg.LogLevel, "log-level", envOr("POOL_LOG_LEVEL", "info"), "log level: debug, info, warn, error")
	fs.BoolVar(&cfg.ShowVersion, "version", false, "print version and exit")
	fs.BoolVar(&cfg.Healthcheck, "healthcheck", false, "probe the local /healthz endpoint and exit (used by container healthchecks)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	cfg.AdminToken = os.Getenv("POOL_ADMIN_TOKEN")
	if cfg.AdminToken == "" && cfg.AdminTokenFile != "" {
		raw, err := os.ReadFile(cfg.AdminTokenFile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "poold: read admin token file: %v\n", err)
			return 1
		}
		cfg.AdminToken = strings.TrimSpace(string(raw))
	}
	if origins := strings.TrimSpace(os.Getenv("POOL_CORS_ORIGINS")); origins != "" {
		for _, o := range strings.Split(origins, ",") {
			if o = strings.TrimSpace(o); o != "" {
				cfg.CORSOrigins = append(cfg.CORSOrigins, o)
			}
		}
	}
	info := buildinfo.Get()
	if cfg.ShowVersion {
		fmt.Printf("poold %s (commit %s, go %s, sing-box %s)\n", info.Version, info.Commit, info.GoVersion, info.SingBoxVersion)
		return 0
	}
	if cfg.Healthcheck {
		if err := checkHealth(cfg.ListenAddr); err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
			return 1
		}
		return 0
	}
	level := slog.LevelInfo
	switch strings.ToLower(cfg.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "info":
		level = slog.LevelInfo
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: level}))
	logger.Info("starting poold", "version", info.Version, "listen", cfg.ListenAddr, "data_dir", cfg.DataDir, "sing_box", info.SingBoxVersion)

	if cfg.AdminToken == "" {
		logger.Warn("POOL_ADMIN_TOKEN is not set; every authenticated API request will be rejected with 401")
	}

	startedAt := time.Now().UTC()
	clock := systemClock{}

	// --- data layer ---
	st, err := store.Open(cfg.DataDir)
	if err != nil {
		logger.Error("open store", "error", err)
		return 1
	}
	defer func() {
		if err := st.Close(); err != nil {
			logger.Error("close store", "error", err)
		}
	}()

	bus := app.NewHub(clock, st)
	// The runtime event callback can fire before app.New returns; the atomic
	// pointer lets the engine.rebuilt wake reach the app services only once
	// they exist.
	var appRef atomic.Pointer[app.App]

	// --- engine runtime (sing-box) ---
	// The drain timeout is read from persisted settings at startup; changes
	// made through PATCH /settings apply to the next process start.
	rtOpts := runtime.Options{
		// Credentials are read live from the store so password rotation takes
		// effect without restarting listeners.
		Credentials: credentialLookup(st),
		// Runtime-level engine events are republished onto the event bus so
		// SSE subscribers observe both synchronous Apply and the debounced,
		// retried RequestReconcile worker.
		OnEvent: func(ev runtime.EngineEvent) {
			data := map[string]any{
				"hash":      ev.Hash,
				"outbounds": ev.Outbounds,
			}
			if ev.PrevHash != "" {
				data["prev_hash"] = ev.PrevHash
			}
			if ev.Error != "" {
				data["error"] = ev.Error
			}
			if err := bus.Publish(context.Background(), domain.Event{Type: ev.Type, At: ev.At, Data: data}); err != nil {
				logger.Debug("publish engine event", "error", err)
			}
			if ev.Type == domain.EventEngineRebuilt {
				if a := appRef.Load(); a != nil {
					if a.NodeAccess != nil {
						a.NodeAccess.Wake()
					}
					if a.Failover != nil {
						a.Failover.MaybeReconcileAsync()
						go func() {
							_ = a.Failover.MaybeRetest(context.Background())
						}()
					}
				}
			}
		},
	}
	if settings, err := st.GetSettings(context.Background()); err == nil && settings.EngineDrainTimeoutS > 0 {
		rtOpts.DrainTimeout = time.Duration(settings.EngineDrainTimeoutS) * time.Second
	} else if err != nil {
		logger.Warn("read settings at startup", "error", err)
	}
	builder := singbox.NewBuilder()
	fallbackLog := &dialFallbackLog{}
	builder.OnDialFallback = func(f singbox.DialFallback) {
		// A recovered dial means a server address accepted the connection and
		// then failed the handshake. The node keeps probing healthy, so this
		// log is the only trace that it is partly broken. An unrecovered dial
		// is an ordinary failure its caller reports.
		logger.Debug("outbound dial switched server address", "tag", f.Tag, "attempts", f.Attempts,
			"recovered", f.Recovered, "switched_from", f.Switched, "error", f.Err)
		if attrs := fallbackLog.record(f, clock.Now()); attrs != nil {
			publishLog(bus, clock, "info", "outbound dial recovered after switching server address", attrs)
		}
	}
	mgr := runtime.NewManager(builder, rtOpts)

	// --- entry listeners (SOCKS5 + HTTP CONNECT) ---
	entryMgr := entry.NewManager(mgr, func(ctx context.Context, entryID int64, username, network, host string, port uint16) (entry.DialResult, error) {
		conn, route, err := mgr.DialWithRoute(ctx, entryID, username, network, host, port)
		if err != nil {
			return entry.DialResult{}, err
		}
		return entry.DialResult{Conn: conn, Route: route}, nil
	}, entry.Options{
		OnChange: func(d entry.Detail) {
			logger.Info("entry listener changed", "entry_id", d.EntryID, "state", string(d.State), "code", d.Code, "error", d.Error)
			publishLog(bus, clock, "info", "entry listener changed", map[string]any{
				"entry_id": d.EntryID, "state": string(d.State), "code": d.Code, "error": d.Error,
			})
		},
		OnError: func(entryID int64, err error) {
			// Errors never carry credentials; log only the failure text.
			logger.Debug("entry connection failed", "entry_id", entryID, "error", err)
			publishLog(bus, clock, "debug", "entry connection failed", map[string]any{
				"entry_id": entryID, "error": err.Error(),
			})
		},
	})

	// --- probe (dials through runtime node/node-access outbounds, direct to entry) ---
	prober := &probe.Prober{Dialers: &probe.RuntimeDialers{Nodes: mgr, Tags: mgr}}
	geoResolver := geo.NewResolver(6 * time.Hour)

	// --- scheduler (source refresh + probe sweep) ---
	sch, err := scheduler.New(scheduler.Options{
		Store:  st,
		Clock:  clock,
		Bus:    bus,
		Logger: logger,
	})
	if err != nil {
		logger.Error("create scheduler", "error", err)
		return 1
	}

	// --- app services ---
	a, err := app.New(app.Deps{
		Clock:           clock,
		Store:           st,
		Fetcher:         &source.Fetcher{AllowFiles: true},
		Converter:       &source.Converter{},
		Blobs:           blobAdapter{store: source.NewBlobStore(cfg.DataDir)},
		Flight:          &source.FlightGroup[domain.SourceRun]{},
		Engine:          mgr,
		Listeners:       entryMgr,
		ListenerDetails: entryListenerDetails{mgr: entryMgr},
		Prober:          prober,
		Geo:             geoResolver,
		Scheduler:       sch,
		Bus:             bus,
		Connections:     entryMgr,
		Logger:          logger,
	})
	if err != nil {
		logger.Error("create app", "error", err)
		return 1
	}
	appRef.Store(a)
	sch.Bind(a.Sources, a.Probes)
	sch.BindNodeAccessReconciler(a.NodeAccess)
	sch.BindFailoverReconciler(a.Failover)
	mgr.SetAccountUnavailableNotifier(a.Failover.NotifyAccountUnavailable)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)

	// Seed the system category's permanent ports (low latency plus the region
	// buckets) before the first policy publish so they are part of the initial
	// engine generation.
	if created, err := a.Entries.EnsureSystemEntries(ctx); err != nil {
		logger.Warn("ensure system port entries failed", "error", err, "created", created)
	} else if len(created) > 0 {
		logger.Info("created system port entries", "slots", created)
	}

	// Publish the persisted policy/health and compile the initial engine
	// generation. Failure keeps the empty engine and is retried on the next
	// policy change; it must not prevent the control plane from starting.
	if err := a.Catalog.Refresh(ctx); err != nil {
		logger.Warn("initial engine reconcile failed", "error", err)
	}
	relayScansDone := make(chan struct{})
	recoveryDone := make(chan struct{})
	go func() {
		defer close(relayScansDone)
		a.NodeAccess.RunRelayScans(ctx, newRelayProbeFactory(singbox.NewBuilder(), logger))
	}()
	go func() {
		defer close(recoveryDone)
		a.Recovery.Run(ctx)
	}()
	defer func() {
		stop()
		<-relayScansDone
		<-recoveryDone
	}() // also join on startup failures before the store defer
	// Start background node-access discovery for the persisted landing pool.
	// Wake is coalesced and the periodic scheduler job remains the fallback.
	a.NodeAccess.Wake()
	// Build and publish the AI-entry service index, then run one failover
	// allocation pass so committed bindings, dial gates and any stale account
	// target are settled before listeners accept traffic.
	a.Failover.RefreshServices(ctx)
	if err := a.Failover.Reconcile(ctx); err != nil {
		logger.Warn("initial failover reconcile failed", "error", err)
	}
	// Reconcile listeners for entries persisted from a previous run.
	if entries, err := a.Entries.List(ctx); err != nil {
		logger.Warn("list entries at startup", "error", err)
	} else if statuses, err := entryMgr.Sync(ctx, entries); err != nil {
		logger.Warn("sync listeners at startup", "error", err)
	} else {
		for id, status := range statuses {
			if err := st.SetEntryListenerStatus(ctx, id, status); err != nil {
				logger.Warn("persist listener status", "entry_id", id, "error", err)
			}
		}
	}

	// --- HTTP adapter ---
	apiServer, err := httpapi.New(httpapi.Deps{
		App:         a,
		Clock:       clock,
		AdminToken:  cfg.AdminToken,
		Logger:      logger,
		Version:     info.Version,
		Commit:      info.Commit,
		GoVersion:   info.GoVersion,
		Static:      web.Handler(),
		StartedAt:   startedAt,
		CORSOrigins: cfg.CORSOrigins,
	})
	if err != nil {
		logger.Error("create http adapter", "error", err)
		return 1
	}

	// Request contexts derive from rootCtx so graceful shutdown can cancel
	// long-lived SSE streams instead of waiting for the write timeout.
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		// WriteTimeout is intentionally 0: /api/v1/stream is long-lived SSE.
		WriteTimeout: 0,
		IdleTimeout:  120 * time.Second,
		BaseContext:  func(net.Listener) context.Context { return rootCtx },
	}

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		logger.Error("listen", "addr", cfg.ListenAddr, "error", err)
		return 1
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()
	logger.Info("http listening", "addr", ln.Addr().String())

	if err := sch.Start(ctx); err != nil {
		logger.Error("start scheduler", "error", err)
		_ = srv.Close()
		return 1
	}

	exitCode := 0
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server", "error", err)
			exitCode = 1
		}
	}

	// Graceful shutdown order: signal background work to stop, drain HTTP
	// (cancel SSE via rootCtx), then join relay scans before closing the app
	// and store they depend on.
	stop()
	rootCancel()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http shutdown", "error", err)
		_ = srv.Close()
	}
	<-relayScansDone
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelClose()
	if err := a.Close(closeCtx); err != nil {
		logger.Error("close app", "error", err)
		if exitCode == 0 {
			exitCode = 1
		}
	}
	if err := st.Close(); err != nil {
		logger.Error("close store", "error", err)
		if exitCode == 0 {
			exitCode = 1
		}
	}
	logger.Info("poold stopped")
	return exitCode
}

// systemClock implements app.Clock with the wall clock.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now().UTC() }

// credentialLookup returns the password of an enabled account by entry and
// username, reading the live store so password rotations are effective
// immediately.
func credentialLookup(st app.Store) runtime.CredentialLookup {
	return func(entryID int64, username string) (string, bool) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		accounts, err := st.ListAccounts(ctx, entryID)
		if err != nil {
			return "", false
		}
		for _, acc := range accounts {
			if !acc.Enabled || acc.Username != username {
				continue
			}
			pw, err := st.RevealAccountPassword(ctx, entryID, acc.ID)
			if err != nil {
				return "", false
			}
			return pw, true
		}
		return "", false
	}
}

func publishLog(bus app.EventBus, clock app.Clock, level, message string, attrs map[string]any) {
	if bus == nil {
		return
	}
	bus.PublishLog(context.Background(), domain.LogEntry{
		At:      clock.Now(),
		Level:   level,
		Message: message,
		Attrs:   attrs,
	})
}

// checkHealth performs a GET /healthz against the local listener. It exists so
// the distroless container image can run a healthcheck without a shell or curl.
func checkHealth(listenAddr string) error {
	url := strings.TrimSpace(os.Getenv("POOL_HEALTHCHECK_URL"))
	if url == "" {
		host, port, err := net.SplitHostPort(listenAddr)
		if err != nil {
			return fmt.Errorf("parse listen addr: %w", err)
		}
		if host == "" || host == "0.0.0.0" || host == "::" || host == "[::]" {
			host = "127.0.0.1"
		}
		url = "http://" + net.JoinHostPort(host, port) + "/healthz"
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: status %d", url, resp.StatusCode)
	}
	return nil
}

func envOr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

// blobAdapter adapts adapters/source.BlobStore to app.BlobStore without the
// app package importing adapter types.
type blobAdapter struct {
	store *source.BlobStore
}

func (b blobAdapter) Put(data []byte) (app.BlobRef, error) {
	ref, err := b.store.Put(data)
	if err != nil {
		return app.BlobRef{}, err
	}
	return app.BlobRef{SHA256: ref.SHA256, Size: ref.Size, Path: ref.Path}, nil
}

// entryListenerDetails adapts entry.Manager's detailed listener status to
// app.ListenerDetailSource so failure codes survive the app layer.
type entryListenerDetails struct {
	mgr *entry.Manager
}

func (d entryListenerDetails) ListenerDetail(entryID int64) (app.ListenerDetail, bool) {
	detail, ok := d.mgr.DetailOf(entryID)
	if !ok {
		return app.ListenerDetail{}, false
	}
	return app.ListenerDetail{Code: detail.Code, Addr: detail.Addr}, true
}
