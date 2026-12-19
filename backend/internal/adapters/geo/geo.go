// Package geo implements app.GeoResolver: control-plane exit IP enrichment.
//
// The hot path is one batch request for all new exit IPs (ip-api.com/batch by
// default) plus a per-IP fallback (ipwho.is by default) when the batch fails or
// omits an IP. Results are cached per exit IP with a TTL and concurrent sweeps
// share one request per IP; geo failures never affect node health.
package geo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	defaultTimeoutMS   = 5000
	defaultConcurrency = 8
	maxConcurrency     = 16
	batchSize          = 100
	maxBodyBytes       = 2 << 20
)

type cacheEntry struct {
	profile domain.ExitProfile
	at      time.Time
}

// Resolver implements app.GeoResolver.
type Resolver struct {
	mu    sync.Mutex
	ttl   time.Duration
	cache map[string]cacheEntry
	now   func() time.Time
}

var _ app.GeoResolver = (*Resolver)(nil)

// NewResolver creates a resolver with a cache TTL. ttl <= 0 disables caching.
func NewResolver(ttl time.Duration) *Resolver {
	if ttl < 0 {
		ttl = 0
	}
	return &Resolver{ttl: ttl, cache: make(map[string]cacheEntry), now: time.Now}
}

// SetTTL updates the cache TTL (called from settings on each probe sweep).
func (r *Resolver) SetTTL(ttl time.Duration) {
	if r == nil {
		return
	}
	if ttl < 0 {
		ttl = 0
	}
	r.mu.Lock()
	r.ttl = ttl
	r.mu.Unlock()
}

func (r *Resolver) cached(ip string) (domain.ExitProfile, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ttl <= 0 {
		return domain.ExitProfile{}, false
	}
	e, ok := r.cache[ip]
	if !ok || r.now().Sub(e.at) >= r.ttl {
		return domain.ExitProfile{}, false
	}
	return e.profile, true
}

func (r *Resolver) store(ip string, p domain.ExitProfile) {
	if r == nil {
		return
	}
	r.mu.Lock()
	if r.ttl > 0 {
		r.cache[ip] = cacheEntry{profile: p, at: r.now()}
	}
	r.mu.Unlock()
}

// Resolve enriches exit IPs. Missing or failed IPs are simply absent from the
// returned map.
func (r *Resolver) Resolve(ctx context.Context, ips []string, opts app.GeoOptions) map[string]domain.ExitProfile {
	out := make(map[string]domain.ExitProfile, len(ips))
	if r == nil {
		return out
	}
	seen := make(map[string]bool, len(ips))
	misses := make([]string, 0, len(ips))
	for _, raw := range ips {
		ip := strings.TrimSpace(raw)
		if ip == "" || seen[ip] || net.ParseIP(ip) == nil {
			continue
		}
		seen[ip] = true
		if p, ok := r.cached(ip); ok {
			out[ip] = p
			continue
		}
		misses = append(misses, ip)
	}
	if len(misses) == 0 {
		return out
	}
	timeout := time.Duration(opts.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = defaultTimeoutMS * time.Millisecond
	}
	client := &http.Client{Timeout: timeout}

	remaining := misses
	if strings.TrimSpace(opts.BatchURL) != "" {
		remaining = r.batch(ctx, client, opts.BatchURL, misses, out)
	}
	if len(remaining) > 0 && strings.TrimSpace(opts.FallbackURL) != "" {
		conc := opts.Concurrency
		if conc <= 0 {
			conc = defaultConcurrency
		}
		if conc > maxConcurrency {
			conc = maxConcurrency
		}
		r.fallback(ctx, client, opts.FallbackURL, remaining, conc, out)
	}
	for ip, p := range out {
		p.ExitIP = ip
		if p.NetworkType == "" {
			p.NetworkType = domain.NetworkTypeUnknown
		}
		out[ip] = p
		r.store(ip, p)
	}
	return out
}

// batch POSTs IPs to the ip-api style batch endpoint and returns the IPs that
// still need fallback.
func (r *Resolver) batch(ctx context.Context, client *http.Client, batchURL string, ips []string, out map[string]domain.ExitProfile) []string {
	remaining := make([]string, 0, len(ips))
	for start := 0; start < len(ips); start += batchSize {
		end := start + batchSize
		if end > len(ips) {
			end = len(ips)
		}
		chunk := ips[start:end]
		got, err := r.batchChunk(ctx, client, batchURL, chunk)
		if err != nil {
			remaining = append(remaining, chunk...)
			continue
		}
		for _, ip := range chunk {
			if p, ok := got[ip]; ok {
				out[ip] = p
			} else {
				remaining = append(remaining, ip)
			}
		}
	}
	return remaining
}

func (r *Resolver) batchChunk(ctx context.Context, client *http.Client, batchURL string, ips []string) (map[string]domain.ExitProfile, error) {
	body, err := json.Marshal(ips)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, batchURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "proxy-pool-geo/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("geo batch status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) > maxBodyBytes {
		return nil, errors.New("geo batch response too large")
	}
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil, fmt.Errorf("geo batch decode: %w", err)
	}
	got := make(map[string]domain.ExitProfile, len(items))
	for i, item := range items {
		var meta struct {
			Status  string `json:"status"`
			Query   string `json:"query"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(item, &meta)
		if meta.Status == "fail" {
			continue
		}
		p, err := domain.ParseExitProfile(item)
		if err != nil {
			continue
		}
		ip := strings.TrimSpace(p.ExitIP)
		if ip == "" && i < len(ips) {
			ip = ips[i]
		}
		if ip == "" || (meta.Query != "" && strings.TrimSpace(meta.Query) != ip) {
			if meta.Query != "" {
				ip = strings.TrimSpace(meta.Query)
			}
		}
		if ip == "" {
			continue
		}
		p.ExitIP = ip
		if p.GeoSource == "" {
			p.GeoSource = "ip-api"
		}
		got[ip] = p
	}
	return got, nil
}

func (r *Resolver) fallback(ctx context.Context, client *http.Client, tmpl string, ips []string, conc int, out map[string]domain.ExitProfile) {
	jobs := make(chan string)
	var wg sync.WaitGroup
	for w := 0; w < conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ip := range jobs {
				p, err := r.fetchOne(ctx, client, tmpl, ip)
				if err != nil {
					continue
				}
				r.mu.Lock()
				out[ip] = p
				r.mu.Unlock()
			}
		}()
	}
	for _, ip := range ips {
		select {
		case jobs <- ip:
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return
		}
	}
	close(jobs)
	wg.Wait()
}

func (r *Resolver) fetchOne(ctx context.Context, client *http.Client, tmpl, ip string) (domain.ExitProfile, error) {
	url := strings.ReplaceAll(tmpl, "{ip}", ip)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return domain.ExitProfile{}, err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "proxy-pool-geo/1.0")
	resp, err := client.Do(req)
	if err != nil {
		return domain.ExitProfile{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return domain.ExitProfile{}, fmt.Errorf("geo fallback status %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return domain.ExitProfile{}, err
	}
	if int64(len(raw)) > maxBodyBytes {
		return domain.ExitProfile{}, errors.New("geo fallback response too large")
	}
	p, err := domain.ParseExitProfile(raw)
	if err != nil {
		return domain.ExitProfile{}, err
	}
	p.ExitIP = ip
	if p.GeoSource == "" {
		p.GeoSource = "ipwho"
	}
	return p, nil
}
