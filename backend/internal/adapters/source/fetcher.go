package source

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	// DefaultUserAgent is used when neither the source options nor request
	// headers specify one.
	DefaultUserAgent = "proxy-pool/1.0"
	// DefaultTimeoutMS is the fetch timeout when source options leave it unset.
	DefaultTimeoutMS = 20000
	// DefaultMaxBytes is the fetch body cap when source options leave it unset.
	DefaultMaxBytes int64 = 4 << 20
	// DefaultMaxRedirects caps redirect hops followed by the fetcher.
	DefaultMaxRedirects = 3
)

// Fetch error classes.
const (
	FetchClassInvalidURL   = "invalid_url"
	FetchClassUnsupported  = "unsupported"
	FetchClassDNS          = "dns"
	FetchClassTimeout      = "timeout"
	FetchClassNetwork      = "network"
	FetchClassTLS          = "tls"
	FetchClassRedirect     = "redirect"
	FetchClassHTTPStatus   = "http_status"
	FetchClassTooLarge     = "too_large"
	FetchClassEmpty        = "empty"
	FetchClassFileNotFound = "file_not_found"
	FetchClassFileDenied   = "file_denied"
	FetchClassFileRead     = "file_read"
)

// FetchError classifies a fetch failure for retry/backoff decisions. Messages
// never contain URLs, headers, credentials or filesystem paths.
type FetchError struct {
	Class      string
	Status     int
	Temporary  bool
	RetryAfter time.Duration
	Message    string
	Err        error
}

func (e *FetchError) Error() string {
	if e.Message != "" {
		return e.Class + ": " + e.Message
	}
	return e.Class
}

func (e *FetchError) Unwrap() error { return e.Err }

// ClassifyFetchError returns the class and whether retrying may help.
func ClassifyFetchError(err error) (class string, retryable bool) {
	var fe *FetchError
	if errors.As(err, &fe) {
		return fe.Class, fe.Temporary
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return FetchClassTimeout, true
	}
	return FetchClassNetwork, true
}

// Fetcher implements app.SourceFetcher.
type Fetcher struct {
	// Client is an optional base HTTP client (tests inject one). Its
	// CheckRedirect is replaced by the bounded http/https policy.
	Client *http.Client
	// AllowFiles enables SourceKindFile. Default false so file reads are
	// opt-in at wiring time.
	AllowFiles bool
	// FileRoots optionally restricts file sources to these absolute
	// directories. Empty means any absolute path is allowed when AllowFiles.
	FileRoots []string
	// Now returns the clock; defaults to time.Now.
	Now func() time.Time
	// MaxRedirects caps redirect hops; defaults to DefaultMaxRedirects.
	MaxRedirects int
}

var _ app.SourceFetcher = (*Fetcher)(nil)

func (f *Fetcher) now() time.Time {
	if f != nil && f.Now != nil {
		return f.Now().UTC()
	}
	return time.Now().UTC()
}

func (f *Fetcher) maxRedirects() int {
	if f != nil && f.MaxRedirects > 0 {
		return f.MaxRedirects
	}
	return DefaultMaxRedirects
}

// Fetch retrieves one source payload with conditional-request support.
func (f *Fetcher) Fetch(ctx context.Context, req app.FetchRequest) (app.FetchResult, error) {
	opts := req.Source.Options
	timeout := time.Duration(opts.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = DefaultTimeoutMS * time.Millisecond
	}
	maxBytes := opts.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxBytes
	}
	switch req.Source.Kind {
	case domain.SourceKindURL, "":
		return f.fetchHTTP(ctx, req, timeout, maxBytes, opts.UserAgent)
	case domain.SourceKindFile:
		return f.fetchFile(ctx, req, maxBytes)
	case domain.SourceKindManual:
		return app.FetchResult{}, &FetchError{Class: FetchClassUnsupported, Message: "manual sources do not fetch external payloads", Temporary: false}
	default:
		return app.FetchResult{}, &FetchError{Class: FetchClassUnsupported, Message: "unknown source kind"}
	}
}

func (f *Fetcher) fetchHTTP(ctx context.Context, req app.FetchRequest, timeout time.Duration, maxBytes int64, userAgent string) (app.FetchResult, error) {
	u, err := url.Parse(strings.TrimSpace(req.Source.URL))
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return app.FetchResult{}, &FetchError{Class: FetchClassInvalidURL, Message: "url must be http or https"}
	}
	rctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(rctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return app.FetchResult{}, &FetchError{Class: FetchClassInvalidURL, Message: "invalid request"}
	}
	authSet := false
	for k, v := range req.Headers {
		if k == "" {
			continue
		}
		if strings.EqualFold(k, "Host") {
			httpReq.Host = v
			continue
		}
		if strings.EqualFold(k, "Authorization") {
			authSet = true
		}
		httpReq.Header.Set(k, v)
	}
	if !authSet {
		if u.User != nil {
			// Credentials embedded in the source URL are sent as Basic auth.
			httpReq.Header.Set("Authorization", basicAuth(u.User.Username(), passwordOf(u.User)))
		}
	}
	if userAgent == "" {
		userAgent = DefaultUserAgent
	}
	if httpReq.Header.Get("User-Agent") == "" {
		httpReq.Header.Set("User-Agent", userAgent)
	}
	if req.ETag != "" {
		httpReq.Header.Set("If-None-Match", req.ETag)
	}
	if req.LastModified != "" {
		httpReq.Header.Set("If-Modified-Since", req.LastModified)
	}

	client := f.httpClient()
	resp, err := client.Do(httpReq)
	if err != nil {
		return app.FetchResult{}, classifyHTTPError(rctx, err)
	}
	defer func() { _ = resp.Body.Close() }()

	switch resp.StatusCode {
	case http.StatusNotModified:
		out := app.FetchResult{
			NotModified:  true,
			ETag:         firstNonEmpty(resp.Header.Get("ETag"), req.ETag),
			LastModified: firstNonEmpty(resp.Header.Get("Last-Modified"), req.LastModified),
		}
		return out, nil
	case http.StatusOK:
		body, err := readBounded(resp.Body, maxBytes)
		if err != nil {
			return app.FetchResult{}, err
		}
		sum := sha256.Sum256(body)
		return app.FetchResult{
			Body:         body,
			ETag:         resp.Header.Get("ETag"),
			LastModified: resp.Header.Get("Last-Modified"),
			SHA256:       hex.EncodeToString(sum[:]),
			Bytes:        int64(len(body)),
		}, nil
	default:
		fe := &FetchError{
			Class:     FetchClassHTTPStatus,
			Status:    resp.StatusCode,
			Message:   fmt.Sprintf("status %d", resp.StatusCode),
			Temporary: temporaryStatus(resp.StatusCode),
		}
		if ra := resp.Header.Get("Retry-After"); ra != "" {
			fe.RetryAfter = parseRetryAfter(ra, f.now())
		}
		return app.FetchResult{}, fe
	}
}

func (f *Fetcher) fetchFile(ctx context.Context, req app.FetchRequest, maxBytes int64) (app.FetchResult, error) {
	if f == nil || !f.AllowFiles {
		return app.FetchResult{}, &FetchError{Class: FetchClassUnsupported, Message: "file sources are disabled"}
	}
	loc := strings.TrimSpace(req.Source.URL)
	if strings.HasPrefix(loc, "file://") {
		u, err := url.Parse(loc)
		if err != nil || u.Path == "" {
			return app.FetchResult{}, &FetchError{Class: FetchClassInvalidURL, Message: "invalid file url"}
		}
		loc = u.Path
	}
	if loc == "" || !filepath.IsAbs(loc) || strings.ContainsRune(loc, 0) {
		return app.FetchResult{}, &FetchError{Class: FetchClassInvalidURL, Message: "file source must be an absolute path"}
	}
	clean := filepath.Clean(loc)
	if len(f.FileRoots) > 0 {
		allowed := false
		for _, root := range f.FileRoots {
			absRoot, err := filepath.Abs(root)
			if err != nil {
				continue
			}
			rel, err := filepath.Rel(absRoot, clean)
			if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				allowed = true
				break
			}
		}
		if !allowed {
			return app.FetchResult{}, &FetchError{Class: FetchClassFileDenied, Message: "file path is outside the allowed roots"}
		}
	}
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return app.FetchResult{}, &FetchError{Class: FetchClassTimeout, Temporary: true, Message: "fetch timed out"}
		}
		return app.FetchResult{}, &FetchError{Class: FetchClassNetwork, Temporary: true, Message: "fetch canceled"}
	}
	fi, err := os.Stat(clean)
	if err != nil {
		return app.FetchResult{}, classifyFileError(err)
	}
	if fi.IsDir() {
		return app.FetchResult{}, &FetchError{Class: FetchClassFileDenied, Message: "source path is a directory"}
	}
	if fi.Size() > maxBytes {
		return app.FetchResult{}, &FetchError{Class: FetchClassTooLarge, Message: fmt.Sprintf("payload exceeds %d bytes", maxBytes)}
	}
	etag := fmt.Sprintf(`W/"%x-%x"`, fi.ModTime().UnixNano(), fi.Size())
	lastMod := fi.ModTime().UTC().Format(http.TimeFormat)
	if req.ETag != "" && req.ETag == etag {
		return app.FetchResult{NotModified: true, ETag: etag, LastModified: lastMod}, nil
	}
	fh, err := os.Open(clean)
	if err != nil {
		return app.FetchResult{}, classifyFileError(err)
	}
	defer func() { _ = fh.Close() }()
	body, err := readBounded(fh, maxBytes)
	if err != nil {
		return app.FetchResult{}, err
	}
	sum := sha256.Sum256(body)
	return app.FetchResult{
		Body:         body,
		ETag:         etag,
		LastModified: lastMod,
		SHA256:       hex.EncodeToString(sum[:]),
		Bytes:        int64(len(body)),
	}, nil
}

func (f *Fetcher) httpClient() *http.Client {
	var c http.Client
	if f != nil && f.Client != nil {
		c = *f.Client
	}
	if c.Transport == nil {
		if tr, ok := http.DefaultTransport.(*http.Transport); ok {
			c.Transport = tr.Clone()
		}
	}
	c.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) > f.maxRedirects() {
			return &FetchError{Class: FetchClassRedirect, Message: "too many redirects"}
		}
		if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
			return &FetchError{Class: FetchClassRedirect, Message: "redirect to non-http scheme"}
		}
		return nil
	}
	return &c
}

func readBounded(r io.Reader, maxBytes int64) ([]byte, error) {
	lr := io.LimitReader(r, maxBytes+1)
	body, err := io.ReadAll(lr)
	if err != nil {
		var fe *FetchError
		if errors.As(err, &fe) {
			return nil, fe
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, &FetchError{Class: FetchClassTimeout, Temporary: true, Message: "fetch timed out", Err: err}
		}
		return nil, &FetchError{Class: FetchClassNetwork, Temporary: true, Message: "read failed", Err: err}
	}
	if int64(len(body)) > maxBytes {
		return nil, &FetchError{Class: FetchClassTooLarge, Message: fmt.Sprintf("payload exceeds %d bytes", maxBytes)}
	}
	if len(body) == 0 {
		return nil, &FetchError{Class: FetchClassEmpty, Message: "empty payload"}
	}
	return body, nil
}

func classifyHTTPError(ctx context.Context, err error) error {
	var fe *FetchError
	if errors.As(err, &fe) {
		return fe
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return &FetchError{Class: FetchClassTimeout, Temporary: true, Message: "fetch timed out", Err: err}
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		if ue.Timeout() {
			return &FetchError{Class: FetchClassTimeout, Temporary: true, Message: "fetch timed out", Err: err}
		}
		msg := ue.Err.Error()
		lower := strings.ToLower(msg)
		switch {
		case strings.Contains(lower, "no such host"):
			return &FetchError{Class: FetchClassDNS, Temporary: true, Message: "dns lookup failed", Err: err}
		case strings.Contains(lower, "certificate"), strings.Contains(lower, "tls"), strings.Contains(lower, "x509"):
			return &FetchError{Class: FetchClassTLS, Temporary: true, Message: "tls handshake failed", Err: err}
		default:
			return &FetchError{Class: FetchClassNetwork, Temporary: true, Message: "request failed", Err: err}
		}
	}
	return &FetchError{Class: FetchClassNetwork, Temporary: true, Message: "request failed", Err: err}
}

func classifyFileError(err error) error {
	switch {
	case errors.Is(err, os.ErrNotExist):
		return &FetchError{Class: FetchClassFileNotFound, Message: "file not found", Err: err}
	case errors.Is(err, os.ErrPermission):
		return &FetchError{Class: FetchClassFileDenied, Message: "permission denied", Err: err}
	default:
		return &FetchError{Class: FetchClassFileRead, Message: "file read failed", Err: err}
	}
}

func temporaryStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusRequestTimeout, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

func parseRetryAfter(value string, now time.Time) time.Duration {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0
	}
	if secs, err := time.ParseDuration(value + "s"); err == nil && secs >= 0 {
		return secs
	}
	if t, err := http.ParseTime(value); err == nil {
		d := t.Sub(now)
		if d > 0 {
			return d
		}
	}
	return 0
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func passwordOf(u *url.Userinfo) string {
	if u == nil {
		return ""
	}
	p, _ := u.Password()
	return p
}

func basicAuth(user, pass string) string {
	req, _ := http.NewRequest(http.MethodGet, "http://example.invalid", nil)
	req.SetBasicAuth(user, pass)
	return req.Header.Get("Authorization")
}
