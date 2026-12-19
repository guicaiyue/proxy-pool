package source

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func urlSource(u string, opts domain.SourceOptions) domain.Source {
	return domain.Source{ID: 1, Name: "test", URL: u, Kind: domain.SourceKindURL, Options: opts}
}

func fileSource(path string, opts domain.SourceOptions) domain.Source {
	return domain.Source{ID: 1, Name: "test-file", URL: path, Kind: domain.SourceKindFile, Options: opts}
}

func TestFetchHTTPSuccessConditionalAndHeaders(t *testing.T) {
	var gotUA, gotCustom, gotIfNoneMatch, gotIfModifiedSince string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUA = r.Header.Get("User-Agent")
		gotCustom = r.Header.Get("X-Token")
		gotIfNoneMatch = r.Header.Get("If-None-Match")
		gotIfModifiedSince = r.Header.Get("If-Modified-Since")
		if r.Header.Get("If-None-Match") == `"etag-1"` {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"etag-1"`)
		w.Header().Set("Last-Modified", "Wed, 17 Dec 2026 10:00:00 GMT")
		_, _ = io.WriteString(w, "payload-body")
	}))
	defer srv.Close()

	f := &Fetcher{Now: func() time.Time { return time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC) }}
	opts := domain.SourceOptions{UserAgent: "test-ua/1", TimeoutMS: 3000, MaxBytes: 1024}
	res, err := f.Fetch(context.Background(), app.FetchRequest{
		Source:  urlSource(srv.URL+"/sub", opts),
		Headers: map[string]string{"X-Token": "secret-header"},
	})
	if err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	if string(res.Body) != "payload-body" || res.Bytes != 12 || res.NotModified {
		t.Fatalf("fetch result = %+v", res)
	}
	sum := sha256.Sum256([]byte("payload-body"))
	if res.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("sha256 = %s", res.SHA256)
	}
	if res.ETag != `"etag-1"` || res.LastModified != "Wed, 17 Dec 2026 10:00:00 GMT" {
		t.Fatalf("validators = %q %q", res.ETag, res.LastModified)
	}
	if gotUA != "test-ua/1" || gotCustom != "secret-header" {
		t.Fatalf("headers sent: ua=%q token=%q", gotUA, gotCustom)
	}
	if gotIfNoneMatch != "" || gotIfModifiedSince != "" {
		t.Fatalf("unexpected conditional headers on first fetch")
	}

	// Conditional request -> 304.
	res2, err := f.Fetch(context.Background(), app.FetchRequest{
		Source: urlSource(srv.URL+"/sub", opts), ETag: `"etag-1"`, LastModified: "Wed, 17 Dec 2026 10:00:00 GMT",
	})
	if err != nil {
		t.Fatalf("conditional Fetch: %v", err)
	}
	if !res2.NotModified || len(res2.Body) != 0 || res2.ETag != `"etag-1"` {
		t.Fatalf("conditional result = %+v", res2)
	}
	if gotIfNoneMatch != `"etag-1"` || gotIfModifiedSince == "" {
		t.Fatalf("conditional headers not sent: %q %q", gotIfNoneMatch, gotIfModifiedSince)
	}

	// Default UA when options omit it.
	gotUA = ""
	if _, err := f.Fetch(context.Background(), app.FetchRequest{Source: urlSource(srv.URL, domain.SourceOptions{TimeoutMS: 3000, MaxBytes: 1024})}); err != nil {
		t.Fatal(err)
	}
	if gotUA != DefaultUserAgent {
		t.Fatalf("default UA = %q, want %q", gotUA, DefaultUserAgent)
	}
}

func TestFetchHTTPErrorsAndClassification(t *testing.T) {
	ctx := context.Background()
	mux := http.NewServeMux()
	mux.HandleFunc("/status/500", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "7")
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("/status/404", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	mux.HandleFunc("/big", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("a"), 4096))
	})
	mux.HandleFunc("/empty", func(w http.ResponseWriter, r *http.Request) {})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		_, _ = w.Write([]byte("late"))
	})
	mux.HandleFunc("/redir3", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/redir2", http.StatusFound)
	})
	mux.HandleFunc("/redir2", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/redir1", http.StatusFound)
	})
	mux.HandleFunc("/redir1", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ok", http.StatusFound)
	})
	mux.HandleFunc("/redir4", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/redir5", http.StatusFound)
	})
	mux.HandleFunc("/redir5", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/redir4", http.StatusFound)
	})
	mux.HandleFunc("/redir-ftp", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "ftp://example.invalid/x")
		w.WriteHeader(http.StatusFound)
	})
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	f := &Fetcher{Now: func() time.Time { return time.Unix(1000, 0).UTC() }}
	fetch := func(path string, opts domain.SourceOptions) (app.FetchResult, error) {
		return f.Fetch(ctx, app.FetchRequest{Source: urlSource(srv.URL+path, opts)})
	}
	baseOpts := domain.SourceOptions{TimeoutMS: 3000, MaxBytes: 1024}

	_, err := fetch("/status/500", baseOpts)
	var fe *FetchError
	if !errors.As(err, &fe) || fe.Class != FetchClassHTTPStatus || fe.Status != 500 || !fe.Temporary || fe.RetryAfter != 7*time.Second {
		t.Fatalf("500 error = %#v", err)
	}
	if _, retryable := ClassifyFetchError(err); !retryable {
		t.Fatalf("500 should be retryable")
	}
	_, err = fetch("/status/404", baseOpts)
	if !errors.As(err, &fe) || fe.Class != FetchClassHTTPStatus || fe.Status != 404 || fe.Temporary {
		t.Fatalf("404 error = %#v", err)
	}
	if _, retryable := ClassifyFetchError(err); retryable {
		t.Fatalf("404 should not be retryable")
	}
	_, err = fetch("/big", domain.SourceOptions{TimeoutMS: 3000, MaxBytes: 64})
	if !errors.As(err, &fe) || fe.Class != FetchClassTooLarge || fe.Temporary {
		t.Fatalf("too large error = %#v", err)
	}
	_, err = fetch("/empty", baseOpts)
	if !errors.As(err, &fe) || fe.Class != FetchClassEmpty {
		t.Fatalf("empty body error = %#v", err)
	}
	_, err = fetch("/slow", domain.SourceOptions{TimeoutMS: 40, MaxBytes: 1024})
	if !errors.As(err, &fe) || fe.Class != FetchClassTimeout || !fe.Temporary {
		t.Fatalf("slow fetch error = %#v", err)
	}
	// 3 redirects are allowed.
	res, err := fetch("/redir3", baseOpts)
	if err != nil || string(res.Body) != "ok" {
		t.Fatalf("3 redirects = %+v, %v", res, err)
	}
	// 4 redirects exceed the cap.
	_, err = fetch("/redir4", baseOpts)
	if !errors.As(err, &fe) || fe.Class != FetchClassRedirect {
		t.Fatalf("redirect loop error = %#v", err)
	}
	// Redirect to a non-http scheme is rejected.
	_, err = fetch("/redir-ftp", baseOpts)
	if !errors.As(err, &fe) || fe.Class != FetchClassRedirect {
		t.Fatalf("redirect to ftp error = %#v", err)
	}
	// Invalid URLs.
	if _, err := f.Fetch(ctx, app.FetchRequest{Source: urlSource("ftp://example.invalid/x", baseOpts)}); !errors.As(err, &fe) || fe.Class != FetchClassInvalidURL {
		t.Fatalf("ftp url error = %#v", err)
	}
	if _, err := f.Fetch(ctx, app.FetchRequest{Source: urlSource("not a url", baseOpts)}); !errors.As(err, &fe) || fe.Class != FetchClassInvalidURL {
		t.Fatalf("bad url error = %#v", err)
	}
	if _, err := f.Fetch(ctx, app.FetchRequest{Source: domain.Source{URL: "https://x.example", Kind: "bogus"}}); !errors.As(err, &fe) || fe.Class != FetchClassUnsupported {
		t.Fatalf("bad kind error = %#v", err)
	}
}

func TestFetchFileSource(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dir := filepath.Join(root, "subs")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "list.yaml")
	content := []byte("proxies: []\n")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(root, "other.txt")
	if err := os.WriteFile(other, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := domain.SourceOptions{TimeoutMS: 3000, MaxBytes: 1024}

	// File sources are opt-in.
	if _, err := (&Fetcher{}).Fetch(ctx, app.FetchRequest{Source: fileSource(path, opts)}); err == nil {
		t.Fatalf("file source allowed by default")
	} else {
		var fe *FetchError
		if !errors.As(err, &fe) || fe.Class != FetchClassUnsupported {
			t.Fatalf("disabled file error = %#v", err)
		}
	}
	f := &Fetcher{AllowFiles: true, FileRoots: []string{dir}}
	res, err := f.Fetch(ctx, app.FetchRequest{Source: fileSource(path, opts)})
	if err != nil {
		t.Fatalf("file fetch: %v", err)
	}
	if !bytes.Equal(res.Body, content) || res.Bytes != int64(len(content)) || res.ETag == "" || res.LastModified == "" {
		t.Fatalf("file result = %+v", res)
	}
	sum := sha256.Sum256(content)
	if res.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("file sha = %s", res.SHA256)
	}
	// Conditional file fetch by computed ETag.
	res2, err := f.Fetch(ctx, app.FetchRequest{Source: fileSource(path, opts), ETag: res.ETag})
	if err != nil || !res2.NotModified || len(res2.Body) != 0 {
		t.Fatalf("conditional file = %+v, %v", res2, err)
	}
	// file:// URL accepted.
	if _, err := f.Fetch(ctx, app.FetchRequest{Source: fileSource("file://"+path, opts)}); err != nil {
		t.Fatalf("file:// fetch: %v", err)
	}
	// Outside allowlist denied.
	var fe *FetchError
	_, err = f.Fetch(ctx, app.FetchRequest{Source: fileSource(other, opts)})
	if !errors.As(err, &fe) || fe.Class != FetchClassFileDenied {
		t.Fatalf("outside root error = %#v", err)
	}
	// Relative path rejected.
	_, err = f.Fetch(ctx, app.FetchRequest{Source: fileSource("relative/list.yaml", opts)})
	if !errors.As(err, &fe) || fe.Class != FetchClassInvalidURL {
		t.Fatalf("relative path error = %#v", err)
	}
	// Missing file.
	_, err = f.Fetch(ctx, app.FetchRequest{Source: fileSource(filepath.Join(dir, "missing.yaml"), opts)})
	if !errors.As(err, &fe) || fe.Class != FetchClassFileNotFound || fe.Temporary {
		t.Fatalf("missing file error = %#v", err)
	}
	// Directory rejected.
	_, err = f.Fetch(ctx, app.FetchRequest{Source: fileSource(dir, opts)})
	if !errors.As(err, &fe) || fe.Class != FetchClassFileDenied {
		t.Fatalf("directory error = %#v", err)
	}
	// Too large.
	big := filepath.Join(dir, "big.yaml")
	if err := os.WriteFile(big, bytes.Repeat([]byte("z"), 2048), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = f.Fetch(ctx, app.FetchRequest{Source: fileSource(big, domain.SourceOptions{TimeoutMS: 1000, MaxBytes: 64})})
	if !errors.As(err, &fe) || fe.Class != FetchClassTooLarge {
		t.Fatalf("big file error = %#v", err)
	}
}

func TestRetryBackoffAndClassification(t *testing.T) {
	for attempt := 0; attempt < 3; attempt++ {
		d := RetryDelay(attempt)
		base := time.Minute << uint(attempt)
		lo, hi := time.Duration(float64(base)*0.8), time.Duration(float64(base)*1.2)
		if d < lo || d > hi {
			t.Errorf("RetryDelay(%d) = %v, want within [%v,%v]", attempt, d, lo, hi)
		}
	}
	if d := RetryDelay(50); d <= 0 || d > time.Duration(float64(MaxRetryDelay)*1.2) {
		t.Errorf("RetryDelay(50) = %v out of bounds", d)
	}
	now := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	if next := NextAttempt(now, 0); !next.After(now) || next.After(now.Add(2*time.Minute)) {
		t.Errorf("NextAttempt(0) = %v", next)
	}
	perm := &FetchError{Class: FetchClassHTTPStatus, Status: 404, Temporary: false}
	if got := NextAttemptAfterFailure(now, 0, perm); !got.IsZero() {
		t.Errorf("permanent error next attempt = %v", got)
	}
	retry := &FetchError{Class: FetchClassTimeout, Temporary: true}
	if got := NextAttemptAfterFailure(now, 0, retry); !got.After(now) {
		t.Errorf("retryable error next attempt = %v", got)
	}
	class, retryable := ClassifyFetchError(retry)
	if class != FetchClassTimeout || !retryable {
		t.Errorf("classify = %s %v", class, retryable)
	}
	if _, r := ClassifyFetchError(errors.New("plain")); !r {
		t.Errorf("plain error should be retryable")
	}
}

func TestFlightGroupSingleFlight(t *testing.T) {
	var g FlightGroup[string]
	var calls atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]string, 5)
	shared := make([]bool, 5)
	errs := make([]error, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], shared[i], errs[i] = g.Do("same", func() (string, error) {
				calls.Add(1)
				time.Sleep(20 * time.Millisecond)
				return "value", nil
			})
		}(i)
	}
	close(start)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("same key executed %d times, want 1", calls.Load())
	}
	nonShared := 0
	for i := 0; i < 5; i++ {
		if errs[i] != nil || results[i] != "value" {
			t.Fatalf("result %d = %q, %v", i, results[i], errs[i])
		}
		if !shared[i] {
			nonShared++
		}
	}
	if nonShared != 1 {
		t.Fatalf("non-shared callers = %d, want 1", nonShared)
	}
	// After completion, the next call executes again.
	if v, shared, err := g.Do("same", func() (string, error) { return "fresh", nil }); err != nil || v != "fresh" || shared {
		t.Fatalf("post-flight call = %q shared=%v err=%v", v, shared, err)
	}
	// Different keys run independently; errors propagate to waiters.
	var counts atomic.Int32
	var wg2 sync.WaitGroup
	wg2.Add(2)
	go func() {
		defer wg2.Done()
		_, _, _ = g.Do("a", func() (string, error) { counts.Add(1); return "a", errors.New("boom") })
	}()
	go func() {
		defer wg2.Done()
		_, _, _ = g.Do("b", func() (string, error) { counts.Add(1); return "b", nil })
	}()
	wg2.Wait()
	if counts.Load() != 2 {
		t.Fatalf("distinct keys count = %d", counts.Load())
	}
	if _, _, err := g.Do("err", func() (string, error) { return "", errors.New("boom") }); err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("error not propagated: %v", err)
	}
}

func TestBlobStore(t *testing.T) {
	dir := t.TempDir()
	b := NewBlobStore(dir)
	data := []byte("subscription payload")
	ref, err := b.Put(data)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	wantSHA := hex.EncodeToString(sum[:])
	if ref.SHA256 != wantSHA || ref.Size != int64(len(data)) || ref.Path != filepath.Join(dir, "blobs", "sha256", wantSHA) {
		t.Fatalf("ref = %+v", ref)
	}
	fi, err := os.Stat(ref.Path)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("blob file perm = %v, %v", fi.Mode().Perm(), err)
	}
	dfi, err := os.Stat(filepath.Join(dir, "blobs", "sha256"))
	if err != nil || dfi.Mode().Perm() != 0o700 {
		t.Fatalf("blob dir perm = %v, %v", dfi.Mode().Perm(), err)
	}
	got, err := b.Get(ref.SHA256)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("Get = %q, %v", got, err)
	}
	// Idempotent put and no leftover temp files.
	ref2, err := b.Put(data)
	if err != nil || ref2.Path != ref.Path {
		t.Fatalf("second Put = %+v, %v", ref2, err)
	}
	entries, err := os.ReadDir(filepath.Join(dir, "blobs", "sha256"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || strings.HasPrefix(entries[0].Name(), ".tmp") {
		t.Fatalf("unexpected blob dir entries: %v", entries)
	}
	ref3, err := b.Put([]byte("other"))
	if err != nil || ref3.SHA256 == ref.SHA256 {
		t.Fatalf("different content = %+v, %v", ref3, err)
	}
	if _, err := b.Get("deadbeef"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing blob err = %v", err)
	}
}
