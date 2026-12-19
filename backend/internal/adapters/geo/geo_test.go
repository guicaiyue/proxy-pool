package geo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestResolveBatchFallbackCacheAndTTL(t *testing.T) {
	var batchCalls, fallbackCalls atomic.Int32
	var batchIPs [][]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/batch":
			batchCalls.Add(1)
			var ips []string
			if err := json.NewDecoder(r.Body).Decode(&ips); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			batchIPs = append(batchIPs, ips)
			items := make([]map[string]any, 0, len(ips))
			for _, ip := range ips {
				if ip == "2.2.2.2" {
					items = append(items, map[string]any{"status": "fail", "query": ip, "message": "reserved range"})
					continue
				}
				items = append(items, map[string]any{
					"status": "success", "query": ip, "countryCode": "TW", "city": "Taipei",
					"lat": 25.053, "lon": 121.5259, "as": "AS3462 Chunghwa Telecom",
					"org": "Chunghwa Telecom", "proxy": false, "hosting": false, "mobile": false,
				})
			}
			_ = json.NewEncoder(w).Encode(items)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/ip/"):
			fallbackCalls.Add(1)
			ip := strings.TrimPrefix(r.URL.Path, "/ip/")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ip": ip, "success": true, "country_code": "JP", "city": "Tokyo",
				"latitude": 35.68, "longitude": 139.69,
				"connection": map[string]any{"asn": 9009, "org": "M247 Europe SRL"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	r := NewResolver(time.Hour)
	now := time.Unix(1700000000, 0)
	r.now = func() time.Time { return now }
	opts := app.GeoOptions{
		BatchURL: srv.URL + "/batch", FallbackURL: srv.URL + "/ip/{ip}",
		TimeoutMS: 2000, Concurrency: 2,
	}
	got := r.Resolve(t.Context(), []string{"1.1.1.1", "2.2.2.2", "1.1.1.1", "not-an-ip"}, opts)
	if len(got) != 2 {
		t.Fatalf("resolved = %#v, want 2 entries", got)
	}
	if batchCalls.Load() != 1 || fallbackCalls.Load() != 1 {
		t.Fatalf("batch calls=%d fallback calls=%d", batchCalls.Load(), fallbackCalls.Load())
	}
	if len(batchIPs) != 1 || len(batchIPs[0]) != 2 {
		t.Fatalf("batch ips = %v", batchIPs)
	}
	p1 := got["1.1.1.1"]
	if p1.Country != "TW" || p1.Latitude == nil || *p1.Latitude != 25.053 || p1.NetworkType != domain.NetworkTypeResidential || p1.GeoSource != "ip-api" {
		t.Fatalf("batch profile = %+v", p1)
	}
	p2 := got["2.2.2.2"]
	if p2.Country != "JP" || p2.NetworkType != domain.NetworkTypeDatacenter || p2.GeoSource != "ipwho" {
		t.Fatalf("fallback profile = %+v", p2)
	}

	// A second call within TTL is served from cache without network requests.
	got2 := r.Resolve(t.Context(), []string{"1.1.1.1", "2.2.2.2"}, opts)
	if len(got2) != 2 || batchCalls.Load() != 1 || fallbackCalls.Load() != 1 {
		t.Fatalf("cache hit failed: got=%d batch=%d fallback=%d", len(got2), batchCalls.Load(), fallbackCalls.Load())
	}
	// After TTL expiry the IPs are queried again.
	now = now.Add(2 * time.Hour)
	_ = r.Resolve(t.Context(), []string{"1.1.1.1"}, opts)
	if batchCalls.Load() != 2 {
		t.Fatalf("batch calls after ttl = %d, want 2", batchCalls.Load())
	}
	// Disabling cache forces another request.
	r.SetTTL(0)
	_ = r.Resolve(t.Context(), []string{"1.1.1.1"}, opts)
	if batchCalls.Load() != 3 {
		t.Fatalf("batch calls with ttl=0 = %d, want 3", batchCalls.Load())
	}
}

func TestResolveHandlesBatchFailureViaFallback(t *testing.T) {
	var fallbackCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			http.Error(w, "rate limited", http.StatusTooManyRequests)
			return
		}
		fallbackCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ip": "8.8.8.8", "success": true, "country_code": "US", "city": "",
			"latitude": 37.4, "longitude": -122.0,
			"connection": map[string]any{"asn": 15169, "org": "Google LLC"},
		})
	}))
	defer srv.Close()

	r := NewResolver(time.Hour)
	got := r.Resolve(t.Context(), []string{"8.8.8.8"}, app.GeoOptions{
		BatchURL: srv.URL + "/batch", FallbackURL: srv.URL + "/ip/{ip}", TimeoutMS: 2000,
	})
	if len(got) != 1 || got["8.8.8.8"].Country != "US" || fallbackCalls.Load() != 1 {
		t.Fatalf("got=%#v fallback=%d", got, fallbackCalls.Load())
	}
}

func TestResolveNoEndpointsReturnsEmpty(t *testing.T) {
	r := NewResolver(time.Hour)
	got := r.Resolve(t.Context(), []string{"1.1.1.1"}, app.GeoOptions{})
	if len(got) != 0 {
		t.Fatalf("got=%#v, want empty", got)
	}
}
