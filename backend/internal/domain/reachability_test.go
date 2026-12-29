package domain

import (
	"bytes"
	"strings"
	"testing"
)

func reachTarget(t *testing.T, key string) ReachabilityTarget {
	t.Helper()
	for _, target := range DefaultReachabilityTargets() {
		if target.Key == key {
			return target
		}
	}
	t.Fatalf("no built-in target %q", key)
	return ReachabilityTarget{}
}

func TestReachabilityStatusValidAndSeverity(t *testing.T) {
	all := []ReachabilityStatus{
		ReachabilityPass, ReachabilityWarn, ReachabilityFail, ReachabilityChallenge, ReachabilityUnknown,
	}
	for _, s := range all {
		if !s.Valid() {
			t.Errorf("%q should be valid", s)
		}
	}
	for _, s := range []ReachabilityStatus{"", "PASS", "ok", "failed"} {
		if s.Valid() {
			t.Errorf("%q should not be valid", s)
		}
	}
	// Severity order: challenge > fail > warn > unknown > pass.
	order := []struct {
		status ReachabilityStatus
		want   int
	}{
		{ReachabilityPass, 0},
		{ReachabilityUnknown, 1},
		{ReachabilityWarn, 2},
		{ReachabilityFail, 3},
		{ReachabilityChallenge, 4},
	}
	for _, tc := range order {
		if got := tc.status.Severity(); got != tc.want {
			t.Errorf("%q severity = %d, want %d", tc.status, got, tc.want)
		}
	}
	for i := 1; i < len(order); i++ {
		if order[i].status.Severity() <= order[i-1].status.Severity() {
			t.Errorf("severity not strictly increasing at %q", order[i].status)
		}
	}
	// An unknown value is scored like unknown, never like pass.
	if got := ReachabilityStatus("bogus").Severity(); got != ReachabilityUnknown.Severity() {
		t.Errorf("invalid severity = %d, want %d", got, ReachabilityUnknown.Severity())
	}
}

func TestDefaultReachabilityTargets(t *testing.T) {
	targets := DefaultReachabilityTargets()
	if len(targets) != 5 {
		t.Fatalf("targets = %d, want 5", len(targets))
	}
	want := []struct {
		key     string
		name    string
		url     string
		allowed []int
	}{
		{"openai", "OpenAI", "https://api.openai.com/v1/models", []int{401}},
		{"anthropic", "Anthropic", "https://api.anthropic.com/v1/messages", []int{400, 401, 405}},
		{"gemini", "Gemini", "https://generativelanguage.googleapis.com/$discovery/rest?version=v1beta", []int{200}},
		{"grok", "Grok", "https://api.x.ai/v1/models", []int{401}},
		{"workbuddy", "WorkBuddy", "https://www.workbuddy.ai/", []int{200}},
	}
	for i, w := range want {
		got := targets[i]
		if got.Key != w.key || got.Name != w.name || got.URL != w.url {
			t.Errorf("target[%d] = %+v, want key=%s name=%s url=%s", i, got, w.key, w.name, w.url)
		}
		if got.Method != "GET" {
			t.Errorf("target[%d] method = %q, want GET", i, got.Method)
		}
		if len(got.AllowedStatuses) != len(w.allowed) {
			t.Errorf("target[%d] allowed = %v, want %v", i, got.AllowedStatuses, w.allowed)
			continue
		}
		for j, code := range w.allowed {
			if got.AllowedStatuses[j] != code {
				t.Errorf("target[%d] allowed = %v, want %v", i, got.AllowedStatuses, w.allowed)
			}
		}
		if got.TimeoutMS != DefaultReachabilityTimeoutMS || got.HeaderTimeoutMS != DefaultReachabilityHeaderTimeoutMS {
			t.Errorf("target[%d] timeouts = %d/%d, want %d/%d", i, got.TimeoutMS, got.HeaderTimeoutMS,
				DefaultReachabilityTimeoutMS, DefaultReachabilityHeaderTimeoutMS)
		}
		if !strings.HasPrefix(got.URL, "https://") {
			t.Errorf("target[%d] url is not https: %q", i, got.URL)
		}
	}
	// Each call returns an independent copy.
	targets[0].URL = "https://mutated.example/"
	targets[0].AllowedStatuses[0] = 200
	again := DefaultReachabilityTargets()
	if again[0].URL != "https://api.openai.com/v1/models" || again[0].AllowedStatuses[0] != 401 {
		t.Fatalf("DefaultReachabilityTargets shares state between calls: %+v", again[0])
	}
}

func TestIsBuiltInReachabilityTarget(t *testing.T) {
	for _, key := range []string{"openai", "anthropic", "gemini", "grok", "workbuddy"} {
		if !IsBuiltInReachabilityTarget(key) {
			t.Errorf("%q should be built-in", key)
		}
	}
	for _, key := range []string{"", "OpenAI", "unknown", "openai-v2"} {
		if IsBuiltInReachabilityTarget(key) {
			t.Errorf("%q should not be built-in", key)
		}
	}
	// Surrounding whitespace is tolerated, like every other key in the store.
	if !IsBuiltInReachabilityTarget(" openai ") {
		t.Error("surrounding whitespace should be trimmed")
	}
}

func TestClassifyTargetProbe(t *testing.T) {
	openAIError := `{"error":{"message":"You didn't provide an API key. You need to provide your API key in an Authorization header using Bearer auth.","type":"invalid_request_error","param":null,"code":"invalid_api_key"}}`
	anthropicAuthError := `{"type":"error","error":{"type":"authentication_error","message":"x-api-key header is required"}}`
	anthropicBadRequest := `{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: Field required"}}`
	grokError := `{"code":"Unauthenticated","error":"No authorization header was provided."}`
	discovery := `{"kind":"discovery#restDescription","discoveryVersion":"v1","id":"generativelanguage:v1beta","name":"generativelanguage","version":"v1beta","rootUrl":"https://generativelanguage.googleapis.com/"}`
	challengePage := `<!DOCTYPE html><html><head><title>Just a moment...</title></head><body><script>window._cf_chl_opt={cvId:'3'};</script></body></html>`
	// Prefix of the real https://www.workbuddy.ai/ response (2026-12-29): the
	// edge injects its bootstrap scripts into <head> before anything else.
	workBuddyPage := `<!DOCTYPE html><html lang="en-US"><head><script type="text/javascript" data-wb-injected="onetrust-loader">(function(){})()</script><title>WorkBuddy - AI Agent for Everyday Office Work</title><link rel="canonical" href="https://www.workbuddy.ai/"/>`

	cases := []struct {
		name        string
		target      string
		code        int
		header      map[string][]string
		body        string
		want        ReachabilityStatus
		wantRay     string
		wantMessage string
	}{
		// Expected responses -------------------------------------------------
		{
			name: "openai 401 with auth error feature", target: "openai", code: 401,
			header: map[string][]string{"cf-ray": {"8f1c2d3e4f5a6b7c-SJC"}},
			body:   openAIError, want: ReachabilityPass, wantRay: "8f1c2d3e4f5a6b7c-SJC",
		},
		{
			// The retained body is a prefix and may stop mid-JSON; the stable
			// tokens must still classify.
			name: "openai 401 truncated prefix", target: "openai", code: 401,
			body: `{"error":{"message":"You didn't provide an API key. You need to provide your API key in an Authorization hea`,
			want: ReachabilityPass,
		},
		{
			name: "openai 401 without feature", target: "openai", code: 401,
			body: `<html><body>unauthorized</body></html>`, want: ReachabilityWarn,
		},
		{
			name: "anthropic 401 with authentication_error", target: "anthropic", code: 401,
			body: anthropicAuthError, want: ReachabilityPass,
		},
		{
			name: "anthropic 400 with invalid_request_error", target: "anthropic", code: 400,
			body: anthropicBadRequest, want: ReachabilityPass,
		},
		{
			name: "anthropic 405 with error envelope", target: "anthropic", code: 405,
			body: anthropicAuthError, want: ReachabilityPass,
		},
		{
			name: "anthropic 405 without feature", target: "anthropic", code: 405,
			body: `Method Not Allowed`, want: ReachabilityWarn,
		},
		{
			name: "anthropic 404 is warn", target: "anthropic", code: 404,
			body: anthropicAuthError, want: ReachabilityWarn,
		},
		{
			name: "gemini 200 discovery document", target: "gemini", code: 200,
			body: discovery, want: ReachabilityPass,
		},
		{
			// A huge document is read as an 8 KiB prefix; the discovery markers
			// sit in the first bytes, so the prefix must still pass.
			name: "gemini 200 huge truncated discovery", target: "gemini", code: 200,
			body: discovery + `"schemas":{` + strings.Repeat(" ", 16<<10), want: ReachabilityPass,
		},
		{
			name: "gemini 200 without discovery feature", target: "gemini", code: 200,
			body: `{"hello":"world"}`, want: ReachabilityWarn,
		},
		{
			name: "gemini 204 is warn", target: "gemini", code: 204,
			want: ReachabilityWarn,
		},
		{
			name: "grok 401 with unauthenticated error", target: "grok", code: 401,
			body: grokError, want: ReachabilityPass,
		},
		{
			name: "grok 401 with openai shaped error", target: "grok", code: 401,
			body: openAIError, want: ReachabilityPass,
		},
		{
			name: "grok 401 without feature", target: "grok", code: 401,
			body: `{}`, want: ReachabilityWarn,
		},
		{
			name: "workbuddy 200 landing page", target: "workbuddy", code: 200,
			body: workBuddyPage, want: ReachabilityPass,
		},
		{
			// The retained body is an 8 KiB prefix of a ~25 KiB page; the
			// injected bootstrap marker sits in the first bytes.
			name: "workbuddy 200 huge truncated page", target: "workbuddy", code: 200,
			body: workBuddyPage + strings.Repeat(" ", 32<<10), want: ReachabilityPass,
		},
		{
			// A captive portal or a generic CDN page may echo the provider name
			// without being the real entry.
			name: "workbuddy 200 name without marker", target: "workbuddy", code: 200,
			body: `<html><head><title>workbuddy login</title></head></html>`, want: ReachabilityWarn,
		},
		{
			name: "workbuddy 200 unrelated page", target: "workbuddy", code: 200,
			body: `{"hello":"world"}`, want: ReachabilityWarn,
		},
		{
			name: "workbuddy 404 apisix route not found is warn", target: "workbuddy", code: 404,
			body: `{"error_msg":"404 Route Not Found"}`, want: ReachabilityWarn,
		},
		{
			name: "workbuddy 403 refusal", target: "workbuddy", code: 403,
			body: `{"error_msg":"forbidden"}`, want: ReachabilityFail,
		},

		// Challenges ---------------------------------------------------------
		{
			name: "openai 403 cf-mitigated challenge header", target: "openai", code: 403,
			header: map[string][]string{"Cf-Mitigated": {"challenge"}, "CF-Ray": {"8f1c2d3e4f5a6b7c-SJC"}},
			body:   `anything`, want: ReachabilityChallenge, wantRay: "8f1c2d3e4f5a6b7c-SJC",
		},
		{
			name: "openai 403 challenge page", target: "openai", code: 403,
			header: map[string][]string{"server": {"cloudflare"}},
			body:   challengePage, want: ReachabilityChallenge,
		},
		{
			name: "openai 503 cf-chl marker", target: "openai", code: 503,
			body: `<html><div class="cf-chl-widget"></div></html>`, want: ReachabilityChallenge,
		},
		{
			// server: cloudflare plus cf-ray is an ordinary Cloudflare response,
			// not a challenge.
			name: "openai 403 cloudflare headers only is not challenge", target: "openai", code: 403,
			header: map[string][]string{"Server": {"cloudflare"}, "Cf-Ray": {"8f1c2d3e4f5a6b7c-SJC"}},
			body:   `{"error":"forbidden"}`, want: ReachabilityFail, wantRay: "8f1c2d3e4f5a6b7c-SJC",
		},
		{
			// The same markers on a 200 would be the real page.
			name: "openai 200 challenge markers are not challenge", target: "openai", code: 200,
			body: challengePage, want: ReachabilityWarn,
		},

		// Refusals, throttling, redirects, server errors ----------------------
		{
			name: "openai 403 plain", target: "openai", code: 403,
			body: `{"error":"forbidden"}`, want: ReachabilityFail,
		},
		{
			name: "openai 429 throttled", target: "openai", code: 429,
			body: `{"error":{"message":"Rate limit reached"}}`, want: ReachabilityWarn,
		},
		{
			name: "openai 500", target: "openai", code: 500,
			body: `internal error`, want: ReachabilityFail,
		},
		{
			name: "openai 503 without challenge", target: "openai", code: 503,
			body: `Service Unavailable`, want: ReachabilityFail,
		},
		{
			name: "openai 301 redirect", target: "openai", code: 301,
			header: map[string][]string{"Location": {"https://api.openai.com/v1/models/"}}, want: ReachabilityWarn,
		},
		{
			name: "openai 302 redirect", target: "openai", code: 302,
			header: map[string][]string{"location": {"https://elsewhere.example/"}}, want: ReachabilityWarn,
		},
		{
			name: "openai 200 unexpected", target: "openai", code: 200,
			body: openAIError, want: ReachabilityWarn,
		},
		{
			name: "openai no response", target: "openai", code: 0,
			want: ReachabilityUnknown,
		},
		{
			name: "gemini 401 unconfirmed source", target: "gemini", code: 401,
			body: `{"error":"unauthenticated"}`, want: ReachabilityWarn,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := reachTarget(t, tc.target)
			status, message, cfRay := ClassifyTargetProbe(target, tc.code, tc.header, []byte(tc.body))
			if status != tc.want {
				t.Fatalf("status = %q, want %q (message %q)", status, tc.want, message)
			}
			if cfRay != tc.wantRay {
				t.Errorf("cf-ray = %q, want %q", cfRay, tc.wantRay)
			}
			if strings.TrimSpace(message) == "" {
				t.Error("message is empty")
			}
			if tc.wantMessage != "" && !strings.Contains(message, tc.wantMessage) {
				t.Errorf("message = %q, want it to contain %q", message, tc.wantMessage)
			}
			// Messages are persisted and shown in the panel: they must never
			// leak the target URL or a credential.
			if strings.Contains(message, "http://") || strings.Contains(message, "https://") {
				t.Errorf("message leaks a URL: %q", message)
			}
		})
	}
}

func TestClassifyTargetProbeHeaderCaseInsensitive(t *testing.T) {
	target := reachTarget(t, "openai")
	// Canonical net/http keys, lower-case keys and mixed-case keys must all
	// yield the same ray id.
	for _, header := range []map[string][]string{
		{"Cf-Ray": {"abc-123"}},
		{"cf-ray": {"abc-123"}},
		{"CF-RAY": {"abc-123"}},
	} {
		_, _, ray := ClassifyTargetProbe(target, 401, header, nil)
		if ray != "abc-123" {
			t.Errorf("header %v: ray = %q", header, ray)
		}
	}
	if _, _, ray := ClassifyTargetProbe(target, 401, nil, nil); ray != "" {
		t.Errorf("nil header ray = %q", ray)
	}
	// cf-mitigated is matched case-insensitively as well.
	for _, header := range []map[string][]string{
		{"CF-Mitigated": {"challenge"}},
		{"cf-mitigated": {"Challenge"}},
	} {
		status, _, _ := ClassifyTargetProbe(target, 403, header, nil)
		if status != ReachabilityChallenge {
			t.Errorf("header %v: status = %q, want challenge", header, status)
		}
	}
}

func TestClassifyTargetProbeUnknownTargetKeyNeverPasses(t *testing.T) {
	target := ReachabilityTarget{Key: "unknown", Name: "Unknown", AllowedStatuses: []int{401}}
	status, message, _ := ClassifyTargetProbe(target, 401, nil, []byte(`{"error":{"code":"invalid_api_key"}}`))
	if status != ReachabilityWarn {
		t.Fatalf("unknown target status = %q, want warn (message %q)", status, message)
	}
}

func TestAggregateReachability(t *testing.T) {
	item := func(target string, status ReachabilityStatus) ReachabilityItem {
		return ReachabilityItem{Target: target, Status: status}
	}
	all := func(status ReachabilityStatus) []ReachabilityItem {
		// Built from the live target list so adding a provider cannot silently
		// turn "all pass" into "unknown" here.
		targets := DefaultReachabilityTargets()
		items := make([]ReachabilityItem, 0, len(targets))
		for _, target := range targets {
			items = append(items, item(target.Key, status))
		}
		return items
	}
	passAll := all(ReachabilityPass)
	with := func(overrides map[string]ReachabilityStatus) []ReachabilityItem {
		out := append([]ReachabilityItem(nil), passAll...)
		for i := range out {
			if status, ok := overrides[out[i].Target]; ok {
				out[i].Status = status
			}
		}
		return out
	}

	cases := []struct {
		name  string
		items []ReachabilityItem
		want  ReachabilityStatus
	}{
		{"all pass", passAll, ReachabilityPass},
		{"empty", nil, ReachabilityUnknown},
		{"missing one target is unknown, never pass", passAll[:len(passAll)-1], ReachabilityUnknown},
		{"missing three targets", passAll[:1], ReachabilityUnknown},
		{
			"challenge beats fail",
			with(map[string]ReachabilityStatus{
				"openai": ReachabilityChallenge, "anthropic": ReachabilityFail, "grok": ReachabilityWarn,
			}),
			ReachabilityChallenge,
		},
		{
			"fail beats warn",
			with(map[string]ReachabilityStatus{
				"anthropic": ReachabilityWarn, "gemini": ReachabilityFail,
			}),
			ReachabilityFail,
		},
		{
			"warn beats unknown",
			with(map[string]ReachabilityStatus{
				"openai": ReachabilityUnknown, "anthropic": ReachabilityWarn,
			}),
			ReachabilityWarn,
		},
		{
			"unknown beats pass",
			with(map[string]ReachabilityStatus{"gemini": ReachabilityUnknown}),
			ReachabilityUnknown,
		},
		{
			"missing target does not hide a worse item",
			[]ReachabilityItem{item("openai", ReachabilityChallenge), item("anthropic", ReachabilityPass)},
			ReachabilityChallenge,
		},
		{
			"duplicate target takes the worst",
			append(append([]ReachabilityItem(nil), passAll...), item("openai", ReachabilityFail)),
			ReachabilityFail,
		},
		{
			"invalid item status is unknown",
			with(map[string]ReachabilityStatus{"grok": ReachabilityStatus("bogus")}),
			ReachabilityUnknown,
		},
		{
			"extra target outside the built-in set still counts",
			append(append([]ReachabilityItem{}, passAll...), item("mistral", ReachabilityFail)),
			ReachabilityFail,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := AggregateReachability(tc.items); got != tc.want {
				t.Fatalf("aggregate = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAggregateReachabilityOrderIndependence(t *testing.T) {
	// Cover every built-in target so the aggregate sees a complete list.
	base := make([]ReachabilityItem, 0, len(DefaultReachabilityTargets()))
	for _, target := range DefaultReachabilityTargets() {
		base = append(base, ReachabilityItem{Target: target.Key, Status: ReachabilityPass})
	}
	for i := range base {
		if base[i].Target == "anthropic" {
			base[i].Status = ReachabilityFail
		}
		if base[i].Target == "gemini" {
			base[i].Status = ReachabilityWarn
		}
	}
	want := AggregateReachability(base)
	reversed := make([]ReachabilityItem, len(base))
	for i := range base {
		reversed[len(base)-1-i] = base[i]
	}
	if got := AggregateReachability(reversed); got != want {
		t.Fatalf("reversed aggregate = %q, want %q", got, want)
	}
	if want != ReachabilityFail {
		t.Fatalf("aggregate = %q, want fail", want)
	}
}

// The body handed to the classifier is a prefix: ensure a marker that only
// appears past the retained window does not turn an unconfirmed response into
// a pass (the adapter truncates at 8 KiB).
func TestClassifyTargetProbeMarkerPastPrefixWindow(t *testing.T) {
	target := reachTarget(t, "openai")
	prefix := append(bytes.Repeat([]byte(" "), 8192), []byte(`{"error":{"code":"invalid_api_key"}}`)...)
	status, message, _ := ClassifyTargetProbe(target, 401, nil, prefix[:8192])
	if status != ReachabilityWarn {
		t.Fatalf("status = %q, want warn (message %q)", status, message)
	}
	// The untruncated body would have matched; this pins the behavior the
	// adapter's 8 KiB prefix limit relies on.
	if status, _, _ := ClassifyTargetProbe(target, 401, nil, prefix); status != ReachabilityPass {
		t.Fatalf("untruncated status = %q, want pass", status)
	}
}
