package domain

import (
	"bytes"
	"fmt"
	"strings"
	"time"
)

// AI-entry reachability is a manual, on-demand check: "can this node's outbound
// reach the public entry point of OpenAI / Anthropic / Gemini / Grok /
// WorkBuddy?".
//
// It answers nothing else. A pass proves that an anonymous request from the
// node reached the expected endpoint; it cannot prove that any account, API
// key, plan or model is usable, and it never feeds node health, purity, quality
// tier or routing. The built-in targets, the status vocabulary and the
// classification heuristics live here so the adapters only transport bytes.

// ReachabilityStatus is the classification of one AI-entry probe.
type ReachabilityStatus string

const (
	// ReachabilityPass means the expected response for this target arrived and
	// carried the marker that identifies the real API entry point.
	ReachabilityPass ReachabilityStatus = "pass"
	// ReachabilityWarn means an HTTP response arrived but its intent is
	// inconclusive: an unexpected status, throttling, a redirect that was not
	// followed, or a response whose source cannot be confirmed.
	ReachabilityWarn ReachabilityStatus = "warn"
	// ReachabilityFail means an explicit refusal, a server error, or a
	// transport failure (DNS/connect/TLS) before any usable response.
	ReachabilityFail ReachabilityStatus = "fail"
	// ReachabilityChallenge means an anti-bot challenge intercepted the request,
	// so the API entry point was never reached. It is kept separate from fail
	// because it says nothing about whether the provider refused the exit IP.
	ReachabilityChallenge ReachabilityStatus = "challenge"
	// ReachabilityUnknown means no usable result: no response at all, a missing
	// item in an aggregate, or a locally unsupported check.
	ReachabilityUnknown ReachabilityStatus = "unknown"
)

// Valid reports whether s is a known reachability status.
func (s ReachabilityStatus) Valid() bool {
	switch s {
	case ReachabilityPass, ReachabilityWarn, ReachabilityFail, ReachabilityChallenge, ReachabilityUnknown:
		return true
	}
	return false
}

// Severity orders statuses from best (0) to worst (4) so an aggregate can pick
// the worst item: challenge > fail > warn > unknown > pass.
//
// An unrecognized value is scored like unknown rather than pass, so a typo can
// never be summarized as success.
func (s ReachabilityStatus) Severity() int {
	switch s {
	case ReachabilityPass:
		return 0
	case ReachabilityUnknown:
		return 1
	case ReachabilityWarn:
		return 2
	case ReachabilityFail:
		return 3
	case ReachabilityChallenge:
		return 4
	default:
		return 1
	}
}

const (
	// DefaultReachabilityTimeoutMS bounds one target end to end (dial, TLS,
	// headers and the retained body prefix).
	DefaultReachabilityTimeoutMS = 10000
	// DefaultReachabilityHeaderTimeoutMS bounds the wait for response headers.
	DefaultReachabilityHeaderTimeoutMS = 6000
)

// ReachabilityTarget is one built-in AI-entry endpoint. All of them are HTTPS,
// anonymous and read-only: no API key, cookie or user credential is ever sent.
type ReachabilityTarget struct {
	// Key is the stable identifier (openai, anthropic, gemini, grok, workbuddy).
	Key string
	// Name is the human-readable service name.
	Name string
	// URL is the endpoint probed with Method.
	URL string
	// Method is the HTTP method; the built-in targets all use GET.
	Method string
	// AllowedStatuses lists the status codes that can identify the expected
	// entry point. A code outside this list is never classified as pass.
	AllowedStatuses []int
	// TimeoutMS bounds the whole target request; zero means the default.
	TimeoutMS int
	// HeaderTimeoutMS bounds the wait for response headers; zero means the
	// default.
	HeaderTimeoutMS int
}

// DefaultReachabilityTargets returns the built-in AI-entry targets. Each call
// returns a fresh slice (and fresh AllowedStatuses slices) so callers can
// customize their copy without affecting the next caller.
//
// Expected responses (plan §5.2) — verify against sanitized real samples before
// release; providers change their responses:
//
//	openai     401 + OpenAI auth-error envelope
//	anthropic  400/401/405 + Anthropic API-error envelope (plain 404 is warn)
//	gemini     200 + Google Discovery document
//	grok       401 + xAI auth-error envelope
//	workbuddy  200 + WorkBuddy landing page (data-wb-injected bootstrap markers)
func DefaultReachabilityTargets() []ReachabilityTarget {
	return []ReachabilityTarget{
		{
			Key:             "openai",
			Name:            "OpenAI",
			URL:             "https://api.openai.com/v1/models",
			Method:          "GET",
			AllowedStatuses: []int{401},
			TimeoutMS:       DefaultReachabilityTimeoutMS,
			HeaderTimeoutMS: DefaultReachabilityHeaderTimeoutMS,
		},
		{
			Key:             "anthropic",
			Name:            "Anthropic",
			URL:             "https://api.anthropic.com/v1/messages",
			Method:          "GET",
			AllowedStatuses: []int{400, 401, 405},
			TimeoutMS:       DefaultReachabilityTimeoutMS,
			HeaderTimeoutMS: DefaultReachabilityHeaderTimeoutMS,
		},
		{
			Key:             "gemini",
			Name:            "Gemini",
			URL:             "https://generativelanguage.googleapis.com/$discovery/rest?version=v1beta",
			Method:          "GET",
			AllowedStatuses: []int{200},
			TimeoutMS:       DefaultReachabilityTimeoutMS,
			HeaderTimeoutMS: DefaultReachabilityHeaderTimeoutMS,
		},
		{
			Key:             "grok",
			Name:            "Grok",
			URL:             "https://api.x.ai/v1/models",
			Method:          "GET",
			AllowedStatuses: []int{401},
			TimeoutMS:       DefaultReachabilityTimeoutMS,
			HeaderTimeoutMS: DefaultReachabilityHeaderTimeoutMS,
		},
		{
			// WorkBuddy is a site-gateway (APISIX/EdgeOne) that serves both the
			// web app and the API the desktop client talks to, so the landing
			// page is the honest "did this exit reach the real entry" signal:
			// an anonymous API call has no stable expected answer, while the
			// page carries provider-specific markers.
			Key:             "workbuddy",
			Name:            "WorkBuddy",
			URL:             "https://www.workbuddy.ai/",
			Method:          "GET",
			AllowedStatuses: []int{200},
			TimeoutMS:       DefaultReachabilityTimeoutMS,
			HeaderTimeoutMS: DefaultReachabilityHeaderTimeoutMS,
		},
	}
}

// IsBuiltInReachabilityTarget reports whether key names one of the built-in
// AI-entry targets. The classifier keys its expectations off the target key, so
// an unknown key is an input error rather than a "warn" result.
func IsBuiltInReachabilityTarget(key string) bool {
	key = strings.TrimSpace(key)
	for _, target := range DefaultReachabilityTargets() {
		if target.Key == key {
			return true
		}
	}
	return false
}

// ReachabilityItem is the result of probing one target.
type ReachabilityItem struct {
	Target string             `json:"target"`
	Name   string             `json:"name"`
	Status ReachabilityStatus `json:"status"`
	// HTTPStatus is the response status code, or nil when no response arrived.
	HTTPStatus *int `json:"http_status"`
	// LatencyMS is the time from request start to response headers, or nil when
	// the request never completed.
	LatencyMS *int64 `json:"latency_ms"`
	// Message is a short, credential-free explanation of the classification.
	Message string `json:"message"`
	// CFRay is the Cloudflare ray id when the response carried one.
	CFRay string `json:"cf_ray,omitempty"`
}

// NodeReachability is the latest reachability result of one node. Exactly one
// record per node is kept: a new check replaces the previous row.
type NodeReachability struct {
	NodeKey   NodeKey            `json:"node_key"`
	CheckedAt time.Time          `json:"checked_at"`
	Status    ReachabilityStatus `json:"status"`
	Items     []ReachabilityItem `json:"items"`
	// ExitIP is the node's exit IP at check time. A later, different exit IP
	// makes this result stale and it must be re-measured instead of reused.
	ExitIP string `json:"exit_ip,omitempty"`
	// ExitCountry is the exit country used for routing at check time: the
	// configured country when set, otherwise the measured one.
	ExitCountry string `json:"exit_country,omitempty"`
	// Stale marks a result that is no longer current, for example because the
	// node's exit IP or routed exit country changed after the check. It is
	// computed when the result is read, never persisted, so a re-check clears
	// it by writing a record measured against the current exit.
	Stale bool `json:"stale,omitempty"`
	// StaleReason names why Stale is set; empty when the result is current.
	StaleReason string `json:"stale_reason,omitempty"`
}

// ReachabilityStaleExitChanged is the StaleReason used when the node's exit IP
// or routed exit country changed after the check ran.
const ReachabilityStaleExitChanged = "exit_changed"

// ReachabilityResultTTL is how long a persisted reachability result may be
// reused as current evidence. It is shared by the reachability cache, the
// published service index and the runtime/new-connection gate so every reader
// applies one freshness rule.
const ReachabilityResultTTL = 600 * time.Second

// NormalizeExitCountry returns the canonical country code used when comparing
// a node's current exit with the exit recorded by a reachability result.
// Configured country codes and measured profiles use different casings (for
// example "JP" vs "jp"), so every exit-signature comparison folds case.
func NormalizeExitCountry(country string) string {
	return strings.ToLower(strings.TrimSpace(country))
}

// ExitSignatureMatches reports whether a recorded exit IP/country still
// describes the current exit. This is the single exit-signature comparison
// shared by reachability reads and the published service index.
func ExitSignatureMatches(recordedIP, recordedCountry, currentIP, currentCountry string) bool {
	return strings.TrimSpace(recordedIP) == strings.TrimSpace(currentIP) &&
		NormalizeExitCountry(recordedCountry) == NormalizeExitCountry(currentCountry)
}

// ReachabilityResultFresh reports whether a result checked at checkedAt is
// still usable at now. A zero or future checked_at is not fresh (clock moved
// backwards), and a result at or after ttl is expired.
func ReachabilityResultFresh(checkedAt, now time.Time, ttl time.Duration) bool {
	if checkedAt.IsZero() {
		return false
	}
	age := now.Sub(checkedAt)
	return age >= 0 && age < ttl
}

// AggregateReachability summarizes per-target items into the overall status:
// every built-in target must pass for the aggregate to pass, otherwise the
// worst item wins (challenge > fail > warn > unknown > pass).
//
// A missing built-in target counts as unknown, so an incomplete list never
// aggregates to pass. Items naming targets outside the built-in set are still
// considered (they can only make the result worse).
func AggregateReachability(items []ReachabilityItem) ReachabilityStatus {
	worst := ReachabilityPass
	seen := make(map[string]bool, len(items))
	for _, item := range items {
		status := item.Status
		if !status.Valid() {
			status = ReachabilityUnknown
		}
		seen[strings.TrimSpace(item.Target)] = true
		if status.Severity() > worst.Severity() {
			worst = status
		}
	}
	// Every built-in target is part of one check, so a missing one is an
	// unknown result rather than an implicit pass.
	if ReachabilityUnknown.Severity() > worst.Severity() {
		for _, target := range DefaultReachabilityTargets() {
			if !seen[target.Key] {
				return ReachabilityUnknown
			}
		}
	}
	return worst
}

// ClassifyTargetProbe classifies one observed HTTP response for target.
//
// statusCode is the response status (0 means no response arrived), header may
// use any field-name case (net/http's canonical form or a lower-cased map both
// work), and body is the retained prefix (at most 8 KiB) which may be empty or
// truncated mid-JSON.
//
// The returned message is operator-facing, short and credential-free.
func ClassifyTargetProbe(target ReachabilityTarget, statusCode int, header map[string][]string, body []byte) (status ReachabilityStatus, message, cfRay string) {
	cfRay = headerValue(header, "cf-ray")
	if statusCode <= 0 {
		return ReachabilityUnknown, "没有收到 HTTP 响应", cfRay
	}
	// A challenge is checked before anything else: the status line of a
	// challenge page (403/503) must not be reported as a refusal of the exit IP.
	if challenged, challengeMessage := detectChallenge(statusCode, header, body); challenged {
		return ReachabilityChallenge, challengeMessage, cfRay
	}
	switch {
	case isRedirectStatus(statusCode):
		return ReachabilityWarn, fmt.Sprintf("收到 HTTP %d 重定向；未跟随重定向", statusCode), cfRay
	case statusCode == 429:
		return ReachabilityWarn, "请求被限流（HTTP 429）", cfRay
	case statusCode >= 500:
		return ReachabilityFail, fmt.Sprintf("目标返回服务端错误（HTTP %d）", statusCode), cfRay
	case statusCode == 403:
		return ReachabilityFail, "目标明确拒绝了该请求（HTTP 403），且没有挑战特征", cfRay
	case statusCode == 404:
		return ReachabilityWarn, "目标返回 HTTP 404，无法确认是否到达预期 API 入口", cfRay
	}
	if statusAllowed(target.AllowedStatuses, statusCode) {
		if matched, featureMessage := expectedResponseFeature(target.Key, statusCode, body); matched {
			return ReachabilityPass, featureMessage, cfRay
		}
		return ReachabilityWarn, fmt.Sprintf("收到预期的 HTTP %d，但响应中没有可识别的 API 特征", statusCode), cfRay
	}
	return ReachabilityWarn, fmt.Sprintf("收到 HTTP %d 响应，无法确认是否到达预期 API", statusCode), cfRay
}

// expectedResponseFeature reports whether a response in an allowed status code
// carries the marker that identifies the provider's real API entry point, plus
// the pass message to show. Features are matched on the retained body prefix
// only, so they must be stable tokens rather than a full JSON schema check.
func expectedResponseFeature(key string, statusCode int, body []byte) (bool, string) {
	switch strings.TrimSpace(key) {
	case "openai":
		if statusCode == 401 && hasOpenAIAuthErrorFeature(body) {
			return true, "OpenAI 入口返回了预期的未认证响应"
		}
	case "anthropic":
		switch statusCode {
		case 400, 401, 405:
			if hasAnthropicAPIErrorFeature(body) {
				return true, "Anthropic 入口返回了预期的 API 错误响应"
			}
		}
	case "gemini":
		if statusCode == 200 && hasDiscoveryDocumentFeature(body) {
			return true, "Gemini 公共 Discovery 入口返回了预期文档"
		}
	case "grok":
		if statusCode == 401 && hasGrokAuthErrorFeature(body) {
			return true, "Grok 入口返回了预期的未认证响应"
		}
	case "workbuddy":
		if statusCode == 200 && hasWorkBuddyPageFeature(body) {
			return true, "WorkBuddy 入口返回了预期页面"
		}
	}
	return false, ""
}

// hasOpenAIAuthErrorFeature recognizes api.openai.com's JSON error envelope for
// an anonymous request:
//
//	{"error":{"message":"You didn't provide an API key ...",
//	          "type":"invalid_request_error","param":null,"code":"invalid_api_key"}}
//
// Only stable tokens are matched because the retained body is a prefix and may
// be truncated mid-JSON. If OpenAI changes the wording, adjust these markers
// together with the target's AllowedStatuses.
func hasOpenAIAuthErrorFeature(body []byte) bool {
	b := bytes.ToLower(body)
	if bytes.Contains(b, []byte(`"invalid_api_key"`)) {
		return true
	}
	if bytes.Contains(b, []byte(`"invalid_request_error"`)) && bytes.Contains(b, []byte(`"error"`)) {
		return true
	}
	return bytes.Contains(b, []byte(`"error"`)) && bytes.Contains(b, []byte(`api key`))
}

// hasAnthropicAPIErrorFeature recognizes Anthropic's error envelope:
//
//	{"type":"error","error":{"type":"authentication_error","message":"x-api-key header is required"}}
//
// 400/401/405 for a GET on /v1/messages only means "expected API" when this
// envelope is present; a bare 404 stays warn (handled by the caller).
func hasAnthropicAPIErrorFeature(body []byte) bool {
	b := bytes.ToLower(body)
	for _, marker := range []string{
		`"authentication_error"`,
		`"invalid_request_error"`,
		`"permission_error"`,
		`"not_found_error"`,
		`"rate_limit_error"`,
		`"overloaded_error"`,
		`"api_error"`,
	} {
		if bytes.Contains(b, []byte(marker)) {
			return true
		}
	}
	if bytes.Contains(b, []byte(`"type"`)) && bytes.Contains(b, []byte(`"error"`)) && bytes.Contains(b, []byte(`"message"`)) {
		return true
	}
	return bytes.Contains(b, []byte(`x-api-key`))
}

// hasGrokAuthErrorFeature recognizes api.x.ai's anonymous 401. xAI is
// OpenAI-compatible, so the OpenAI-shaped envelope is accepted as well as the
// flatter gateways that answer {"code":"Unauthenticated","error":"..."}.
func hasGrokAuthErrorFeature(body []byte) bool {
	b := bytes.ToLower(body)
	for _, marker := range []string{
		`"invalid_api_key"`,
		`"unauthenticated"`,
		`"unauthorized"`,
		`"authentication_error"`,
	} {
		if bytes.Contains(b, []byte(marker)) {
			return true
		}
	}
	if !bytes.Contains(b, []byte(`"error"`)) {
		return false
	}
	return bytes.Contains(b, []byte(`auth`)) ||
		bytes.Contains(b, []byte(`api key`)) ||
		bytes.Contains(b, []byte(`api_key`))
}

// hasDiscoveryDocumentFeature recognizes a Google Discovery document. The
// generativelanguage v1beta document is far larger than the retained prefix,
// but every marker below sits in its first bytes:
//
//	{"kind":"discovery#restDescription","discoveryVersion":"v1",
//	 "id":"generativelanguage:v1beta","name":"generativelanguage",
//	 "version":"v1beta","rootUrl":"https://generativelanguage.googleapis.com/", ...}
func hasDiscoveryDocumentFeature(body []byte) bool {
	b := bytes.ToLower(body)
	if bytes.Contains(b, []byte(`discovery#restdescription`)) {
		return true
	}
	if bytes.Contains(b, []byte(`"discoveryversion"`)) && bytes.Contains(b, []byte(`"kind"`)) {
		return true
	}
	return bytes.Contains(b, []byte(`generativelanguage`)) && bytes.Contains(b, []byte(`"rooturl"`))
}

// hasWorkBuddyPageFeature recognizes the real workbuddy.ai landing page. The
// page is generated by WorkBuddy's own edge (APISIX behind EdgeOne) and starts
// with its injected bootstrap scripts, so `data-wb-injected` sits within the
// first few hundred bytes; the <title> and canonical URL follow in <head>.
//
// The provider name alone is not proof (a captive portal could echo it), so a
// pass requires both the name and one WorkBuddy-specific marker. The <title> is
// deliberately not required: a rewording would fail a page that is otherwise
// clearly the real entry.
func hasWorkBuddyPageFeature(body []byte) bool {
	b := bytes.ToLower(body)
	if !bytes.Contains(b, []byte(`workbuddy`)) {
		return false
	}
	if bytes.Contains(b, []byte(`data-wb-injected`)) {
		return true
	}
	return bytes.Contains(b, []byte(`rel="canonical"`)) &&
		bytes.Contains(b, []byte(`www.workbuddy.ai`))
}

// detectChallenge reports whether the response is an anti-bot challenge, i.e.
// the request never reached the provider's API.
//
// Cf's explicit cf-mitigated: challenge header is reliable on its own. Page
// markers are only trusted on 403/503, because the same strings on a 200 would
// be the real page. server: cloudflare plus cf-ray alone proves nothing —
// ordinary API responses are also served through Cloudflare.
func detectChallenge(statusCode int, header map[string][]string, body []byte) (bool, string) {
	if mitigated := strings.ToLower(headerValue(header, "cf-mitigated")); strings.Contains(mitigated, "challenge") {
		return true, "响应被 Cloudflare 挑战拦截（cf-mitigated: challenge）"
	}
	if statusCode != 403 && statusCode != 503 {
		return false, ""
	}
	b := bytes.ToLower(body)
	switch {
	case bytes.Contains(b, []byte(`_cf_chl_opt`)):
		return true, "响应页面包含 Cloudflare 挑战脚本（_cf_chl_opt）"
	case bytes.Contains(b, []byte(`cf-chl`)):
		return true, "响应页面包含 Cloudflare 挑战标记（cf-chl）"
	case bytes.Contains(b, []byte(`just a moment`)):
		return true, "响应页面是 Cloudflare 的 Just a moment 挑战页"
	}
	return false, ""
}

// headerValue returns the first value of an HTTP field name, matching case
// insensitively so callers may pass net/http's canonical form ("Cf-Ray") or an
// already lower-cased map.
func headerValue(header map[string][]string, name string) string {
	if len(header) == 0 {
		return ""
	}
	if values, ok := header[name]; ok && len(values) > 0 {
		return strings.TrimSpace(values[0])
	}
	for key, values := range header {
		if strings.EqualFold(key, name) && len(values) > 0 {
			return strings.TrimSpace(values[0])
		}
	}
	return ""
}

func isRedirectStatus(statusCode int) bool {
	return statusCode >= 300 && statusCode < 400
}

func statusAllowed(allowed []int, statusCode int) bool {
	for _, code := range allowed {
		if code == statusCode {
			return true
		}
	}
	return false
}
