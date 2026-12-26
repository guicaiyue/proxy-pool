// Package runtime owns the cheap control-plane snapshots and the hot engine
// lifecycle for proxy-pool: an atomic policy snapshot, an atomic health
// snapshot, one active sing-box-backed Engine with reference-counted drain,
// debounced single-flight engine reconciliation, and the four entry routing
// modes (random, sticky, specify, chain).
//
// Dependency direction: stdlib + internal/app + internal/domain. The package
// never imports a concrete engine adapter; adapters/singbox implements the
// EngineBuilder/Engine ports declared here.
package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Defaults for engine lifecycle tuning.
const (
	DefaultDrainTimeout = 30 * time.Second
	DefaultDebounce     = 300 * time.Millisecond
	DefaultRetryBase    = 1 * time.Second
	DefaultRetryMax     = 30 * time.Second
)

// Engine status states exposed through app.EngineStatus.State. They alias the
// app-layer constants so the two packages cannot drift.
const (
	EngineStateEmpty    = app.EngineStateEmpty
	EngineStateReady    = app.EngineStateReady
	EngineStateBuilding = app.EngineStateBuilding
	EngineStateFailed   = app.EngineStateFailed
	EngineStateDraining = app.EngineStateDraining
)

// Engine event types (match the documented SSE event names).
const (
	EventEngineRebuilt     = "engine.rebuilt"
	EventEngineBuildFailed = "engine.build_failed"
)

// Sentinel errors. Returned errors wrap both one of these and an *app.Error
// carrying the stable problem code, so errors.Is and app.CodeOf both work.
var (
	ErrNoAvailableNode   = errors.New("runtime: no available node")
	ErrTargetUnavailable = errors.New("runtime: target unavailable")
	ErrChainUnavailable  = errors.New("runtime: chain unavailable")
	ErrClosed            = errors.New("runtime: closed")
)

func codedError(code, detail string, sentinel error) error {
	ae := app.NewError(code, detail)
	if sentinel != nil {
		return fmt.Errorf("%w: %w", sentinel, ae)
	}
	return ae
}

// Dest is a dial destination. Host may be an IP literal or a domain name; a
// domain is forwarded verbatim to the outbound and never resolved locally.
type Dest struct {
	Host string
	Port uint16
}

// Engine is one compiled engine generation.
type Engine interface {
	// HasTag reports whether the engine exposes an outbound with this tag.
	HasTag(tag string) bool
	// DialContext dials dest through the outbound identified by tag. Domain
	// destinations are preserved as FQDN for the outbound to resolve.
	DialContext(ctx context.Context, tag, network string, dest Dest) (net.Conn, error)
	// Close cancels the engine context and closes the underlying box.
	Close() error
}

// EngineBuilder compiles a canonical domain.EngineSpec into an Engine.
// BuilderVersion and SingBoxVersion participate in the engine hash (see
// domain.EngineHash); ValidateOutbound checks one outbound in isolation so a
// bad node never poisons a whole box build.
type EngineBuilder interface {
	BuilderVersion() string
	SingBoxVersion() string
	ValidateOutbound(ctx context.Context, spec domain.OutboundSpec) error
	Build(ctx context.Context, spec domain.EngineSpec) (Engine, error)
}

// EngineEvent is the runtime-level engine lifecycle notification. Adapters/API
// layers may republish it as a persisted domain.Event.
type EngineEvent struct {
	Type      string    `json:"type"`
	At        time.Time `json:"at"`
	Hash      string    `json:"hash,omitempty"`
	PrevHash  string    `json:"prev_hash,omitempty"`
	Outbounds int       `json:"outbounds,omitempty"`
	Error     string    `json:"error,omitempty"`
}

// CredentialLookup returns the expected password of an enabled account on an
// entry, reading the live store/policy. ok=false means unknown or disabled.
type CredentialLookup func(entryID int64, username string) (password string, ok bool)

// Options tunes a Manager. Zero values select the documented defaults.
type Options struct {
	DrainTimeout time.Duration
	Debounce     time.Duration
	RetryBase    time.Duration
	RetryMax     time.Duration
	Now          func() time.Time
	// Rand is an optional deterministic source for random/least_conn. When
	// nil the math/rand/v2 global source is used.
	Rand *rand.Rand
	// OnEvent receives engine.rebuilt / engine.build_failed notifications. It
	// is invoked without internal locks held and must not call back into the
	// Manager synchronously in a way that blocks Close.
	OnEvent func(EngineEvent)
	// Credentials answers AccountPassword lookups for entry authentication.
	// It should read the live store so password rotations take effect without
	// restarting listeners.
	Credentials CredentialLookup
	// CandidateSampleTTL is how long a successful candidate path sample stays
	// fresh enough to prove reachability, count as measured evidence or
	// produce a gain comparison. The app sets it to three probe intervals
	// (default 15m when no settings are available).
	CandidateSampleTTL time.Duration
	// HealthSampleTTL is how long a direct node health latency stays fresh
	// enough to be the effective-path latency gate input. A stale or older
	// sample leaves the latency unknown rather than reusing the old value.
	HealthSampleTTL time.Duration
}

func (o Options) withDefaults() Options {
	if o.DrainTimeout <= 0 {
		o.DrainTimeout = DefaultDrainTimeout
	}
	if o.Debounce <= 0 {
		o.Debounce = DefaultDebounce
	}
	if o.RetryBase <= 0 {
		o.RetryBase = DefaultRetryBase
	}
	if o.RetryMax <= 0 {
		o.RetryMax = DefaultRetryMax
	}
	if o.RetryMax < o.RetryBase {
		o.RetryMax = o.RetryBase
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	if o.CandidateSampleTTL <= 0 {
		o.CandidateSampleTTL = DefaultCandidateSampleTTL
	}
	if o.HealthSampleTTL <= 0 {
		o.HealthSampleTTL = DefaultHealthSampleTTL
	}
	return o
}

// DefaultCandidateSampleTTL is three times the default node-chain probe
// interval (3 x 300s). The app overrides it from live settings.
const DefaultCandidateSampleTTL = 15 * time.Minute

// DefaultHealthSampleTTL bounds how old a direct node health latency may be
// before the effective-path observation treats the latency as unknown. It
// mirrors the app's candidate-view fallback.
const DefaultHealthSampleTTL = 15 * time.Minute

// NodeTag is the outbound tag assigned to a node in the engine spec.
func NodeTag(key domain.NodeKey) string { return "n:" + string(key) }

// RouteDecision is the resolved route for one connection.
type RouteDecision struct {
	EntryID int64
	Mode    domain.EntryMode
	// Tag is the engine outbound tag to dial (node tag or chain terminal tag).
	Tag string
	// Node is the selected node: the chosen node for random/sticky, the target
	// node for specify, or the terminal hop for chain.
	Node domain.NodeKey
	// ChainID is set when the decision routes through a chain.
	ChainID int64
	// CandidateSlot and PathKey identify the selected auto-chain candidate.
	CandidateSlot int
	PathKey       string
	// Managed is true when the decision uses the transparent node-access path
	// of an ordinary entry (random/sticky/specify node target) rather than an
	// explicitly referenced chain. Hops is the full path actually selected:
	// [landing] for a direct fallback or the chosen candidate's hops.
	Managed bool
	Hops    []domain.NodeKey
}

// cloneEngineSpec deep-copies the mutable slices/maps of a spec so callers
// cannot race with the reconciler.
func cloneEngineSpec(spec domain.EngineSpec) domain.EngineSpec {
	out := spec
	if spec.CandidatePaths != nil {
		out.CandidatePaths = make(map[string]string, len(spec.CandidatePaths))
		for k, v := range spec.CandidatePaths {
			out.CandidatePaths[k] = v
		}
	}
	if spec.Outbounds != nil {
		out.Outbounds = make([]domain.OutboundSpec, len(spec.Outbounds))
		for i, ob := range spec.Outbounds {
			cp := ob
			if ob.Options != nil {
				cp.Options = deepCopyMap(ob.Options)
			}
			out.Outbounds[i] = cp
		}
	}
	return out
}

func deepCopyMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = deepCopyValue(v)
	}
	return out
}

func deepCopyValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return deepCopyMap(x)
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = deepCopyValue(x[i])
		}
		return out
	case []string:
		return append([]string(nil), x...)
	case json.RawMessage:
		return append(json.RawMessage(nil), x...)
	default:
		return v
	}
}
