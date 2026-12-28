package domain

import "time"

// OperationState is the lifecycle of a long-running operation.
type OperationState string

const (
	OperationQueued    OperationState = "queued"
	OperationRunning   OperationState = "running"
	OperationSucceeded OperationState = "succeeded"
	OperationFailed    OperationState = "failed"
	OperationCanceled  OperationState = "canceled"
)

// Valid reports whether s is a known operation state.
func (s OperationState) Valid() bool {
	switch s {
	case OperationQueued, OperationRunning, OperationSucceeded, OperationFailed, OperationCanceled:
		return true
	}
	return false
}

// OperationProgress reports progress within an operation.
type OperationProgress struct {
	Done  int `json:"done"`
	Total int `json:"total"`
}

// OperationError is the failure carried by an operation.
type OperationError struct {
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

// Operation is a long-running background task visible through the API.
type Operation struct {
	ID             string            `json:"id"`
	Kind           string            `json:"kind"`
	State          OperationState    `json:"state"`
	Progress       OperationProgress `json:"progress"`
	Result         any               `json:"result"`
	Error          *OperationError   `json:"error"`
	IdempotencyKey string            `json:"-"`
	CreatedAt      time.Time         `json:"created_at"`
	StartedAt      *time.Time        `json:"started_at"`
	FinishedAt     *time.Time        `json:"finished_at"`
}

// Terminal reports whether the operation reached a final state.
func (o Operation) Terminal() bool {
	switch o.State {
	case OperationSucceeded, OperationFailed, OperationCanceled:
		return true
	}
	return false
}

// Event names (REFACTOR §2.4).
const (
	EventEngineRebuilt       = "engine.rebuilt"
	EventEngineBuildFailed   = "engine.build_failed"
	EventSourceRunFinished   = "source.run_finished"
	EventSourceSuspect       = "source.suspect"
	EventNodeCatalogChanged  = "node.catalog_changed"
	EventNodeHealthChanged   = "node.health_changed"
	EventNodeProfileUpdated  = "node.profile_updated"
	EventEntryListenerChange = "entry.listener_changed"
	EventOperationUpdated    = "operation.updated"
	EventProbeSweepFinished  = "probe.sweep_finished"
	EventSettingsChanged     = "settings.changed"
	EventChainAutoSwitched   = "chain.auto_switched"
	EventChainNodeSwitched   = "chain.node_switched"
	// EventNodeAccessMeasured is published after a managed node-access chain's
	// probe round wrote candidate health, so candidate views and account
	// evaluation can refresh without a UI poll.
	EventNodeAccessMeasured = "node.access_measured"
	EventNodeTierChanged    = "node.tier_changed"
	EventStreamGap          = "stream.gap"
	EventLog                = "log"
	// Audit-only event types (not part of the documented SSE event list).
	EventAccountPasswordRevealed = "account.password_revealed"
	EventAccountPasswordRotated  = "account.password_rotated"

	// EventNodeReachabilityChecked is published once per completed on-demand
	// AI-entry reachability check. It is informational only: it must never
	// drive health, quality/tier state or routing.
	EventNodeReachabilityChecked = "node.reachability_checked"
	// EventAccountFailoverSwitched is published once per committed automatic
	// rebinding of a failover-managed account.
	EventAccountFailoverSwitched = "account.failover_switched"
)

// Event channels accepted by the SSE stream endpoint.
const (
	ChannelEvents     = "events"
	ChannelOperations = "operations"
	ChannelLogs       = "logs"
)

// EventChannel maps an event type to its SSE channel.
func EventChannel(eventType string) string {
	switch eventType {
	case EventOperationUpdated:
		return ChannelOperations
	case EventLog:
		return ChannelLogs
	default:
		return ChannelEvents
	}
}

// Event is one persisted streamable event.
type Event struct {
	Seq  int64          `json:"seq"`
	Type string         `json:"type"`
	At   time.Time      `json:"at"`
	Data map[string]any `json:"data,omitempty"`
}

// LogEntry is one log record. Log events are streamed without an SSE id and
// are never replayed.
type LogEntry struct {
	Seq     int64          `json:"seq"`
	At      time.Time      `json:"at"`
	Level   string         `json:"level"`
	Message string         `json:"message"`
	Attrs   map[string]any `json:"attrs,omitempty"`
}
