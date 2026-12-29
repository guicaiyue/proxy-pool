package domain

import (
	"fmt"
	"net/url"
	"strings"
	"time"
)

// SourceKind is where a subscription source is read from.
type SourceKind string

const (
	SourceKindURL  SourceKind = "url"
	SourceKindFile SourceKind = "file"
	// SourceKindManual holds inline node definitions (share links or Clash
	// YAML) stored directly on the source, without a remote URL or file fetch.
	SourceKindManual SourceKind = "manual"
)

// SourceSchedule is the refresh cadence of a source.
type SourceSchedule struct {
	IntervalSeconds int `json:"interval_seconds"`
}

// SourceOptions controls fetching and suspect detection.
type SourceOptions struct {
	UserAgent       string   `json:"user_agent"`
	TimeoutMS       int      `json:"timeout_ms"`
	MaxBytes        int64    `json:"max_bytes"`
	HeaderNames     []string `json:"header_names"`
	SuspectMinRatio float64  `json:"suspect_min_ratio"`
	// DNSServers overrides the global DNS servers for node server domains of
	// all nodes provided by this source. Empty inherits the global setting.
	DNSServers []string `json:"dns_servers"`
}

// DefaultSourceOptions returns the documented fetch defaults: 20s timeout,
// 4MB cap, suspect ratio 0.6.
func DefaultSourceOptions() SourceOptions {
	return SourceOptions{
		TimeoutMS:       20000,
		MaxBytes:        4 << 20,
		HeaderNames:     []string{},
		SuspectMinRatio: 0.6,
		DNSServers:      []string{},
	}
}

// SourceState is the last observed fetch state of a source.
type SourceState struct {
	ETag          string     `json:"etag"`
	LastModified  string     `json:"last_modified"`
	LastRunID     *int64     `json:"last_run_id"`
	LastSHA256    string     `json:"last_sha256"`
	LastOKAt      *time.Time `json:"last_ok_at"`
	NodeCount     int        `json:"node_count"`
	NextAttemptAt *time.Time `json:"next_attempt_at"`
}

// Source is one subscription source.
type Source struct {
	ID       int64          `json:"id"`
	Name     string         `json:"name"`
	URL      string         `json:"url"`
	Content  string         `json:"content"`
	Kind     SourceKind     `json:"kind"`
	Enabled  bool           `json:"enabled"`
	Schedule SourceSchedule `json:"schedule"`
	Priority int            `json:"priority"`
	Options  SourceOptions  `json:"options"`
	State    SourceState    `json:"state"`
	Revision string         `json:"revision"`
	// Headers holds write-only secret request headers. It is never returned by
	// the API and its names are mirrored in Options.HeaderNames.
	Headers map[string]string `json:"-"`
}

// Validate checks source invariants.
func (s Source) Validate() error {
	if strings.TrimSpace(s.Name) == "" {
		return fmt.Errorf("%w: source name is required", ErrInvalid)
	}
	loc := strings.TrimSpace(s.URL)
	switch s.Kind {
	case SourceKindURL:
		if loc == "" {
			return fmt.Errorf("%w: source url is required", ErrInvalid)
		}
		u, err := url.Parse(loc)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: source url must be http or https", ErrInvalid)
		}
	case SourceKindFile:
		if loc == "" {
			return fmt.Errorf("%w: source url is required", ErrInvalid)
		}
		if strings.ContainsRune(loc, 0) {
			return fmt.Errorf("%w: invalid source path", ErrInvalid)
		}
	case SourceKindManual:
		if strings.TrimSpace(s.Content) == "" {
			return fmt.Errorf("%w: manual source content is required", ErrInvalid)
		}
		if len(s.Content) > 1<<20 {
			return fmt.Errorf("%w: manual source content must not exceed 1 MiB", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: unknown source kind %q", ErrInvalid, s.Kind)
	}
	if s.Schedule.IntervalSeconds < 0 {
		return fmt.Errorf("%w: schedule interval must be >= 0", ErrInvalid)
	}
	o := s.Options
	if o.TimeoutMS < 1000 || o.TimeoutMS > 120000 {
		return fmt.Errorf("%w: timeout_ms must be 1000..120000", ErrInvalid)
	}
	if o.MaxBytes < 1024 || o.MaxBytes > 64<<20 {
		return fmt.Errorf("%w: max_bytes must be 1024..67108864", ErrInvalid)
	}
	if o.SuspectMinRatio <= 0 || o.SuspectMinRatio > 1 {
		return fmt.Errorf("%w: suspect_min_ratio must be in (0,1]", ErrInvalid)
	}
	for _, srv := range o.DNSServers {
		if err := ValidateDNSServer(srv); err != nil {
			return fmt.Errorf("%w: dns_servers: %v", ErrInvalid, err)
		}
	}
	return nil
}

// IsSuspectDrop reports whether a source refresh dropped too many nodes. It is
// only suspect when the previous run had nodes.
func IsSuspectDrop(prevCount, nextCount int, minRatio float64) bool {
	if prevCount <= 0 {
		return false
	}
	if minRatio <= 0 || minRatio > 1 {
		minRatio = 0.6
	}
	if nextCount <= 0 {
		return true
	}
	return float64(nextCount) < float64(prevCount)*minRatio
}

// SourceRunState is the lifecycle of one source refresh run.
type SourceRunState string

const (
	SourceRunQueued      SourceRunState = "queued"
	SourceRunRunning     SourceRunState = "running"
	SourceRunApplied     SourceRunState = "applied"
	SourceRunSuspect     SourceRunState = "suspect"
	SourceRunApproved    SourceRunState = "approved"
	SourceRunFailed      SourceRunState = "failed"
	SourceRunNotModified SourceRunState = "not_modified"
)

// SkippedNode records a node entry that could not be converted.
type SkippedNode struct {
	Index  int    `json:"index"`
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

// SourceRun is one refresh attempt of a source.
type SourceRun struct {
	ID            int64          `json:"id"`
	SourceID      int64          `json:"source_id"`
	State         SourceRunState `json:"state"`
	Trigger       string         `json:"trigger"`
	StartedAt     time.Time      `json:"started_at"`
	FinishedAt    *time.Time     `json:"finished_at"`
	FetchedBytes  int64          `json:"fetched_bytes"`
	SHA256        string         `json:"sha256"`
	NodeCount     int            `json:"node_count"`
	PrevNodeCount int            `json:"prev_node_count"`
	Diff          NodeDiff       `json:"diff"`
	Skipped       []SkippedNode  `json:"skipped"`
	Error         string         `json:"error"`
	NotModified   bool           `json:"not_modified"`
	// ETag/LastModified are the validators observed by this run; they are
	// applied to the source state only when the run is applied or approved.
	ETag         string `json:"-"`
	LastModified string `json:"-"`
	// CandidateNodes holds the converted nodes staged for approval. It is
	// persisted by the store for suspect runs and never returned by the API.
	CandidateNodes []NodeRecord `json:"-"`
}
