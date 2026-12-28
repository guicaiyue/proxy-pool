package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// schemaVersion is the migration version a freshly opened store reports. It is
// derived from the embedded migrations so adding one does not require editing
// every schema assertion.
func schemaVersion(t *testing.T) int {
	t.Helper()
	files, err := loadMigrations()
	if err != nil {
		t.Fatalf("load migrations: %v", err)
	}
	if len(files) == 0 {
		t.Fatalf("no embedded migrations")
	}
	return files[len(files)-1].version
}

func openTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return st, dir
}

func tsrc(name string, priority int) domain.Source {
	opts := domain.DefaultSourceOptions()
	opts.UserAgent = "test-agent"
	return domain.Source{
		Name: name, URL: "https://example.test/" + name, Kind: domain.SourceKindURL,
		Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 3600}, Priority: priority, Options: opts,
		Headers: map[string]string{},
	}
}

func trec(key, name, server string, port int, pass string) domain.NodeRecord {
	sec := domain.Security{Type: "tls", SNI: server}.Normalize()
	cfg := map[string]any{
		"type": "trojan", "server": server, "server_port": json.Number(strconv.Itoa(port)), "password": pass,
		"tls": map[string]any{"enabled": true, "server_name": server},
	}
	return domain.NodeRecord{
		NodeConfig: domain.NodeConfig{
			Key: domain.NodeKey(key), Name: name, Protocol: "trojan", Server: server, Port: port,
			Transport: domain.Transport{}, Security: sec, Tags: []string{}, SourceIDs: []int64{}, Config: cfg,
		},
	}
}

func mustCreateSource(t *testing.T, st *Store, src domain.Source) domain.Source {
	t.Helper()
	created, err := st.CreateSource(context.Background(), src)
	if err != nil {
		t.Fatalf("CreateSource(%s): %v", src.Name, err)
	}
	return created
}

func applySnapshot(t *testing.T, st *Store, sourceID int64, nodes []domain.NodeRecord, state domain.SourceRunState) (domain.SourceRun, app.SourceApplyResult) {
	t.Helper()
	ctx := context.Background()
	run, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: sourceID, State: state, Trigger: "manual", StartedAt: time.Now().UTC(),
		NodeCount: len(nodes), CandidateNodes: nodes,
	})
	if err != nil {
		t.Fatalf("CreateSourceRun: %v", err)
	}
	res, err := st.ApplySourceRun(ctx, sourceID, run.ID)
	if err != nil {
		t.Fatalf("ApplySourceRun: %v", err)
	}
	return run, res
}

func TestOpenPermissionsPragmasAndSchema(t *testing.T) {
	st, dir := openTestStore(t)
	ctx := context.Background()
	fi, err := os.Stat(dir)
	if err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("data dir perm = %v, %v", fi.Mode().Perm(), err)
	}
	fi, err = os.Stat(st.Path())
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("db file perm = %v, %v", fi.Mode().Perm(), err)
	}
	checks := []struct{ pragma, want string }{
		{"PRAGMA journal_mode", "wal"},
		{"PRAGMA synchronous", "1"},
		{"PRAGMA busy_timeout", "5000"},
		{"PRAGMA foreign_keys", "1"},
		{"PRAGMA user_version", strconv.Itoa(schemaVersion(t))},
	}
	for _, c := range checks {
		var got string
		if err := st.writeDB.QueryRowContext(ctx, c.pragma).Scan(&got); err != nil {
			t.Fatalf("%s: %v", c.pragma, err)
		}
		if got != c.want {
			t.Errorf("%s = %q, want %q", c.pragma, got, c.want)
		}
	}
	var queryOnly int
	if err := st.readDB.QueryRowContext(ctx, "PRAGMA query_only").Scan(&queryOnly); err != nil || queryOnly != 1 {
		t.Fatalf("read pool query_only = %d, %v", queryOnly, err)
	}
	if _, err := st.readDB.ExecContext(ctx, `INSERT INTO settings (key, value, updated_at) VALUES ('x','y','z')`); err == nil {
		t.Fatalf("read pool accepted a write")
	}
	for _, tbl := range []string{"schema_migrations", "settings", "sources", "source_runs", "source_nodes", "nodes", "chains", "chain_candidates", "chain_candidate_health", "node_quality_state", "entry_categories", "entries", "accounts", "target_health", "node_profiles", "operations", "events", "logs", "zones"} {
		var name string
		if err := st.writeDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name=?`, tbl).Scan(&name); err != nil {
			t.Errorf("table %s missing: %v", tbl, err)
		}
	}
}

func TestMigrationIdempotentAndSeedSettings(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s1, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(s1.Pepper) == 0 || s1.Revision == "" {
		t.Fatalf("seeded settings missing pepper/revision: %+v", s1)
	}
	if s1.ProbeLatencyURL != domain.DefaultSettings().ProbeLatencyURL {
		t.Fatalf("default latency url = %q", s1.ProbeLatencyURL)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()
	s2, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s1.Pepper, s2.Pepper) || s1.Revision != s2.Revision {
		t.Fatalf("settings not stable across reopen")
	}
	var n int
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&n); err != nil || n != schemaVersion(t) {
		t.Fatalf("schema_migrations count = %d, %v", n, err)
	}
	if err := migrate(ctx, st2.writeDB, 0); err != nil {
		t.Fatalf("re-migrate: %v", err)
	}
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&n); err != nil || n != schemaVersion(t) {
		t.Fatalf("schema_migrations count after re-migrate = %d, %v", n, err)
	}
}

func TestSettingsUpdateAndPrecondition(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateSettings(ctx, "stale", func(s *domain.Settings) error { return nil }); err == nil {
		t.Fatalf("stale settings update accepted")
	} else {
		var pe *domain.PreconditionError
		if !errors.As(err, &pe) || pe.Revision != cur.Revision || !errors.Is(err, domain.ErrPrecondition) {
			t.Fatalf("precondition error = %#v", err)
		}
	}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.ProbeLatencyURL = "https://probe.example/204"
		// The list is authoritative; the single value only mirrors list[0].
		s.ProbeLatencyURLs = []string{"https://probe.example/204"}
		s.ProbeTimeoutMS = 5000
		s.LogLevel = "debug"
		return s.Validate()
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Revision == cur.Revision || updated.ProbeLatencyURL != "https://probe.example/204" || updated.LogLevel != "debug" {
		t.Fatalf("updated settings: %+v", updated)
	}
	if !reflect.DeepEqual(updated.Pepper, cur.Pepper) {
		t.Fatalf("pepper changed on update")
	}
	got, err := st.GetSettings(ctx)
	if err != nil || got.Revision != updated.Revision || got.ProbeTimeoutMS != 5000 {
		t.Fatalf("reloaded settings = %+v, %v", got, err)
	}
	// Validation error from mutate aborts without saving.
	_, err = st.UpdateSettings(ctx, got.Revision, func(s *domain.Settings) error {
		s.ProbeTimeoutMS = 1
		return s.Validate()
	})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("mutate validation err = %v", err)
	}
	again, _ := st.GetSettings(ctx)
	if again.Revision != updated.Revision || again.ProbeTimeoutMS != 5000 {
		t.Fatalf("failed update mutated settings: %+v", again)
	}
}

func TestSourcesCRUDHeadersAndCascade(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	s1 := mustCreateSource(t, st, tsrc("primary", 20))
	if s1.Revision != "1" || s1.ID == 0 || !s1.Enabled || s1.Priority != 20 {
		t.Fatalf("created source: %+v", s1)
	}
	if _, err := st.CreateSource(ctx, tsrc("primary", 30)); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate source err = %v", err)
	}
	s2 := mustCreateSource(t, st, tsrc("secondary", 10))
	list, err := st.ListSources(ctx)
	if err != nil || len(list) != 2 || list[0].ID != s2.ID {
		t.Fatalf("ListSources = %+v, %v", list, err)
	}
	// Update with wrong revision.
	if _, err := st.UpdateSource(ctx, s1.ID, "99", func(s *domain.Source) error { s.Name = "nope"; return nil }); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("stale update err = %v", err)
	}
	updated, err := st.UpdateSource(ctx, s1.ID, s1.Revision, func(s *domain.Source) error {
		s.Name = "primary-renamed"
		s.Priority = 5
		s.State.NodeCount = 7
		okAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		s.State.LastOKAt = &okAt
		runID := int64(42)
		s.State.LastRunID = &runID
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.Name != "primary-renamed" || updated.Priority != 5 || updated.State.NodeCount != 7 ||
		updated.State.LastOKAt == nil || updated.State.LastRunID == nil || *updated.State.LastRunID != 42 {
		t.Fatalf("updated source = %+v", updated)
	}
	if updated.Revision == s1.Revision {
		t.Fatalf("revision did not bump: %s", updated.Revision)
	}
	// Headers: empty by default, stored separately and retrievable.
	h, err := st.GetSourceHeaders(ctx, s1.ID)
	if err != nil || len(h) != 0 {
		t.Fatalf("default headers = %v, %v", h, err)
	}
	// Create persisted headers and GetSourceHeaders returns them.
	hdrSrc := mustCreateSource(t, st, func() domain.Source {
		s := tsrc("with-headers", 50)
		s.Headers = map[string]string{"Authorization": "Bearer created"}
		return s
	}())
	if hh, err := st.GetSourceHeaders(ctx, hdrSrc.ID); err != nil || hh["Authorization"] != "Bearer created" {
		t.Fatalf("created headers = %v, %v", hh, err)
	}
	// UpdateSource persists mutated headers.
	curHdr, _ := st.GetSource(ctx, hdrSrc.ID)
	if _, err := st.UpdateSource(ctx, hdrSrc.ID, curHdr.Revision, func(s *domain.Source) error {
		s.Headers = map[string]string{"Authorization": "Bearer updated"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if hh, err := st.GetSourceHeaders(ctx, hdrSrc.ID); err != nil || hh["Authorization"] != "Bearer updated" {
		t.Fatalf("updated headers = %v, %v", hh, err)
	}
	if err := st.PutSourceHeaders(ctx, s1.ID, map[string]string{"Authorization": "Bearer secret"}); err != nil {
		t.Fatal(err)
	}
	h, err = st.GetSourceHeaders(ctx, s1.ID)
	if err != nil || h["Authorization"] != "Bearer secret" {
		t.Fatalf("headers = %v, %v", h, err)
	}
	if _, err := st.GetSourceHeaders(ctx, 9999); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("headers missing source err = %v", err)
	}

	// Apply a node from s1, then delete s1: its run and membership cascade.
	_, _ = applySnapshot(t, st, s1.ID, []domain.NodeRecord{trec("nk_a", "A", "a.example", 443, "p1")}, domain.SourceRunApplied)
	if err := st.DeleteSource(ctx, s1.ID, "bad"); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("delete stale err = %v", err)
	}
	cur, _ := st.GetSource(ctx, s1.ID)
	if err := st.DeleteSource(ctx, s1.ID, cur.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetSource(ctx, s1.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("deleted source still present: %v", err)
	}
	if _, err := st.GetNode(ctx, "nk_a"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("orphan node after source delete: %v", err)
	}
	var runs int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM source_runs WHERE source_id = ?`, s1.ID).Scan(&runs); err != nil || runs != 0 {
		t.Fatalf("runs after delete = %d, %v", runs, err)
	}
}

func TestApplySourceRunDiffMergeAndProtection(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("main", 10))
	nodes := []domain.NodeRecord{
		trec("nk_b", "B", "b.example", 443, "pb"),
		trec("nk_a", "A", "a.example", 443, "pa"),
		trec("nk_c", "C", "c.example", 8443, "pc"),
	}
	run1, res1 := applySnapshot(t, st, src.ID, nodes, domain.SourceRunApplied)
	if res1.NodeCount != 3 || len(res1.Diff.Added) != 3 || len(res1.Protected) != 0 {
		t.Fatalf("first apply result = %+v", res1)
	}
	if res1.Diff.Added[0].Key != "nk_a" || res1.Diff.Added[2].Key != "nk_c" {
		t.Fatalf("added not sorted: %+v", res1.Diff.Added)
	}
	// The created run payload is returned as submitted; Apply persists diff
	// on the run record.
	gotRun, err := st.GetSourceRun(ctx, src.ID, run1.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotRun.Diff.Added) != 3 || gotRun.State != domain.SourceRunApplied {
		t.Fatalf("persisted run diff/state = %+v", gotRun)
	}

	n, err := st.GetNode(ctx, "nk_a")
	if err != nil {
		t.Fatal(err)
	}
	if n.Server != "a.example" || n.Port != 443 || n.Protocol != "trojan" || n.Security.Type != "tls" || n.Security.SNI != "a.example" {
		t.Fatalf("node fields = %+v", n.NodeBase)
	}
	if n.Health.State != domain.HealthUnknown || n.Profile != nil || n.Revision != "1" {
		t.Fatalf("node health/profile/revision = %+v", n)
	}
	if len(n.Sources) != 1 || n.Sources[0].SourceID != src.ID || !n.Sources[0].Present {
		t.Fatalf("node sources = %+v", n.Sources)
	}
	nodeCfg, err := st.GetNodeConfig(ctx, "nk_a")
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := nodeCfg.Config["server_port"].(json.Number); !ok || v.String() != "443" {
		t.Fatalf("config number not preserved: %#v", nodeCfg.Config["server_port"])
	}
	records, err := st.SourceNodeRecords(ctx, src.ID)
	if err != nil || len(records) != 3 {
		t.Fatalf("SourceNodeRecords = %d, %v", len(records), err)
	}
	cfgs, err := st.ListNodeConfigs(ctx)
	if err != nil || len(cfgs) != 3 || cfgs[0].Key != "nk_a" {
		t.Fatalf("ListNodeConfigs = %+v, %v", cfgs, err)
	}
	if len(cfgs[0].SourceIDs) != 1 || cfgs[0].SourceIDs[0] != src.ID {
		t.Fatalf("NodeConfig sources = %+v", cfgs[0])
	}

	// Create an account reference to nk_b to test protection. Managed
	// node-access chains never pin nodes, so nk_c is unprotected.
	entry, err := st.CreateEntry(ctx, domain.Entry{
		Name: "e", ListenHost: "127.0.0.1", Port: 8080, Enabled: true, Strategy: domain.StrategyRotate,
		Filter: domain.Filter{}, CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entry.ID, Username: "u1", Enabled: true,
		Target: &domain.AccountTarget{NodeKey: "nk_b"},
	}, "pass1")
	if err != nil {
		t.Fatal(err)
	}
	_ = acc
	managed, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_c", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_c", Managed: true,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Second snapshot: change nk_a, drop nk_b (account-referenced) and nk_c
	// (only referenced by a managed chain), add nk_d.
	next := []domain.NodeRecord{
		trec("nk_a", "A2", "a2.example", 444, "pa2"),
		trec("nk_d", "D", "d.example", 443, "pd"),
	}
	run2, res2 := applySnapshot(t, st, src.ID, next, domain.SourceRunApplied)
	if len(res2.Diff.Added) != 1 || res2.Diff.Added[0].Key != "nk_d" ||
		len(res2.Diff.Changed) != 1 || res2.Diff.Changed[0].After.Key != "nk_a" ||
		len(res2.Diff.Removed) != 2 || len(res2.Diff.Unchanged) != 0 {
		t.Fatalf("second diff = %+v", res2.Diff)
	}
	if len(res2.Protected) != 1 || res2.Protected[0] != "nk_b" {
		t.Fatalf("protected = %+v, want [nk_b]", res2.Protected)
	}
	if _, err := st.GetNode(ctx, "nk_c"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("managed chain pinned nk_c: %v", err)
	}
	if _, err := st.GetNode(ctx, "nk_b"); err != nil {
		t.Fatalf("referenced node nk_b deleted: %v", err)
	}
	nb, _ := st.GetNode(ctx, "nk_b")
	if len(nb.Sources) != 1 || nb.Sources[0].Present {
		t.Fatalf("protected node sources present flag = %+v", nb.Sources)
	}
	na, _ := st.GetNode(ctx, "nk_a")
	if na.Name != "A2" || na.Server != "a2.example" || na.Port != 444 {
		t.Fatalf("changed node not updated: %+v", na.NodeBase)
	}
	nd, _ := st.GetNode(ctx, "nk_d")
	if nd.Server != "d.example" {
		t.Fatalf("added node fields wrong: %+v", nd.NodeBase)
	}
	_ = run2

	// Remove the account reference, then apply again: orphans go.
	if err := st.DeleteAccount(ctx, entry.ID, acc.ID, "1"); err != nil {
		t.Fatal(err)
	}
	_ = managed
	_, res3 := applySnapshot(t, st, src.ID, next, domain.SourceRunApplied)
	if len(res3.Protected) != 0 {
		t.Fatalf("unexpected protected after refs removed: %+v", res3.Protected)
	}
	if _, err := st.GetNode(ctx, "nk_b"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("nk_b still present: %v", err)
	}
	if _, err := st.GetNode(ctx, "nk_c"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("nk_c still present: %v", err)
	}
	// Re-applying the same snapshot is idempotent enough (same diff).
	if _, err := st.ApplySourceRun(ctx, src.ID, run2.ID); err != nil {
		t.Fatalf("re-applying same snapshot: %v", err)
	}
	badRun, err := st.CreateSourceRun(ctx, domain.SourceRun{SourceID: src.ID, State: domain.SourceRunApplied, CandidateNodes: []domain.NodeRecord{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ApplySourceRun(ctx, src.ID, badRun.ID); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty candidates apply err = %v", err)
	}
	dupRun, err := st.CreateSourceRun(ctx, domain.SourceRun{SourceID: src.ID, State: domain.SourceRunApplied,
		CandidateNodes: []domain.NodeRecord{trec("nk_a", "A", "a.example", 443, "pa"), trec("nk_a", "A", "a.example", 443, "pa")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ApplySourceRun(ctx, src.ID, dupRun.ID); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("duplicate candidates apply err = %v", err)
	}
}

func TestPriorityMergeAndSourcePriorityChange(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	low := mustCreateSource(t, st, tsrc("low-prio-wins", 5))
	high := mustCreateSource(t, st, tsrc("high-prio", 20))
	_, _ = applySnapshot(t, st, low.ID, []domain.NodeRecord{trec("nk_x", "Low", "low.example", 100, "pl")}, domain.SourceRunApplied)
	_, _ = applySnapshot(t, st, high.ID, []domain.NodeRecord{trec("nk_x", "High", "high.example", 200, "ph")}, domain.SourceRunApplied)
	n, err := st.GetNode(ctx, "nk_x")
	if err != nil {
		t.Fatal(err)
	}
	if n.Server != "low.example" || n.Name != "Low" || len(n.Sources) != 2 {
		t.Fatalf("winner should be low priority (5): %+v sources=%+v", n.NodeBase, n.Sources)
	}
	// Raise low source priority above high (20 -> 30): high becomes winner.
	cur, _ := st.GetSource(ctx, low.ID)
	if _, err := st.UpdateSource(ctx, low.ID, cur.Revision, func(s *domain.Source) error { s.Priority = 30; return nil }); err != nil {
		t.Fatal(err)
	}
	n, err = st.GetNode(ctx, "nk_x")
	if err != nil {
		t.Fatal(err)
	}
	if n.Server != "high.example" || n.Name != "High" {
		t.Fatalf("after priority update winner = %s/%s", n.Name, n.Server)
	}
	// Deleting the winner source falls back to the remaining source.
	if err := st.DeleteSource(ctx, high.ID, "1"); err != nil {
		t.Fatal(err)
	}
	n, _ = st.GetNode(ctx, "nk_x")
	if n.Server != "low.example" || len(n.Sources) != 1 {
		t.Fatalf("after delete winner = %+v", n.NodeBase)
	}
}

func TestRunRetentionAndUpdateRunPreservesCandidates(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("runs", 1))
	var firstID int64
	for i := 0; i < 55; i++ {
		run, err := st.CreateSourceRun(ctx, domain.SourceRun{
			SourceID: src.ID, State: domain.SourceRunApplied, Trigger: "manual", StartedAt: time.Now().UTC(),
			CandidateNodes: []domain.NodeRecord{trec("nk_r", "R", "r.example", 443, fmt.Sprintf("p%d", i))},
		})
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			firstID = run.ID
		}
	}
	runs, err := st.ListSourceRuns(ctx, src.ID, 200)
	if err != nil || len(runs) != DefaultRunRetention {
		t.Fatalf("retained runs = %d, %v", len(runs), err)
	}
	if runs[0].ID <= runs[len(runs)-1].ID {
		t.Fatalf("runs not newest-first")
	}
	for _, r := range runs {
		if r.ID == firstID {
			t.Fatalf("oldest run %d was not pruned", firstID)
		}
	}
	if _, err := st.ListSourceRuns(ctx, 9999, 10); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("runs for missing source err = %v", err)
	}

	// Create a staged run, mutate it via UpdateSourceRun, and ensure
	// CandidateNodes survive the update and are applied.
	staged, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: src.ID, State: domain.SourceRunSuspect, Trigger: "schedule", StartedAt: time.Now().UTC(),
		CandidateNodes: []domain.NodeRecord{trec("nk_staged", "S", "s.example", 443, "ps")},
	})
	if err != nil {
		t.Fatal(err)
	}
	updated, err := st.UpdateSourceRun(ctx, src.ID, staged.ID, func(r *domain.SourceRun) error {
		r.State = domain.SourceRunApproved
		r.Error = "cleared"
		fin := time.Now().UTC()
		r.FinishedAt = &fin
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if updated.State != domain.SourceRunApproved || updated.Error != "cleared" || updated.FinishedAt == nil {
		t.Fatalf("updated run = %+v", updated)
	}
	res, err := st.ApplySourceRun(ctx, src.ID, staged.ID)
	if err != nil || res.NodeCount != 1 {
		t.Fatalf("apply staged run = %+v, %v", res, err)
	}
	if _, err := st.GetNode(ctx, "nk_staged"); err != nil {
		t.Fatalf("staged node not applied: %v", err)
	}
}

func TestNodesUpdateListFilterAndCursor(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("nodes", 1))
	mk := func(key, name, server, country string, port int) domain.NodeRecord {
		r := trec(key, name, server, port, "p")
		r.Country = country
		return r
	}
	_, _ = applySnapshot(t, st, src.ID, []domain.NodeRecord{
		mk("nk_1", "alpha", "a.example", "US", 443),
		mk("nk_2", "beta", "b.example", "DE", 443),
		mk("nk_3", "gamma", "g.example", "US", 8443),
	}, domain.SourceRunApplied)
	// Update one node manually.
	upd, err := st.UpdateNode(ctx, "nk_2", func(n *domain.Node) error {
		n.Disabled = true
		n.Note = "maint"
		n.Tags = []string{"fast", "eu"}
		n.Country = "fr"
		n.CountrySource = "manual"
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !upd.Disabled || upd.Note != "maint" || !reflect.DeepEqual(upd.Tags, []string{"fast", "eu"}) || upd.Country != "fr" {
		t.Fatalf("updated node = %+v", upd.NodeBase)
	}
	if upd.Revision != "2" {
		t.Fatalf("revision = %s, want 2", upd.Revision)
	}
	// Applying a source snapshot again must preserve user fields and manual country.
	r2 := trec("nk_2", "beta", "b.example", 443, "p")
	r2.Country = "US"
	_, _ = applySnapshot(t, st, src.ID, []domain.NodeRecord{
		r2,
		mk("nk_1", "alpha", "a.example", "US", 443),
		mk("nk_3", "gamma", "g.example", "US", 8443),
	}, domain.SourceRunApplied)
	n2, _ := st.GetNode(ctx, "nk_2")
	if !n2.Disabled || n2.Note != "maint" || n2.Country != "fr" || n2.CountrySource != "manual" {
		t.Fatalf("user fields lost on re-apply: %+v", n2.NodeBase)
	}

	// Bulk update.
	items, err := st.UpdateNodesBulk(ctx, []domain.NodeKey{"nk_1", "nk_3"}, func(n *domain.Node) { n.Disabled = true })
	if err != nil || len(items) != 2 || !items[0].Disabled || !items[1].Disabled {
		t.Fatalf("bulk = %+v, %v", items, err)
	}
	// Update missing key.
	if _, err := st.UpdateNode(ctx, "nk_missing", func(n *domain.Node) error { return nil }); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing node update err = %v", err)
	}

	// Filters.
	disabled := true
	listed, next, err := st.ListNodes(ctx, app.NodeFilter{Query: "beta"}, app.Page{Limit: 10})
	if err != nil || len(listed) != 1 || listed[0].Key != "nk_2" || next != "" {
		t.Fatalf("query filter = %+v, next=%q, %v", listed, next, err)
	}
	listed, _, err = st.ListNodes(ctx, app.NodeFilter{Country: "us", Protocol: "trojan", SourceID: src.ID, Disabled: &disabled, Health: domain.HealthUnknown}, app.Page{Limit: 10})
	if err != nil || len(listed) != 2 {
		t.Fatalf("combined filter = %d, %v", len(listed), err)
	}
	listed, _, err = st.ListNodes(ctx, app.NodeFilter{Tag: "fast"}, app.Page{Limit: 10})
	if err != nil || len(listed) != 1 || listed[0].Key != "nk_2" {
		t.Fatalf("tag filter = %+v, %v", listed, err)
	}
	listed, _, err = st.ListNodes(ctx, app.NodeFilter{Health: domain.HealthHealthy}, app.Page{Limit: 10})
	if err != nil || len(listed) != 0 {
		t.Fatalf("health filter = %d, %v", len(listed), err)
	}
	// Cursor pagination over node_key.
	page1, cur, err := st.ListNodes(ctx, app.NodeFilter{}, app.Page{Limit: 2})
	if err != nil || len(page1) != 2 || cur == "" {
		t.Fatalf("page1 = %d, cur=%q, %v", len(page1), cur, err)
	}
	page2, cur2, err := st.ListNodes(ctx, app.NodeFilter{}, app.Page{Limit: 2, Cursor: cur})
	if err != nil || len(page2) != 1 || cur2 != "" || page2[0].Key != "nk_3" {
		t.Fatalf("page2 = %+v, cur=%q, %v", page2, cur2, err)
	}
	if _, _, err := st.ListNodes(ctx, app.NodeFilter{}, app.Page{Cursor: "!!bad"}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("bad cursor err = %v", err)
	}
}

func TestHealthProfilesAndChainHealth(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("health", 1))
	_, _ = applySnapshot(t, st, src.ID, []domain.NodeRecord{trec("nk_h", "H", "h.example", 443, "p")}, domain.SourceRunApplied)

	idx, err := st.GetHealthIndex(ctx)
	if err != nil || len(idx) != 0 {
		t.Fatalf("empty health index = %v, %v", idx, err)
	}
	at := time.Now().UTC()
	h, err := st.UpdateNodeHealth(ctx, "nk_h", func(h *domain.Health) error {
		*h = domain.ApplyProbe(*h, domain.ProbeResult{OK: true, LatencyMS: 120, At: at, Source: "active"}, domain.DefaultProbePolicy())
		return nil
	})
	if err != nil || h.State != domain.HealthHealthy || h.LatencyMS == nil || *h.LatencyMS != 120 {
		t.Fatalf("health after success = %+v, %v", h, err)
	}
	idx, _ = st.GetHealthIndex(ctx)
	if idx["nk_h"].State != domain.HealthHealthy {
		t.Fatalf("health index = %+v", idx)
	}
	listed, _, err := st.ListNodes(ctx, app.NodeFilter{Health: domain.HealthHealthy}, app.Page{Limit: 10})
	if err != nil || len(listed) != 1 || listed[0].Health.State != domain.HealthHealthy {
		t.Fatalf("health filter healthy = %+v, %v", listed, err)
	}
	if _, err := st.UpdateNodeHealth(ctx, "nk_missing", func(h *domain.Health) error { return nil }); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing node health err = %v", err)
	}

	if p, ok, err := st.GetNodeProfile(ctx, "nk_h"); err != nil || ok {
		t.Fatalf("profile before put = %+v, %v, %v", p, ok, err)
	}
	prof := domain.NodeProfile{
		ExitIP: "203.0.113.5", Country: "US", City: "Ashburn", ASN: 13335, Org: "Cloudflare",
		Purity: domain.Purity{Score: 65, Label: "moderate", RulesVersion: "purity-v1",
			Factors: []domain.PurityFactor{{Rule: "hosting", Label: "hosting", Delta: -35, Detail: "Cloudflare"}}},
		UpdatedAt: at,
	}
	if err := st.PutNodeProfile(ctx, "nk_h", prof); err != nil {
		t.Fatal(err)
	}
	got, ok, err := st.GetNodeProfile(ctx, "nk_h")
	if err != nil || !ok || got.ExitIP != prof.ExitIP || got.ASN != 13335 || got.Purity.Score != 65 || len(got.Purity.Factors) != 1 {
		t.Fatalf("profile = %+v, %v, %v", got, ok, err)
	}
	node, _ := st.GetNode(ctx, "nk_h")
	if node.Profile == nil || node.Profile.ExitIP != "203.0.113.5" {
		t.Fatalf("node profile not joined: %+v", node.Profile)
	}
	if err := st.PutNodeProfile(ctx, "nk_missing", prof); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("profile on missing node err = %v", err)
	}

	// Chain health.
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_h", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_h", Managed: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if chain.Health.State != domain.HealthUnknown {
		t.Fatalf("new chain health = %+v", chain.Health)
	}
	dh := domain.Health{State: domain.HealthDegraded, LastError: "slow", Source: "probe"}
	if err := st.SetChainHealth(ctx, chain.ID, dh); err != nil {
		t.Fatal(err)
	}
	loaded, err := st.GetChain(ctx, chain.ID)
	if err != nil || loaded.Health.State != domain.HealthDegraded || loaded.Health.LastError != "slow" {
		t.Fatalf("chain health = %+v, %v", loaded.Health, err)
	}
	if err := st.SetChainHealth(ctx, 9999, dh); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("chain health missing err = %v", err)
	}
	// Deleting a node clears its profile and health (via unreferenced apply).
	if err := st.DeleteChain(ctx, chain.ID, chain.Revision); err != nil {
		t.Fatal(err)
	}
	_, _ = applySnapshot(t, st, src.ID, []domain.NodeRecord{trec("nk_other", "O", "o.example", 443, "p")}, domain.SourceRunApplied)
	if _, ok, _ := st.GetNodeProfile(ctx, "nk_h"); ok {
		t.Fatalf("profile survived node deletion")
	}
	idx, _ = st.GetHealthIndex(ctx)
	if _, ok := idx["nk_h"]; ok {
		t.Fatalf("health survived node deletion")
	}
}

func TestEntriesAccountsChainsAndZones(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	now := time.Now().UTC()
	// Account writes validate node targets inside the write transaction, so
	// the fixture nodes an account is later moved onto must exist with a
	// present source.
	ensureFailoverTestNodes(t, st)
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_b", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_b", Managed: true,
	})
	if err != nil || chain.Revision != "1" || !chain.Managed || chain.LandingNodeKey != "nk_b" {
		t.Fatalf("CreateChain = %+v, %v", chain, err)
	}
	if _, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_b-dup", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_b", Managed: true,
	}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate managed landing err = %v", err)
	}
	if _, err := st.CreateChain(ctx, domain.Chain{
		Name: "bad", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_a",
		Hops: []domain.NodeKey{"nk_a", "nk_a"}, Managed: true,
	}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("dup hops err = %v", err)
	}

	entry, err := st.CreateEntry(ctx, domain.Entry{
		Name: "entry1", ListenHost: "127.0.0.1", Port: 1080, Enabled: true, Strategy: domain.StrategyRotate,
		Filter:   domain.Filter{Tags: []string{"b", "a", "a"}, Countries: []string{"us"}},
		Listener: domain.ListenerStatus{State: domain.ListenerStopped}, CreatedAt: now, UpdatedAt: now,
	})
	if err != nil {
		t.Fatal(err)
	}
	if entry.Strategy != domain.StrategyRotate || entry.Revision != "1" || entry.Listener.State != domain.ListenerStopped {
		t.Fatalf("created entry = %+v", entry)
	}
	// The deprecated mode/chain_id columns stay at the only values the new
	// model allows.
	var entryMode string
	var entryChainID sql.NullInt64
	if err := st.writeDB.QueryRowContext(ctx, `SELECT mode, chain_id FROM entries WHERE id = ?`, entry.ID).Scan(&entryMode, &entryChainID); err != nil {
		t.Fatalf("read deprecated entry columns: %v", err)
	}
	if entryMode != "random" || entryChainID.Valid {
		t.Fatalf("deprecated entry columns = mode %q chain_id %v, want random/NULL", entryMode, entryChainID)
	}
	if !reflect.DeepEqual(entry.Filter.Tags, []string{"a", "b"}) || !reflect.DeepEqual(entry.Filter.Countries, []string{"us"}) {
		t.Fatalf("filter not normalized: %+v", entry.Filter)
	}
	// Listener status does not bump revision.
	since := now.Add(time.Second)
	if err := st.SetEntryListenerStatus(ctx, entry.ID, domain.ListenerStatus{State: domain.ListenerRunning, Since: &since}); err != nil {
		t.Fatal(err)
	}
	got, _ := st.GetEntry(ctx, entry.ID)
	if got.Revision != "1" || got.Listener.State != domain.ListenerRunning || got.Listener.Since == nil {
		t.Fatalf("entry after listener status = %+v", got)
	}
	if err := st.SetEntryListenerStatus(ctx, 9999, domain.ListenerStatus{}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("listener status missing entry err = %v", err)
	}
	if _, err := st.UpdateEntry(ctx, entry.ID, "bad", func(e *domain.Entry) error { e.Name = "x"; return nil }); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("entry stale update err = %v", err)
	}
	newName := "entry1-renamed"
	entry2, err := st.UpdateEntry(ctx, entry.ID, entry.Revision, func(e *domain.Entry) error {
		e.Name = newName
		return nil
	})
	if err != nil || entry2.Name != newName || entry2.Revision != "2" || entry2.Listener.State != domain.ListenerRunning {
		t.Fatalf("UpdateEntry = %+v, %v", entry2, err)
	}

	acc, err := st.CreateAccount(ctx, domain.Account{
		EntryID: entry.ID, Username: "alice", Enabled: true,
		Target: &domain.AccountTarget{NodeKey: "nk_a"},
	}, "s3cret")
	if err != nil || acc.Revision != "1" || acc.Target == nil || acc.Target.NodeKey != "nk_a" {
		t.Fatalf("CreateAccount = %+v, %v", acc, err)
	}
	if _, err := st.CreateAccount(ctx, domain.Account{EntryID: entry.ID, Username: "alice", Enabled: true}, "x"); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate username err = %v", err)
	}
	if _, err := st.CreateAccount(ctx, domain.Account{EntryID: 9999, Username: "bob", Enabled: true}, "x"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("account missing entry err = %v", err)
	}
	pw, err := st.RevealAccountPassword(ctx, entry.ID, acc.ID)
	if err != nil || pw != "s3cret" {
		t.Fatalf("reveal = %q, %v", pw, err)
	}
	if err := st.SetAccountPassword(ctx, entry.ID, acc.ID, "n3w"); err != nil {
		t.Fatal(err)
	}
	pw, _ = st.RevealAccountPassword(ctx, entry.ID, acc.ID)
	if pw != "n3w" {
		t.Fatalf("rotated password = %q", pw)
	}
	if err := st.SetAccountPassword(ctx, entry.ID, 9999, "x"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("rotate missing err = %v", err)
	}
	if _, err := st.UpdateAccount(ctx, entry.ID, acc.ID, "bad", func(a *domain.Account) error { a.Username = "bob"; return nil }); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("account stale update err = %v", err)
	}
	acc2, err := st.UpdateAccount(ctx, entry.ID, acc.ID, acc.Revision, func(a *domain.Account) error {
		a.Username = "alice2"
		a.Enabled = false
		a.Target = &domain.AccountTarget{NodeKey: "nk_a"}
		return nil
	})
	if err != nil || acc2.Username != "alice2" || acc2.Enabled || acc2.Target == nil || acc2.Target.NodeKey != "nk_a" || acc2.Revision != "2" {
		t.Fatalf("UpdateAccount = %+v, %v", acc2, err)
	}
	accounts, err := st.ListAccounts(ctx, entry.ID)
	if err != nil || len(accounts) != 1 || accounts[0].Username != "alice2" {
		t.Fatalf("ListAccounts = %+v, %v", accounts, err)
	}
	if _, err := st.ListAccounts(ctx, 9999); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("ListAccounts missing entry err = %v", err)
	}
	// Chain delete leaves entries and accounts untouched: entries no longer
	// reference chains (the deprecated chain_id stays NULL) and accounts target
	// landing nodes only.
	if err := st.DeleteChain(ctx, chain.ID, "bad"); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("chain delete stale err = %v", err)
	}
	chainCur, _ := st.GetChain(ctx, chain.ID)
	if err := st.DeleteChain(ctx, chain.ID, chainCur.Revision); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT mode, chain_id FROM entries WHERE id = ?`, entry.ID).Scan(&entryMode, &entryChainID); err != nil {
		t.Fatalf("read deprecated entry columns after chain delete: %v", err)
	}
	if entryMode != "random" || entryChainID.Valid {
		t.Fatalf("deprecated entry columns after chain delete = mode %q chain_id %v, want random/NULL", entryMode, entryChainID)
	}
	// A second chain and a node-target account survive a chain delete unchanged.
	chainB, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_b", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_b", Managed: true,
	})
	if err != nil {
		t.Fatalf("create second managed chain: %v", err)
	}
	accB, err := st.CreateAccount(ctx, domain.Account{EntryID: entry.ID, Username: "bob", Enabled: true,
		Target: &domain.AccountTarget{NodeKey: "nk_b"}}, "pw")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteChain(ctx, chainB.ID, chainB.Revision); err != nil {
		t.Fatal(err)
	}
	accLoaded, _ := st.GetAccount(ctx, entry.ID, accB.ID)
	if accLoaded.Target == nil || accLoaded.Target.NodeKey != "nk_b" {
		t.Fatalf("account target changed on chain delete: %+v", accLoaded.Target)
	}
	accBLatest, _ := st.GetAccount(ctx, entry.ID, accB.ID)
	if err := st.DeleteAccount(ctx, entry.ID, accB.ID, accBLatest.Revision); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteAccount(ctx, entry.ID, acc2.ID, "bad"); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("account delete stale err = %v", err)
	}
	if err := st.DeleteAccount(ctx, entry.ID, acc2.ID, acc2.Revision); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteEntry(ctx, entry.ID, "bad"); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("entry delete stale err = %v", err)
	}
	entryCur, _ := st.GetEntry(ctx, entry.ID)
	if err := st.DeleteEntry(ctx, entry.ID, entryCur.Revision); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetEntry(ctx, entry.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("entry still present: %v", err)
	}

	// Zones: Put replaces the set.
	if err := st.PutZones(ctx, []domain.Zone{{Country: "us", Zone: "west", UpdatedAt: now}, {Country: "de", Zone: "eu"}}); err != nil {
		t.Fatal(err)
	}
	zones, err := st.ListZones(ctx)
	if err != nil || len(zones) != 2 || zones[0].Country != "DE" || zones[0].Zone != "eu" || zones[0].UpdatedAt.IsZero() {
		t.Fatalf("zones = %+v, %v", zones, err)
	}
	if err := st.PutZones(ctx, []domain.Zone{{Country: "de", Zone: "eu2", UpdatedAt: now}}); err != nil {
		t.Fatal(err)
	}
	zones, _ = st.ListZones(ctx)
	if len(zones) != 1 || zones[0].Zone != "eu2" {
		t.Fatalf("zones after replace = %+v", zones)
	}
	if err := st.PutZones(ctx, nil); err != nil {
		t.Fatal(err)
	}
	zones, _ = st.ListZones(ctx)
	if len(zones) != 0 {
		t.Fatalf("zones not cleared: %+v", zones)
	}
}

func TestOperationsEventsLogsAndPruning(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	// Operations.
	op, err := st.CreateOperation(ctx, domain.Operation{
		ID: "op_1", Kind: "refresh", State: domain.OperationQueued, CreatedAt: now, IdempotencyKey: "idem-1",
	})
	if err != nil || op.ID != "op_1" || op.State != domain.OperationQueued {
		t.Fatalf("CreateOperation = %+v, %v", op, err)
	}
	if _, err := st.CreateOperation(ctx, domain.Operation{ID: "op_dup", Kind: "refresh", IdempotencyKey: "idem-1"}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate idempotency err = %v", err)
	}
	found, ok, err := st.FindOperationByIdempotencyKey(ctx, "idem-1")
	if err != nil || !ok || found.ID != "op_1" {
		t.Fatalf("FindOperationByIdempotencyKey = %+v, %v, %v", found, ok, err)
	}
	if _, ok, err := st.FindOperationByIdempotencyKey(ctx, ""); ok || err != nil {
		t.Fatalf("empty idempotency lookup = %v, %v", ok, err)
	}
	started := now.Add(time.Second)
	finished := now.Add(2 * time.Second)
	updated, err := st.UpdateOperation(ctx, "op_1", func(o *domain.Operation) error {
		o.State = domain.OperationSucceeded
		o.Progress = domain.OperationProgress{Done: 2, Total: 2}
		o.Result = map[string]any{"count": 2, "ok": true}
		o.Error = &domain.OperationError{Code: "x", Detail: "d"}
		o.StartedAt = &started
		o.FinishedAt = &finished
		return nil
	})
	if err != nil || updated.State != domain.OperationSucceeded || updated.Progress.Done != 2 || updated.Error == nil || updated.Error.Code != "x" {
		t.Fatalf("UpdateOperation = %+v, %v", updated, err)
	}
	if res, ok := updated.Result.(map[string]any); !ok || res["ok"] != true {
		t.Fatalf("operation result = %#v", updated.Result)
	}
	if _, err := st.UpdateOperation(ctx, "op_missing", func(o *domain.Operation) error { return nil }); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("update missing op err = %v", err)
	}
	for i := 2; i <= 5; i++ {
		if _, err := st.CreateOperation(ctx, domain.Operation{
			ID: fmt.Sprintf("op_%d", i), Kind: "probe", State: domain.OperationQueued, CreatedAt: now.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}
	page1, cur, err := st.ListOperations(ctx, app.OperationFilter{}, app.Page{Limit: 2})
	if err != nil || len(page1) != 2 || cur == "" || page1[0].ID != "op_5" {
		t.Fatalf("ops page1 = %+v, cur=%q, %v", page1, cur, err)
	}
	page2, cur2, err := st.ListOperations(ctx, app.OperationFilter{}, app.Page{Limit: 2, Cursor: cur})
	if err != nil || len(page2) != 2 || cur2 == "" || page2[0].ID != "op_3" {
		t.Fatalf("ops page2 = %+v, cur=%q, %v", page2, cur2, err)
	}
	filtered, _, err := st.ListOperations(ctx, app.OperationFilter{State: domain.OperationSucceeded, Kind: "refresh"}, app.Page{Limit: 10})
	if err != nil || len(filtered) != 1 || filtered[0].ID != "op_1" {
		t.Fatalf("filtered ops = %+v, %v", filtered, err)
	}
	if _, _, err := st.ListOperations(ctx, app.OperationFilter{}, app.Page{Cursor: "!!"}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("bad ops cursor err = %v", err)
	}
	if n, err := st.PruneOperationsBefore(ctx, now.Add(90*time.Second)); err != nil || n == 0 {
		t.Fatalf("prune ops = %d, %v", n, err)
	}

	// Events.
	latest, err := st.LatestEventSeq(ctx)
	if err != nil || latest != 0 {
		t.Fatalf("empty latest seq = %d, %v", latest, err)
	}
	ev1, err := st.AppendEvent(ctx, domain.Event{Type: domain.EventSourceRunFinished, At: now, Data: map[string]any{"source_id": 1}})
	if err != nil || ev1.Seq == 0 || ev1.At.IsZero() {
		t.Fatalf("AppendEvent = %+v, %v", ev1, err)
	}
	ev2, err := st.AppendEvent(ctx, domain.Event{Type: domain.EventOperationUpdated, At: now.Add(time.Second)})
	if err != nil || ev2.Seq <= ev1.Seq || ev2.Data == nil {
		t.Fatalf("AppendEvent 2 = %+v, %v", ev2, err)
	}
	events, err := st.ListEvents(ctx, ev1.Seq, 10)
	if err != nil || len(events) != 1 || events[0].Seq != ev2.Seq || events[0].Type != domain.EventOperationUpdated {
		t.Fatalf("ListEvents after = %+v, %v", events, err)
	}
	latest, _ = st.LatestEventSeq(ctx)
	if latest != ev2.Seq {
		t.Fatalf("latest seq = %d, want %d", latest, ev2.Seq)
	}
	if n, err := st.PruneEventsBefore(ctx, now.Add(time.Hour)); err != nil || n != 2 {
		t.Fatalf("prune events = %d, %v", n, err)
	}

	// Logs.
	l1, err := st.AppendLog(ctx, domain.LogEntry{At: now, Level: "info", Message: "started", Attrs: map[string]any{"k": "v"}})
	if err != nil || l1.Seq == 0 || l1.Level != "info" {
		t.Fatalf("AppendLog = %+v, %v", l1, err)
	}
	if _, err := st.AppendLog(ctx, domain.LogEntry{At: now.Add(time.Second), Message: "no level"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.AppendLog(ctx, domain.LogEntry{At: now.Add(2 * time.Second), Level: "error", Message: "boom"}); err != nil {
		t.Fatal(err)
	}
	logs, err := st.ListLogs(ctx, 0, 10, "")
	if err != nil || len(logs) != 3 || logs[0].Message != "started" || logs[0].Attrs["k"] != "v" {
		t.Fatalf("ListLogs = %+v, %v", logs, err)
	}
	errLogs, err := st.ListLogs(ctx, 0, 10, "error")
	if err != nil || len(errLogs) != 1 || errLogs[0].Message != "boom" {
		t.Fatalf("ListLogs error level = %+v, %v", errLogs, err)
	}
	if n, err := st.PruneLogsBefore(ctx, now.Add(time.Hour)); err != nil || n != 3 {
		t.Fatalf("prune logs = %d, %v", n, err)
	}
}

func TestTxRollbackAndConcurrency(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	sentinel := errors.New("rollback")
	err := st.Tx(ctx, func(tx *Store) error {
		if _, err := tx.CreateSource(ctx, tsrc("rolled-back", 1)); err != nil {
			return err
		}
		// Reads inside the tx see uncommitted writes.
		if _, err := tx.GetSource(ctx, 1); err != nil {
			return fmt.Errorf("read own write: %w", err)
		}
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("tx err = %v", err)
	}
	if list, _ := st.ListSources(ctx); len(list) != 0 {
		t.Fatalf("rolled-back source leaked: %+v", list)
	}
	// Panic rolls back and re-panics.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic")
			}
		}()
		_ = st.Tx(ctx, func(tx *Store) error {
			_, _ = tx.CreateSource(ctx, tsrc("panic-source", 1))
			panic("boom")
		})
	}()
	if list, _ := st.ListSources(ctx); len(list) != 0 {
		t.Fatalf("panic source leaked: %+v", list)
	}
	// Failed commit rolls back earlier statements.
	_, _ = st.CreateSource(ctx, tsrc("dup", 1))
	err = st.Tx(ctx, func(tx *Store) error {
		_, err := tx.CreateSource(ctx, tsrc("first", 2))
		if err != nil {
			return err
		}
		_, err = tx.CreateSource(ctx, tsrc("dup", 3))
		return err
	})
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate tx err = %v", err)
	}
	// Nested tx is rejected.
	err = st.Tx(ctx, func(tx *Store) error {
		return tx.Tx(ctx, func(*Store) error { return nil })
	})
	if err == nil {
		t.Fatalf("nested tx accepted")
	}

	// Concurrency: readers on the read pool while the writer applies snapshots
	// and updates health.
	base := mustCreateSource(t, st, tsrc("conc", 1))
	_, _ = applySnapshot(t, st, base.ID, []domain.NodeRecord{
		trec("nk_1", "N1", "n1.example", 443, "p"), trec("nk_2", "N2", "n2.example", 443, "p"),
	}, domain.SourceRunApplied)

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if _, _, err := st.ListNodes(ctx, app.NodeFilter{}, app.Page{Limit: 10}); err != nil {
					errCh <- err
					return
				}
				if _, err := st.ListSources(ctx); err != nil {
					errCh <- err
					return
				}
				if _, err := st.GetHealthIndex(ctx); err != nil {
					errCh <- err
					return
				}
				if _, err := st.ListNodeConfigs(ctx); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			_, err := st.UpdateNodeHealth(ctx, "nk_1", func(h *domain.Health) error {
				h.State = domain.HealthHealthy
				return nil
			})
			if err != nil {
				errCh <- err
				return
			}
			_, _ = applySnapshot(t, st, base.ID, []domain.NodeRecord{
				trec("nk_1", "N1", "n1.example", 443, "p"), trec("nk_2", "N2", "n2.example", 443, "p"),
			}, domain.SourceRunApplied)
		}
	}()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent access error: %v", err)
	}
}

func TestDNSResolutionPrecedenceAndProfileGeo(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()

	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.DNSServers = []string{"https://dns.alidns.com/dns-query"}
		return s.Validate()
	}); err != nil {
		t.Fatal(err)
	}

	src := tsrc("dns-source", 10)
	src.Options.DNSServers = []string{"udp://223.5.5.5"}
	created := mustCreateSource(t, st, src)
	applySnapshot(t, st, created.ID, []domain.NodeRecord{
		trec("nk_x", "X", "x.example", 443, "p1"),
		trec("nk_y", "Y", "y.example", 443, "p2"),
	}, domain.SourceRunApplied)

	cfgDNS := func(key domain.NodeKey) []string {
		t.Helper()
		cfgs, err := st.ListNodeConfigs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range cfgs {
			if c.Key == key {
				return c.DNSServers
			}
		}
		t.Fatalf("node %s missing", key)
		return nil
	}
	if got := cfgDNS("nk_x"); len(got) != 1 || got[0] != "udp://223.5.5.5" {
		t.Fatalf("source-level DNS = %v, want udp://223.5.5.5", got)
	}

	// Node-level override wins over the source.
	if _, err := st.UpdateNode(ctx, "nk_x", func(n *domain.Node) error {
		n.DNSServers = []string{"tls://1.1.1.1"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := cfgDNS("nk_x"); len(got) != 1 || got[0] != "tls://1.1.1.1" {
		t.Fatalf("node-level DNS = %v, want tls://1.1.1.1", got)
	}
	if got := cfgDNS("nk_y"); len(got) != 1 || got[0] != "udp://223.5.5.5" {
		t.Fatalf("other node inherited DNS = %v", got)
	}

	// Clearing the node override falls back to the source; clearing the
	// source-level DNS falls back to the global setting.
	if _, err := st.UpdateNode(ctx, "nk_x", func(n *domain.Node) error {
		n.DNSServers = []string{}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := cfgDNS("nk_x"); len(got) != 1 || got[0] != "udp://223.5.5.5" {
		t.Fatalf("cleared node override DNS = %v", got)
	}
	srcCur, err := st.GetSource(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.UpdateSource(ctx, created.ID, srcCur.Revision, func(s *domain.Source) error {
		s.Options.DNSServers = []string{}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// With no node/source override the store leaves DNSServers empty; the
	// runtime applies the global settings-level DNS servers.
	if got := cfgDNS("nk_x"); len(got) != 0 {
		t.Fatalf("global fallback should be empty in NodeConfig, got %v", got)
	}

	// Geo profile round-trip.
	lat, lon := 25.053, 121.5259
	at := time.Now().UTC().Truncate(time.Second)
	prof := domain.NodeProfile{
		ExitIP: "118.167.211.143", Country: "TW", City: "Taipei", ASN: 3462, Org: "Chunghwa Telecom",
		Latitude: &lat, Longitude: &lon, NetworkType: domain.NetworkTypeResidential,
		GeoSource: "ip-api", Hosting: false, Proxy: false,
		Purity:    domain.Purity{Score: 100, Label: "clean", RulesVersion: "purity-v1", Factors: []domain.PurityFactor{}},
		UpdatedAt: at,
	}
	if err := st.PutNodeProfile(ctx, "nk_x", prof); err != nil {
		t.Fatal(err)
	}
	got, ok, err := st.GetNodeProfile(ctx, "nk_x")
	if err != nil || !ok {
		t.Fatalf("GetNodeProfile = %v, %v", ok, err)
	}
	if got.Latitude == nil || *got.Latitude != lat || got.Longitude == nil || *got.Longitude != lon ||
		got.NetworkType != domain.NetworkTypeResidential || got.GeoSource != "ip-api" ||
		got.Hosting || got.Proxy {
		t.Fatalf("geo profile = %+v", got)
	}
	node, err := st.GetNode(ctx, "nk_x")
	if err != nil || node.Profile == nil || node.Profile.NetworkType != domain.NetworkTypeResidential || node.Profile.Latitude == nil {
		t.Fatalf("joined node profile = %+v, %v", node.Profile, err)
	}

	// Routing configs carry the measured exit IP/country so country and
	// IP-family filters can match without a manual country label.
	cfgExit := func(key domain.NodeKey) (string, string) {
		t.Helper()
		cfgs, err := st.ListNodeConfigs(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range cfgs {
			if c.Key == key {
				return c.ExitIP, c.ExitCountry
			}
		}
		t.Fatalf("node %s missing from configs", key)
		return "", ""
	}
	if ip, country := cfgExit("nk_x"); ip != "118.167.211.143" || country != "TW" {
		t.Fatalf("nk_x exit = %q/%q, want 118.167.211.143/TW", ip, country)
	}
	if ip, country := cfgExit("nk_y"); ip != "" || country != "" {
		t.Fatalf("nk_y without profile exit = %q/%q, want empty", ip, country)
	}
}
