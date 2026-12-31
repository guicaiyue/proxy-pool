package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestManualSourceCRUDAndBaselineSchema verifies the baseline sources table has
// no kind CHECK (url/file/manual accepted, validated in domain), preserves
// child FK references on source_runs/source_nodes, and round-trips manual
// content across reopen.
func TestManualSourceCRUDAndBaselineSchema(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)

	ddl, err := tableDDL(ctx, st.writeDB, "sources")
	if err != nil {
		t.Fatalf("sources DDL: %v", err)
	}
	if strings.Contains(strings.ToLower(strings.Join(strings.Fields(ddl), "")), "check(kindin(") {
		t.Fatalf("sources still has kind CHECK: %s", ddl)
	}

	legacy, err := st.CreateSource(ctx, domain.Source{
		Name: "legacy-url", Kind: domain.SourceKindURL, URL: "https://example.com/sub",
		Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 3600}, Priority: 0, Options: domain.DefaultSourceOptions(),
	})
	if err != nil {
		t.Fatalf("CreateSource url: %v", err)
	}
	legacyID := legacy.ID
	if _, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: legacyID, State: domain.SourceRunApplied, Trigger: "manual",
		StartedAt: time.Now().UTC(), NodeCount: 1,
		CandidateNodes: []domain.NodeRecord{trec("nk_legacy", "L", "l.example", 443, "")},
	}); err != nil {
		t.Fatalf("CreateSourceRun: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx,
		`INSERT INTO source_nodes (source_id, node_key, present, first_seen_at, last_seen_at)
		 VALUES (?, 'nk_legacy', 1, '2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z')`, legacyID); err != nil {
		t.Fatalf("insert source_nodes: %v", err)
	}

	src, err := st.CreateSource(ctx, domain.Source{
		Name: "xirizhi-us", Kind: domain.SourceKindManual, Content: "- name: xirizhi-us\ntype: vless\n",
		Enabled: true, Options: domain.DefaultSourceOptions(),
	})
	if err != nil {
		t.Fatalf("CreateSource manual: %v", err)
	}
	if src.Content != "- name: xirizhi-us\ntype: vless\n" || src.URL != "" {
		t.Fatalf("unexpected manual source: %+v", src)
	}

	gotLegacy, err := st.GetSource(ctx, legacyID)
	if err != nil {
		t.Fatalf("GetSource legacy: %v", err)
	}
	if gotLegacy.Kind != domain.SourceKindURL || gotLegacy.Content != "" {
		t.Fatalf("legacy source corrupted: %+v", gotLegacy)
	}
	runs, err := st.ListSourceRuns(ctx, legacyID, 10)
	if err != nil || len(runs) != 1 {
		t.Fatalf("legacy runs missing: runs=%d err=%v", len(runs), err)
	}

	updated, err := st.UpdateSource(ctx, src.ID, src.Revision, func(s *domain.Source) error {
		s.Content = "vless://uuid@172.245.22.18:45987"
		return nil
	})
	if err != nil || updated.Content != "vless://uuid@172.245.22.18:45987" {
		t.Fatalf("UpdateSource content: updated=%+v err=%v", updated, err)
	}
	dir := st.Dir()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer func() { _ = st2.Close() }()
	again, err := st2.GetSource(ctx, src.ID)
	if err != nil || again.Content != "vless://uuid@172.245.22.18:45987" || again.Kind != domain.SourceKindManual {
		t.Fatalf("manual source not preserved after reopen: %+v err=%v", again, err)
	}
	var childRuns, childNodes int
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM source_runs WHERE source_id = ?`, legacyID).Scan(&childRuns); err != nil {
		t.Fatal(err)
	}
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM source_nodes WHERE source_id = ?`, legacyID).Scan(&childNodes); err != nil {
		t.Fatal(err)
	}
	if childRuns != 1 || childNodes != 1 {
		t.Fatalf("source child rows lost: runs=%d nodes=%d", childRuns, childNodes)
	}
}
