package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestMigrateSourcesKindSchemaRebuildsCheckConstraint builds a legacy database
// whose sources table still has 0001's CHECK (kind IN ('url', 'file')), inserts
// a subscription source plus child run/source_nodes rows, and verifies Open:
//   - drops the kind CHECK without disturbing child FK references;
//   - backfills content=” for existing rows;
//   - accepts kind='manual' rows with content and persists content updates;
//   - is idempotent on a second Open.
func TestMigrateSourcesKindSchemaRebuildsCheckConstraint(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir data dir: %v", err)
	}
	dbPath := filepath.Join(dir, DBFileName)

	legacy, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	legacy.SetMaxOpenConns(1)
	if err := migrate(ctx, legacy, legacyChainRemovalCutoff); err != nil {
		t.Fatalf("migrate legacy <=8: %v", err)
	}
	if err := ensureColumns(ctx, legacy); err != nil {
		t.Fatalf("ensureColumns legacy: %v", err)
	}
	if err := migrate(ctx, legacy, 0); err != nil {
		t.Fatalf("migrate legacy rest: %v", err)
	}
	if _, err := legacy.ExecContext(ctx,
		`INSERT INTO sources (name, url, kind, enabled, schedule_interval_s, priority, options, headers, created_at, updated_at, revision)
		 VALUES ('legacy-url', 'https://example.com/sub', 'url', 1, 3600, 0, '{}', '{}', '2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z', 1)`); err != nil {
		t.Fatalf("insert legacy source: %v", err)
	}
	var legacyID int64
	if err := legacy.QueryRowContext(ctx, `SELECT id FROM sources WHERE name='legacy-url'`).Scan(&legacyID); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.ExecContext(ctx,
		`INSERT INTO source_runs (source_id, state, trigger_kind, started_at, diff, skipped, updated_at)
		 VALUES (?, 'applied', 'manual', '2026-01-01T00:00:00.000000000Z', '{}', '[]', '2026-01-01T00:00:00.000000000Z')`, legacyID); err != nil {
		t.Fatalf("insert legacy run: %v", err)
	}
	if _, err := legacy.ExecContext(ctx,
		`INSERT INTO source_nodes (source_id, node_key, present, first_seen_at, last_seen_at)
		 VALUES (?, 'nk_legacy', 1, '2026-01-01T00:00:00.000000000Z', '2026-01-01T00:00:00.000000000Z')`, legacyID); err != nil {
		t.Fatalf("insert legacy source_nodes: %v", err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open migrated db: %v", err)
	}
	defer func() { _ = st.Close() }()

	src, err := st.CreateSource(ctx, domain.Source{
		Name: "xirizhi-us", Kind: domain.SourceKindManual, Content: "- name: xirizhi-us\ntype: vless\n",
		Enabled: true, Options: domain.DefaultSourceOptions(),
	})
	if err != nil {
		t.Fatalf("CreateSource manual after rebuild: %v", err)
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
		t.Fatalf("legacy runs missing after rebuild: runs=%d err=%v", len(runs), err)
	}

	// Update content and verify revision/content roundtrip.
	updated, err := st.UpdateSource(ctx, src.ID, src.Revision, func(s *domain.Source) error {
		s.Content = "vless://uuid@172.245.22.18:45987"
		return nil
	})
	if err != nil || updated.Content != "vless://uuid@172.245.22.18:45987" {
		t.Fatalf("UpdateSource content: updated=%+v err=%v", updated, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("second Open (idempotency): %v", err)
	}
	defer func() { _ = st2.Close() }()
	again, err := st2.GetSource(ctx, src.ID)
	if err != nil || again.Content != "vless://uuid@172.245.22.18:45987" || again.Kind != domain.SourceKindManual {
		t.Fatalf("manual source not preserved after reopen: %+v err=%v", again, err)
	}
}
