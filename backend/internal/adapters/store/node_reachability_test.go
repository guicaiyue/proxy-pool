package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func seedReachabilityNodes(t *testing.T, st *Store) {
	t.Helper()
	src := mustCreateSource(t, st, tsrc("reachability", 10))
	applySnapshot(t, st, src.ID, []domain.NodeRecord{
		trec("nk_a", "A", "a.example", 443, "pa"),
		trec("nk_b", "B", "b.example", 443, "pb"),
	}, domain.SourceRunApplied)
}

func reachabilityItems() []domain.ReachabilityItem {
	openaiCode := 401
	openaiLatency := int64(182)
	geminiCode := 200
	geminiLatency := int64(246)
	return []domain.ReachabilityItem{
		{
			Target: "openai", Name: "OpenAI", Status: domain.ReachabilityPass,
			HTTPStatus: &openaiCode, LatencyMS: &openaiLatency,
			Message: "OpenAI 入口返回了预期的未认证响应", CFRay: "8f1c2d3e4f5a6b7c-SJC",
		},
		{
			Target: "anthropic", Name: "Anthropic", Status: domain.ReachabilityFail,
			Message: "网络连接失败：DNS 解析失败",
		},
		{
			Target: "gemini", Name: "Gemini", Status: domain.ReachabilityPass,
			HTTPStatus: &geminiCode, LatencyMS: &geminiLatency,
			Message: "Gemini 公共 Discovery 入口返回了预期文档",
		},
		{
			Target: "grok", Name: "Grok", Status: domain.ReachabilityWarn,
			Message: "收到 HTTP 404 响应，无法确认是否到达预期 API 入口",
		},
	}
}

func TestNodeReachabilityMigration(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	var name string
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT name FROM sqlite_master WHERE type='table' AND name='node_reachability'`).Scan(&name); err != nil {
		t.Fatalf("node_reachability table missing: %v", err)
	}
	for _, col := range []string{"node_key", "checked_at", "status", "items", "exit_ip", "exit_country", "updated_at"} {
		has, err := tableHasColumn(ctx, st.writeDB, "node_reachability", col)
		if err != nil || !has {
			t.Fatalf("node_reachability.%s present = %v, %v", col, has, err)
		}
	}
	// Opening an old database (without 0006) creates the empty table; no
	// backfill is needed.
	dir := t.TempDir()
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("Open empty dir: %v", err)
	}
	defer func() { _ = st2.Close() }()
	if _, ok, err := st2.GetNodeReachability(ctx, "nk_missing"); err != nil || ok {
		t.Fatalf("empty table lookup = ok:%v err:%v", ok, err)
	}
}

func TestNodeReachabilityRoundTrip(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	seedReachabilityNodes(t, st)

	if _, ok, err := st.GetNodeReachability(ctx, "nk_a"); err != nil || ok {
		t.Fatalf("missing row = ok:%v err:%v", ok, err)
	}

	checkedAt := time.Date(2026, 12, 24, 6, 7, 8, 0, time.UTC)
	rec := domain.NodeReachability{
		NodeKey:     "nk_a",
		CheckedAt:   checkedAt,
		Status:      domain.ReachabilityFail,
		Items:       reachabilityItems(),
		ExitIP:      "203.0.113.9",
		ExitCountry: "JP",
	}
	if err := st.PutNodeReachability(ctx, rec); err != nil {
		t.Fatalf("PutNodeReachability: %v", err)
	}
	got, ok, err := st.GetNodeReachability(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("GetNodeReachability = ok:%v err:%v", ok, err)
	}
	if !reflect.DeepEqual(got, rec) {
		t.Fatalf("round trip = %+v\nwant %+v", got, rec)
	}
	// Nil measurements survive as JSON null; the message/cf_ray are stored.
	var raw string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT items FROM node_reachability WHERE node_key = 'nk_a'`).Scan(&raw); err != nil {
		t.Fatalf("read raw items: %v", err)
	}
	for _, want := range []string{
		`"http_status":null`, `"latency_ms":null`, `"cf_ray":"8f1c2d3e4f5a6b7c-SJC"`, `"http_status":401`, `"latency_ms":182`,
	} {
		if !strings.Contains(raw, want) {
			t.Errorf("items JSON %s missing %s", raw, want)
		}
	}
	if strings.Contains(raw, "203.0.113.9") {
		t.Errorf("items JSON leaked exit_ip: %s", raw)
	}
}

func TestNodeReachabilityOverwriteKeepsLatestOnly(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	seedReachabilityNodes(t, st)

	first := domain.NodeReachability{
		NodeKey: "nk_a", CheckedAt: time.Date(2026, 12, 24, 1, 0, 0, 0, time.UTC),
		Status: domain.ReachabilityWarn, Items: reachabilityItems()[:1],
		ExitIP: "203.0.113.9", ExitCountry: "JP",
	}
	if err := st.PutNodeReachability(ctx, first); err != nil {
		t.Fatalf("first put: %v", err)
	}
	second := domain.NodeReachability{
		NodeKey: "nk_a", CheckedAt: time.Date(2026, 12, 24, 2, 0, 0, 0, time.UTC),
		Status: domain.ReachabilityPass, Items: reachabilityItems(),
		ExitIP: "198.51.100.7", ExitCountry: "US",
	}
	if err := st.PutNodeReachability(ctx, second); err != nil {
		t.Fatalf("second put: %v", err)
	}
	got, ok, err := st.GetNodeReachability(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("get = ok:%v err:%v", ok, err)
	}
	if !reflect.DeepEqual(got, second) {
		t.Fatalf("latest = %+v, want %+v", got, second)
	}
	var rows int
	if err := st.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_reachability WHERE node_key = 'nk_a'`).Scan(&rows); err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 1 {
		t.Fatalf("rows for nk_a = %d, want 1 (latest only)", rows)
	}
	// A different node keeps its own row.
	if err := st.PutNodeReachability(ctx, domain.NodeReachability{
		NodeKey: "nk_b", CheckedAt: first.CheckedAt, Status: domain.ReachabilityPass,
	}); err != nil {
		t.Fatalf("put nk_b: %v", err)
	}
	var total int
	if err := st.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_reachability`).Scan(&total); err != nil {
		t.Fatalf("count total: %v", err)
	}
	if total != 2 {
		t.Fatalf("rows total = %d, want 2", total)
	}
	// updated_at is stamped by the store and refreshed on overwrite.
	var updated string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT updated_at FROM node_reachability WHERE node_key = 'nk_a'`).Scan(&updated); err != nil {
		t.Fatalf("updated_at: %v", err)
	}
	if parseTime(updated).IsZero() {
		t.Fatalf("updated_at = %q", updated)
	}
}

func TestNodeReachabilityCascadesOnNodeDelete(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	seedReachabilityNodes(t, st)
	if err := st.PutNodeReachability(ctx, domain.NodeReachability{
		NodeKey: "nk_a", CheckedAt: time.Now().UTC(), Status: domain.ReachabilityPass,
	}); err != nil {
		t.Fatalf("put: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `DELETE FROM nodes WHERE node_key = 'nk_a'`); err != nil {
		t.Fatalf("delete node: %v", err)
	}
	if _, ok, err := st.GetNodeReachability(ctx, "nk_a"); err != nil || ok {
		t.Fatalf("reachability after node delete = ok:%v err:%v", ok, err)
	}
	var rows int
	if err := st.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_reachability`).Scan(&rows); err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 0 {
		t.Fatalf("rows after node delete = %d, want 0 (cascade)", rows)
	}
}

func TestNodeReachabilityValidation(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	seedReachabilityNodes(t, st)

	if err := st.PutNodeReachability(ctx, domain.NodeReachability{Status: domain.ReachabilityPass}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty node key err = %v", err)
	}
	if err := st.PutNodeReachability(ctx, domain.NodeReachability{NodeKey: "nk_a", Status: domain.ReachabilityStatus("bogus")}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid status err = %v", err)
	}
	if err := st.PutNodeReachability(ctx, domain.NodeReachability{NodeKey: "nk_missing", Status: domain.ReachabilityPass}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("missing node FK err = %v", err)
	}
	if _, _, err := st.GetNodeReachability(ctx, " "); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("blank get key err = %v", err)
	}

	// Defaults: an empty status becomes unknown and a zero checked_at uses the
	// store clock; nil items round-trip as an empty array.
	if err := st.PutNodeReachability(ctx, domain.NodeReachability{NodeKey: "nk_b"}); err != nil {
		t.Fatalf("default put: %v", err)
	}
	got, ok, err := st.GetNodeReachability(ctx, "nk_b")
	if err != nil || !ok {
		t.Fatalf("default get = ok:%v err:%v", ok, err)
	}
	if got.Status != domain.ReachabilityUnknown {
		t.Fatalf("default status = %q, want unknown", got.Status)
	}
	if got.CheckedAt.IsZero() {
		t.Fatal("default checked_at is zero")
	}
	if got.Items == nil || len(got.Items) != 0 {
		t.Fatalf("default items = %#v, want empty slice", got.Items)
	}
	var raw string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT items FROM node_reachability WHERE node_key = 'nk_b'`).Scan(&raw); err != nil {
		t.Fatalf("raw items: %v", err)
	}
	if raw != "[]" {
		t.Fatalf("default items JSON = %q, want []", raw)
	}
}

// An existing database upgraded from migration 0005 must gain the reachability
// table on Open, with no backfill and no data loss, and be immediately usable.
func TestNodeReachabilityMigrationOnExistingDatabase(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqliteDSN(filepath.Join(dir, DBFileName), writeParam))
	if err != nil {
		t.Fatal(err)
	}
	names := []string{
		"migrations/0001_init.sql", "migrations/0002_dns_geo.sql", "migrations/0003_auto_chain.sql",
		"migrations/0004_node_quality.sql", "migrations/0005_entry_categories.sql",
	}
	for _, name := range names {
		body, err := migrationFS.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(body)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
	if _, err := db.Exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	now := "2026-12-18T00:00:00.000000000Z"
	for i, name := range names {
		if _, err := db.Exec(`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`, i+1, filepath.Base(name), now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO nodes (node_key, name, protocol, server, port, first_seen_at, last_seen_at, updated_at)
		VALUES ('nk_old', 'old', 'trojan', 'old.example', 443, ?, ?, ?)`, now, now, now); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open upgraded DB: %v", err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()
	has, err := tableHasColumn(ctx, st.writeDB, "node_reachability", "exit_country")
	if err != nil || !has {
		t.Fatalf("node_reachability.exit_country present = %v, %v", has, err)
	}
	// The pre-existing node survived and can be checked right away; no backfill
	// row was created for it.
	if _, ok, err := st.GetNodeReachability(ctx, "nk_old"); err != nil || ok {
		t.Fatalf("pre-existing node reachability = ok:%v err:%v, want no row", ok, err)
	}
	if err := st.PutNodeReachability(ctx, domain.NodeReachability{
		NodeKey: "nk_old", CheckedAt: time.Now().UTC(), Status: domain.ReachabilityPass,
	}); err != nil {
		t.Fatalf("put on upgraded DB: %v", err)
	}
	if _, ok, err := st.GetNodeReachability(ctx, "nk_old"); err != nil || !ok {
		t.Fatalf("get on upgraded DB = ok:%v err:%v", ok, err)
	}
}
