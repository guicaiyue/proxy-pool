package store

import (
	"context"
	"errors"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestEntrySystemSlotIsPersistedUniqueAndAdopted(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	categories, err := st.ListEntryCategories(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var systemID int64
	for _, c := range categories {
		if c.System {
			systemID = c.ID
			break
		}
	}
	if systemID == 0 {
		t.Fatal("system category was not seeded")
	}

	base := domain.Entry{
		Name: "hk", ListenHost: "127.0.0.1", Port: 20001, Enabled: true,
		Mode: domain.EntryModeRandom, Strategy: domain.StrategyLeastConn,
		CategoryID: &systemID, SystemSlot: domain.SystemSlotHongKong,
		Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	}
	created, err := st.CreateEntry(ctx, base)
	if err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if created.SystemSlot != domain.SystemSlotHongKong {
		t.Fatalf("system_slot = %q, want %q", created.SystemSlot, domain.SystemSlotHongKong)
	}
	loaded, err := st.GetEntry(ctx, created.ID)
	if err != nil || loaded.SystemSlot != domain.SystemSlotHongKong {
		t.Fatalf("GetEntry system_slot = %q, %v", loaded.SystemSlot, err)
	}

	dup := base
	dup.Port = 20002
	if _, err := st.CreateEntry(ctx, dup); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate slot err = %v, want conflict", err)
	}

	unknown := base
	unknown.Port = 20003
	unknown.SystemSlot = "nowhere"
	if _, err := st.CreateEntry(ctx, unknown); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("unknown slot err = %v, want invalid", err)
	}

	// A pre-0006 database keeps one unlabelled low-latency entry in the system
	// category; adoption labels exactly that row and stays idempotent.
	legacy := base
	legacy.Name = "legacy"
	legacy.Port = 20004
	legacy.SystemSlot = ""
	legacyEntry, err := st.CreateEntry(ctx, legacy)
	if err != nil {
		t.Fatalf("CreateEntry legacy: %v", err)
	}
	if err := st.adoptLegacyLowLatencySlot(ctx, systemID); err != nil {
		t.Fatalf("adopt: %v", err)
	}
	adopted, err := st.GetEntry(ctx, legacyEntry.ID)
	if err != nil || adopted.SystemSlot != domain.SystemSlotLowLatency {
		t.Fatalf("adopted slot = %q, %v", adopted.SystemSlot, err)
	}
	if err := st.adoptLegacyLowLatencySlot(ctx, systemID); err != nil {
		t.Fatalf("second adopt: %v", err)
	}
	entries, err := st.ListEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lowLatency := 0
	for _, e := range entries {
		if e.SystemSlot == domain.SystemSlotLowLatency {
			lowLatency++
		}
	}
	if lowLatency != 1 {
		t.Fatalf("low_latency entries = %d, want 1", lowLatency)
	}
}
