package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type manualTestStore struct {
	Store
	src       domain.Source
	nextRev   int
	records   []domain.NodeRecord
	runs      []domain.SourceRun
	deleted   bool
	headersRd int
}

func (s *manualTestStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	return domain.DefaultSettings(), nil
}
func (s *manualTestStore) GetSource(ctx context.Context, id int64) (domain.Source, error) {
	if s.deleted || s.src.ID != id {
		return domain.Source{}, domain.ErrNotFound
	}
	return s.src, nil
}
func (s *manualTestStore) CreateSource(ctx context.Context, src domain.Source) (domain.Source, error) {
	if err := src.Validate(); err != nil {
		return domain.Source{}, err
	}
	s.src = src
	s.src.ID = 1
	s.src.Revision = "r1"
	s.nextRev = 1
	s.deleted = false
	return s.src, nil
}
func (s *manualTestStore) UpdateSource(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Source) error) (domain.Source, error) {
	if s.deleted || s.src.ID != id {
		return domain.Source{}, domain.ErrNotFound
	}
	if expectRevision != s.src.Revision {
		return domain.Source{}, domain.ErrConflict
	}
	cur := s.src
	if err := mutate(&cur); err != nil {
		return domain.Source{}, err
	}
	s.nextRev++
	cur.Revision = fmt.Sprintf("r%d", s.nextRev)
	s.src = cur
	return cur, nil
}
func (s *manualTestStore) DeleteSource(ctx context.Context, id int64, expectRevision string) error {
	s.deleted = true
	return nil
}
func (s *manualTestStore) GetSourceHeaders(ctx context.Context, id int64) (map[string]string, error) {
	s.headersRd++
	return nil, nil
}
func (s *manualTestStore) SourceNodeRecords(ctx context.Context, sourceID int64) ([]domain.NodeRecord, error) {
	return append([]domain.NodeRecord(nil), s.records...), nil
}
func (s *manualTestStore) CreateSourceRun(ctx context.Context, run domain.SourceRun) (domain.SourceRun, error) {
	run.ID = int64(len(s.runs) + 1)
	s.runs = append(s.runs, run)
	return run, nil
}
func (s *manualTestStore) ApplySourceRun(ctx context.Context, sourceID, runID int64) (SourceApplyResult, error) {
	for _, r := range s.runs {
		if r.ID == runID {
			s.records = append([]domain.NodeRecord(nil), r.CandidateNodes...)
			return SourceApplyResult{NodeCount: len(s.records)}, nil
		}
	}
	return SourceApplyResult{}, domain.ErrNotFound
}

type lineConverter struct{}

func (lineConverter) Convert(ctx context.Context, req ConvertRequest) (ConvertResult, error) {
	if strings.Contains(string(req.Payload), "INVALID") {
		return ConvertResult{}, errors.New("bad payload")
	}
	out := []domain.NodeRecord{}
	for _, line := range strings.Split(strings.TrimSpace(string(req.Payload)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		out = append(out, domain.NodeRecord{
			NodeConfig: domain.NodeConfig{Key: domain.NodeKey("k:" + line), Name: line, Protocol: "vless", Server: line, Port: 443},
		})
	}
	if len(out) == 0 {
		return ConvertResult{}, errors.New("empty")
	}
	return ConvertResult{Nodes: out}, nil
}

func TestManualSourceLifecycleAppliesImmediatelyWithoutFetcher(t *testing.T) {
	st := &manualTestStore{}
	svc := &SourceService{
		clock: &fixedClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)},
		store: st,
		bus:   noopBus{},
		// fetcher deliberately nil: manual sources must never touch it.
		converter: lineConverter{},
	}

	// Invalid content is rejected with a validation error and not persisted.
	_, err := svc.Create(context.Background(), SourceInput{
		Name: "bad", Kind: domain.SourceKindManual, Content: "INVALID", Enabled: true,
	})
	var appErr *Error
	if !errors.As(err, &appErr) || appErr.Code != CodeValidationFailed {
		t.Fatalf("invalid manual create error = %v, want CodeValidationFailed", err)
	}
	if st.src.ID != 0 {
		t.Fatal("invalid manual source was persisted")
	}

	created, err := svc.Create(context.Background(), SourceInput{
		Name: "xirizhi-us", Kind: domain.SourceKindManual,
		Content: "node-a\nnode-b", Enabled: true,
		Schedule: domain.SourceSchedule{IntervalSeconds: 3600},
	})
	if err != nil {
		t.Fatalf("Create manual: %v", err)
	}
	if created.Schedule.IntervalSeconds != 0 {
		t.Fatalf("manual interval not forced to 0: %d", created.Schedule.IntervalSeconds)
	}
	if created.State.NodeCount != 2 || st.src.State.LastOKAt == nil || st.src.State.NextAttemptAt != nil {
		t.Fatalf("manual source state after create = %+v", created.State)
	}
	if len(st.records) != 2 {
		t.Fatalf("records applied on create = %d, want 2", len(st.records))
	}
	if st.headersRd != 0 {
		t.Fatalf("manual refresh read source headers %d times", st.headersRd)
	}

	// Editing down to 1 node bypasses suspect-drop approval and updates content.
	updated, err := svc.Update(context.Background(), created.ID, created.Revision, SourcePatch{
		Content: ptrString("node-a"),
	})
	if err != nil {
		t.Fatalf("Update manual: %v", err)
	}
	if updated.State.NodeCount != 1 || len(st.records) != 1 {
		t.Fatalf("manual shrink not applied directly: state=%d records=%d", updated.State.NodeCount, len(st.records))
	}
	if updated.Revision == created.Revision {
		t.Fatal("revision not refreshed after state update")
	}
	for _, r := range st.runs {
		if r.State == domain.SourceRunSuspect {
			t.Fatal("manual source produced a suspect run")
		}
	}

	// Invalid content on update leaves stored content untouched.
	_, err = svc.Update(context.Background(), updated.ID, updated.Revision, SourcePatch{
		Content: ptrString("INVALID"),
	})
	if !errors.As(err, &appErr) || appErr.Code != CodeValidationFailed {
		t.Fatalf("invalid manual update error = %v", err)
	}
	after, _ := svc.Get(context.Background(), updated.ID)
	if after.Content != "node-a" {
		t.Fatalf("failed update persisted content: %q", after.Content)
	}
}

func ptrString(s string) *string { return &s }
