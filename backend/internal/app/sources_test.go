package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type noopBus struct{}

func (noopBus) Publish(ctx context.Context, evt domain.Event) error   { return nil }
func (noopBus) PublishLog(ctx context.Context, entry domain.LogEntry) {}
func (noopBus) Subscribe(channels []string, lastID int64) (<-chan StreamMessage, func()) {
	return nil, func() {}
}
func (noopBus) LatestSeq() int64 { return 0 }

type fakeSourceStore struct {
	Store
	mu        sync.Mutex
	source    domain.Source
	records   []domain.NodeRecord
	runs      []domain.SourceRun
	nextRunID int64
	order     *[]string
	applied   int
}

func (s *fakeSourceStore) record(op string) {
	if s.order != nil {
		*s.order = append(*s.order, op)
	}
}

func (s *fakeSourceStore) GetSource(ctx context.Context, id int64) (domain.Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if id != s.source.ID {
		return domain.Source{}, domain.ErrNotFound
	}
	return s.source, nil
}

func (s *fakeSourceStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	return domain.DefaultSettings(), nil
}

func (s *fakeSourceStore) GetSourceHeaders(ctx context.Context, id int64) (map[string]string, error) {
	return nil, nil
}

func (s *fakeSourceStore) SourceNodeRecords(ctx context.Context, sourceID int64) ([]domain.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]domain.NodeRecord(nil), s.records...), nil
}

func (s *fakeSourceStore) CreateSourceRun(ctx context.Context, run domain.SourceRun) (domain.SourceRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record("run")
	s.nextRunID++
	run.ID = s.nextRunID
	s.runs = append(s.runs, run)
	return run, nil
}

func (s *fakeSourceStore) UpdateSourceRun(ctx context.Context, sourceID, runID int64, mutate func(*domain.SourceRun) error) (domain.SourceRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.runs {
		if s.runs[i].ID == runID {
			if err := mutate(&s.runs[i]); err != nil {
				return domain.SourceRun{}, err
			}
			return s.runs[i], nil
		}
	}
	return domain.SourceRun{}, domain.ErrNotFound
}

func (s *fakeSourceStore) ApplySourceRun(ctx context.Context, sourceID, runID int64) (SourceApplyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.record("apply")
	s.applied++
	nodes := 0
	for _, r := range s.runs {
		if r.ID == runID {
			nodes = len(r.CandidateNodes)
		}
	}
	return SourceApplyResult{NodeCount: nodes}, nil
}

func (s *fakeSourceStore) UpdateSource(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Source) error) (domain.Source, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := mutate(&s.source); err != nil {
		return domain.Source{}, err
	}
	return s.source, nil
}

type fakeFetcher struct {
	mu      sync.Mutex
	calls   int
	body    []byte
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *fakeFetcher) Fetch(ctx context.Context, req FetchRequest) (FetchResult, error) {
	f.mu.Lock()
	f.calls++
	f.mu.Unlock()
	if f.started != nil {
		f.once.Do(func() { close(f.started) })
	}
	if f.release != nil {
		<-f.release
	}
	return FetchResult{Body: f.body, Bytes: int64(len(f.body)), ETag: "etag-1"}, nil
}

type fakeConverter struct {
	order *[]string
}

func (c *fakeConverter) Convert(ctx context.Context, req ConvertRequest) (ConvertResult, error) {
	if c.order != nil {
		*c.order = append(*c.order, "convert")
	}
	return ConvertResult{Nodes: []domain.NodeRecord{{
		NodeConfig: domain.NodeConfig{Key: "nk_a", Name: "a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP"},
	}}}, nil
}

type fakeBlob struct {
	order *[]string
	calls int
	data  []byte
}

func (b *fakeBlob) Put(data []byte) (BlobRef, error) {
	if b.order != nil {
		*b.order = append(*b.order, "blob")
	}
	b.calls++
	b.data = append([]byte(nil), data...)
	return BlobRef{SHA256: "fakesha", Size: int64(len(data))}, nil
}

type fakeFlight struct {
	mu    sync.Mutex
	calls int
	key   string
}

func (f *fakeFlight) Do(key string, fn func() (domain.SourceRun, error)) (domain.SourceRun, bool, error) {
	f.mu.Lock()
	f.calls++
	f.key = key
	f.mu.Unlock()
	run, err := fn()
	return run, true, err
}

func newFakeSourceStore(order *[]string) *fakeSourceStore {
	return &fakeSourceStore{
		order: order,
		source: domain.Source{
			ID:       7,
			Name:     "sub",
			URL:      "https://example.com/sub",
			Kind:     domain.SourceKindURL,
			Enabled:  true,
			Schedule: domain.SourceSchedule{IntervalSeconds: 3600},
			Options:  domain.DefaultSourceOptions(),
			Revision: "rev_1",
		},
	}
}

func TestSourceRefreshWritesBlobBeforeApplyAndUsesFlight(t *testing.T) {
	var order []string
	st := newFakeSourceStore(&order)
	fetcher := &fakeFetcher{body: []byte("raw subscription text")}
	conv := &fakeConverter{order: &order}
	blobs := &fakeBlob{order: &order}
	flight := &fakeFlight{}
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	svc := &SourceService{
		clock: clock, store: st, bus: noopBus{}, fetcher: fetcher, converter: conv,
		blobs: blobs, flight: flight,
	}
	run, err := svc.Refresh(context.Background(), 7, "manual")
	if err != nil {
		t.Fatal(err)
	}
	if run.State != domain.SourceRunApplied || run.SHA256 != "fakesha" || run.FetchedBytes != int64(len(fetcher.body)) {
		t.Fatalf("run = %+v", run)
	}
	if blobs.calls != 1 || string(blobs.data) != string(fetcher.body) {
		t.Fatalf("blob not written with raw payload: calls=%d data=%q", blobs.calls, blobs.data)
	}
	if flight.calls != 1 || flight.key != "7" {
		t.Fatalf("flight not used: calls=%d key=%q", flight.calls, flight.key)
	}
	if st.applied != 1 {
		t.Fatalf("applied = %d", st.applied)
	}
	want := []string{"blob", "convert", "run", "apply"}
	if len(order) < len(want) {
		t.Fatalf("order = %v, want prefix %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want prefix %v", order, want)
		}
	}
}

func TestSourceRefreshLocalSingleFlight(t *testing.T) {
	st := newFakeSourceStore(nil)
	fetcher := &fakeFetcher{
		body:    []byte("payload"),
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	svc := &SourceService{
		clock: clock, store: st, bus: noopBus{}, fetcher: fetcher, converter: &fakeConverter{},
	}
	var wg sync.WaitGroup
	runs := make([]domain.SourceRun, 2)
	errs := make([]error, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		runs[0], errs[0] = svc.Refresh(context.Background(), 7, "manual")
	}()
	<-fetcher.started
	wg.Add(1)
	go func() {
		defer wg.Done()
		runs[1], errs[1] = svc.Refresh(context.Background(), 7, "schedule")
	}()
	// Let the second caller reach the single-flight wait. If it races and
	// starts after the first finishes it would simply start a new run, so this
	// sleep only makes the intended overlap overwhelmingly likely.
	time.Sleep(50 * time.Millisecond)
	close(fetcher.release)
	wg.Wait()
	for i := 0; i < 2; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if runs[i].ID == 0 || runs[i].ID != runs[0].ID {
			t.Fatalf("callers got different runs: %+v", runs)
		}
	}
	fetcher.mu.Lock()
	calls := fetcher.calls
	fetcher.mu.Unlock()
	if calls != 1 {
		t.Fatalf("fetch calls = %d, want 1", calls)
	}
	if st.applied != 1 {
		t.Fatalf("applied = %d, want 1", st.applied)
	}
}
