package runtime

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// These tests pin the publication order of plan §P1-A: every policy publisher
// (Catalog.Refresh's first publish, Catalog.PublishPolicy, and
// EngineService.reconcile) reads the policy and hands that read to the runtime
// inside one ordered section, so an older read cannot be published after a
// newer one. They deliberately use one explicit pause channel per test and
// never sleep to guess an order: the first round is paused at a store read that
// signals arrival, the second round is launched, and the test releases the
// paused round itself. The only time.After values below are failure guards for
// a missing arrival or a hung call, not ordering guesses.

// orderMarkKey marks which of two overlapping callers a store read belongs to,
// so a test can pause exactly the first round and leave the second one free.
type orderMarkKey struct{}

// orderMarkFirst is the context value the paused first round carries.
type orderMark string

const orderMarkFirst orderMark = "first"

// Reads of the paused first round a test can hold it at.
const (
	orderPauseHealth = "health"
	orderPauseConfig = "config"
)

// publishOrderStore is the catalog store double. Like pairingStore it returns
// one node whose key the test can swap, and it can pause the health read or the
// node-config read of the context marked as the first round. The value is
// captured before the pause, so a paused round hands back the catalog it had
// read, letting a second round publish a newer one while the first is held.
type publishOrderStore struct {
	app.Store

	mu          sync.Mutex
	node        domain.NodeKey
	health      domain.HealthIndex
	quality     []domain.NodeQualityState
	entryErr    error
	settingsErr error
	healthErr   error
	qualityErr  error

	healthReads  int
	qualityReads int

	pauseAt     string
	blocked     chan struct{}
	release     chan struct{}
	blockOnce   sync.Once
	releaseOnce sync.Once
}

func newPublishOrderStore(node domain.NodeKey) *publishOrderStore {
	return &publishOrderStore{
		node:    node,
		blocked: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (s *publishOrderStore) setNode(key domain.NodeKey) {
	s.mu.Lock()
	s.node = key
	s.mu.Unlock()
}

func (s *publishOrderStore) setHealth(index domain.HealthIndex) {
	s.mu.Lock()
	s.health = index
	s.mu.Unlock()
}

func (s *publishOrderStore) setQuality(states ...domain.NodeQualityState) {
	s.mu.Lock()
	s.quality = append([]domain.NodeQualityState(nil), states...)
	s.mu.Unlock()
}

func (s *publishOrderStore) setEntryErr(err error) {
	s.mu.Lock()
	s.entryErr = err
	s.mu.Unlock()
}

func (s *publishOrderStore) setSettingsErr(err error) {
	s.mu.Lock()
	s.settingsErr = err
	s.mu.Unlock()
}

func (s *publishOrderStore) setHealthErr(err error) {
	s.mu.Lock()
	s.healthErr = err
	s.mu.Unlock()
}

func (s *publishOrderStore) setQualityErr(err error) {
	s.mu.Lock()
	s.qualityErr = err
	s.mu.Unlock()
}

func (s *publishOrderStore) setPause(at string) {
	s.mu.Lock()
	s.pauseAt = at
	s.mu.Unlock()
}

func (s *publishOrderStore) healthReadCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.healthReads
}

func (s *publishOrderStore) qualityReadCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.qualityReads
}

// releasePaused lets the paused read return. Safe to call more than once.
func (s *publishOrderStore) releasePaused() {
	s.releaseOnce.Do(func() { close(s.release) })
}

// pause holds a read of the marked first round until the test releases it. The
// arrival is signaled once; the second round runs unmarked and is never paused.
func (s *publishOrderStore) pause(ctx context.Context, at string) {
	s.mu.Lock()
	hold := s.pauseAt == at && ctx.Value(orderMarkKey{}) == orderMarkFirst
	s.mu.Unlock()
	if !hold {
		return
	}
	s.blockOnce.Do(func() { close(s.blocked) })
	<-s.release
}

func (s *publishOrderStore) ListEntries(context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	err := s.entryErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return nil, nil
}

func (s *publishOrderStore) ListZones(context.Context) ([]domain.Zone, error) { return nil, nil }

func (s *publishOrderStore) ListNodeAccessLandings(context.Context) ([]domain.NodeAccessLanding, error) {
	return nil, nil
}

func (s *publishOrderStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	return map[domain.NodeKey][]domain.NodeAccessPath{}, nil
}
func (s *publishOrderStore) ListSources(context.Context) ([]domain.Source, error) {
	return nil, nil
}

func (s *publishOrderStore) ListNodes(context.Context, app.NodeFilter, app.Page) ([]domain.Node, string, error) {
	return nil, "", nil
}

func (s *publishOrderStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.mu.Lock()
	node := s.node
	s.mu.Unlock()
	// Captured before the pause: the paused round hands back the catalog it
	// read, not whatever a later edit changes it to.
	configs := []domain.NodeConfig{testNode(node, "socks", string(node)+".example", 1080)}
	s.pause(ctx, orderPauseConfig)
	return configs, nil
}

func (s *publishOrderStore) GetSettings(context.Context) (domain.Settings, error) {
	s.mu.Lock()
	err := s.settingsErr
	s.mu.Unlock()
	if err != nil {
		return domain.Settings{}, err
	}
	return domain.DefaultSettings(), nil
}

func (s *publishOrderStore) ListNodeQualityStates(context.Context) ([]domain.NodeQualityState, error) {
	s.mu.Lock()
	s.qualityReads++
	states := append([]domain.NodeQualityState(nil), s.quality...)
	err := s.qualityErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return states, nil
}

func (s *publishOrderStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.mu.Lock()
	s.healthReads++
	health := cloneHealthIndex(s.health)
	err := s.healthErr
	s.mu.Unlock()
	s.pause(ctx, orderPauseHealth)
	if err != nil {
		return nil, err
	}
	return health, nil
}

// newPublishOrderFixture wires the real Manager behind the app, like
// newPairingFixture. async selects the debounced RequestReconcile path; otherwise
// the wrapper hides every optional capability so the app falls back to the
// synchronous Apply.
func newPublishOrderFixture(t *testing.T, async bool, store *publishOrderStore) (*app.App, *Manager, *fakeBuilder) {
	t.Helper()
	builder := newFakeBuilder()
	m := NewManager(builder, Options{Debounce: time.Millisecond})
	t.Cleanup(func() { _ = m.Close() })
	var engine app.EngineRuntime = m
	if !async {
		engine = struct{ app.EngineRuntime }{m}
	}
	a, err := app.New(app.Deps{Clock: pairingClock{}, Store: store, Engine: engine, Bus: pairingBus{}})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	return a, m, builder
}

// startPausedFirst launches the first round with the order mark and waits for
// its paused read to signal arrival. The returned channel carries its error.
func startPausedFirst(t *testing.T, store *publishOrderStore, first func(context.Context) error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	ctx := context.WithValue(context.Background(), orderMarkKey{}, orderMarkFirst)
	go func() { done <- first(ctx) }()
	select {
	case <-store.blocked:
	case <-time.After(5 * time.Second):
		store.releasePaused()
		t.Fatal("the first round never reached its paused read")
	}
	return done
}

// waitOrderDone waits for one call and reports a failure guard on a timeout.
// The timeout only bounds a hung call; ordering is decided by the channels.
func waitOrderDone(t *testing.T, ch <-chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s never returned", what)
	}
}

// runSecondAndRelease starts the second call, waits only for its goroutine to
// be launched, releases the paused first round, and then waits for both calls.
// The second call is allowed to wait for the publication lock: the test never
// requires it to finish before the first round is released.
func runSecondAndRelease(t *testing.T, store *publishOrderStore, first <-chan error, second func() error) {
	t.Helper()
	launched := make(chan struct{})
	secondDone := make(chan error, 1)
	go func() {
		close(launched)
		secondDone <- second()
	}()
	<-launched
	store.releasePaused()
	waitOrderDone(t, first, "the first round")
	waitOrderDone(t, secondDone, "the second round")
}

// waitPublishOrderRoute waits until the debounced worker has settled on want:
// the worker flags are idle, the policy routes to want, the active generation
// carries want's outbound and NodeOutbounds reports it. Waiting for the state
// itself (not only the flags) keeps the test independent of the runtime's
// wake/pending bookkeeping when several requests arrive back to back: that is
// a separate scheduling concern and must not be mistaken for an ordering
// failure here. An ordering failure never reaches the wanted state, so the
// wait fails with the observed state after the timeout.
func waitPublishOrderRoute(t *testing.T, m *Manager, want domain.NodeKey) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !publishOrderRouteReady(m, want) {
		if time.Now().After(deadline) {
			active := "none"
			if h := m.ActiveHandle(); h != nil {
				active = fmt.Sprintf("%v", pairingOutboundTags(h.Spec()))
			}
			outbounds, err := m.NodeOutbounds()
			t.Fatalf("worker did not settle on %s: pending=%v building=%v policy=%v active=%s outbounds=%v err=%v",
				want, m.reconcilePending.Load(), m.building.Load(),
				pairingRouteKeys(m.Policy().Nodes), active, outbounds, err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	pairingAssertRoute(t, m, want)
}

// publishOrderRouteReady reports the three observable consequences of one
// applied round for want, plus the worker flags being idle.
func publishOrderRouteReady(m *Manager, want domain.NodeKey) bool {
	if m.reconcilePending.Load() || m.building.Load() {
		return false
	}
	if got := pairingRouteKeys(m.Policy().Nodes); len(got) != 1 || got[0] != want {
		return false
	}
	h := m.ActiveHandle()
	if h == nil {
		return false
	}
	if got := pairingOutboundTags(h.Spec()); len(got) != 1 || got[0] != NodeTag(want) {
		return false
	}
	outbounds, err := m.NodeOutbounds()
	return err == nil && outbounds[want]
}

// TestPublishOrderRefreshFirst covers the four interleavings where a Refresh is
// already past its first policy publish when the catalog changes and a second
// round (Refresh or standalone Reconcile, sync or async engine) starts. The
// first round pauses in the health push, which runs outside the publication
// lock, so the second round does not wait for it. After both return and the
// debounced worker settles, the policy, the active outbound tag and
// NodeOutbounds must all carry the new node.
func TestPublishOrderRefreshFirst(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		for _, second := range []string{"refresh", "reconcile"} {
			t.Run(mode+"-"+second, func(t *testing.T) {
				store := newPublishOrderStore("nk_old")
				store.setPause(orderPauseHealth)
				a, m, _ := newPublishOrderFixture(t, mode == "async", store)

				first := startPausedFirst(t, store, func(ctx context.Context) error {
					return a.Catalog.Refresh(ctx)
				})
				if got := pairingRouteKeys(m.Policy().Nodes); len(got) != 1 || got[0] != "nk_old" {
					t.Fatalf("policy while the first round is paused = %v, want [nk_old]", got)
				}
				store.setNode("nk_new")

				runSecondAndRelease(t, store, first, func() error {
					if second == "refresh" {
						return a.Catalog.Refresh(context.Background())
					}
					_, err := a.EngineService.Reconcile(context.Background())
					return err
				})
				waitPublishOrderRoute(t, m, "nk_new")
			})
		}
	}
}

// TestPublishOrderRefreshLeavesFirstRoundUnlocked pins the unlock point between
// Refresh's first publish and its reconcile: while the first Refresh is paused
// in the health push (outside the lock), a second Refresh must be able to
// finish on its own. A refresh that held the publication lock across its whole
// body would block the second round until the first was released, which this
// test rejects with an explicit completion wait.
func TestPublishOrderRefreshLeavesFirstRoundUnlocked(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) {
			store := newPublishOrderStore("nk_old")
			store.setPause(orderPauseHealth)
			a, m, _ := newPublishOrderFixture(t, mode == "async", store)

			first := startPausedFirst(t, store, func(ctx context.Context) error {
				return a.Catalog.Refresh(ctx)
			})
			store.setNode("nk_new")

			secondDone := make(chan error, 1)
			go func() { secondDone <- a.Catalog.Refresh(context.Background()) }()
			// The second round must finish while the first is still paused: only
			// the publication sections take the lock, not the health push in
			// between them.
			waitOrderDone(t, secondDone, "the second refresh while the first round is paused")
			waitPublishOrderRoute(t, m, "nk_new")

			store.releasePaused()
			waitOrderDone(t, first, "the first round")
			waitPublishOrderRoute(t, m, "nk_new")
		})
	}
}

// TestPublishOrderReconcileFirst covers the original defect: a standalone
// Reconcile read the old catalog and published the old policy, then paused in
// the health push that precedes its spec hand-off. Without one publication
// order a second round (Refresh or Reconcile) with the new node published and
// applied its spec in between, and the first round then landed its old spec,
// leaving policy=new with active=n:old. With the shared lock the second round
// waits for the first, and after both return and the worker settles all three
// observable consequences carry the new node.
func TestPublishOrderReconcileFirst(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		for _, second := range []string{"refresh", "reconcile"} {
			t.Run(mode+"-"+second, func(t *testing.T) {
				store := newPublishOrderStore("nk_old")
				store.setPause(orderPauseHealth)
				a, m, _ := newPublishOrderFixture(t, mode == "async", store)

				first := startPausedFirst(t, store, func(ctx context.Context) error {
					_, err := a.EngineService.Reconcile(ctx)
					return err
				})
				if got := pairingRouteKeys(m.Policy().Nodes); len(got) != 1 || got[0] != "nk_old" {
					t.Fatalf("policy while the first round is paused = %v, want [nk_old]", got)
				}
				store.setNode("nk_new")

				runSecondAndRelease(t, store, first, func() error {
					if second == "refresh" {
						return a.Catalog.Refresh(context.Background())
					}
					_, err := a.EngineService.Reconcile(context.Background())
					return err
				})
				waitPublishOrderRoute(t, m, "nk_new")
			})
		}
	}
}

// TestPublishOrderPublishPolicyFirst pins the other half of the defect: a
// PublishPolicy paused in the node-config read has captured the old catalog; a
// Refresh then publishes and applies the new node; the old publish must not
// overwrite the newer policy. PublishPolicy takes the same publication order as
// Refresh and reconcile.
func TestPublishOrderPublishPolicyFirst(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) {
			store := newPublishOrderStore("nk_old")
			store.setPause(orderPauseConfig)
			a, m, _ := newPublishOrderFixture(t, mode == "async", store)

			first := startPausedFirst(t, store, func(ctx context.Context) error {
				return a.Catalog.PublishPolicy(ctx)
			})
			store.setNode("nk_new")

			runSecondAndRelease(t, store, first, func() error {
				return a.Catalog.Refresh(context.Background())
			})
			waitPublishOrderRoute(t, m, "nk_new")
		})
	}
}

// TestPublishOrderReadersBypassPublishLock pins that the lock orders
// publications only. The first round is a standalone Reconcile paused in the
// health push, which runs while it holds the lock; BuildPolicy and Snapshot are
// read paths and must still finish, so the test waits for their explicit
// completion channels while the first round is held. A reader that took the
// lock would hang here.
func TestPublishOrderReadersBypassPublishLock(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) {
			store := newPublishOrderStore("nk_old")
			store.setPause(orderPauseHealth)
			a, m, _ := newPublishOrderFixture(t, mode == "async", store)

			first := startPausedFirst(t, store, func(ctx context.Context) error {
				_, err := a.EngineService.Reconcile(ctx)
				return err
			})

			buildDone := make(chan error, 1)
			go func() {
				_, err := a.Catalog.BuildPolicy(context.Background())
				buildDone <- err
			}()
			snapDone := make(chan error, 1)
			go func() {
				_, err := a.Catalog.Snapshot(context.Background())
				snapDone <- err
			}()
			waitOrderDone(t, buildDone, "BuildPolicy while the publication lock is held")
			waitOrderDone(t, snapDone, "Snapshot while the publication lock is held")

			store.releasePaused()
			waitOrderDone(t, first, "the paused first round")
			waitPublishOrderRoute(t, m, "nk_old")
		})
	}
}

// TestPublishOrderPolicyReadFailureDoesNotPushState pins the preserved failure
// order: when the policy itself cannot be read, neither a Refresh nor a
// standalone Reconcile touches the health or quality tables and nothing reaches
// the engine. (Reading health early would publish a state snapshot for a round
// that never published a policy.)
func TestPublishOrderPolicyReadFailureDoesNotPushState(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		for _, entry := range []string{"refresh", "reconcile"} {
			t.Run(mode+"-"+entry, func(t *testing.T) {
				store := newPublishOrderStore("nk_old")
				store.setEntryErr(errors.New("entries table unavailable"))
				a, m, builder := newPublishOrderFixture(t, mode == "async", store)

				var err error
				if entry == "refresh" {
					err = a.Catalog.Refresh(context.Background())
				} else {
					_, err = a.EngineService.Reconcile(context.Background())
				}
				if err == nil {
					t.Fatal("the failed policy read was reported as success")
				}
				if got := store.healthReadCount(); got != 0 {
					t.Errorf("health reads after the failed policy read = %d, want 0", got)
				}
				if got := store.qualityReadCount(); got != 0 {
					t.Errorf("quality reads after the failed policy read = %d, want 0", got)
				}
				if got := pairingRouteKeys(m.Policy().Nodes); len(got) != 0 {
					t.Errorf("published policy after the failed policy read = %v, want none", got)
				}
				if got := builder.buildCount(); got != 0 {
					t.Errorf("engine builds after the failed policy read = %d, want 0", got)
				}
			})
		}
	}
}

// TestPublishOrderSettingsReadFailureDoesNotPushState pins the other early
// failure of a standalone reconcile: an unreadable settings table fails before
// any state is pushed or any policy is published.
func TestPublishOrderSettingsReadFailureDoesNotPushState(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) {
			store := newPublishOrderStore("nk_old")
			store.setSettingsErr(errors.New("settings table unavailable"))
			a, m, builder := newPublishOrderFixture(t, mode == "async", store)

			if _, err := a.EngineService.Reconcile(context.Background()); err == nil {
				t.Fatal("the failed settings read was reported as success")
			}
			if got := store.healthReadCount(); got != 0 {
				t.Errorf("health reads after the failed settings read = %d, want 0", got)
			}
			if got := store.qualityReadCount(); got != 0 {
				t.Errorf("quality reads after the failed settings read = %d, want 0", got)
			}
			if got := pairingRouteKeys(m.Policy().Nodes); len(got) != 0 {
				t.Errorf("published policy after the failed settings read = %v, want none", got)
			}
			if got := builder.buildCount(); got != 0 {
				t.Errorf("engine builds after the failed settings read = %d, want 0", got)
			}
		})
	}
}

// TestPublishOrderStatePushesFailIndependently pins the failure order inside one
// standalone reconcile: a failed health read still pushes the quality index, a
// failed quality read still pushes health, and neither turns into a reconcile
// error. The runtime is used directly (async) so its optional quality setter is
// visible.
func TestPublishOrderStatePushesFailIndependently(t *testing.T) {
	t.Run("health read fails", func(t *testing.T) {
		store := newPublishOrderStore("nk_old")
		store.setHealthErr(errors.New("health table unavailable"))
		store.setQuality(domain.NodeQualityState{NodeKey: "nk_old", Tier: domain.NodeTierHigh})
		a, m, _ := newPublishOrderFixture(t, true, store)

		if _, err := a.EngineService.Reconcile(context.Background()); err != nil {
			t.Fatalf("reconcile failed for a read-only health table: %v", err)
		}
		if got := store.healthReadCount(); got == 0 {
			t.Fatal("reconcile never attempted the health read")
		}
		if got := m.Quality().Tier("nk_old"); got != domain.NodeTierHigh {
			t.Fatalf("published quality tier after the failed health read = %v, want %v", got, domain.NodeTierHigh)
		}
		waitPublishOrderRoute(t, m, "nk_old")
	})
	t.Run("quality read fails", func(t *testing.T) {
		store := newPublishOrderStore("nk_old")
		store.setQualityErr(errors.New("quality table unavailable"))
		stamp := time.Now().UTC()
		lat := int64(50)
		store.setHealth(domain.HealthIndex{"nk_old": {LatencyMS: &lat, CheckedAt: &stamp}})
		a, m, _ := newPublishOrderFixture(t, true, store)

		if _, err := a.EngineService.Reconcile(context.Background()); err != nil {
			t.Fatalf("reconcile failed for a read-only quality table: %v", err)
		}
		if got := store.qualityReadCount(); got == 0 {
			t.Fatal("reconcile never attempted the quality read")
		}
		if got := m.Health()["nk_old"].StateAt(stamp); got != domain.HealthHealthy {
			t.Fatalf("published health state after the failed quality read = %v, want %v", got, domain.HealthHealthy)
		}
		waitPublishOrderRoute(t, m, "nk_old")
	})
}

// TestPublishOrderConcurrentRoundsSettleNewer pins the end-to-end guarantee over
// more than two overlapping rounds: a Refresh, a standalone Reconcile and a
// PublishPolicy all run against one store while the node moves old -> mid -> new;
// whatever order they interleave, after every call returns and the worker is
// idle the newest published round wins on policy, active tag and NodeOutbounds.
func TestPublishOrderConcurrentRoundsSettleNewer(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) {
			store := newPublishOrderStore("nk_old")
			a, m, _ := newPublishOrderFixture(t, mode == "async", store)
			ctx := context.Background()

			if err := a.Catalog.Refresh(ctx); err != nil {
				t.Fatalf("baseline refresh: %v", err)
			}
			waitPublishOrderRoute(t, m, "nk_old")

			store.setNode("nk_mid")
			midDone := make(chan error, 1)
			go func() { midDone <- a.Catalog.Refresh(context.Background()) }()
			// Wait until the mid round has published its policy before moving
			// on, so the three rounds really overlap in the catalog.
			if !waitFor(t, 5*time.Second, func() bool {
				got := pairingRouteKeys(m.Policy().Nodes)
				return len(got) == 1 && got[0] == "nk_mid"
			}) {
				t.Fatal("the mid round never published its policy")
			}

			store.setNode("nk_new")
			reconcileDone := make(chan error, 1)
			go func() {
				_, err := a.EngineService.Reconcile(context.Background())
				reconcileDone <- err
			}()
			publishDone := make(chan error, 1)
			go func() { publishDone <- a.Catalog.PublishPolicy(context.Background()) }()

			waitOrderDone(t, midDone, "the mid refresh")
			waitOrderDone(t, reconcileDone, "the standalone reconcile")
			waitOrderDone(t, publishDone, "the publish-policy round")
			waitPublishOrderRoute(t, m, "nk_new")
		})
	}
}
