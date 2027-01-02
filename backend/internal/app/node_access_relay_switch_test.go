package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func int64PtrTest(v int64) *int64 { return &v }

func TestRelaySwitchReselectPicksFastestAvailableRelayWithPrefix(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC))
	st := newMemStore()
	now := clk.Now()
	oldStamp := now.Add(-time.Hour)
	l, err := st.CreateNodeAccessLanding(context.Background(), domain.NodeAccessLanding{LandingNodeKey: "L"})
	if err != nil {
		t.Fatal(err)
	}
	_ = l
	if _, err := st.ReplaceNodeAccessPaths(context.Background(), "L", "1", []domain.NodeAccessPath{
		pathForHops("L", []domain.NodeKey{"R3", "L"}),
	}, &oldStamp); err != nil {
		t.Fatal(err)
	}

	disabledUntil := now.Add(10 * time.Minute)
	st.configs = []domain.NodeConfig{
		{Key: "L", Server: "127.0.0.1", Port: 1},
		{Key: "R1", Server: "127.0.0.1", Port: 2},
		{Key: "R2", Server: "127.0.0.1", Port: 3},
		{Key: "R3", Server: "127.0.0.1", Port: 4},                 // has disabled_until -> excluded
		{Key: "R4", Server: "127.0.0.1", Port: 5, Disabled: true}, // manual disabled -> excluded
	}
	st.health = domain.HealthIndex{
		"L":  {LatencyMS: int64PtrTest(90)},
		"R1": {LatencyMS: int64PtrTest(20)},
		"R2": {LatencyMS: int64PtrTest(10)}, // fastest usable
		"R3": {LatencyMS: int64PtrTest(1), DisabledUntil: &disabledUntil},
		"R4": {LatencyMS: int64PtrTest(1)},
	}

	// R2's own current path is [X, R2] (ends at R2), so landing gets prefix [X, R2, L].
	if _, err := st.CreateNodeAccessLanding(context.Background(), domain.NodeAccessLanding{LandingNodeKey: "R2"}); err != nil {
		t.Fatal(err)
	}
	r2Path := pathForHops("R2", []domain.NodeKey{"X", "R2"})
	st.paths["R2"] = []domain.NodeAccessPath{r2Path}

	na := &NodeAccessService{clock: clk, store: st}
	changed, err := na.reselectRelayPath(context.Background(), "L")
	if err != nil || !changed {
		t.Fatalf("reselectRelayPath = (%v, %v), want (true, nil)", changed, err)
	}
	paths, err := st.ListNodeAccessPaths(context.Background(), "L")
	if err != nil || len(paths) != 1 {
		t.Fatalf("paths after reselect = %+v err=%v, want 1", paths, err)
	}
	wantHops := []domain.NodeKey{"X", "R2", "L"}
	if got := paths[0].Tag; got != domain.PathTerminalTag(wantHops) {
		t.Fatalf("new path tag = %q, want %q (prefix chain)", got, domain.PathTerminalTag(wantHops))
	}
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 10 {
		t.Fatalf("new path latency_ms = %v, want chosen relay latency 10", paths[0].LatencyMS)
	}
	if paths[0].CheckedAt != nil {
		t.Fatalf("unmeasured reselected path should have checked_at nil, got %v", paths[0].CheckedAt)
	}
	l2, err := st.GetNodeAccessLanding(context.Background(), "L")
	if err != nil || l2.PathsUpdatedAt == nil || !l2.PathsUpdatedAt.Equal(now) {
		t.Fatalf("paths_updated_at = %v, want %v", l2.PathsUpdatedAt, now)
	}

	// Prefix too long (would exceed 3 hops) falls back to 1-hop chain [R, L].
	longPref := pathForHops("R2", []domain.NodeKey{"X", "Y", "R2"})
	st.paths["R2"] = []domain.NodeAccessPath{longPref}
	// Change current path so reselect isn't a tag no-op.
	if _, err := st.ReplaceNodeAccessPaths(context.Background(), "L", l2.Revision, []domain.NodeAccessPath{
		pathForHops("L", []domain.NodeKey{"R1", "L"}),
	}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := na.reselectRelayPath(context.Background(), "L"); err != nil {
		t.Fatal(err)
	}
	paths, _ = st.ListNodeAccessPaths(context.Background(), "L")
	if len(paths) != 1 || paths[0].Tag != domain.PathTerminalTag([]domain.NodeKey{"R2", "L"}) {
		t.Fatalf("long prefix fallback = %+v, want [R2 L]", paths)
	}
}

func TestRelaySwitchFallsBackToDirectWhenNoRelayAvailable(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC))
	st := newMemStore()
	_, err := st.CreateNodeAccessLanding(context.Background(), domain.NodeAccessLanding{LandingNodeKey: "L"})
	if err != nil {
		t.Fatal(err)
	}
	until := clk.Now().Add(time.Hour)
	st.configs = []domain.NodeConfig{
		{Key: "L", Server: "127.0.0.1", Port: 1},
		{Key: "R", Server: "127.0.0.1", Port: 2}, // disabled_until active
	}
	st.health = domain.HealthIndex{
		"L": {LatencyMS: int64PtrTest(55)},
		"R": {LatencyMS: int64PtrTest(5), DisabledUntil: &until},
	}
	na := &NodeAccessService{clock: clk, store: st}
	changed, err := na.reselectRelayPath(context.Background(), "L")
	if err != nil || !changed {
		t.Fatalf("reselect = (%v, %v)", changed, err)
	}
	paths, _ := st.ListNodeAccessPaths(context.Background(), "L")
	if len(paths) != 1 || paths[0].Tag != domain.NodeOutboundTag("L") || !paths[0].Active {
		t.Fatalf("fallback paths = %+v, want single direct [L]", paths)
	}
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 55 {
		t.Fatalf("direct fallback latency = %v, want landing latency 55", paths[0].LatencyMS)
	}
	// Already on the only possible direct target -> no change, stamp preserved.
	beforeL, _ := st.GetNodeAccessLanding(context.Background(), "L")
	changed2, err := na.reselectRelayPath(context.Background(), "L")
	if err != nil || changed2 {
		t.Fatalf("no-op direct reselect = (%v, %v), want (false, nil)", changed2, err)
	}
	afterL, _ := st.GetNodeAccessLanding(context.Background(), "L")
	if afterL.PathsUpdatedAt == nil || beforeL.PathsUpdatedAt == nil || !afterL.PathsUpdatedAt.Equal(*beforeL.PathsUpdatedAt) {
		t.Fatalf("no-op reselect advanced paths_updated_at: %v -> %v", beforeL.PathsUpdatedAt, afterL.PathsUpdatedAt)
	}
}

type relayPathProbeProber struct {
	mu    sync.Mutex
	clk   Clock
	tags  []string
	byTag map[string]ProbeOutcome
}

func (p *relayPathProbeProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.tags = append(p.tags, target.Tag)
	out, ok := p.byTag[target.Tag]
	if !ok {
		out = ProbeOutcome{OK: true, LatencyMS: 30}
	}
	if p.clk != nil {
		out.At = p.clk.Now()
	}
	out.Target = target
	return out, nil
}

func TestRelaySwitchSinglePathTwoFailuresSwitchOneFailureDoesNot(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 11, 0, 0, 0, time.UTC))
	st := newMemStore()
	ctx := context.Background()
	for _, k := range []domain.NodeKey{"L", "R1", "R2"} {
		if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: k}); err != nil {
			t.Fatal(err)
		}
	}
	transitTag := domain.PathTerminalTag([]domain.NodeKey{"R1", "L"})
	initialAt := clk.Now().Add(-time.Minute)
	if _, err := st.ReplaceNodeAccessPaths(ctx, "L", "1", []domain.NodeAccessPath{
		pathForHops("L", []domain.NodeKey{"R1", "L"}),
	}, &initialAt); err != nil {
		t.Fatal(err)
	}
	st.configs = []domain.NodeConfig{
		{Key: "L", Server: "127.0.0.1", Port: 1},
		{Key: "R1", Server: "127.0.0.1", Port: 2},
		{Key: "R2", Server: "127.0.0.1", Port: 3},
	}
	st.health = domain.HealthIndex{
		"L":  {LatencyMS: int64PtrTest(60)},
		"R1": {LatencyMS: int64PtrTest(50)},
		"R2": {LatencyMS: int64PtrTest(12)},
	}
	// R2's own current path is direct [R2].
	st.paths["R2"] = []domain.NodeAccessPath{pathForHops("R2", []domain.NodeKey{"R2"})}

	pr := &relayPathProbeProber{clk: clk, byTag: map[string]ProbeOutcome{
		transitTag: {OK: false, Error: "transit timeout", At: clk.Now()},
	}}
	na := &NodeAccessService{clock: clk, store: st}
	probes := &ProbeService{
		clock: clk, store: st, prober: pr, nodeFlights: newNodeAccessProbeCoordinator(),
		nodeAccess: na,
	}
	probes.applyProbeConcurrency(st.settings)

	// First transit failure: only retry/record. Neither landing nor relay gets fail_streak or disable.
	if _, _, err := probes.ProbeNodeAccessLanding(ctx, "L"); err != nil {
		t.Fatalf("first path probe: %v", err)
	}
	p1, _ := st.ListNodeAccessPaths(ctx, "L")
	l1, _ := st.GetNodeAccessLanding(ctx, "L")
	if len(p1) != 1 || p1[0].Tag != transitTag || l1.PathsUpdatedAt == nil || !l1.PathsUpdatedAt.Equal(initialAt) {
		t.Fatalf("after 1st failure path changed: paths=%+v stamp=%v", p1, l1.PathsUpdatedAt)
	}
	if hL, hR := st.health["L"], st.health["R1"]; hL.FailStreak != 0 || hL.DisabledUntil != nil || hR.FailStreak != 0 || hR.DisabledUntil != nil {
		t.Fatalf("after 1st transit failure health: L=%+v R1=%+v (must both stay clean)", hL, hR)
	}

	// Second failure (advance beyond 5s manual reuse window):
	// disable chain-head R1 with ladder disabled_until, switch landing to R2 without measuring it.
	clk.Advance(6 * time.Second)
	if _, _, err := probes.ProbeNodeAccessLanding(ctx, "L"); err != nil {
		t.Fatalf("second path probe: %v", err)
	}
	p2, _ := st.ListNodeAccessPaths(ctx, "L")
	l2, _ := st.GetNodeAccessLanding(ctx, "L")
	wantNewTag := domain.PathTerminalTag([]domain.NodeKey{"R2", "L"})
	if len(p2) != 1 || p2[0].Tag != wantNewTag {
		t.Fatalf("after 2nd failure paths = %+v, want single [R2 L]", p2)
	}
	if l2.PathsUpdatedAt == nil || !l2.PathsUpdatedAt.After(initialAt) {
		t.Fatalf("paths_updated_at not advanced after relay switch: %v", l2.PathsUpdatedAt)
	}
	if p2[0].LatencyMS == nil || *p2[0].LatencyMS != 12 {
		t.Fatalf("switched path latency_ms = %v, want chosen relay's target_health latency 12 (not re-measured)", p2[0].LatencyMS)
	}
	if p2[0].CheckedAt != nil {
		t.Fatalf("switched unmeasured path checked_at = %v, want nil", p2[0].CheckedAt)
	}
	if hR, hL := st.health["R1"], st.health["L"]; hR.DisabledUntil == nil || !hR.DisabledUntil.After(clk.Now()) || hL.FailStreak != 0 {
		t.Fatalf("after 2nd transit failure R1 must be disabled_until future and L fail_streak 0: R1=%+v L=%+v", hR, hL)
	}
	pr.mu.Lock()
	defer pr.mu.Unlock()
	for _, tag := range pr.tags {
		if tag != transitTag {
			t.Fatalf("relay switch must not re-probe new candidate; probed tag %q in %v", tag, pr.tags)
		}
	}
	if len(pr.tags) != 2 {
		t.Fatalf("probed %v, want exactly two probes of current path %s", pr.tags, transitTag)
	}
}

func TestRelaySwitchThreeHopChainDisablesHops0AndExcludesOtherTransitHops(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC))
	st := newMemStore()
	ctx := context.Background()
	for _, k := range []domain.NodeKey{"L", "R1", "X", "R2"} {
		if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: k}); err != nil {
			t.Fatal(err)
		}
	}
	// 3-hop chain [R1, X, L] on landing L; Hops[0] is R1 (chain-head/prefix owner).
	hops := []domain.NodeKey{"R1", "X", "L"}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "L", "1", []domain.NodeAccessPath{pathForHops("L", hops)}, nil); err != nil {
		t.Fatal(err)
	}
	st.configs = []domain.NodeConfig{
		{Key: "L", Server: "127.0.0.1", Port: 1},
		{Key: "R1", Server: "127.0.0.1", Port: 2},
		{Key: "X", Server: "127.0.0.1", Port: 3},
		{Key: "R2", Server: "127.0.0.1", Port: 4},
	}
	st.health = domain.HealthIndex{
		"R1": {LatencyMS: int64PtrTest(40)},
		"X":  {LatencyMS: int64PtrTest(50)},
		"R2": {LatencyMS: int64PtrTest(60)},
	}
	st.paths["R2"] = []domain.NodeAccessPath{pathForHops("R2", []domain.NodeKey{"R2"})}
	transitTag := domain.PathTerminalTag(hops)
	pr := &relayPathProbeProber{clk: clk, byTag: map[string]ProbeOutcome{
		transitTag: {OK: false, Error: "chain timeout", At: clk.Now()},
	}}
	na := &NodeAccessService{clock: clk, store: st}
	probes := &ProbeService{
		clock: clk, store: st, prober: pr, nodeFlights: newNodeAccessProbeCoordinator(), nodeAccess: na,
	}
	probes.applyProbeConcurrency(st.settings)

	_, _, _ = probes.ProbeNodeAccessLanding(ctx, "L")
	clk.Advance(6 * time.Second)
	_, _, _ = probes.ProbeNodeAccessLanding(ctx, "L")

	if st.health["R1"].DisabledUntil == nil {
		t.Fatalf("chain-head Hops[0]=R1 must be disabled on 2nd failure: %+v", st.health["R1"])
	}
	if st.health["X"].DisabledUntil != nil {
		t.Fatalf("inner prefix hop X must NOT be disabled: %+v", st.health["X"])
	}
	p2, _ := st.ListNodeAccessPaths(ctx, "L")
	if len(p2) != 1 || p2[0].Tag != domain.PathTerminalTag([]domain.NodeKey{"R2", "L"}) {
		t.Fatalf("switched 3-hop failure path = %+v, want [R2 L] (excludes R1 disabled and X current transit)", p2)
	}
}

func TestRelaySwitchTransitFailureFallsBackToDirectWhenNoOtherRelay(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC))
	st := newMemStore()
	ctx := context.Background()
	for _, k := range []domain.NodeKey{"L", "R1"} {
		if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: k}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "L", "1", []domain.NodeAccessPath{
		pathForHops("L", []domain.NodeKey{"R1", "L"}),
	}, nil); err != nil {
		t.Fatal(err)
	}
	st.configs = []domain.NodeConfig{
		{Key: "L", Server: "127.0.0.1", Port: 1},
		{Key: "R1", Server: "127.0.0.1", Port: 2},
	}
	st.health = domain.HealthIndex{"L": {LatencyMS: int64PtrTest(88)}, "R1": {LatencyMS: int64PtrTest(30)}}
	tag := domain.PathTerminalTag([]domain.NodeKey{"R1", "L"})
	pr := &relayPathProbeProber{clk: clk, byTag: map[string]ProbeOutcome{tag: {OK: false, Error: "timeout", At: clk.Now()}}}
	na := &NodeAccessService{clock: clk, store: st}
	probes := &ProbeService{
		clock: clk, store: st, prober: pr, nodeFlights: newNodeAccessProbeCoordinator(), nodeAccess: na,
	}
	probes.applyProbeConcurrency(st.settings)

	_, _, _ = probes.ProbeNodeAccessLanding(ctx, "L")
	clk.Advance(6 * time.Second)
	_, _, _ = probes.ProbeNodeAccessLanding(ctx, "L")

	p2, _ := st.ListNodeAccessPaths(ctx, "L")
	if len(p2) != 1 || p2[0].Tag != domain.NodeOutboundTag("L") {
		t.Fatalf("expected direct fallback [L], got %+v", p2)
	}
	if p2[0].LatencyMS == nil || *p2[0].LatencyMS != 88 {
		t.Fatalf("direct fallback latency = %v, want L's latency 88", p2[0].LatencyMS)
	}
	if st.health["R1"].DisabledUntil == nil {
		t.Fatal("R1 must still be disabled and enter ladder even when falling back to direct")
	}
}

func TestRelaySwitchDisabledRelayRecoversViaLadderAndIsSelectableAgain(t *testing.T) {
	clk := newManualClock(time.Date(2027, 1, 2, 13, 0, 0, 0, time.UTC))
	st := newMemStore()
	st.settings.NodeProbeLadderS = []int{5, 20, 60}
	ctx := context.Background()
	until := clk.Now().Add(5 * time.Second)
	// R1 was disabled by the 2nd-failure relay switch; R2 currently serves L.
	st.configs = []domain.NodeConfig{
		{Key: "L", Server: "127.0.0.1", Port: 1},
		{Key: "R1", Server: "127.0.0.1", Port: 2},
		{Key: "R2", Server: "127.0.0.1", Port: 3},
	}
	st.health = domain.HealthIndex{
		"R1": {LatencyMS: int64PtrTest(40), FailStreak: 1, DisabledUntil: &until, LastError: "chain failed"},
		"R2": {LatencyMS: int64PtrTest(12)},
	}
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "L"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "L", "1", []domain.NodeAccessPath{pathForHops("L", []domain.NodeKey{"R2", "L"})}, nil); err != nil {
		t.Fatal(err)
	}

	// While R1 is disabled_until, reselect avoids R1 (and current transit R2 is excluded too -> direct).
	na := &NodeAccessService{clock: clk, store: st}
	if _, err := na.reselectRelayPath(ctx, "L"); err != nil {
		t.Fatal(err)
	}
	pWhileDown, _ := st.ListNodeAccessPaths(ctx, "L")
	if len(pWhileDown) != 1 || pWhileDown[0].Tag != domain.NodeOutboundTag("L") {
		t.Fatalf("while R1 disabled and R2 excluded, expected direct, got %+v", pWhileDown)
	}
	// Restore L's path to [R2, L] before recovery for the later selection check.
	if _, err := st.ReplaceNodeAccessPaths(ctx, "L", "1", []domain.NodeAccessPath{pathForHops("L", []domain.NodeKey{"R2", "L"})}, nil); err != nil {
		t.Fatal(err)
	}

	// R1 goes through NodeRecovery ladder direct probe (5s rung).
	pr := &recoveryTestProber{steps: []recoveryProbeStep{{ok: true, latency: 8}}}
	probes := &ProbeService{clock: clk, store: st, prober: pr}
	sleeper := newRecoverySleeper()
	rec := NewNodeRecovery(clk, st, probes, na, nil)
	rec.sleep = sleeper.sleep
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := runRecoveryForTest(t, rctx, rec)
	if d := sleeper.nextSleep(t); d != 5*time.Second {
		t.Fatalf("R1 ladder sleep = %v, want 5s", d)
	}
	clk.Advance(5 * time.Second)
	sleeper.release()
	waitRecoveryExited(t, rec, "R1")
	cancel()
	<-done

	st.mu.Lock()
	hR1 := st.health["R1"]
	st.mu.Unlock()
	if hR1.DisabledUntil != nil || hR1.FailStreak != 0 || hR1.LatencyMS == nil || *hR1.LatencyMS != 8 {
		t.Fatalf("R1 after ladder recovery = %+v", hR1)
	}
	// Recovered R1 (8ms) is selectable again: current path is [R2, L], R1 is not
	// disabled and R2 is the current transit hop excluded by reselect, so it picks R1.
	if _, err := na.reselectRelayPath(ctx, "L"); err != nil {
		t.Fatal(err)
	}
	pAfter, _ := st.ListNodeAccessPaths(ctx, "L")
	if len(pAfter) != 1 || pAfter[0].Tag != domain.PathTerminalTag([]domain.NodeKey{"R1", "L"}) {
		t.Fatalf("after R1 recovery expected [R1 L] selectable again, got %+v", pAfter)
	}
}
