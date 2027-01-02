package runtime

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type pendingStubEngine struct {
	tags map[string]bool
}

func (e *pendingStubEngine) HasTag(tag string) bool { return e.tags[tag] }
func (e *pendingStubEngine) DialContext(context.Context, string, string, Dest) (net.Conn, error) {
	return nil, context.Canceled
}
func (e *pendingStubEngine) Close() error { return nil }

func hasStringInList(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func TestEffectiveManagedPendingKeepsBindingAsEvidenceMissingThenRecovers(t *testing.T) {
	now := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	latL := int64(60)
	latR := int64(40)
	hops := []domain.NodeKey{"R", "L"}
	via := domain.NodeAccessPath{
		LandingNodeKey: "L",
		RelayNodeKey:   "R",
		Hops:           hops,
		Tag:            domain.PathTerminalTag(hops),
		Active:         true,
		LatencyMS:      &latL,
		CheckedAt:      &now,
	}
	p := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "L", Protocol: "socks5", Country: "JP"},
			{Key: "M", Protocol: "socks5", Country: "JP"},
			{Key: "R", Protocol: "socks5"},
		},
		NodeAccessLandings: []domain.NodeAccessLanding{{
			LandingNodeKey: "L",
			Revision:       "1",
			Paths:          []domain.NodeAccessPath{via},
		}},
	}
	health := domain.HealthIndex{
		"L": {LatencyMS: &latL, CheckedAt: &now},
		"R": {LatencyMS: &latR, CheckedAt: &now},
	}
	// Serving generation has n:<L>, n:<R> but NOT the new chain tag p:R/L yet.
	servingTags := &EngineHandle{engine: &pendingStubEngine{tags: map[string]bool{
		"n:L": true, "n:R": true,
	}}}
	readyTags := &EngineHandle{engine: &pendingStubEngine{tags: map[string]bool{
		"n:L": true, "n:R": true, via.Tag: true,
	}}}

	m := &Manager{}
	m.reconcilePending.Store(true)

	routeL := p.Nodes[0]
	obsFor := func(ep domain.EffectivePathObservation) domain.LandingObservation {
		return domain.LandingObservation{
			Key:           "L",
			Route:         routeL,
			Observed:      true,
			Path:          ep,
			OutboundKnown: true, // outbounds table published, path tag not built
			Outbound:      false,
		}
	}
	// Healthy replacement M that old code switched to during pending.
	latM := int64(50)
	mObs := domain.LandingObservation{
		Key: "M", Route: p.Nodes[1], Observed: true, SourceMissing: false,
		Path:          domain.EffectivePathObservation{Known: true, Usable: true, LatencyMS: &latM, LatencyFresh: true},
		OutboundKnown: true, Outbound: true,
	}
	opts := domain.PoolOptions{Filter: domain.Filter{}}

	// 1. Engine reconcile pending + healthy nodes -> Known:false (evidence missing).
	effPending := m.effectivePathsFor(&p, health, newOutboundView(servingTags), now)
	ep := effPending["L"]
	if ep.Known || ep.Usable {
		t.Fatalf("pending effective path = %+v, want Known=false Usable=false", ep)
	}
	ev := domain.EvaluateBinding("L", []domain.LandingObservation{obsFor(ep), mObs}, opts)
	if !hasStringInList(ev.MissingEvidence, "path") {
		t.Fatalf("MissingEvidence = %v, want contains 'path'", ev.MissingEvidence)
	}
	if ev.Status != domain.FailoverStatusWaiting || ev.Reason != domain.FailoverReasonEvidenceMissing || ev.Switch {
		t.Fatalf("pending evaluation = status %s reason %s switch %v, want waiting_data/evidence_missing/false (must not switch to M)", ev.Status, ev.Reason, ev.Switch)
	}
	if string(ev.Reason) == string(domain.FailoverReasonPathUnavailable) || ev.Reason == domain.FailoverReasonPathUnavailable {
		t.Fatalf("pending reason must not be path_unavailable: %s", ev.Reason)
	}
	if domain.Admits(obsFor(ep), opts.Filter) {
		t.Fatal("pending missing-evidence landing must not be admitted as replacement")
	}
	gate := domain.GateForEvaluation(ev, ev.Reason, ev.Detail)
	if gate.Reason != domain.FailoverReasonEvidenceMissing {
		t.Fatalf("gate reason = %s, want evidence_missing", gate.Reason)
	}

	// Also test m.building = true path, and selected tag missing in serving
	// generation even when reconcilePending=false -> Known:false.
	m.reconcilePending.Store(false)
	m.building.Store(true)
	if epB := m.effectivePathsFor(&p, health, newOutboundView(servingTags), now)["L"]; epB.Known || epB.Usable {
		t.Fatalf("building effective path = %+v, want Known=false Usable=false", epB)
	}
	m.building.Store(false)
	// Pending=false but desired tag p:R/L still missing from serving generation
	// -> still missing evidence (CandidateReady false).
	if epT := m.effectivePathsFor(&p, health, newOutboundView(servingTags), now)["L"]; epT.Known || epT.Usable {
		t.Fatalf("tag-not-ready effective path = %+v, want Known=false", epT)
	}

	// 2. Pending ends and tag ready -> Known:true, Usable:true restored.
	effReady := m.effectivePathsFor(&p, health, newOutboundView(readyTags), now)
	epReady := effReady["L"]
	if !epReady.Known || !epReady.Usable || !epReady.Transit || epReady.Tag != via.Tag {
		t.Fatalf("post-pending effective path = %+v, want Known=true Usable=true Transit=true Tag=%s", epReady, via.Tag)
	}
	obsReady := obsFor(epReady)
	obsReady.Outbound = true
	evReady := domain.EvaluateBinding("L", []domain.LandingObservation{obsReady, mObs}, opts)
	if evReady.Status != domain.FailoverStatusKeep || evReady.Reason != domain.FailoverReasonNone ||
		hasStringInList(evReady.MissingEvidence, "path") || !domain.Admits(obsReady, opts.Filter) {
		t.Fatalf("recovered evaluation = %+v (Admits=%v), want clean keep with path admitted", evReady, domain.Admits(obsReady, opts.Filter))
	}
}

func TestEffectiveManagedDisabledUntilAndManualDisabledStayConfirmedUnavailable(t *testing.T) {
	now := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	latL := int64(60)
	hops := []domain.NodeKey{"R", "L"}
	via := domain.NodeAccessPath{
		LandingNodeKey: "L", RelayNodeKey: "R", Hops: hops, Tag: domain.PathTerminalTag(hops),
		Active: true, LatencyMS: &latL, CheckedAt: &now,
	}
	p := domain.PolicySnapshot{
		Nodes: []domain.NodeRoute{
			{Key: "L", Protocol: "socks5", Country: "JP"},
			{Key: "R", Protocol: "socks5"},
		},
		NodeAccessLandings: []domain.NodeAccessLanding{{
			LandingNodeKey: "L", Revision: "1", Paths: []domain.NodeAccessPath{via},
		}},
	}
	tagsReady := newOutboundView(&EngineHandle{engine: &pendingStubEngine{tags: map[string]bool{
		"n:L": true, "n:R": true, via.Tag: true,
	}}})
	future := now.Add(time.Minute)
	latR := int64(30)

	cases := []struct {
		name     string
		landDis  bool
		disabled bool
		pending  bool
		wantWhy  domain.FailoverReason
	}{
		{"disabled_until outside pending", false, true, false, domain.FailoverReasonPathUnavailable},
		{"disabled_until while pending", false, true, true, domain.FailoverReasonPathUnavailable},
		{"manual route.Disabled while pending", true, false, true, domain.FailoverReasonNodeUnavailable},
		{"manual route.Disabled outside pending", true, false, false, domain.FailoverReasonNodeUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			health := domain.HealthIndex{
				"L": {LatencyMS: &latL, CheckedAt: &now},
				"R": {LatencyMS: &latR, CheckedAt: &now},
			}
			if tc.disabled {
				health["L"] = domain.Health{LatencyMS: &latL, CheckedAt: &now, FailStreak: 2, DisabledUntil: &future}
			}
			p.Nodes[0].Disabled = tc.landDis
			m := &Manager{}
			m.reconcilePending.Store(tc.pending)

			ep := m.effectivePathsFor(&p, health, tagsReady, now)["L"]
			if !ep.Known || ep.Usable {
				t.Fatalf("effective path = %+v, want confirmed Known=true Usable=false even when pending=%v", ep, tc.pending)
			}
			obs := domain.LandingObservation{
				Key: "L", Route: p.Nodes[0], Observed: true, Path: ep, OutboundKnown: true, Outbound: true,
			}
			ev := domain.EvaluateBinding("L", []domain.LandingObservation{obs}, domain.PoolOptions{Filter: domain.Filter{}})
			if ev.Reason != tc.wantWhy {
				t.Fatalf("evaluation reason = %s, want %s", ev.Reason, tc.wantWhy)
			}
			if ev.Reason == domain.FailoverReasonEvidenceMissing {
				t.Fatalf("confirmed unavailable must not be evidence_missing: %s", ev.Reason)
			}
			if hasStringInList(ev.MissingEvidence, "path") {
				t.Fatalf("confirmed unavailable must not report path in MissingEvidence: %v", ev.MissingEvidence)
			}
			if domain.Admits(obs, domain.Filter{}) {
				t.Fatal("disabled landing must not be admitted")
			}
		})
	}
}
