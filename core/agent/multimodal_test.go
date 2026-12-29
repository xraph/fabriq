package agent

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/fabriqtest"
)

type spyGuard struct {
	blockSubstr string
	calls       int
}

func (g *spyGuard) Guard(_ context.Context, in GuardInput) (GuardResult, error) {
	g.calls++
	if g.blockSubstr != "" && strings.Contains(in.Text, g.blockSubstr) {
		return GuardResult{Blocked: true, Reason: "blocked by test guard"}, nil
	}
	return GuardResult{Text: in.Text}, nil
}

func TestDistillDocument_ScopesShortCircuitAndGuard(t *testing.T) {
	reg := distillRegistry(t)
	w := fabriqtest.NewWorld(reg)
	fab := newFakeFabric(t, w)
	cas := fabriqtest.NewFakeCAS()
	sum := &fakeSummarizer{}
	guard := &spyGuard{blockSubstr: "SSN-123-45-6789"}

	d, err := NewDistiller(fab, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, sum, guard, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	doc := DocumentDistillInput{
		ID:       "sop-1",
		Title:    "Pump Startup SOP",
		FolderID: "manuals",
		MimeType: "text/markdown",
		Text:     "Check bearing temperature before startup.",
		Scopes:   map[string]string{"site": "north"},
	}

	changed, derr := d.DistillDocument(ctx, doc)
	if derr != nil || !changed {
		t.Fatalf("first DistillDocument: changed=%v err=%v", changed, derr)
	}
	row, ok, gerr := d.getNode(ctx, L0ID("document", "sop-1"))
	if gerr != nil || !ok {
		t.Fatalf("expected persisted document L0 node: ok=%v err=%v", ok, gerr)
	}
	if !containsStr(row.ParentIDs, ScopeID("folder", "manuals")) || !containsStr(row.ParentIDs, ScopeID("site", "north")) {
		t.Fatalf("expected folder + site parents, got %v", row.ParentIDs)
	}

	// Repeat call short-circuits with zero extra summarizer calls.
	before := sum.calls
	changed, derr = d.DistillDocument(ctx, doc)
	if derr != nil || changed {
		t.Fatalf("repeat DistillDocument: changed=%v err=%v, want false/nil", changed, derr)
	}
	if sum.calls != before {
		t.Fatalf("expected Merkle short-circuit, summarizer calls went %d -> %d", before, sum.calls)
	}

	// Guard fail-closed blocks PII document and stores nothing.
	blockedDoc := doc
	blockedDoc.ID = "sop-pii"
	blockedDoc.Text = "Operator SSN-123-45-6789"
	changed, derr = d.DistillDocument(ctx, blockedDoc)
	if derr != nil || changed {
		t.Fatalf("blocked DistillDocument: changed=%v err=%v, want false/nil", changed, derr)
	}
	if _, exists, _ := d.getNode(ctx, L0ID("document", "sop-pii")); exists {
		t.Fatal("blocked document must not be persisted")
	}
}

func TestSynthesizeQuantitativeDigestAndDistillScope(t *testing.T) {
	signals := []QuantitativeSignal{
		{
			Metric: "bearing_temp_c",
			Unit:   "C",
			Points: []QuantitativePoint{
				{Timestamp: 1, Value: 60},
				{Timestamp: 2, Value: 61},
				{Timestamp: 3, Value: 59},
				{Timestamp: 4, Value: 60},
				{Timestamp: 5, Value: 60},
				{Timestamp: 6, Value: 61},
				{Timestamp: 7, Value: 59},
				{Timestamp: 8, Value: 60},
				{Timestamp: 9, Value: 60},
				{Timestamp: 10, Value: 98}, // clear spike outlier
			},
			ZThreshold: 2.0,
		},
	}

	ep := SynthesizeQuantitativeDigest("site", "north", signals)
	if len(ep.Anomalies) == 0 {
		t.Fatalf("expected outlier anomaly in %+v", ep)
	}
	if !strings.Contains(ep.Anomalies[0], "98") || !strings.Contains(ep.Anomalies[0], "bearing_temp_c") {
		t.Fatalf("anomaly missing outlier details: %q", ep.Anomalies[0])
	}
	if len(ep.Claims) == 0 || len(ep.Claims[0].Citations) == 0 {
		t.Fatalf("expected grounded claims with citations: %+v", ep.Claims)
	}

	reg := distillRegistry(t)
	w := fabriqtest.NewWorld(reg)
	fab := newFakeFabric(t, w)
	cas := fabriqtest.NewFakeCAS()
	d, err := NewDistiller(fab, reg, stubEmbedder{dims: 3, vec: []float32{0.5, 0.5, 0}}, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	changed, derr := d.DistillQuantitativeScope(ctx, "site", "north", signals)
	if derr != nil || !changed {
		t.Fatalf("DistillQuantitativeScope: changed=%v err=%v", changed, derr)
	}
	nodeID := L0ID("timeseries", "site:north")
	row, ok, _ := d.getNode(ctx, nodeID)
	if !ok {
		t.Fatal("expected persisted timeseries L0 node")
	}
	if !containsStr(row.ParentIDs, ScopeID("site", "north")) {
		t.Fatalf("expected parent %s, got %v", ScopeID("site", "north"), row.ParentIDs)
	}
	rawSum, rerr := d.retrieveSummary(ctx, row.SummaryHash)
	if rerr != nil {
		t.Fatal(rerr)
	}
	parsed, pok := ParseEpistemicDigest(rawSum)
	if !pok || len(parsed.Anomalies) == 0 {
		t.Fatalf("expected stored EpistemicDigest with anomalies, got ok=%v raw=%q", pok, rawSum)
	}

	// Unchanged signals short-circuit.
	changed, derr = d.DistillQuantitativeScope(ctx, "site", "north", signals)
	if derr != nil || changed {
		t.Fatalf("repeat DistillQuantitativeScope: changed=%v err=%v", changed, derr)
	}
}

func TestSynthesizeHistoryDiff_BiTemporalClaims(t *testing.T) {
	revs := []HistoryRevision{
		{Version: 1, ValidFrom: "2026-01-01T00:00:00Z", Fields: map[string]any{"status": "healthy", "owner": "alice"}},
		{Version: 2, ValidFrom: "2026-02-01T00:00:00Z", Fields: map[string]any{"status": "degraded", "owner": "alice"}},
		{Version: 3, ValidFrom: "2026-03-01T00:00:00Z", Fields: map[string]any{"status": "maintenance", "owner": "bob"}},
	}
	claims := SynthesizeHistoryDiff("asset", "pump-7", revs)
	if len(claims) == 0 {
		t.Fatal("expected bi-temporal claims")
	}
	foundSuperseded := false
	for _, cl := range claims {
		if strings.Contains(cl.Statement, "status") && cl.SupersededBy == "asset:pump-7@v2" && cl.ValidFrom == "2026-01-01T00:00:00Z" {
			if len(cl.Citations) == 1 && cl.Citations[0].Version == 1 {
				foundSuperseded = true
			}
		}
	}
	if !foundSuperseded {
		t.Fatalf("expected status v1 superseded by asset:pump-7@v2, got %+v", claims)
	}
}

func containsStr(xs []string, target string) bool {
	for _, x := range xs {
		if x == target {
			return true
		}
	}
	return false
}
