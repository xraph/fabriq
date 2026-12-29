package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/history"
	"github.com/xraph/fabriq/core/insights"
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

func TestDistillCRDTDocument_FromDocumentStore(t *testing.T) {
	reg := distillRegistry(t)
	w := fabriqtest.NewWorld(reg)
	fab := newFakeFabric(t, w)
	cas := fabriqtest.NewFakeCAS()
	sum := &fakeSummarizer{}
	guard := &spyGuard{blockSubstr: "TOP-SECRET"}
	d, err := NewDistiller(fab, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, sum, guard, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	update := []byte(`[{"field":"body","crdt_type":"lww","hlc":{"ts":1,"c":0,"node":"a"},"node_id":"a","value":"Inspect seal ring pressure"}]`)
	if aerr := w.Docs.ApplyUpdate(ctx, "doc-1", update); aerr != nil {
		t.Fatalf("ApplyUpdate: %v", aerr)
	}

	changed, derr := d.DistillCRDTDocument(ctx, w.Docs, "doc-1", "Runbook", "ops", map[string]string{"site": "north"}, 200)
	if derr != nil || !changed {
		t.Fatalf("DistillCRDTDocument: changed=%v err=%v", changed, derr)
	}
	row, ok, _ := d.getNode(ctx, L0ID("document", "doc-1"))
	if !ok {
		t.Fatal("expected persisted document L0 node")
	}
	if !containsStr(row.ParentIDs, ScopeID("folder", "ops")) || !containsStr(row.ParentIDs, ScopeID("site", "north")) {
		t.Fatalf("expected folder:ops and site:north parents, got %v", row.ParentIDs)
	}

	// Repeat call short-circuits cleanly.
	before := sum.calls
	changed, derr = d.DistillCRDTDocument(ctx, w.Docs, "doc-1", "Runbook", "ops", map[string]string{"site": "north"}, 200)
	if derr != nil || changed || sum.calls != before {
		t.Fatalf("expected short-circuit: changed=%v err=%v calls=%d->%d", changed, derr, before, sum.calls)
	}

	// Guard blocks PII fail-closed.
	secretUpdate := []byte(`[{"field":"body","crdt_type":"lww","hlc":{"ts":2,"c":0,"node":"a"},"node_id":"a","value":"TOP-SECRET token"}]`)
	if aerr := w.Docs.ApplyUpdate(ctx, "doc-secret", secretUpdate); aerr != nil {
		t.Fatal(aerr)
	}
	changed, derr = d.DistillCRDTDocument(ctx, w.Docs, "doc-secret", "Private", "ops", nil, 200)
	if derr != nil || changed {
		t.Fatalf("expected guard block: changed=%v err=%v", changed, derr)
	}
	if _, exists, _ := d.getNode(ctx, L0ID("document", "doc-secret")); exists {
		t.Fatal("blocked CRDT document must not be persisted")
	}
}

func TestSignalsFromInsightFacts(t *testing.T) {
	base := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	facts := []insights.Fact{
		{Entity: "sensor", AggID: "s1", Version: 1, At: base.Add(2 * time.Minute), Payload: json.RawMessage(`{"temp_c":60}`)},
		{Entity: "sensor", AggID: "s1", Version: 2, At: base, Payload: json.RawMessage(`{"temp_c":59}`)},
		{Entity: "sensor", AggID: "s1", Version: 3, At: base.Add(1 * time.Minute), Payload: json.RawMessage(`{"temp_c":60}`)},
		{Entity: "sensor", AggID: "s1", Version: 4, At: base.Add(3 * time.Minute), Payload: json.RawMessage(`{"temp_c":61}`)},
		{Entity: "sensor", AggID: "s1", Version: 5, At: base.Add(4 * time.Minute), Payload: json.RawMessage(`{"temp_c":60}`)},
		{Entity: "sensor", AggID: "s1", Version: 6, At: base.Add(5 * time.Minute), Payload: json.RawMessage(`{"temp_c":59}`)},
		{Entity: "sensor", AggID: "s1", Version: 7, At: base.Add(6 * time.Minute), Payload: json.RawMessage(`{"temp_c":60}`)},
		{Entity: "sensor", AggID: "s1", Version: 8, At: base.Add(7 * time.Minute), Payload: json.RawMessage(`{"temp_c":110}`)},
		{Entity: "sensor", AggID: "s1", Version: 9, At: base.Add(8 * time.Minute), Deleted: true, Payload: json.RawMessage(`{"temp_c":999}`)},
	}
	signals := SignalsFromInsightFacts(facts, []string{"temp_c"}, 2.0)
	if len(signals) != 1 || len(signals[0].Points) != 8 {
		t.Fatalf("expected 1 signal with 8 non-deleted points, got %+v", signals)
	}
	for i := 1; i < len(signals[0].Points); i++ {
		if signals[0].Points[i].Timestamp < signals[0].Points[i-1].Timestamp {
			t.Fatalf("points not sorted ascending: %+v", signals[0].Points)
		}
	}
	ep := SynthesizeQuantitativeDigest("site", "north", signals)
	if len(ep.Anomalies) == 0 || !strings.Contains(ep.Anomalies[0], "110") {
		t.Fatalf("expected 110 anomaly, got %+v", ep.Anomalies)
	}
}

func TestDistillHistoryEntity_FromHistoryStore(t *testing.T) {
	reg := distillRegistry(t)
	w := fabriqtest.NewWorld(reg)
	fab := newFakeFabric(t, w)
	cas := fabriqtest.NewFakeCAS()
	guard := &spyGuard{blockSubstr: "SSN-999"}
	d, err := NewDistiller(fab, reg, stubEmbedder{dims: 3, vec: []float32{0.5, 0.5, 0}}, &fakeSummarizer{}, guard, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)
	t1 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	t2 := t1.Add(24 * time.Hour)
	t3 := t2.Add(24 * time.Hour)

	store := history.NewMemoryHistoryStore()
	for _, rec := range []history.VersionRecord{
		{TenantID: "acme", Entity: "asset", AggID: "pump-7", Version: 1, Op: "create", Payload: json.RawMessage(`{"status":"healthy"}`), RecordedAt: t1},
		{TenantID: "acme", Entity: "asset", AggID: "pump-7", Version: 2, Op: "update", Payload: json.RawMessage(`{"status":"degraded"}`), RecordedAt: t2},
		{TenantID: "acme", Entity: "asset", AggID: "pump-7", Version: 3, Op: "delete", Deleted: true, Payload: json.RawMessage(`{}`), RecordedAt: t3},
	} {
		if rerr := store.Record(ctx, rec); rerr != nil {
			t.Fatal(rerr)
		}
	}

	records, lerr := store.ListVersions(ctx, "asset", "pump-7")
	if lerr != nil {
		t.Fatal(lerr)
	}
	claims, serr := SynthesizeHistoryRecords("asset", "pump-7", records)
	if serr != nil {
		t.Fatal(serr)
	}
	var sawSuperseded, sawDeleted bool
	for _, cl := range claims {
		if strings.Contains(cl.Statement, "status") && cl.SupersededBy == "asset:pump-7@v2" && cl.ValidFrom == t1.Format(time.RFC3339) {
			sawSuperseded = true
		}
		if strings.Contains(strings.ToLower(cl.Statement), "deleted") && len(cl.Citations) > 0 && cl.Citations[0].Version == 3 {
			sawDeleted = true
		}
	}
	if !sawSuperseded || !sawDeleted {
		t.Fatalf("expected superseded=%v and deleted=%v in claims=%+v", sawSuperseded, sawDeleted, claims)
	}

	changed, derr := d.DistillHistoryEntity(ctx, store, "asset", "pump-7", map[string]string{"site": "north"})
	if derr != nil || !changed {
		t.Fatalf("DistillHistoryEntity: changed=%v err=%v", changed, derr)
	}
	row, ok, _ := d.getNode(ctx, L0ID("history", "asset:pump-7"))
	if !ok || !containsStr(row.ParentIDs, ScopeID("site", "north")) {
		t.Fatalf("expected persisted history L0 node parented to site:north, ok=%v row=%+v", ok, row)
	}

	// Repeat call short-circuits cleanly.
	changed, derr = d.DistillHistoryEntity(ctx, store, "asset", "pump-7", map[string]string{"site": "north"})
	if derr != nil || changed {
		t.Fatalf("expected short-circuit on unchanged history: changed=%v err=%v", changed, derr)
	}

	// Guard blocks PII fail-closed.
	if rerr := store.Record(ctx, history.VersionRecord{
		TenantID: "acme", Entity: "asset", AggID: "pump-pii", Version: 1, Op: "create",
		Payload: json.RawMessage(`{"owner":"SSN-999"}`), RecordedAt: t1,
	}); rerr != nil {
		t.Fatal(rerr)
	}
	changed, derr = d.DistillHistoryEntity(ctx, store, "asset", "pump-pii", nil)
	if derr != nil || changed {
		t.Fatalf("expected guard block on history PII: changed=%v err=%v", changed, derr)
	}
	if _, exists, _ := d.getNode(ctx, L0ID("history", "asset:pump-pii")); exists {
		t.Fatal("blocked history digest must not be persisted")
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
