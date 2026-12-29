package agent

import (
	"encoding/json"
	"math"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
)

func TestRecall_ExplainOptInOff(t *testing.T) {
	reg := testRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ff := newFakeFabric(t, w)
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	res, err := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, Payload: &tDoc{Title: "Alpha", Body: "body"}})
	if err != nil {
		t.Fatal(err)
	}
	if uerr := w.Vector.Upsert(ctx, "doc", res.AggID, []float32{1, 0, 0}, nil); uerr != nil {
		t.Fatal(uerr)
	}

	pack, err := tk.Recall(ctx, RecallRequest{Query: "alpha", Budget: 10000, Entities: []string{"doc"}})
	if err != nil {
		t.Fatalf("recall: %v", err)
	}
	if pack.Explanation != nil {
		t.Fatalf("expected nil Explanation when Explain=false, got %+v", pack.Explanation)
	}
	for _, it := range pack.Items {
		if it.Explain != nil {
			t.Fatalf("expected nil item Explain when Explain=false, got %+v", it.Explain)
		}
	}
	raw, err := json.Marshal(pack)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"explanation"`) || strings.Contains(string(raw), `"explain"`) {
		t.Fatalf("expected explain fields omitted from JSON when off, got %s", raw)
	}
}

func TestRecall_ExplainRRFChannelScores(t *testing.T) {
	reg := testRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ff := newFakeFabric(t, w)
	weights := map[string]float64{"vector": 2.0, "search": 1.5}
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{
		VectorDims:     3,
		ChannelWeights: weights,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	r1, err := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "d1", Payload: &tDoc{Title: "Sprocket", Body: "pump"}})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "d2", Payload: &tDoc{Title: "Other", Body: "motor"}})
	if err != nil {
		t.Fatal(err)
	}
	// Vector ranks d1 (#1) ahead of d2 (#2).
	if uerr := w.Vector.Upsert(ctx, "doc", r1.AggID, []float32{1, 0, 0}, nil); uerr != nil {
		t.Fatal(uerr)
	}
	if uerr := w.Vector.Upsert(ctx, "doc", r2.AggID, []float32{0.8, 0.2, 0}, nil); uerr != nil {
		t.Fatal(uerr)
	}
	// Search hits only d1 (#1).
	if serr := w.Search.ApplyMutations(ctx, "docs", []projection.Mutation{
		projection.DocIndex{Index: "docs", ID: r1.AggID, Version: 1, Doc: map[string]any{
			registry.ColumnID:     r1.AggID,
			registry.ColumnTenant: "acme",
			"title":               "Sprocket",
			"body":                "pump",
		}},
	}); serr != nil {
		t.Fatal(serr)
	}

	pack, err := tk.Recall(ctx, RecallRequest{Query: "sprocket", Budget: 10000, Entities: []string{"doc"}, Explain: true})
	if err != nil {
		t.Fatalf("recall: %v", err)
	}
	if pack.Explanation == nil {
		t.Fatal("expected Explanation when Explain=true")
	}
	if pack.Explanation.RRFK != rrfK {
		t.Fatalf("RRFK = %d, want %d", pack.Explanation.RRFK, rrfK)
	}
	if len(pack.Items) != 2 {
		t.Fatalf("want 2 items, got %d", len(pack.Items))
	}

	d1 := pack.Items[0]
	if d1.ID != "d1" || d1.Explain == nil {
		t.Fatalf("expected d1 first with Explain, got %+v", d1)
	}
	wantVec := 2.0 / float64(rrfK+1)
	wantSearch := 1.5 / float64(rrfK+1)
	wantTotal := wantVec + wantSearch
	if math.Abs(d1.Score-wantTotal) > 1e-12 || math.Abs(d1.Explain.TotalScore-wantTotal) > 1e-12 {
		t.Fatalf("d1 score = %v (explain=%v), want %v", d1.Score, d1.Explain.TotalScore, wantTotal)
	}
	if len(d1.Explain.Channels) != 2 {
		t.Fatalf("d1 explain channels = %+v, want 2 entries", d1.Explain.Channels)
	}
	sum := 0.0
	byChan := map[string]ChannelScore{}
	for _, ch := range d1.Explain.Channels {
		sum += ch.Contribution
		byChan[ch.Channel] = ch
	}
	if math.Abs(sum-d1.Score) > 1e-12 {
		t.Fatalf("sum of channel contributions %v != item score %v", sum, d1.Score)
	}
	if byChan["vector"].Rank != 1 || byChan["vector"].Weight != 2.0 {
		t.Fatalf("unexpected vector score: %+v", byChan["vector"])
	}
	if byChan["search"].Rank != 1 || byChan["search"].Weight != 1.5 {
		t.Fatalf("unexpected search score: %+v", byChan["search"])
	}

	d2 := pack.Items[1]
	if d2.ID != "d2" || d2.Explain == nil || len(d2.Explain.Channels) != 1 {
		t.Fatalf("expected d2 with single vector channel score, got %+v", d2)
	}
	if d2.Explain.Channels[0].Channel != "vector" || d2.Explain.Channels[0].Rank != 2 {
		t.Fatalf("unexpected d2 channel score: %+v", d2.Explain.Channels[0])
	}
}

func TestRecall_ExplainGraphProvenance(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ff := newFakeFabric(t, w)
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3, GraphReverse: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	site, err := ff.Exec(ctx, command.Command{Entity: "gsite", Op: command.OpCreate, Payload: &gSite{Name: "Plant A"}})
	if err != nil {
		t.Fatal(err)
	}
	asset, err := ff.Exec(ctx, command.Command{Entity: "gasset", Op: command.OpCreate, Payload: &gAsset{Name: "Pump", SiteID: site.AggID}})
	if err != nil {
		t.Fatal(err)
	}
	if err = w.Vector.Upsert(ctx, "gasset", asset.AggID, []float32{1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	w.Graph.Cann(expansionCypher("GAsset", "LOCATED_AT", "GSite", 2, false), []string{site.AggID})

	pack, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"gasset"}, Hops: 2, Explain: true})
	if err != nil {
		t.Fatalf("recall: %v", err)
	}
	if pack.Explanation == nil {
		t.Fatal("expected Explanation")
	}
	if len(pack.Explanation.Seeds) != 1 || pack.Explanation.Seeds[0].Entity != "gasset" || pack.Explanation.Seeds[0].ID != asset.AggID {
		t.Fatalf("unexpected seeds: %+v", pack.Explanation.Seeds)
	}

	var siteItem *ContextItem
	for i := range pack.Items {
		if pack.Items[i].Entity == "gsite" && pack.Items[i].ID == site.AggID {
			siteItem = &pack.Items[i]
		}
	}
	if siteItem == nil || siteItem.Explain == nil {
		t.Fatalf("expected gsite with Explain, got %+v", pack.Items)
	}
	if len(siteItem.Explain.GraphPaths) != 1 {
		t.Fatalf("expected 1 graph provenance path, got %+v", siteItem.Explain.GraphPaths)
	}
	gp := siteItem.Explain.GraphPaths[0]
	if gp.SeedEntity != "gasset" || gp.SeedID != asset.AggID || gp.Rel != "LOCATED_AT" || gp.Direction != "out" || gp.Hops != 2 {
		t.Fatalf("unexpected graph provenance: %+v", gp)
	}
}

func TestRecall_ExplainDigestPruningAndAltitude(t *testing.T) {
	r := distillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	ctx := testCtx(t)

	body := "vibration " + strings.Repeat("vibration ", 100)
	if _, err := fab.Exec(ctx, command.Command{
		Entity: "note", Op: command.OpCreate, AggID: "n1",
		Payload: &tDoc{Title: "Pump", Body: body},
	}); err != nil {
		t.Fatal(err)
	}
	if err := w.Vector.Upsert(ctx, "note", "n1", []float32{1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}

	d, err := NewDistiller(fab, r, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = d.DistillL0(ctx, "note", "n1", map[string]any{"id": "n1", "title": "Pump", "body": body}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatal(err)
	}

	tk, err := NewToolkit(fab, r, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}

	// Generous budget -> AltEntity: digest_node items pruned with altitude_entity.
	gen, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"note"}, Altitude: AltAuto, Explain: true})
	if err != nil {
		t.Fatal(err)
	}
	if gen.Explanation == nil {
		t.Fatal("expected Explanation")
	}
	if gen.Explanation.Altitude.Requested != "auto" || gen.Explanation.Altitude.Resolved != "entity" {
		t.Fatalf("unexpected altitude decision: %+v", gen.Explanation.Altitude)
	}
	sawDigestPrune := false
	for _, p := range gen.Explanation.PrunedItems {
		if p.Entity == DigestEntity && p.Reason == "altitude_entity" {
			sawDigestPrune = true
		}
	}
	if !sawDigestPrune {
		t.Fatalf("expected digest pruned for altitude_entity, got %+v", gen.Explanation.PrunedItems)
	}

	// Tight budget (less than note tokens) -> climbs and prunes note with digest_cover.
	nTok := noteTokens(ctx, t, tk)
	tight, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: nTok - 1, Entities: []string{"note"}, Altitude: AltAuto, Explain: true})
	if err != nil {
		t.Fatal(err)
	}
	if tight.Explanation == nil {
		t.Fatal("expected Explanation")
	}
	sawNotePrune := false
	for _, p := range tight.Explanation.PrunedItems {
		if p.Entity == "note" && p.ID == "n1" && p.Reason == "digest_cover" && p.CoveredBy != "" {
			sawNotePrune = true
		}
	}
	if !sawNotePrune {
		t.Fatalf("expected note n1 pruned for digest_cover with CoveredBy set, got %+v", tight.Explanation.PrunedItems)
	}
}

func TestRecall_ExplainBudgetDrops(t *testing.T) {
	reg := testRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ff := newFakeFabric(t, w)
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{
		VectorDims: 3,
		Tokenizer:  func([]byte) int { return 100 },
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	for _, id := range []string{"a", "b", "c"} {
		if _, err = ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: id, Payload: &tDoc{Title: id, Body: "x"}}); err != nil {
			t.Fatal(err)
		}
		if err = w.Vector.Upsert(ctx, "doc", id, []float32{1, 0, 0}, nil); err != nil {
			t.Fatal(err)
		}
	}

	pack, err := tk.Recall(ctx, RecallRequest{Query: "x", Budget: 150, Entities: []string{"doc"}, Explain: true})
	if err != nil {
		t.Fatal(err)
	}
	if pack.Explanation == nil {
		t.Fatal("expected Explanation")
	}
	if pack.Omitted != 2 || len(pack.Items) != 1 {
		t.Fatalf("got kept=%d omitted=%d, want 1 and 2", len(pack.Items), pack.Omitted)
	}
	b := pack.Explanation.Budget
	if b.Budget != 150 || b.UsedTokens != 100 || b.KeptItems != 1 || b.BudgetDrops != 2 {
		t.Fatalf("unexpected budget summary: %+v", b)
	}
	budgetPruned := 0
	for _, p := range pack.Explanation.PrunedItems {
		if p.Reason == "budget" && p.Tokens == 100 {
			budgetPruned++
		}
	}
	if budgetPruned != 2 {
		t.Fatalf("expected 2 budget-pruned items, got %d (%+v)", budgetPruned, pack.Explanation.PrunedItems)
	}
}

func TestRecall_ExplainChannelLatenciesAndSkipped(t *testing.T) {
	reg := testRegistry(t)
	ff := newFakeFabric(t, fabriqtest.NewWorld(reg))
	tk, err := NewToolkit(ff, reg, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	pack, err := tk.Recall(ctx, RecallRequest{Query: "x", Budget: 500, Entities: []string{"doc"}, Explain: true})
	if err != nil {
		t.Fatal(err)
	}
	if pack.Explanation == nil {
		t.Fatal("expected Explanation")
	}
	byChan := map[string]ChannelLatency{}
	for _, ch := range pack.Explanation.Channels {
		byChan[ch.Channel] = ch
		if ch.DurationNS < 0 {
			t.Fatalf("negative duration for %s: %d", ch.Channel, ch.DurationNS)
		}
	}
	for _, name := range []string{"vector", "search", "graph", "hydrate"} {
		if _, ok := byChan[name]; !ok {
			t.Fatalf("missing latency entry for channel %q in %+v", name, pack.Explanation.Channels)
		}
	}
	if !byChan["vector"].Skipped {
		t.Fatalf("expected vector channel marked Skipped when embedder is nil: %+v", byChan["vector"])
	}
}
