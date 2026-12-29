package agent

import (
	"encoding/json"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
)

func TestExplain_FoveatedSkipOversizedAndGraphClusterer(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ctx := testCtx(t)

	// Exercise GraphClusterer grouping over param-routing openCypher graph.
	pg := &paramRoutingGraph{
		bySeed: map[string][]string{
			"a1": {"s1"},
			"s1": {"a1"},
		},
	}
	gfab := graphOverrideFabric{Fabric: fabriqtest.NewFabric(w), g: pg}
	gc := NewGraphClusterer(gfab, reg, NewSimHashClusterer(12, 0))
	clusters, err := gc.Cluster(ctx, []ClusterInput{
		{ID: L0ID("gasset", "a1"), SemHash: 0x0000000000000000},
		{ID: L0ID("gsite", "s1"), SemHash: 0xFFFFFFFFFFFFFFFF},
		{ID: L0ID("gasset", "orphan"), SemHash: 0x1234000000000000},
	}, 2)
	if err != nil {
		t.Fatalf("Cluster: %v", err)
	}
	if len(clusters) != 1 || len(clusters[0].Members) != 2 {
		t.Fatalf("expected 1 graph-connected cluster of size 2, got %+v", clusters)
	}

	// Verify AltFoveated + Explain + SkipOversized exact middle-drop accounting.
	items := []ContextItem{
		{Entity: "gasset", ID: "n1", Row: json.RawMessage(`{"title":"focal"}`), Tokens: 40},
		{Entity: "gasset", ID: "big-middle", Row: json.RawMessage(`{"title":"oversized"}`), Tokens: 500},
		{Entity: "gasset", ID: "small-tail", Row: json.RawMessage(`{"title":"fits"}`), Tokens: 30},
		{Entity: DigestEntity, ID: L0ID("gasset", "n1"), Row: json.RawMessage(`{"level":0,"sourceKind":"gasset","sourceId":"n1"}`), Tokens: 15},
	}
	deduped, pruned := dedupeFoveatedWithPruning(items, 1, true)
	foundDup := false
	for _, p := range pruned {
		if p.ID == L0ID("gasset", "n1") && p.Reason == "foveated_l0_dup" {
			foundDup = true
		}
	}
	if !foundDup {
		t.Fatalf("expected foveated_l0_dup pruning entry, got %+v", pruned)
	}
	kept, dropped, used := packSkipFitWithDrops(deduped, 100)
	if used != 70 || len(kept) != 2 {
		t.Fatalf("expected kept=[n1, small-tail] used=70, got kept=%d used=%d", len(kept), used)
	}
	if len(dropped) != 1 || dropped[0].ID != "big-middle" {
		t.Fatalf("expected exact middle drop [big-middle], got %+v", dropped)
	}

	// End-to-end Toolkit.Recall with AltFoveated + Explain + SkipOversized.
	docReg := testRegistry(t)
	docWorld := fabriqtest.NewWorld(docReg)
	ff := newFakeFabric(t, docWorld)
	tk, err := NewToolkit(ff, docReg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{
		VectorDims:    3,
		FocalEntities: 1,
		SkipOversized: true,
		Tokenizer:     func(b []byte) int { return len(b) },
	})
	if err != nil {
		t.Fatal(err)
	}

	r1, err := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "n1", Payload: &tDoc{Title: "Focal", Body: "ok"}})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "n2", Payload: &tDoc{Title: "Huge", Body: "padding padding padding padding padding padding padding padding padding padding padding padding padding padding padding padding padding padding padding padding"}})
	if err != nil {
		t.Fatal(err)
	}
	r3, err := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "n3", Payload: &tDoc{Title: "Tiny", Body: "ok"}})
	if err != nil {
		t.Fatal(err)
	}
	_ = docWorld.Vector.Upsert(ctx, "doc", r1.AggID, []float32{1.0, 0.0, 0.0}, nil)
	_ = docWorld.Vector.Upsert(ctx, "doc", r2.AggID, []float32{0.9, 0.1, 0.0}, nil)
	_ = docWorld.Vector.Upsert(ctx, "doc", r3.AggID, []float32{0.8, 0.2, 0.0}, nil)

	n1Bytes, _ := json.Marshal(&tDoc{ID: r1.AggID, Version: r1.Version, Title: "Focal", Body: "ok"})
	budget := len(n1Bytes) + len(n1Bytes) + 60 // fits n1 + n3, skips oversized n2

	pack, rerr := tk.Recall(ctx, RecallRequest{
		Query:    "focal",
		Entities: []string{"doc"},
		Budget:   budget,
		K:        5,
		Altitude: AltFoveated,
		Explain:  true,
	})
	if rerr != nil {
		t.Fatalf("Recall: %v", rerr)
	}
	if pack.Explanation == nil {
		t.Fatal("expected Explanation")
	}
	if pack.Explanation.Altitude.Resolved != "foveated" {
		t.Fatalf("altitude.resolved = %q, want foveated", pack.Explanation.Altitude.Resolved)
	}
	if pack.Explanation.Budget.BudgetDrops != pack.Omitted {
		t.Fatalf("BudgetDrops=%d != Omitted=%d", pack.Explanation.Budget.BudgetDrops, pack.Omitted)
	}
	if len(pack.Items) != 2 {
		t.Fatalf("expected 2 kept items (n1 and n3), got %d (omitted=%d budget=%d tokens=%d)", len(pack.Items), pack.Omitted, budget, pack.Tokens)
	}
	foundMiddleDrop := false
	for _, p := range pack.Explanation.PrunedItems {
		if p.ID == r2.AggID && p.Reason == "budget" {
			foundMiddleDrop = true
		}
	}
	if !foundMiddleDrop {
		t.Fatalf("expected middle oversized item %s pruned with reason=budget, got %+v", r2.AggID, pack.Explanation.PrunedItems)
	}
}
