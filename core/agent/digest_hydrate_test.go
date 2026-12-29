package agent

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
)

func TestRecall_HydratesDigestSummaryFromCASAndEnrichesDigestChild(t *testing.T) {
	r := distillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	ctx := testCtx(t)

	body := strings.Repeat("pump cavitation vibration ", 40)
	if _, err := fab.Exec(ctx, command.Command{
		Entity: "note", Op: command.OpCreate, AggID: "n1",
		Payload: &tDoc{Title: "Pump 7", Body: body},
	}); err != nil {
		t.Fatalf("seed note: %v", err)
	}
	if err := w.Vector.Upsert(ctx, "note", "n1", []float32{1, 0, 0}, nil); err != nil {
		t.Fatalf("seed note vector: %v", err)
	}

	d, err := NewDistiller(fab, r, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatalf("new distiller: %v", err)
	}
	if _, err = d.DistillL0(ctx, "note", "n1", map[string]any{"id": "n1", "title": "Pump 7", "body": body}); err != nil {
		t.Fatalf("distill L0 n1: %v", err)
	}
	if _, err = d.DistillL0(ctx, "note", "n2", map[string]any{"id": "n2", "title": "Pump 8", "body": "second pump bearing alert"}); err != nil {
		t.Fatalf("distill L0 n2: %v", err)
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatalf("rollup: %v", err)
	}

	tk, err := NewToolkit(fab, r, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3, CAS: cas})
	if err != nil {
		t.Fatalf("new toolkit: %v", err)
	}

	pack, err := tk.Recall(ctx, RecallRequest{
		Query: "pump cavitation", Budget: 500, Entities: []string{"note"}, Altitude: AltTenant,
	})
	if err != nil {
		t.Fatalf("recall: %v", err)
	}
	if len(pack.Items) == 0 {
		t.Fatalf("expected hydrated digest item, got empty pack; warnings=%v", pack.Warnings)
	}
	foundSummary := false
	for _, it := range pack.Items {
		if it.Entity != DigestEntity {
			continue
		}
		var m map[string]any
		if err = json.Unmarshal(it.Row, &m); err != nil {
			t.Fatalf("unmarshal digest row: %v", err)
		}
		if s, ok := m["summary"].(string); ok && strings.TrimSpace(s) != "" {
			foundSummary = true
		}
	}
	if !foundSummary {
		t.Fatalf("expected digest item Row JSON to include hydrated summary from CAS, got items=%+v", pack.Items)
	}

	// Verify MapLine and DigestChild carry accurate Level / ChildCount / Tokens metadata.
	lines, err := tk.Map(ctx, MapRequest{})
	if err != nil {
		t.Fatalf("map: %v", err)
	}
	rootFound := false
	for _, ln := range lines {
		if ln.ID == TenantRootID() {
			rootFound = true
			if ln.ChildCount < 1 {
				t.Fatalf("expected root ChildCount >= 1, got %+v", ln)
			}
			if ln.Tokens <= 0 {
				t.Fatalf("expected root Tokens > 0, got %+v", ln)
			}
		}
	}
	if !rootFound {
		t.Fatalf("tenant root missing from map: %+v", lines)
	}

	view, err := tk.Digest(ctx, TenantRootID())
	if err != nil {
		t.Fatalf("digest root: %v", err)
	}
	if len(view.Children) == 0 {
		t.Fatal("expected root children")
	}
	if view.Children[0].Level != LevelEntity && view.Children[0].Level != LevelScope {
		t.Fatalf("unexpected child level: %+v", view.Children[0])
	}
	if view.Children[0].Tokens <= 0 {
		t.Fatalf("expected child Tokens > 0, got %+v", view.Children[0])
	}
}
