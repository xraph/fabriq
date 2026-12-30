package agent

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

func TestGraphExpand_MultiHopReifiedPreservesEntityAndClampsHops(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "gsite", Kind: registry.KindAggregate, Model: (*gSite)(nil), GraphNode: "GSite"})
	reg.MustRegister(registry.EntitySpec{Name: "gasset", Kind: registry.KindAggregate, Model: (*gAsset)(nil), GraphNode: "GAsset"})
	reg.MustRegister(registry.EntitySpec{
		Name: "reified_link", Kind: registry.KindAggregate, Model: (*reifiedLink)(nil),
		GraphEdge: &registry.GraphEdgeSpec{
			TypeField: "type", SourceField: "source_id", TargetField: "target_id",
			SourceLabel: "GAsset", TargetLabel: "GSite",
		},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := fabriqtest.NewWorld(reg)
	spy := &spyGraph{}
	ff := spyGraphFabric{Fabric: newFakeFabric(t, w), graph: spy}
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx, _ := tenant.WithScope(testCtx(t), "s1")
	a, _ := ff.Exec(ctx, command.Command{Entity: "gasset", Op: command.OpCreate, Payload: &gAsset{Name: "Pump"}})
	_ = w.Vector.Upsert(ctx, "gasset", a.AggID, []float32{1, 0, 0}, nil)

	if _, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"gasset"}, Hops: 1000000}); err != nil {
		t.Fatal(err)
	}
	if len(spy.queries) != 1 {
		t.Fatalf("expected 1 query, got %d", len(spy.queries))
	}
	q := spy.queries[0]
	if strings.Contains(q, "1000000") {
		t.Fatalf("hops was not clamped: %q", q)
	}
	if !strings.Contains(q, "$edge_entity") {
		t.Fatalf("multi-hop reified expansion dropped _entity filter: %q", q)
	}
	if !strings.Contains(q, "n.scope_id IS NULL OR n.scope_id = $scope") {
		t.Fatalf("scoped reified expansion missing seed scope filter: %q", q)
	}
	if !strings.Contains(q, "scope_id IS NULL") || !strings.Contains(q, "rs") {
		t.Fatalf("scoped multi-hop reified expansion missing path scope/rel filter: %q", q)
	}
}

func TestGraphTraverseTool_RejectsScopedContext(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	spy := &spyGraph{}
	ff := spyGraphFabric{Fabric: newFakeFabric(t, w), graph: spy}
	tk, err := NewToolkit(ff, reg, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	var traverseTool *Tool
	for _, tool := range tk.Tools() {
		if tool.Name == "graph_traverse" {
			tc := tool
			traverseTool = &tc
			break
		}
	}
	if traverseTool == nil {
		t.Fatal("graph_traverse tool not found")
	}
	ctx, err := tenant.WithScope(testCtx(t), "s1")
	if err != nil {
		t.Fatal(err)
	}
	args, _ := json.Marshal(map[string]any{"cypher": "MATCH (n) RETURN n"})
	if _, err := traverseTool.Handler(ctx, args); err == nil {
		t.Fatal("expected graph_traverse to reject scoped context")
	}
	if len(spy.queries) != 0 {
		t.Fatalf("scoped graph_traverse must not execute query, got %v", spy.queries)
	}
}
