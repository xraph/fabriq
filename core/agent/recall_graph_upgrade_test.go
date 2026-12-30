package agent

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type spyGraph struct {
	queries []string
	params  []map[string]any
	reply   func(cypher string, params map[string]any) []string
}

func (s *spyGraph) Query(_ context.Context, cypher string, params map[string]any, into any) error {
	s.queries = append(s.queries, cypher)
	cp := map[string]any{}
	for k, v := range params {
		cp[k] = v
	}
	s.params = append(s.params, cp)
	if s.reply != nil {
		*(into.(*[]string)) = append(*(into.(*[]string)), s.reply(cypher, params)...)
	}
	return nil
}

func (s *spyGraph) TraverseAndHydrate(context.Context, string, map[string]any, any) error {
	return nil
}
func (s *spyGraph) ApplyMutations(context.Context, string, []projection.Mutation) error { return nil }

type spyGraphFabric struct {
	query.Fabric
	graph *spyGraph
}

func (f spyGraphFabric) Graph() query.GraphQuerier { return f.graph }

type reifiedLink struct {
	grove.BaseModel `grove:"table:reified_links"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Type            string `grove:"type,notnull"`
	SourceID        string `grove:"source_id,notnull"`
	TargetID        string `grove:"target_id,notnull"`
	Status          string `grove:"status"`
}

func TestRecall_GraphChannelBatchesSeedsPerEntity(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	spy := &spyGraph{reply: func(_ string, _ map[string]any) []string {
		return nil
	}}
	ff := spyGraphFabric{Fabric: newFakeFabric(t, w), graph: spy}
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3, GraphSeeds: 5})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	for _, name := range []string{"A1", "A2", "A3"} {
		a, _ := ff.Exec(ctx, command.Command{Entity: "gasset", Op: command.OpCreate, Payload: &gAsset{Name: name}})
		_ = w.Vector.Upsert(ctx, "gasset", a.AggID, []float32{1, 0, 0}, nil)
	}

	if _, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"gasset"}}); err != nil {
		t.Fatalf("recall: %v", err)
	}
	if len(spy.queries) != 1 {
		t.Fatalf("expected 1 batched graph query for 3 seeds of same entity, got %d: %v", len(spy.queries), spy.queries)
	}
	if !strings.Contains(spy.queries[0], "n.id IN $ids") {
		t.Fatalf("expected batched IN $ids query, got: %q", spy.queries[0])
	}
	ids, ok := spy.params[0]["ids"].([]string)
	if !ok || len(ids) != 3 {
		t.Fatalf("expected params[ids] len 3, got %#v", spy.params[0]["ids"])
	}
}

func TestRecall_GraphChannelInjectsScopePredicate(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	spy := &spyGraph{}
	ff := spyGraphFabric{Fabric: newFakeFabric(t, w), graph: spy}
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := tenant.WithScope(testCtx(t), "proj_1")
	if err != nil {
		t.Fatal(err)
	}
	a, _ := ff.Exec(ctx, command.Command{Entity: "gasset", Op: command.OpCreate, Payload: &gAsset{Name: "Pump"}})
	_ = w.Vector.Upsert(ctx, "gasset", a.AggID, []float32{1, 0, 0}, nil)

	if _, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"gasset"}}); err != nil {
		t.Fatalf("recall: %v", err)
	}
	if len(spy.queries) != 1 {
		t.Fatalf("expected 1 query, got %d", len(spy.queries))
	}
	if !strings.Contains(spy.queries[0], "m.scope_id IS NULL OR m.scope_id = $scope") {
		t.Fatalf("scoped recall missing $scope filter predicate: %q", spy.queries[0])
	}
	if spy.params[0]["scope"] != "proj_1" {
		t.Fatalf("scoped recall missing params[scope]=proj_1: %#v", spy.params[0])
	}
}

func TestRecall_GraphChannelRejectsInvalidIdentifiers(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "gsite", Kind: registry.KindAggregate, Model: (*gSite)(nil), GraphNode: "GSite"})
	reg.MustRegister(registry.EntitySpec{
		Name: "gasset", Kind: registry.KindAggregate, Model: (*gAsset)(nil), GraphNode: "GAsset",
		Edges: []registry.EdgeSpec{{Field: "site_id", Rel: "BAD-REL", Target: "gsite"}},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := fabriqtest.NewWorld(reg)
	spy := &spyGraph{}
	ff := spyGraphFabric{Fabric: newFakeFabric(t, w), graph: spy}
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3, Strict: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)
	a, _ := ff.Exec(ctx, command.Command{Entity: "gasset", Op: command.OpCreate, Payload: &gAsset{Name: "Pump"}})
	_ = w.Vector.Upsert(ctx, "gasset", a.AggID, []float32{1, 0, 0}, nil)

	if _, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"gasset"}}); err == nil {
		t.Fatal("expected error for invalid relationship identifier in graph expansion")
	}
	if len(spy.queries) != 0 {
		t.Fatalf("invalid identifier must not execute graph query, got %v", spy.queries)
	}
}

func TestRecall_GraphChannelExpandsReifiedEdgesAndRanksConsensus(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "gsite", Kind: registry.KindAggregate, Model: (*gSite)(nil), GraphNode: "GSite"})
	reg.MustRegister(registry.EntitySpec{
		Name: "gasset", Kind: registry.KindAggregate, Model: (*gAsset)(nil), GraphNode: "GAsset",
		Edges: []registry.EdgeSpec{{Field: "site_id", Rel: "LOCATED_AT", Target: "gsite"}},
	})
	reg.MustRegister(registry.EntitySpec{
		Name: "reified_link", Kind: registry.KindAggregate, Model: (*reifiedLink)(nil),
		GraphEdge: &registry.GraphEdgeSpec{
			TypeField: "type", SourceField: "source_id", TargetField: "target_id",
			SourceLabel: "GAsset", TargetLabel: "GSite", PropFields: []string{"status"},
		},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := fabriqtest.NewWorld(reg)
	ctx := testCtx(t)

	// Use fakeFabric exec so rows are created cleanly.
	ff0 := newFakeFabric(t, w)
	s1, _ := ff0.Exec(ctx, command.Command{Entity: "gsite", Op: command.OpCreate, Payload: &gSite{Name: "Solo"}})
	s2, _ := ff0.Exec(ctx, command.Command{Entity: "gsite", Op: command.OpCreate, Payload: &gSite{Name: "Shared"}})
	a1, _ := ff0.Exec(ctx, command.Command{Entity: "gasset", Op: command.OpCreate, Payload: &gAsset{Name: "A1"}})
	_ = w.Vector.Upsert(ctx, "gasset", a1.AggID, []float32{1, 0, 0}, nil)

	spy := &spyGraph{reply: func(cypher string, _ map[string]any) []string {
		if strings.Contains(cypher, "LOCATED_AT") {
			// Solo once, Shared once via FK edge.
			return []string{s1.AggID, s2.AggID}
		}
		if strings.Contains(cypher, "r._entity = $edge_entity") {
			// Shared also reached via reified edge!
			return []string{s2.AggID}
		}
		return nil
	}}
	ff := spyGraphFabric{Fabric: ff0, graph: spy}
	tk, err := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}

	pack, err := tk.Recall(ctx, RecallRequest{Query: "pump", Budget: 100000, Entities: []string{"gasset"}})
	if err != nil {
		t.Fatalf("recall: %v", err)
	}
	idx1, idx2 := -1, -1
	for i, it := range pack.Items {
		if it.Entity == "gsite" && it.ID == s1.AggID {
			idx1 = i
		}
		if it.Entity == "gsite" && it.ID == s2.AggID {
			idx2 = i
		}
	}
	if idx1 < 0 || idx2 < 0 {
		t.Fatalf("expected both sites hydrated; items=%+v queries=%v", pack.Items, spy.queries)
	}
	if idx2 >= idx1 {
		t.Fatalf("expected consensus site s2 (FK + reified) to outrank s1 (FK only); idx2=%d idx1=%d", idx2, idx1)
	}
}
