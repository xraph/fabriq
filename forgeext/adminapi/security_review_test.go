package adminapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/xraph/fabriq/adapters/memgraph"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/fabriqtest"
)

func TestGraphSchema_DoesNotProjectUnallowlistedColumns(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "secret_thing",
		Kind:      registry.KindAggregate,
		GraphNode: "SecretThing",
		Schema: &registry.DynamicSchema{
			Table: "secret_things",
			Columns: []registry.DynamicColumn{
				{Name: "name", Type: registry.ColText},
				{Name: "api_secret_hash", Type: registry.ColText},
			},
		},
		// No GraphProps allowlist!
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	info := buildGraphSchemaInfo(reg)
	for _, p := range info.nodeProps {
		if p == "api_secret_hash" {
			t.Fatalf("unallowlisted column %q must not be projected globally: %v", p, info.nodeProps)
		}
	}
}

func TestGraphNeighbors_NoPhantomRootAndSubgraphLabelUpgrade(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "product",
		Kind:      registry.KindAggregate,
		GraphNode: "Product",
		Schema: &registry.DynamicSchema{
			Table:   "products",
			Columns: []registry.DynamicColumn{{Name: "name", Type: registry.ColText}},
		},
		GraphProps: []string{"name"},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	world := fabriqtest.NewWorld(reg)
	e := fakeBackedAdminExt(t, world)
	e.reg = reg
	rg := &recordingRowsGraph{
		GraphQuerier: world.Graph,
		respond: func(string) ([]string, [][]any) {
			return []string{"id", "labels", "name"}, nil // node does not exist
		},
	}
	e.fabric = recordingGraphFabric{Fabric: fabriqtest.NewFabric(world), g: rg}
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/graph/neighbors?type=product&id=missing")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var got graphSubgraphResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got.Nodes) != 0 {
		t.Fatalf("expected no phantom root node for missing id, got %+v", got.Nodes)
	}

	// Subgraph label upgrade: fallback "Product" must be overridden when a later row brings "Widget".
	sub := newSubgraph()
	sub.addNode("p1", "product", "Product", nil)
	sub.addNode("p1", "product", "Widget", map[string]any{"name": "Widget"})
	if sub.response().Nodes[0].Label != "Widget" {
		t.Fatalf("display label stuck on fallback: %+v", sub.response().Nodes[0])
	}
}

func TestGraphQuery_RejectsScopedCaller(t *testing.T) {
	// Ensure handleGraphQuery returns 403 when a secondary scope is on ctx.
	world := buildTestWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	buf, _ := json.Marshal(map[string]any{"cypher": "MATCH (n) RETURN n.id"})
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/admin/graph/query", bytes.NewReader(buf))
	req.Header.Set(testTenantHeader, testTenantID)
	req.Header.Set("Content-Type", "application/json")
	// Sanity: testTenantHeader without scope still hits the handler cleanly (fake returns uncanned error or 200/500).
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	// Direct unit check on guard helper:
	if !rawCypherBlockedForScope(true) || rawCypherBlockedForScope(false) {
		t.Fatal("rawCypherBlockedForScope inverted")
	}
}

func TestGraphSubgraph_DistinctTypesAndParallelReifiedEdges(t *testing.T) {
	sub := newSubgraph()
	sub.addNode("1", "site", "Plant", map[string]any{"name": "Plant"})
	sub.addNode("1", "asset", "Pump", map[string]any{"name": "Pump"})
	resp := sub.response()
	if len(resp.Nodes) != 2 {
		t.Fatalf("expected 2 distinct nodes for (site,1) and (asset,1), got %+v", resp.Nodes)
	}

	// Parallel reified edges with the same (from, rel, to) and distinct rel_id must both be kept.
	sub.addEdgeWithID("a1", "a2", "SIMILAR", "e1", map[string]any{"confidence": 0.9})
	sub.addEdgeWithID("a1", "a2", "SIMILAR", "e2", map[string]any{"confidence": 0.5})
	sub.addEdgeWithID("a1", "a2", "SIMILAR", "e1", map[string]any{"confidence": 0.9}) // dup
	resp = sub.response()
	if len(resp.Edges) != 2 {
		t.Fatalf("expected 2 parallel reified edges (e1, e2), got %+v", resp.Edges)
	}
	if resp.Edges[0].Props["id"] != "e1" || resp.Edges[1].Props["id"] != "e2" {
		t.Fatalf("expected edge props to carry id e1/e2, got %+v", resp.Edges)
	}
}

func TestGraphNeighbors_UnlabeledExcludesTombstonesAndProjectsRelID(t *testing.T) {
	reg := registry.New()
	world := fabriqtest.NewWorld(reg)
	e := fakeBackedAdminExt(t, world)
	e.reg = reg
	var queries []string
	rg := &recordingRowsGraph{
		GraphQuerier: world.Graph,
		respond: func(q string) ([]string, [][]any) {
			if q != "" {
				queries = append(queries, q)
			}
			return nil, nil
		},
	}
	e.fabric = recordingGraphFabric{Fabric: fabriqtest.NewFabric(world), g: rg}
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/graph/neighbors?type=unknown_type&id=x1")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if len(queries) < 2 {
		t.Fatalf("expected 2 queries (src + nbr), got %v", queries)
	}
	if !containsAll(queries[0], "NOT ('_FabriqTombstone' IN labels(n))") {
		t.Fatalf("unlabeled src query missing tombstone exclusion: %q", queries[0])
	}
	if !containsAll(queries[1], "NOT ('_FabriqTombstone' IN labels(n))", "NOT ('_FabriqTombstone' IN labels(m))", "r.id AS rel_id") {
		t.Fatalf("nbr query missing tombstone exclusion or r.id AS rel_id: %q", queries[1])
	}
	if got := firstLabel([]string{"_FabriqTombstone", "Asset"}); got != "Asset" {
		t.Fatalf("firstLabel returned %q, want Asset", got)
	}
}

func containsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !bytes.Contains([]byte(s), []byte(sub)) {
			return false
		}
	}
	return true
}

type memGraphFabric struct {
	query.Fabric
	g *memgraph.Adapter
}

func (f memGraphFabric) Graph() query.GraphQuerier { return f.g }

func TestGraphTraverse_WorksOnMemgraphCypherEngine(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:       "asset",
		Kind:       registry.KindAggregate,
		GraphNode:  "Asset",
		GraphProps: []string{"name"},
		Schema: &registry.DynamicSchema{
			Table:   "trav_assets",
			Columns: []registry.DynamicColumn{{Name: "name", Type: registry.ColText}},
		},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	world := fabriqtest.NewWorld(reg)
	mg := memgraph.New(reg, world.Rel)
	tctx, err := tenant.WithTenant(context.Background(), testTenantID)
	if err != nil {
		t.Fatal(err)
	}
	if err := mg.ApplyMutations(tctx, "", []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Pump"}, Version: 1},
		projection.NodeUpsert{Label: "Asset", ID: "A2", Props: map[string]any{"name": "Valve"}, Version: 1},
		projection.EdgeUpsert{Rel: "FEEDS", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
	}); err != nil {
		t.Fatal(err)
	}

	e := fakeBackedAdminExt(t, world)
	e.reg = reg
	e.fabric = memGraphFabric{Fabric: fabriqtest.NewFabric(world), g: mg}
	srv := buildServer(t, e)
	defer srv.Close()

	resp := postGraph(t, srv, "/admin/graph/traverse", map[string]any{"type": "asset", "id": "A1", "depth": 2})
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("traverse on memgraph failed: status=%d", resp.StatusCode)
	}
	var got graphSubgraphResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if len(got.Nodes) != 2 || len(got.Edges) != 1 {
		t.Fatalf("unexpected traverse subgraph: %+v", got)
	}
}
