// Package graphtest is the EXPORTED graph-dialect conformance suite: the
// gate every GraphQuerier must pass before fabriq will project into it,
// and the contract that keeps shipped Cypher inside the openCypher common
// subset so FalkorDB can later be swapped for Memgraph, Neo4j or Kùzu
// without touching appliers or call sites.
//
// Usage (any adapter, typically behind an integration build tag):
//
//	func TestFalkorConformance(t *testing.T) {
//	    graphtest.Run(t, func(t *testing.T) graphtest.Harness {
//	        // boot container, return the adapter + a fresh target graph
//	    })
//	}
package graphtest

import (
	"context"
	"testing"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/tenant"
)

// Harness is what an adapter's test factory provides per case.
type Harness struct {
	Graph  query.GraphQuerier
	Target string          // fresh graph/projection target for this case
	Ctx    context.Context // tenant-stamped context
}

// Case is one conformance scenario: seed mutations, a query in the
// openCypher COMMON SUBSET, and the ids it must return (in order).
type Case struct {
	Name    string
	Seed    []projection.Mutation
	CtxFn   func(context.Context) context.Context
	Cypher  string
	Params  map[string]any
	WantIDs []string
}

// Cases is the canonical pattern table. Engines must pass every case
// verbatim — no dialect-specific rewrites.
func Cases() []Case {
	seed := []projection.Mutation{
		projection.NodeUpsert{Label: "Site", ID: "S1", Props: map[string]any{"id": "S1", "name": "Plant", "version": int64(1)}, Version: 1},
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Pump", "version": int64(1)}, Version: 1},
		projection.NodeUpsert{Label: "Asset", ID: "A2", Props: map[string]any{"id": "A2", "name": "Valve", "version": int64(1)}, Version: 1},
		projection.EdgeUpsert{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S1", Version: 1},
		projection.EdgeUpsert{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A2", ToLabel: "Site", ToID: "S1", Version: 1},
		projection.EdgeUpsert{Rel: "CHILD_OF", FromLabel: "Asset", FromID: "A2", ToLabel: "Asset", ToID: "A1", Version: 1},
	}
	return []Case{
		{
			Name:    "match by property",
			Seed:    seed,
			Cypher:  `MATCH (a:Asset {id: $id}) RETURN a.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{"A1"},
		},
		{
			Name:    "single hop traversal with ordering",
			Seed:    seed,
			Cypher:  `MATCH (a:Asset)-[:LOCATED_AT]->(s:Site {id: $site}) RETURN a.id ORDER BY a.id`,
			Params:  map[string]any{"site": "S1"},
			WantIDs: []string{"A1", "A2"},
		},
		{
			// Source-anchored forward and reverse hops are the shapes the
			// bounded Repo.Out / Repo.In helpers emit; gate both arrow
			// directions so those helpers stay portable across engines.
			Name:    "source-anchored forward hop",
			Seed:    seed,
			Cypher:  `MATCH (n:Asset {id: $id})-[:CHILD_OF]->(m:Asset) RETURN m.id ORDER BY m.id`,
			Params:  map[string]any{"id": "A2"},
			WantIDs: []string{"A1"},
		},
		{
			Name:    "reverse hop traversal",
			Seed:    seed,
			Cypher:  `MATCH (n:Asset {id: $id})<-[:CHILD_OF]-(m:Asset) RETURN m.id ORDER BY m.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{"A2"},
		},
		{
			Name:    "variable length path",
			Seed:    seed,
			Cypher:  `MATCH (a:Asset)-[:CHILD_OF*1..3]->(root:Asset {id: $root}) RETURN a.id`,
			Params:  map[string]any{"root": "A1"},
			WantIDs: []string{"A2"},
		},
		{
			Name:    "reverse variable length path",
			Seed:    seed,
			Cypher:  `MATCH (n:Asset {id: $id})<-[:CHILD_OF*1..3]-(m:Asset) RETURN m.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{"A2"},
		},
		{
			Name:    "where with comparison and order",
			Seed:    seed,
			Cypher:  `MATCH (a:Asset) WHERE a.version >= $v RETURN a.id ORDER BY a.id`,
			Params:  map[string]any{"v": int64(1)},
			WantIDs: []string{"A1", "A2"},
		},
		{
			Name: "delete removes from traversal",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeDelete{Label: "Asset", ID: "A2"},
			),
			Cypher:  `MATCH (a:Asset)-[:LOCATED_AT]->(:Site {id: $site}) RETURN a.id ORDER BY a.id`,
			Params:  map[string]any{"site": "S1"},
			WantIDs: []string{"A1"},
		},
		{
			Name: "stale node delete is a no-op",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Pump", "version": int64(2)}, Version: 2},
				projection.NodeDelete{Label: "Asset", ID: "A1", Version: 1},
			),
			Cypher:  `MATCH (a:Asset {id: $id}) RETURN a.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{"A1"},
		},
		{
			Name: "stale version is a no-op",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "OLD", "version": int64(0)}, Version: 0},
			),
			Cypher:  `MATCH (a:Asset {id: $id}) WHERE a.name = $name RETURN a.id`,
			Params:  map[string]any{"id": "A1", "name": "Pump"},
			WantIDs: []string{"A1"},
		},
		{
			Name: "extra label is matchable",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Pump"}, ID: "A3", Props: map[string]any{"id": "A3", "name": "Pumpy", "version": int64(1)}, Version: 1},
			),
			Cypher:  `MATCH (n:Pump {id: $id}) RETURN n.id`,
			Params:  map[string]any{"id": "A3"},
			WantIDs: []string{"A3"},
		},
		{
			Name: "remove extra label",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Pump"}, ID: "A3", Props: map[string]any{"id": "A3", "name": "Pumpy", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", RemoveLabels: []string{"Pump"}, ID: "A3", Props: map[string]any{"id": "A3", "name": "Pumpy", "version": int64(2)}, Version: 2},
			),
			Cypher:  `MATCH (n:Pump {id: $id}) RETURN n.id`,
			Params:  map[string]any{"id": "A3"},
			WantIDs: []string{},
		},
		{
			Name: "replace extra labels",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Pump"}, ID: "A3", Props: map[string]any{"id": "A3", "name": "Pumpy", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Valve"}, ReplaceExtraLabels: true, ID: "A3", Props: map[string]any{"id": "A3", "name": "Valvy", "version": int64(2)}, Version: 2},
			),
			Cypher:  `MATCH (n:Valve {id: $id}) RETURN n.id`,
			Params:  map[string]any{"id": "A3"},
			WantIDs: []string{"A3"},
		},
		{
			Name: "replace extra labels drops previous label",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Pump"}, ID: "A3", Props: map[string]any{"id": "A3", "name": "Pumpy", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Valve"}, ReplaceExtraLabels: true, ID: "A3", Props: map[string]any{"id": "A3", "name": "Valvy", "version": int64(2)}, Version: 2},
			),
			Cypher:  `MATCH (n:Pump {id: $id}) RETURN n.id`,
			Params:  map[string]any{"id": "A3"},
			WantIDs: []string{},
		},
		{
			Name: "reified edge upsert and traverse",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.RelUpsert{ID: "E1", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "tentative"}, Version: 1},
			),
			Cypher:  `MATCH (:Asset {id: $from})-[:SIMILAR]->(b:Asset) RETURN b.id`,
			Params:  map[string]any{"from": "A1"},
			WantIDs: []string{"A2"},
		},
		{
			Name: "reified edge update replaces old type and ignores stale replay",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "tentative"}, Version: 1},
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "CONFIRMED", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "confirmed"}, Version: 2},
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "stale"}, Version: 1},
			),
			Cypher:  `MATCH (:Asset {id: $from})-[r:CONFIRMED]->(b:Asset) WHERE r.status = $status RETURN b.id`,
			Params:  map[string]any{"from": "A1", "status": "confirmed"},
			WantIDs: []string{"A2"},
		},
		{
			Name: "reified edge update removes old type",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "tentative"}, Version: 1},
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "CONFIRMED", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "confirmed"}, Version: 2},
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "stale"}, Version: 1},
			),
			Cypher:  `MATCH (:Asset {id: $from})-[:SIMILAR]->(b:Asset) RETURN b.id`,
			Params:  map[string]any{"from": "A1"},
			WantIDs: []string{},
		},
		{
			Name: "reified edge delete by id",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.RelUpsert{ID: "E1", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
				projection.RelDelete{ID: "E1", Version: 2},
			),
			Cypher:  `MATCH (:Asset {id: $from})-[:SIMILAR]->(b:Asset) RETURN b.id`,
			Params:  map[string]any{"from": "A1"},
			WantIDs: []string{},
		},
		{
			Name: "scope filter via context",
			Seed: []projection.Mutation{
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", ID: "A2", Props: map[string]any{"id": "A2", "scope_id": "s1", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", ID: "A3", Props: map[string]any{"id": "A3", "scope_id": "s2", "version": int64(1)}, Version: 1},
			},
			CtxFn: func(ctx context.Context) context.Context {
				sctx, err := tenant.WithScope(ctx, "s1")
				if err != nil {
					panic(err)
				}
				return sctx
			},
			Cypher:  `MATCH (a:Asset) WHERE (a.scope_id IS NULL OR a.scope_id = $scope) RETURN a.id ORDER BY a.id`,
			Params:  nil,
			WantIDs: []string{"A1", "A2"},
		},
		{
			Name: "non-scalar map prop does not fail upsert",
			Seed: []projection.Mutation{
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "meta": map[string]any{"k": "v"}, "version": int64(1)}, Version: 1},
			},
			Cypher:  `MATCH (a:Asset {id: $id}) RETURN a.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{"A1"},
		},
		{
			Name: "deleted node is not resurrected by stale upsert",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeDelete{Label: "Asset", ID: "A1", Version: 2},
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Ghost", "version": int64(1)}, Version: 1},
			),
			Cypher:  `MATCH (a:Asset {id: $id}) RETURN a.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{},
		},
		{
			Name: "out-of-order node delete blocks later stale create",
			Seed: []projection.Mutation{
				projection.NodeDelete{Label: "Asset", ID: "A9", Version: 2},
				projection.NodeUpsert{Label: "Asset", ID: "A9", Props: map[string]any{"id": "A9", "name": "Late", "version": int64(1)}, Version: 1},
			},
			Cypher:  `MATCH (a:Asset {id: $id}) RETURN a.id`,
			Params:  map[string]any{"id": "A9"},
			WantIDs: []string{},
		},
		{
			Name: "deleted node can be recreated at higher version",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.NodeDelete{Label: "Asset", ID: "A1", Version: 2},
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Reborn", "version": int64(3)}, Version: 3},
			),
			Cypher:  `MATCH (a:Asset {id: $id}) RETURN a.id`,
			Params:  map[string]any{"id": "A1"},
			WantIDs: []string{"A1"},
		},
		{
			Name: "edge upsert does not resurrect deleted target node",
			Seed: []projection.Mutation{
				projection.NodeUpsert{Label: "Site", ID: "S1", Props: map[string]any{"id": "S1", "name": "Plant", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Pump", "version": int64(1)}, Version: 1},
				projection.NodeDelete{Label: "Site", ID: "S1", Version: 2},
				projection.EdgeUpsert{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S1", Version: 2},
			},
			Cypher:  `MATCH (s:Site {id: $id}) RETURN s.id`,
			Params:  map[string]any{"id": "S1"},
			WantIDs: []string{},
		},
		{
			Name: "deleted reified edge is not resurrected by stale upsert",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
				projection.RelDelete{ID: "E1", Entity: "link", Version: 2},
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
			),
			Cypher:  `MATCH (:Asset {id: $from})-[:SIMILAR]->(b:Asset) RETURN b.id`,
			Params:  map[string]any{"from": "A1"},
			WantIDs: []string{},
		},
		{
			Name: "deleted reified edge can be recreated at higher version",
			Seed: append(append([]projection.Mutation{}, seed...),
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
				projection.RelDelete{ID: "E1", Entity: "link", Version: 2},
				projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 3},
			),
			Cypher:  `MATCH (:Asset {id: $from})-[:SIMILAR]->(b:Asset) RETURN b.id`,
			Params:  map[string]any{"from": "A1"},
			WantIDs: []string{"A2"},
		},
		{
			Name: "incremental node upsert preserves existing props and clears nil prop",
			Seed: []projection.Mutation{
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Pump", "tag": "legacy", "version": int64(1)}, Version: 1},
				projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"tag": nil}, Version: 2},
			},
			Cypher:  `MATCH (a:Asset {id: $id}) WHERE a.name = $name AND a.tag IS NULL RETURN a.id`,
			Params:  map[string]any{"id": "A1", "name": "Pump"},
			WantIDs: []string{"A1"},
		},
	}
}

// Run executes the suite against a fresh harness per case.
func Run(t *testing.T, factory func(t *testing.T) Harness) {
	t.Helper()
	for _, tc := range Cases() {
		t.Run(tc.Name, func(t *testing.T) {
			h := factory(t)
			ctx := h.Ctx
			if tc.CtxFn != nil {
				ctx = tc.CtxFn(ctx)
			}
			if err := h.Graph.ApplyMutations(ctx, h.Target, tc.Seed); err != nil {
				t.Fatalf("seed: %v", err)
			}
			var ids []string
			if err := h.Graph.Query(ctx, tc.Cypher, tc.Params, &ids); err != nil {
				t.Fatalf("query: %v", err)
			}
			if len(ids) != len(tc.WantIDs) {
				t.Fatalf("ids = %v, want %v", ids, tc.WantIDs)
			}
			for i := range ids {
				if ids[i] != tc.WantIDs[i] {
					t.Fatalf("ids = %v, want %v", ids, tc.WantIDs)
				}
			}
		})
	}
	t.Run("multi-column struct scan", func(t *testing.T) {
		h := factory(t)
		seed := []projection.Mutation{
			projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": "A1", "name": "Pump", "version": int64(1)}, Version: 1},
			projection.NodeUpsert{Label: "Asset", ID: "A2", Props: map[string]any{"id": "A2", "name": "Valve", "version": int64(1)}, Version: 1},
		}
		if err := h.Graph.ApplyMutations(h.Ctx, h.Target, seed); err != nil {
			t.Fatalf("seed: %v", err)
		}
		type row struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		}
		var out []row
		if err := h.Graph.Query(h.Ctx, `MATCH (a:Asset) RETURN a.id AS id, a.name AS name ORDER BY a.id`, nil, &out); err != nil {
			t.Fatalf("struct query: %v", err)
		}
		if len(out) != 2 || out[0].ID != "A1" || out[0].Name != "Pump" || out[1].ID != "A2" || out[1].Name != "Valve" {
			t.Fatalf("out = %+v, want [{A1 Pump} {A2 Valve}]", out)
		}
	})
}
