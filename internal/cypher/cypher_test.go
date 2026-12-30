package cypher_test

import (
	"testing"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/internal/cypher"
)

func sampleGraph() *cypher.Graph {
	g := cypher.NewGraph()
	g.Nodes = append(g.Nodes,
		&cypher.Node{ID: "S1", PrimaryLabel: "Site", Version: 1, Props: map[string]any{"id": "S1", "name": "Plant", "version": int64(1)}},
		&cypher.Node{ID: "A1", PrimaryLabel: "Asset", ExtraLabels: []string{"Pump"}, Version: 2, Props: map[string]any{"id": "A1", "name": "Pump", "version": int64(2)}},
		&cypher.Node{ID: "A2", PrimaryLabel: "Asset", Version: 1, Props: map[string]any{"id": "A2", "name": "Valve", "version": int64(1), "scope_id": "s1"}},
		&cypher.Node{ID: "A3", PrimaryLabel: "Asset", Version: 1, Props: map[string]any{"id": "A3", "name": "Pipe", "version": int64(1), "scope_id": "s2"}},
	)
	g.Edges = append(g.Edges,
		&cypher.Edge{Key: "e1", Type: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S1", Version: 1},
		&cypher.Edge{Key: "e2", Type: "LOCATED_AT", FromLabel: "Asset", FromID: "A2", ToLabel: "Site", ToID: "S1", Version: 1},
		&cypher.Edge{Key: "e3", Type: "CHILD_OF", FromLabel: "Asset", FromID: "A2", ToLabel: "Asset", ToID: "A1", Version: 1},
		&cypher.Edge{Key: "e4", Type: "CHILD_OF", FromLabel: "Asset", FromID: "A3", ToLabel: "Asset", ToID: "A2", Version: 1},
		// Cycle edge for cycle-safety testing:
		&cypher.Edge{Key: "e5", Type: "LOOP", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
		&cypher.Edge{Key: "e6", Type: "LOOP", FromLabel: "Asset", FromID: "A2", ToLabel: "Asset", ToID: "A1", Version: 1},
		// Reified edge:
		&cypher.Edge{Key: "r1", RelID: "R1", Entity: "link", Type: "CONFIRMED", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 2, Props: map[string]any{"status": "confirmed"}},
	)
	return g
}

func TestEval_BasicPatternsAndPredicates(t *testing.T) {
	g := sampleGraph()

	cols, rows, err := cypher.Eval(g, `MATCH (a:Asset {id: $id}) RETURN a.id, a.name AS name`, map[string]any{"id": "A1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(cols) != 2 || len(rows) != 1 || rows[0][0] != "A1" || rows[0][1] != "Pump" {
		t.Fatalf("cols=%v rows=%v", cols, rows)
	}

	// Extra label match
	_, rows, err = cypher.Eval(g, `MATCH (p:Pump) RETURN p.id`, nil)
	if err != nil || len(rows) != 1 || rows[0][0] != "A1" {
		t.Fatalf("extra label: rows=%v err=%v", rows, err)
	}

	// Reverse variable length path
	_, rows, err = cypher.Eval(g, `MATCH (n:Asset {id: $id})<-[:CHILD_OF*1..3]-(m:Asset) RETURN m.id ORDER BY m.id`, map[string]any{"id": "A1"})
	if err != nil || len(rows) != 2 || rows[0][0] != "A2" || rows[1][0] != "A3" {
		t.Fatalf("reverse varlen: rows=%v err=%v", rows, err)
	}

	// Cycle-safe variable length path
	_, rows, err = cypher.Eval(g, `MATCH (n:Asset {id: 'A1'})-[:LOOP*1..10]->(m:Asset) RETURN m.id`, nil)
	if err != nil || len(rows) == 0 {
		t.Fatalf("cycle varlen failed: rows=%v err=%v", rows, err)
	}

	// Scope filter
	_, rows, err = cypher.Eval(g, `MATCH (a:Asset) WHERE (a.scope_id IS NULL OR a.scope_id = $scope) RETURN a.id ORDER BY a.id`, map[string]any{"scope": "s1"})
	if err != nil || len(rows) != 2 || rows[0][0] != "A1" || rows[1][0] != "A2" {
		t.Fatalf("scope filter: rows=%v err=%v", rows, err)
	}

	// IN list + LIMIT + SKIP
	_, rows, err = cypher.Eval(g, `MATCH (a:Asset) WHERE a.id IN $ids RETURN a.id ORDER BY a.id SKIP 1 LIMIT 1`, map[string]any{"ids": []string{"A1", "A2", "A3"}})
	if err != nil || len(rows) != 1 || rows[0][0] != "A2" {
		t.Fatalf("IN/SKIP/LIMIT: rows=%v err=%v", rows, err)
	}
}

func TestEval_PathUnwindLabelsAndAdminShapes(t *testing.T) {
	g := sampleGraph()

	// Admin neighbor query shape (undirected + type/startNode/endNode/labels)
	_, rows, err := cypher.Eval(g, `MATCH (n:Asset {id: $id})-[r]-(m) RETURN m.id AS nbr_id, labels(m) AS nbr_labels, type(r) AS rel, startNode(r).id AS from_id, endNode(r).id AS to_id LIMIT $limit`,
		map[string]any{"id": "A1", "limit": 10})
	if err != nil || len(rows) == 0 {
		t.Fatalf("admin neighbor query: rows=%v err=%v", rows, err)
	}

	// Admin traverse query shape (p = ... WITH relationships(p) AS rels UNWIND rels AS r RETURN DISTINCT ...)
	_, rows, err = cypher.Eval(g, `MATCH p = (n:Asset {id: $id})-[*1..2]-(m) WITH relationships(p) AS rels UNWIND rels AS r RETURN DISTINCT startNode(r).id AS from_id, endNode(r).id AS to_id, type(r) AS rel LIMIT $limit`,
		map[string]any{"id": "A1", "limit": 50})
	if err != nil || len(rows) == 0 {
		t.Fatalf("admin traverse query: rows=%v err=%v", rows, err)
	}
}

func TestEval_RejectsMutating(t *testing.T) {
	g := sampleGraph()
	if _, _, err := cypher.Eval(g, `CREATE (n:Asset {id: 'X'})`, nil); err == nil {
		t.Fatal("expected read-only rejection for CREATE")
	}
	if _, _, err := cypher.Eval(g, `MATCH (n) RETURN n; DELETE n`, nil); err == nil {
		t.Fatal("expected read-only rejection for multi-statement")
	}
}

func TestEval_ReifiedEdgeAndNullCheck(t *testing.T) {
	g := sampleGraph()
	_, rows, err := cypher.Eval(g, `MATCH (:Asset)-[r]->(:Asset) WHERE r.id IS NOT NULL AND (r._entity = $entity OR r._entity IS NULL) RETURN r.id AS id, r.version AS version`, map[string]any{"entity": "link"})
	if err != nil || len(rows) != 1 || rows[0][0] != "R1" || rows[0][1] != int64(2) {
		t.Fatalf("reified edge versions: rows=%v err=%v", rows, err)
	}
}

func TestParity_IdentValidationPlaceholderVersionsAndSelfLoop(t *testing.T) {
	g := cypher.NewGraph()
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeUpsert{Label: "bad-label", ID: "X1", Version: 1},
	}); err == nil {
		t.Fatal("expected invalid label error")
	}
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "P", "bad key": "x"}, Version: 1},
		projection.EdgeUpsert{Rel: "SELF", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A1", Version: 1},
		projection.EdgeUpsert{Rel: "LINKS", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "STUB", Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	// Invalid prop key must be skipped.
	if _, leaked := g.Nodes[0].Props["bad key"]; leaked {
		t.Fatalf("invalid prop key leaked: %+v", g.Nodes[0].Props)
	}
	// Self-loop undirected match must not duplicate the edge.
	_, rows, err := cypher.Eval(g, `MATCH (a:Asset {id: 'A1'})-[r:SELF]-(b:Asset) RETURN r`, nil)
	if err != nil || len(rows) != 1 {
		t.Fatalf("undirected self-loop rows=%d err=%v, want 1", len(rows), err)
	}
	// Placeholder Site node (version 0) must be excluded from AggregateVersions.
	ent := &registry.Entity{Spec: registry.EntitySpec{Name: "site", GraphNode: "Site"}}
	vers := cypher.AggregateVersions(g, nil, ent)
	if len(vers) != 0 {
		t.Fatalf("placeholder v0 node appeared in AggregateVersions: %v", vers)
	}
}

func TestClone_DeepCopiesSlicesAndTombstones(t *testing.T) {
	g := cypher.NewGraph()
	tags := []string{"hot", "critical"}
	anySlice := []any{"a", []string{"nested"}}
	g.Nodes = append(g.Nodes, &cypher.Node{
		ID:           "A1",
		PrimaryLabel: "Asset",
		Version:      1,
		Props: map[string]any{
			"id":     "A1",
			"tags":   tags,
			"nested": anySlice,
		},
	})
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeDelete{Label: "Asset", ID: "A9", Version: 2},
	}); err != nil {
		t.Fatal(err)
	}

	cp := g.Clone()
	// Mutate slices on the clone; original must remain intact.
	cpTags := cp.Nodes[0].Props["tags"].([]string)
	cpTags[0] = "cold"
	if orig := g.Nodes[0].Props["tags"].([]string); orig[0] != "hot" {
		t.Fatalf("original []string mutated through Clone: %v", orig)
	}
	cpAny := cp.Nodes[0].Props["nested"].([]any)
	cpAny[1].([]string)[0] = "changed"
	if orig := g.Nodes[0].Props["nested"].([]any)[1].([]string); orig[0] != "nested" {
		t.Fatalf("original nested slice mutated through Clone: %v", orig)
	}
	// Stale create on original must still be blocked; deleting on clone must not mutate original tombstones.
	if err := cypher.ApplyMutations(cp, []projection.Mutation{
		projection.NodeDelete{Label: "Asset", ID: "A1", Version: 5},
	}); err != nil {
		t.Fatal(err)
	}
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "StillHere"}, Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if len(g.Nodes) != 1 || g.Nodes[0].ID != "A1" {
		t.Fatalf("clone tombstone leaked into original graph: %+v", g.Nodes)
	}
}

func TestEval_GroupedAndNestedAggregationAndOrderByErrors(t *testing.T) {
	g := cypher.NewGraph()
	g.Nodes = append(g.Nodes,
		&cypher.Node{ID: "A1", PrimaryLabel: "Asset", Version: 1, Props: map[string]any{"id": "A1", "site": "S1", "version": int64(1)}},
		&cypher.Node{ID: "A2", PrimaryLabel: "Asset", Version: 3, Props: map[string]any{"id": "A2", "site": "S1", "version": int64(3)}},
		&cypher.Node{ID: "A3", PrimaryLabel: "Asset", Version: 2, Props: map[string]any{"id": "A3", "site": "S2", "version": int64(2)}},
	)

	// Grouped WITH aggregation: count and nested coalesce(max(...), 0).
	_, rows, err := cypher.Eval(g,
		`MATCH (a:Asset) WITH a.site AS site, count(a) AS cnt, coalesce(max(a.version), 0) AS max_v RETURN site, cnt, max_v ORDER BY site`, nil)
	if err != nil {
		t.Fatalf("grouped agg failed: %v", err)
	}
	if len(rows) != 2 ||
		rows[0][0] != "S1" || rows[0][1] != int64(2) || rows[0][2] != int64(3) ||
		rows[1][0] != "S2" || rows[1][1] != int64(1) || rows[1][2] != int64(2) {
		t.Fatalf("grouped agg rows = %v, want [[S1 2 3] [S2 1 2]]", rows)
	}

	// Empty input with grouping key returns 0 rows (openCypher semantics).
	_, rows, err = cypher.Eval(g,
		`MATCH (a:Missing) WITH a.site AS site, count(a) AS cnt RETURN site, cnt`, nil)
	if err != nil {
		t.Fatalf("empty grouped agg failed: %v", err)
	}
	if len(rows) != 0 {
		t.Fatalf("empty grouped agg returned %v, want 0 rows", rows)
	}

	// Empty input without grouping key (pure global agg) returns 1 row.
	_, rows, err = cypher.Eval(g,
		`MATCH (a:Missing) WITH coalesce(max(a.version), 0) AS max_v RETURN max_v`, nil)
	if err != nil {
		t.Fatalf("empty global agg failed: %v", err)
	}
	if len(rows) != 1 || rows[0][0] != int64(0) {
		t.Fatalf("empty global agg returned %v, want [[0]]", rows)
	}

	// ORDER BY evaluation errors must propagate instead of being swallowed.
	if _, _, err := cypher.Eval(g, `MATCH (a:Asset) RETURN a.id ORDER BY bogusFn(a.id)`, nil); err == nil {
		t.Fatal("expected ORDER BY eval error to propagate")
	}
}

func TestEval_ReifiedEdgeTombstoneDoesNotResurrectGhostEndpoints(t *testing.T) {
	g := cypher.NewGraph()
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Version: 1},
		projection.NodeUpsert{Label: "Asset", ID: "A2", Version: 1},
		projection.NodeDelete{Label: "Asset", ID: "A2", Version: 2},
		projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if len(g.Nodes) != 1 || g.Nodes[0].ID != "A1" {
		t.Fatalf("RelUpsert resurrected tombstoned endpoint: %+v", g.Nodes)
	}
	if len(g.Edges) != 0 {
		t.Fatalf("RelUpsert created edge to tombstoned endpoint: %+v", g.Edges)
	}
}

func TestAdversarialParityFixes(t *testing.T) {
	g := cypher.NewGraph()
	// Empty RelUpsert.ID / RelDelete.ID must be rejected.
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.RelUpsert{ID: "", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
	}); err == nil {
		t.Fatal("expected error for empty RelUpsert.ID")
	}
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.RelDelete{ID: "", Version: 1},
	}); err == nil {
		t.Fatal("expected error for empty RelDelete.ID")
	}

	// NodeUpsert props["version"] must always equal mut.Version.
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "P", "version": int64(999)}, Version: 2},
		projection.NodeUpsert{Label: "Asset", ID: "A2", Props: map[string]any{"name": "Q"}, Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if g.Nodes[0].Props["version"] != int64(2) {
		t.Fatalf("props[version] = %v, want 2", g.Nodes[0].Props["version"])
	}

	// RelUpsert preserves omitted props when type/endpoints unchanged, deletes nil keys.
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"a": "1", "b": "2", "c": "3"}, Version: 1},
		projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"a": "updated", "c": nil}, Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if g.Edges[0].Props["a"] != "updated" || g.Edges[0].Props["b"] != "2" {
		t.Fatalf("RelUpsert dropped omitted prop: %+v", g.Edges[0].Props)
	}
	if _, hasC := g.Edges[0].Props["c"]; hasC {
		t.Fatalf("RelUpsert nil prop should delete key: %+v", g.Edges[0].Props)
	}

	// Narrowed RelDelete (FromLabel set, Entity == "") must not poison unrelated entity sharing ID.
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.RelDelete{ID: "E2", FromLabel: "Asset", Version: 5},
		projection.RelUpsert{ID: "E2", Entity: "org_link", Type: "LINK", FromLabel: "User", FromID: "U1", ToLabel: "Org", ToID: "O1", Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	var foundOrgLink bool
	for _, e := range g.Edges {
		if e.RelID == "E2" && e.Entity == "org_link" {
			foundOrgLink = true
		}
	}
	if !foundOrgLink {
		t.Fatalf("narrowed RelDelete poisoned unrelated entity org_link: %+v", g.Edges)
	}

	// DISTINCT/rowKey must normalize int(1), int64(1), float64(1.0) as equal.
	ng := cypher.NewGraph()
	ng.Nodes = append(ng.Nodes,
		&cypher.Node{ID: "1", PrimaryLabel: "Num", Version: 1, Props: map[string]any{"v": int(1)}},
		&cypher.Node{ID: "2", PrimaryLabel: "Num", Version: 1, Props: map[string]any{"v": int64(1)}},
		&cypher.Node{ID: "3", PrimaryLabel: "Num", Version: 1, Props: map[string]any{"v": float64(1)}},
	)
	_, rows, err := cypher.Eval(ng, `MATCH (n:Num) RETURN DISTINCT n.v`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("DISTINCT mixed numeric types returned %d rows (%v), want 1", len(rows), rows)
	}
}
