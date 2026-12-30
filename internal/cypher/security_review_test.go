package cypher_test

import (
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/internal/cypher"
)

func TestEval_SecurityAndDoSRegressions(t *testing.T) {
	// Nil graph must not panic.
	if _, _, err := cypher.Eval(nil, `MATCH (n) RETURN n.id`, nil); err != nil {
		t.Fatalf("nil graph returned error: %v", err)
	}

	// Unbounded UNWIND cartesian product must fail with limit error, not OOM.
	unwind := strings.Repeat("UNWIND [1,2,3,4,5,6,7,8,9,10] AS x ", 6) + "RETURN x"
	if _, _, err := cypher.Eval(cypher.NewGraph(), unwind, nil); err == nil {
		t.Fatal("expected expansion limit error for unbounded UNWIND")
	}

	// Deep recursion must fail cleanly, not stack-overflow.
	deep := "MATCH (n) WHERE " + strings.Repeat("(", 200) + "true" + strings.Repeat(")", 200) + " RETURN n.id"
	if _, _, err := cypher.Eval(cypher.NewGraph(), deep, nil); err == nil {
		t.Fatal("expected parser depth error for deeply nested parens")
	}

	// Negative or overflowing LIMIT/SKIP must error rather than return all rows.
	g := sampleGraph()
	if _, _, err := cypher.Eval(g, `MATCH (a:Asset) RETURN a.id LIMIT -1`, nil); err == nil {
		t.Fatal("expected error for negative LIMIT")
	}
	if _, _, err := cypher.Eval(g, `MATCH (a:Asset) RETURN a.id SKIP -1`, nil); err == nil {
		t.Fatal("expected error for negative SKIP")
	}
	if _, _, err := cypher.Eval(g, `MATCH (a:Asset) RETURN a.id LIMIT 1e20`, nil); err == nil {
		t.Fatal("expected error for float LIMIT 1e20")
	}

	// Large int64 precision equality must not collapse via float64.
	g2 := cypher.NewGraph()
	g2.Nodes = append(g2.Nodes, &cypher.Node{ID: "A", PrimaryLabel: "Asset", Props: map[string]any{"big": int64(9007199254740993)}})
	_, rows, err := cypher.Eval(g2, `MATCH (a:Asset) WHERE a.big = 9007199254740992 RETURN a.id`, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("int64 precision collapsed via float64: rows=%v", rows)
	}
}

func TestMutate_EdgeKeyCollisionAndStaleEdgePrune(t *testing.T) {
	g := cypher.NewGraph()
	if err := cypher.ApplyMutations(g, []projection.Mutation{
		projection.NodeUpsert{Label: "A", ID: "1:R:B", Version: 1},
		projection.NodeUpsert{Label: "A", ID: "1", Version: 1},
		projection.EdgeUpsert{Rel: "R", FromLabel: "A", FromID: "1:R:B", ToLabel: "B", ToID: "2", Version: 1},
		projection.EdgeUpsert{Rel: "R", FromLabel: "A", FromID: "1", ToLabel: "B", ToID: "R:B:2", Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if len(g.Edges) != 2 {
		t.Fatalf("edge key collision dropped an edge: got %d edges (%+v)", len(g.Edges), g.Edges)
	}

	// EdgeUpsert v2 followed by stale EdgeUpsert v1 (same from.version=1) must not downgrade or prune v2.
	g2 := cypher.NewGraph()
	if err := cypher.ApplyMutations(g2, []projection.Mutation{
		projection.NodeUpsert{Label: "A", ID: "A1", Version: 1},
		projection.EdgeUpsert{Rel: "LOC", FromLabel: "A", FromID: "A1", ToLabel: "S", ToID: "S2", Version: 2},
		projection.EdgeUpsert{Rel: "LOC", FromLabel: "A", FromID: "A1", ToLabel: "S", ToID: "S1", Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if len(g2.Edges) != 1 || g2.Edges[0].ToID != "S2" || g2.Edges[0].Version != 2 {
		t.Fatalf("stale EdgeUpsert overwrote v2 edge: %+v", g2.Edges)
	}
}
