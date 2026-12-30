package pggraph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xraph/fabriq/adapters/graphtest"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/domain"
)

var (
	_ query.GraphQuerier    = (*Adapter)(nil)
	_ projection.Sink       = (*Adapter)(nil)
	_ projection.TargetSink = (*Adapter)(nil)
)

type recordedExec struct {
	sql  string
	args []any
}

type fakeDB struct {
	execs   []recordedExec
	queries []recordedExec
	cols    []string
	rows    [][]any
	pingErr error
}

func (f *fakeDB) ExecInTenant(_ context.Context, tenantID, _ string, stmts []statement) error {
	for _, s := range stmts {
		f.execs = append(f.execs, recordedExec{sql: s.sql, args: append([]any{tenantID}, s.args...)})
	}
	return nil
}

func (f *fakeDB) QueryInTenant(_ context.Context, _, _ string, sql string, args []any, scan func(cols []string, rows [][]any) error) error {
	f.queries = append(f.queries, recordedExec{sql: sql, args: args})
	if scan != nil {
		return scan(f.cols, f.rows)
	}
	return nil
}

func (f *fakeDB) Ping(_ context.Context) error { return f.pingErr }

type fakeRel struct {
	query.RelationalQuerier
	gotEntity string
	gotIDs    []string
}

func (r *fakeRel) GetMany(_ context.Context, entity string, ids []string, into any) error {
	r.gotEntity = entity
	r.gotIDs = append([]string(nil), ids...)
	dest, ok := into.(*[]*domain.Asset)
	if !ok {
		return errors.New("unexpected into type")
	}
	for _, id := range ids {
		*dest = append(*dest, &domain.Asset{ID: id, Name: "Asset " + id})
	}
	return nil
}

func testReg(t *testing.T) *registry.Registry {
	t.Helper()
	reg := registry.New()
	if err := domain.RegisterAll(reg); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}
	return reg
}

func TestTranslateCypher_AllGraphtestCases(t *testing.T) {
	for _, tc := range graphtest.Cases() {
		t.Run(tc.Name, func(t *testing.T) {
			params := tc.Params
			if strings.Contains(tc.Cypher, "$scope") && params["scope"] == nil {
				params = map[string]any{"scope": "plant-1"}
			}
			sql, args, err := translateCypher("acme", "tenant_acme", tc.Cypher, params)
			if err != nil {
				t.Fatalf("translateCypher(%q) failed: %v", tc.Cypher, err)
			}
			if !strings.Contains(sql, "fabriq_pg_graph_nodes") {
				t.Fatalf("SQL missing nodes table:\n%s", sql)
			}
			if len(args) < 2 {
				t.Fatalf("expected tenant and graph args, got %v", args)
			}
			if strings.Contains(tc.Cypher, "*1..3") && !strings.Contains(sql, "WITH RECURSIVE") {
				t.Fatalf("variable length path must compile to WITH RECURSIVE:\n%s", sql)
			}
			if strings.Contains(tc.Cypher, "ORDER BY") && !strings.Contains(sql, "ORDER BY") {
				t.Fatalf("SQL missing ORDER BY:\n%s", sql)
			}
			if strings.Contains(tc.Cypher, ":Pump") && !strings.Contains(sql, "extra_labels") {
				t.Fatalf("label match must check extra_labels:\n%s", sql)
			}
		})
	}
}

func TestTranslateCypher_RepoAndReconcileShapes(t *testing.T) {
	cases := []struct {
		name   string
		cypher string
		params map[string]any
		wants  []string
	}{
		{
			name:   "repo_out_scoped",
			cypher: `MATCH (n:Asset {id: $id})-[:CHILD_OF]->(m:Asset) WHERE (m.scope_id IS NULL OR m.scope_id = $scope) RETURN m.id ORDER BY m.id`,
			params: map[string]any{"id": "A1", "scope": "plant-1"},
			wants:  []string{"fabriq_pg_graph_edges", "scope_id IS NULL", "ORDER BY"},
		},
		{
			name:   "repo_reachable_recursive",
			cypher: `MATCH (n:Asset {id: $id})-[:CHILD_OF*1..5]->(m:Asset) RETURN m.id ORDER BY m.id`,
			params: map[string]any{"id": "A1"},
			wants:  []string{"WITH RECURSIVE", "ANY(walk.path)", "walk.depth <"},
		},
		{
			name:   "reconcile_versions",
			cypher: `MATCH (n:Asset) RETURN n.id AS id, n.version AS version`,
			params: nil,
			wants:  []string{`AS "id"`, `AS "version"`},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sql, _, err := translateCypher("acme", "tenant_acme", tc.cypher, tc.params)
			if err != nil {
				t.Fatalf("translateCypher: %v", err)
			}
			for _, w := range tc.wants {
				if !strings.Contains(sql, w) {
					t.Errorf("SQL missing %q:\n%s", w, sql)
				}
			}
		})
	}
}

func TestTranslateCypher_RejectsUnsafeOrUnsupported(t *testing.T) {
	bad := []string{
		"DELETE (n:Asset)",
		"MATCH (n:Asset;DROP TABLE x) RETURN n.id",
		"MATCH (n:Asset) RETURN n.id; DROP TABLE x",
	}
	for _, cy := range bad {
		if _, _, err := translateCypher("acme", "tenant_acme", cy, nil); err == nil {
			t.Errorf("expected error for %q", cy)
		}
	}
}

func TestStatementsFor_AllSixMutations(t *testing.T) {
	muts := []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Pump"}, ID: "A1", Props: map[string]any{"name": "Pump", "scope_id": "s1"}, Version: 2},
		projection.EdgeUpsert{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S1", Version: 2},
		projection.EdgeDelete{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", Version: 3},
		projection.RelUpsert{ID: "E1", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"score": "0.9"}, Version: 1},
		projection.RelDelete{ID: "E1", Version: 2},
		projection.NodeDelete{Label: "Asset", ID: "A1"},
	}
	for _, m := range muts {
		stmts, err := statementsFor("acme", "tenant_acme", m)
		if err != nil {
			t.Fatalf("statementsFor(%T): %v", m, err)
		}
		if len(stmts) == 0 {
			t.Fatalf("statementsFor(%T) produced no SQL statements", m)
		}
	}
	if _, err := statementsFor("acme", "tenant_acme", projection.DocIndex{}); err == nil {
		t.Fatal("expected error for non-graph mutation")
	}
	if _, err := statementsFor("acme", "tenant_acme", projection.NodeUpsert{Label: "bad-label", ID: "A1"}); err == nil {
		t.Fatal("expected error for invalid label")
	}
}

func TestQueryAndTraverseAndHydrate(t *testing.T) {
	fdb := &fakeDB{
		cols: []string{"a.id"},
		rows: [][]any{{"A1"}, {"A2"}},
	}
	rel := &fakeRel{}
	a := newWithDB(fdb, testReg(t), rel)

	ctx := tenant.MustWithTenant(context.Background(), "acme")
	ctx, err := tenant.WithScope(ctx, "plant-1")
	if err != nil {
		t.Fatal(err)
	}

	var assets []*domain.Asset
	err = a.TraverseAndHydrate(ctx, `MATCH (a:Asset)-[:LOCATED_AT]->(s:Site {id: $site}) WHERE (a.scope_id IS NULL OR a.scope_id = $scope) RETURN a.id ORDER BY a.id`,
		map[string]any{"site": "S1"}, &assets)
	if err != nil {
		t.Fatalf("TraverseAndHydrate: %v", err)
	}
	if rel.gotEntity != "asset" || len(assets) != 2 || assets[0].ID != "A1" || assets[1].ID != "A2" {
		t.Fatalf("unexpected hydrated result: entity=%q assets=%+v", rel.gotEntity, assets)
	}
}

func TestAggregateVersionsDropPingClose(t *testing.T) {
	fdb := &fakeDB{
		cols: []string{"id", "version"},
		rows: [][]any{{"A1", int64(3)}, {"A2", float64(4)}},
	}
	reg := testReg(t)
	a := newWithDB(fdb, reg, &fakeRel{})
	ent, _ := reg.Get("asset")

	vers, err := a.AggregateVersions(context.Background(), "acme", ent)
	if err != nil {
		t.Fatalf("AggregateVersions: %v", err)
	}
	if vers["A1"] != 3 || vers["A2"] != 4 {
		t.Fatalf("vers = %v", vers)
	}
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	if err := a.DropTarget(ctx, "tenant_acme_v1"); err != nil {
		t.Fatalf("DropTarget: %v", err)
	}
	if err := a.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	if err := a.PingReadiness(ctx); err != nil {
		t.Fatalf("PingReadiness: %v", err)
	}
	fdb.pingErr = errors.New("down")
	if err := a.Ping(ctx); err == nil {
		t.Fatal("expected Ping error")
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestTranslateCypher_ExactHopDistinctUndirectedUntyped(t *testing.T) {
	t.Run("exact_hop_count", func(t *testing.T) {
		sql, args, err := translateCypher("acme", "tenant_acme",
			`MATCH (a:Asset)-[:CHILD_OF*2]->(b:Asset) RETURN a.id`, nil)
		if err != nil {
			t.Fatalf("translateCypher: %v", err)
		}
		if !strings.Contains(sql, "WITH RECURSIVE") {
			t.Fatalf("expected WITH RECURSIVE:\n%s", sql)
		}
		twos := 0
		for _, arg := range args {
			if n, ok := arg.(int); ok && n == 2 {
				twos++
			}
			if n, ok := arg.(int); ok && n == 16 {
				t.Fatalf("exact hop *2 must not bind maxHops=16; args=%v", args)
			}
		}
		if twos < 2 {
			t.Fatalf("expected both minHops=2 and maxHops=2 in args, got %v", args)
		}
	})

	t.Run("return_distinct", func(t *testing.T) {
		sql, _, err := translateCypher("acme", "tenant_acme",
			`MATCH (n:Asset {id: $id})-[:CHILD_OF]->(m:Asset) RETURN DISTINCT m.id ORDER BY m.id`,
			map[string]any{"id": "A1"})
		if err != nil {
			t.Fatalf("translateCypher: %v", err)
		}
		if !strings.Contains(sql, "SELECT DISTINCT ") {
			t.Fatalf("expected SELECT DISTINCT in SQL:\n%s", sql)
		}
	})

	t.Run("undirected_typed_edge", func(t *testing.T) {
		sql, _, err := translateCypher("acme", "tenant_acme",
			`MATCH (n:Asset {id: $id})-[:SIMILAR]-(m:Asset) RETURN m.id`,
			map[string]any{"id": "A1"})
		if err != nil {
			t.Fatalf("translateCypher: %v", err)
		}
		if !strings.Contains(sql, "OR") || !strings.Contains(sql, "e.from_id = m.node_id") {
			t.Fatalf("expected bidirectional join condition in SQL:\n%s", sql)
		}
	})

	t.Run("undirected_untyped_edge", func(t *testing.T) {
		sql, _, err := translateCypher("acme", "tenant_acme",
			`MATCH (n {id: $id})-[r]-(m) RETURN m.id`,
			map[string]any{"id": "A1"})
		if err != nil {
			t.Fatalf("translateCypher: %v", err)
		}
		if strings.Contains(sql, "e.rel_type =") {
			t.Fatalf("untyped edge must not filter on e.rel_type:\n%s", sql)
		}
		if !strings.Contains(sql, "OR") {
			t.Fatalf("expected bidirectional join condition in SQL:\n%s", sql)
		}
	})

	t.Run("undirected_varlen_edge", func(t *testing.T) {
		sql, _, err := translateCypher("acme", "tenant_acme",
			`MATCH (n {id: $id})-[*1..2]-(m) RETURN m.id`,
			map[string]any{"id": "A1"})
		if err != nil {
			t.Fatalf("translateCypher: %v", err)
		}
		if !strings.Contains(sql, "WITH RECURSIVE") || !strings.Contains(sql, "bi_edges") {
			t.Fatalf("expected bidirectional recursive CTE:\n%s", sql)
		}
	})
}
