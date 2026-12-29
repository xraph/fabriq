package pgsearch

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/domain"
)

var (
	_ query.SearchQuerier   = (*Adapter)(nil)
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
	rows    [][]any
	pingErr error
}

func (f *fakeDB) ExecInTenant(_ context.Context, tenantID, _ string, stmts []statement) error {
	for _, s := range stmts {
		f.execs = append(f.execs, recordedExec{sql: s.sql, args: append([]any{tenantID}, s.args...)})
	}
	return nil
}

func (f *fakeDB) QueryInTenant(_ context.Context, _, _ string, sql string, args []any, scan func(rows [][]any) error) error {
	f.queries = append(f.queries, recordedExec{sql: sql, args: args})
	if scan != nil {
		return scan(f.rows)
	}
	return nil
}

func (f *fakeDB) Ping(_ context.Context) error { return f.pingErr }

func testReg(t *testing.T) *registry.Registry {
	t.Helper()
	reg := registry.New()
	if err := domain.RegisterAll(reg); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}
	return reg
}

func TestSearchSQL_FullTextFilterScopeSortPaginate(t *testing.T) {
	fdb := &fakeDB{
		rows: [][]any{
			{`{"id":"A1","name":"Centrifugal Pump","version":2}`},
		},
	}
	a := newWithDB(fdb, testReg(t))
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	ctx, err := tenant.WithScope(ctx, "plant-a")
	if err != nil {
		t.Fatal(err)
	}

	var hits []map[string]any
	err = a.Search(ctx, query.SearchQuery{
		Entity: "asset",
		Query:  "centrifugal pump",
		Filter: query.Where{
			query.Eq("kind", "pump"),
			query.Gte("version", 2),
			query.Or(query.ILike("name", "%pump%"), query.IsNull("name")),
		},
		Sort:   "version DESC",
		Limit:  10,
		Offset: 5,
	}, &hits)
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if len(hits) != 1 || hits[0]["id"] != "A1" {
		t.Fatalf("hits = %v, want [A1]", hits)
	}
	if len(fdb.queries) != 1 {
		t.Fatalf("queries = %d, want 1", len(fdb.queries))
	}
	sql := fdb.queries[0].sql
	for _, want := range []string{
		"fabriq_pg_search_docs",
		"websearch_to_tsquery",
		"ts_rank_cd",
		"search_vec @@",
		"scope_id IS NULL OR scope_id =",
		"ORDER BY version DESC",
		"LIMIT",
		"OFFSET",
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("SQL missing %q:\n%s", want, sql)
		}
	}
}

func TestSearchSQL_RejectsInvalidInputs(t *testing.T) {
	fdb := &fakeDB{}
	a := newWithDB(fdb, testReg(t))

	var hits []map[string]any
	if err := a.Search(context.Background(), query.SearchQuery{Entity: "asset"}, &hits); err == nil {
		t.Fatal("missing tenant must error")
	}
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	if err := a.Search(ctx, query.SearchQuery{Entity: "unknown"}, &hits); err == nil {
		t.Fatal("unknown entity must error")
	}
	var badDest []string
	if err := a.Search(ctx, query.SearchQuery{Entity: "asset"}, &badDest); err == nil {
		t.Fatal("wrong dest type must error")
	}
	if err := a.Search(ctx, query.SearchQuery{Entity: "asset", Filter: query.Where{query.Eq("not_indexed", "x")}}, &hits); err == nil {
		t.Fatal("unindexed filter column must error")
	}
}

func TestJSONBFilterOperators(t *testing.T) {
	cases := []struct {
		name string
		cond query.Cond
		want string
	}{
		{"eq_str", query.Eq("kind", "pump"), "doc->>$"},
		{"eq_num", query.Eq("version", 3), "version = $"},
		{"ne", query.Ne("kind", "valve"), "doc->>$"},
		{"gt_num", query.Gt("version", 1), "version > $"},
		{"gte_doc", query.Gte("name", "a"), "doc->>$"},
		{"lt_doc_num", query.Lt("rating", 10), "jsonb_typeof"},
		{"lte_doc_num", query.Lte("rating", 20), "jsonb_typeof"},
		{"in", query.In("kind", []string{"pump", "valve"}), "ANY($"},
		{"notin", query.NotIn("kind", []string{"valve"}), "NOT ("},
		{"like", query.Like("name", "P%"), "LIKE $"},
		{"ilike", query.ILike("name", "%p%"), "ILIKE $"},
		{"isnull", query.IsNull("name"), "IS NULL"},
		{"isnotnull", query.IsNotNull("name"), "IS NOT NULL"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			argN := 1
			frag, _, err := condJSONBSQL(tc.cond, &argN)
			if err != nil {
				t.Fatalf("condJSONBSQL: %v", err)
			}
			if !strings.Contains(frag, tc.want) {
				t.Fatalf("frag = %q, want substring %q", frag, tc.want)
			}
		})
	}
}

func TestApplyMutations_DocIndexAndDocDeindex(t *testing.T) {
	fdb := &fakeDB{}
	a := newWithDB(fdb, testReg(t))
	ctx := tenant.MustWithTenant(context.Background(), "acme")

	err := a.ApplyMutations(ctx, "", []projection.Mutation{
		projection.DocIndex{
			Index:   "assets",
			ID:      "A1",
			Version: 3,
			Doc: map[string]any{
				"id":       "A1",
				"name":     "Centrifugal Pump",
				"kind":     "pump",
				"scope_id": "plant-a",
				"version":  int64(3),
			},
		},
		projection.DocDeindex{
			Index:   "assets",
			ID:      "A2",
			Version: 4,
		},
	})
	if err != nil {
		t.Fatalf("ApplyMutations: %v", err)
	}
	if len(fdb.execs) != 2 {
		t.Fatalf("execs = %d, want 2", len(fdb.execs))
	}
	if !strings.Contains(fdb.execs[0].sql, "to_tsvector") || !strings.Contains(fdb.execs[0].sql, "WHERE fabriq_pg_search_docs.version <= EXCLUDED.version") {
		t.Fatalf("DocIndex SQL missing tsvector or version gate:\n%s", fdb.execs[0].sql)
	}
	if !strings.Contains(fdb.execs[1].sql, "DELETE FROM fabriq_pg_search_docs") || !strings.Contains(fdb.execs[1].sql, "version <=") {
		t.Fatalf("DocDeindex SQL missing delete or version gate:\n%s", fdb.execs[1].sql)
	}
}

func TestApplyMutations_RejectsNonSearchMutation(t *testing.T) {
	a := newWithDB(&fakeDB{}, testReg(t))
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	if err := a.ApplyMutations(ctx, "", []projection.Mutation{projection.NodeUpsert{Label: "Asset", ID: "A1"}}); err == nil {
		t.Fatal("expected error for non-search mutation")
	}
}

func TestAggregateVersionsDropFlipPingClose(t *testing.T) {
	fdb := &fakeDB{
		rows: [][]any{
			{"A1", int64(2)},
			{"A2", int64(5)},
		},
	}
	reg := testReg(t)
	a := newWithDB(fdb, reg)
	ent, _ := reg.Get("asset")

	vers, err := a.AggregateVersions(context.Background(), "acme", ent)
	if err != nil {
		t.Fatalf("AggregateVersions: %v", err)
	}
	if vers["A1"] != 2 || vers["A2"] != 5 {
		t.Fatalf("vers = %v", vers)
	}
	if err := a.FlipAliases(context.Background(), "acme", 1, 2); err != nil {
		t.Fatalf("FlipAliases: %v", err)
	}
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	if err := a.DropTarget(ctx, "fabriq_acme_assets_v1"); err != nil {
		t.Fatalf("DropTarget: %v", err)
	}
	if err := a.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	fdb.pingErr = errors.New("down")
	if err := a.Ping(ctx); err == nil {
		t.Fatal("expected Ping error")
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestDropTarget_VersionTagUsesExactPerEntityIndex(t *testing.T) {
	fdb := &fakeDB{}
	reg := testReg(t)
	a := newWithDB(fdb, reg)
	ctx := tenant.MustWithTenant(context.Background(), "acme")

	if err := a.DropTarget(ctx, "v1"); err != nil {
		t.Fatalf("DropTarget: %v", err)
	}
	if len(fdb.execs) == 0 {
		t.Fatal("expected exact DELETE statements per searchable entity")
	}
	for _, ex := range fdb.execs {
		if strings.Contains(ex.sql, "LIKE") {
			t.Fatalf("DropTarget must not use LIKE wildcard matching:\n%s", ex.sql)
		}
		if !strings.Contains(ex.sql, "target_index = $2") {
			t.Fatalf("DropTarget SQL must match exact target_index:\n%s", ex.sql)
		}
	}
	// Verify concrete index name also works cleanly without LIKE.
	fdb.execs = nil
	if err := a.DropTarget(ctx, "fabriq_acme_assets_v1"); err != nil {
		t.Fatalf("DropTarget concrete: %v", err)
	}
	if len(fdb.execs) != 1 || strings.Contains(fdb.execs[0].sql, "LIKE") {
		t.Fatalf("unexpected concrete DropTarget execs: %+v", fdb.execs)
	}
}

func TestApplyMutations_NilDocMarshalsEmptyObject(t *testing.T) {
	fdb := &fakeDB{}
	a := newWithDB(fdb, testReg(t))
	ctx := tenant.MustWithTenant(context.Background(), "acme")

	err := a.ApplyMutations(ctx, "", []projection.Mutation{
		projection.DocIndex{Index: "assets", ID: "A9", Version: 1, Doc: nil},
	})
	if err != nil {
		t.Fatalf("ApplyMutations: %v", err)
	}
	if len(fdb.execs) != 1 {
		t.Fatalf("execs = %d, want 1", len(fdb.execs))
	}
	// fakeDB prepends tenantID, so args are: tenantID, tenantID, targetIndex, docID, version, scopeID, rawJSON, regConfig, text.
	raw, ok := fdb.execs[0].args[6].(string)
	if !ok || raw != "{}" {
		t.Fatalf("nil Doc marshaled as %#v, want \"{}\"", fdb.execs[0].args[6])
	}
}
