package postgres

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/xraph/grove"
	"github.com/xraph/grove/driver"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/schemadiff"
)

type fakeRows struct {
	cols []string
	data [][]any
	idx  int
	err  error
}

func (r *fakeRows) Next() bool {
	if r.idx >= len(r.data) {
		return false
	}
	r.idx++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	row := r.data[r.idx-1]
	for i, d := range dest {
		v := row[i]
		switch target := d.(type) {
		case *string:
			*target = v.(string)
		case *bool:
			*target = v.(bool)
		case *sql.NullString:
			if v == nil {
				*target = sql.NullString{}
			} else {
				*target = sql.NullString{String: v.(string), Valid: true}
			}
		default:
			return errors.New("unsupported scan dest in fakeRows")
		}
	}
	return nil
}

func (r *fakeRows) Columns() ([]string, error) { return r.cols, nil }
func (r *fakeRows) Close() error               { return nil }
func (r *fakeRows) Err() error                 { return r.err }

type fakeSnapshotQuerier struct {
	schemasSeen []string
	respond     func(query string, args ...any) (driver.Rows, error)
}

func (f *fakeSnapshotQuerier) Query(_ context.Context, query string, args ...any) (driver.Rows, error) {
	if len(args) > 0 {
		if s, ok := args[0].(string); ok {
			f.schemasSeen = append(f.schemasSeen, s)
		}
	}
	return f.respond(query, args...)
}

type snapItem struct {
	grove.BaseModel `grove:"table:items"`

	ID       string `grove:"id,pk"`
	TenantID string `grove:"tenant_id,notnull"`
	ScopeID  string `grove:"scope_id"`
	Version  int64  `grove:"version,notnull"`
	Name     string `grove:"name,notnull"`
}

func TestSnapshotSchema_ReadsTablesColumnsIndexesAndRLS(t *testing.T) {
	q := &fakeSnapshotQuerier{
		respond: func(query string, _ ...any) (driver.Rows, error) {
			switch {
			case strings.Contains(query, "FROM pg_class"):
				return &fakeRows{
					cols: []string{"relname", "relrowsecurity", "relforcerowsecurity"},
					data: [][]any{
						{"items", true, true},
					},
				}, nil
			case strings.Contains(query, "FROM information_schema.columns"):
				return &fakeRows{
					cols: []string{"table_name", "column_name", "data_type", "udt_name", "is_nullable", "column_default"},
					data: [][]any{
						{"items", "id", "text", "text", "NO", nil},
						{"items", "tenant_id", "text", "text", "NO", nil},
						{"items", "scope_id", "text", "text", "YES", nil},
						{"items", "version", "bigint", "int8", "NO", nil},
						{"items", "name", "text", "text", "NO", "''::text"},
						{"items", "tags", "ARRAY", "_text", "YES", nil},
						{"items", "embedding", "USER-DEFINED", "vector", "YES", nil},
					},
				}, nil
			case strings.Contains(query, "FROM pg_indexes"):
				return &fakeRows{
					cols: []string{"tablename", "indexname", "indexdef", "indisprimary"},
					data: [][]any{
						{"items", "items_custom_pk", "CREATE UNIQUE INDEX items_custom_pk ON public.items USING btree (id)", true},
						{"items", "items_tenant_idx", "CREATE INDEX items_tenant_idx ON public.items USING btree (tenant_id)", false},
						{"items", "items_name_uniq", "CREATE UNIQUE INDEX items_name_uniq ON public.items USING btree (tenant_id, name) WHERE (scope_id IS NULL)", false},
					},
				}, nil
			case strings.Contains(query, "FROM pg_policies"):
				return &fakeRows{
					cols: []string{"tablename", "policyname", "qual", "with_check"},
					data: [][]any{
						{"items", "tenant_isolation", "(tenant_id = current_setting('app.tenant_id'::text, true))", nil},
					},
				}, nil
			default:
				return nil, errors.New("unexpected query: " + query)
			}
		},
	}

	got, err := snapshotSchema(context.Background(), q, "")
	if err != nil {
		t.Fatalf("snapshotSchema: %v", err)
	}
	for _, s := range q.schemasSeen {
		if s != "public" {
			t.Fatalf("expected default schema 'public', got %q", s)
		}
	}
	if len(got.Tables) != 1 {
		t.Fatalf("got %d tables, want 1", len(got.Tables))
	}
	tbl := got.Tables[0]
	if tbl.Name != "items" || !tbl.RLSEnabled || !tbl.RLSForced || !tbl.HasScope {
		t.Fatalf("unexpected table metadata: %+v", tbl)
	}
	if len(tbl.PrimaryKey) != 1 || tbl.PrimaryKey[0] != "id" {
		t.Fatalf("unexpected primary key: %+v", tbl.PrimaryKey)
	}
	if len(tbl.Columns) != 7 {
		t.Fatalf("got %d columns, want 7", len(tbl.Columns))
	}
	if tbl.Columns[0].Type != "TEXT" || !tbl.Columns[0].IsPK || !tbl.Columns[0].NotNull {
		t.Fatalf("unexpected id column: %+v", tbl.Columns[0])
	}
	if tbl.Columns[3].Type != "BIGINT" || !tbl.Columns[3].NotNull {
		t.Fatalf("unexpected version column: %+v", tbl.Columns[3])
	}
	if tbl.Columns[4].Default != "''" {
		t.Fatalf("unexpected normalized name default: %q", tbl.Columns[4].Default)
	}
	if tbl.Columns[5].Type != "TEXT[]" {
		t.Fatalf("expected ARRAY _text -> TEXT[], got %q", tbl.Columns[5].Type)
	}
	if tbl.Columns[6].Type != "VECTOR" {
		t.Fatalf("expected USER-DEFINED vector -> VECTOR, got %q", tbl.Columns[6].Type)
	}
	if len(tbl.Indexes) != 2 {
		t.Fatalf("expected 2 non-pk indexes, got %+v", tbl.Indexes)
	}
	uniq := tbl.Indexes[0]
	if uniq.Name != "items_name_uniq" || !uniq.Unique || strings.Join(uniq.Columns, ",") != "tenant_id,name" || uniq.Where != "scope_id IS NULL" {
		t.Fatalf("unexpected unique index: %+v", uniq)
	}
	if len(tbl.RLSPolicies) != 1 || tbl.RLSPolicies[0].Name != "tenant_isolation" {
		t.Fatalf("unexpected RLS policies: %+v", tbl.RLSPolicies)
	}

	// Verify compatibility with schemadiff.FromRegistry + Diff.
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "item", Kind: registry.KindAggregate, Model: (*snapItem)(nil)})
	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatalf("FromRegistry: %v", err)
	}
	plan := schemadiff.Diff(desired, got)
	wantChanges := map[string]schemadiff.Safety{
		"drop_column:items:embedding":           schemadiff.SafetyBreaking,
		"drop_column:items:tags":                schemadiff.SafetyBreaking,
		"drop_default:items:name":               schemadiff.SafetyWarning,
		"drop_index:items:items_name_uniq":      schemadiff.SafetyWarning,
		"add_rls_policy:items:tenant_isolation": schemadiff.SafetyWarning,
	}
	if len(plan.Changes) != len(wantChanges) {
		t.Fatalf("got %d changes (%+v), want %d", len(plan.Changes), plan.Changes, len(wantChanges))
	}
	for _, c := range plan.Changes {
		target := c.Column
		if target == "" {
			target = c.Index
		}
		if target == "" {
			target = c.Policy
		}
		key := string(c.Kind) + ":" + c.Table + ":" + target
		wantSafety, ok := wantChanges[key]
		if !ok || c.Safety != wantSafety {
			t.Errorf("unexpected change %q (safety %s): %+v", key, c.Safety, c)
		}
		if c.Kind == schemadiff.ChangeAddRLSPolicy && (c.NewPolicy == nil || !strings.Contains(c.NewPolicy.Using, "app.scope_id")) {
			t.Errorf("expected scope-aware policy upgrade, got %+v", c.NewPolicy)
		}
	}
}

func TestSnapshotSchema_RejectsInvalidSchemaName(t *testing.T) {
	a := &Adapter{}
	if _, err := a.SnapshotSchema(context.Background(), "public; DROP TABLE items--"); err == nil {
		t.Fatal("expected invalid schema name error")
	}
}

func TestSnapshotSchema_PropagatesQueryAndRowsErrors(t *testing.T) {
	qErr := errors.New("boom")
	q := &fakeSnapshotQuerier{
		respond: func(string, ...any) (driver.Rows, error) { return nil, qErr },
	}
	if _, err := snapshotSchema(context.Background(), q, "public"); !errors.Is(err, qErr) {
		t.Fatalf("expected query error %v, got %v", qErr, err)
	}

	rErr := errors.New("rows fail")
	q2 := &fakeSnapshotQuerier{
		respond: func(query string, _ ...any) (driver.Rows, error) {
			if strings.Contains(query, "FROM pg_class") {
				return &fakeRows{err: rErr}, nil
			}
			return &fakeRows{}, nil
		},
	}
	if _, err := snapshotSchema(context.Background(), q2, "public"); !errors.Is(err, rErr) {
		t.Fatalf("expected rows.Err %v, got %v", rErr, err)
	}
}

func TestParseIndexDef(t *testing.T) {
	tests := []struct {
		def       string
		wantUniq  bool
		wantCols  string
		wantWhere string
	}{
		{
			def:      "CREATE INDEX items_tenant_idx ON public.items USING btree (tenant_id)",
			wantUniq: false, wantCols: "tenant_id",
		},
		{
			def:       "CREATE UNIQUE INDEX fs_nodes_sibling_uniq ON public.fs_nodes USING btree (tenant_id, parent_id, name) WHERE (deleted_at IS NULL)",
			wantUniq:  true,
			wantCols:  "tenant_id,parent_id,name",
			wantWhere: "(deleted_at IS NULL)",
		},
		{
			def:      `CREATE INDEX items_path_idx ON public.items USING btree (tenant_id, "path" text_pattern_ops)`,
			wantUniq: false, wantCols: "tenant_id,path",
		},
	}
	for _, tc := range tests {
		uniq, cols, where := parseIndexDef(tc.def)
		if uniq != tc.wantUniq || strings.Join(cols, ",") != tc.wantCols || where != tc.wantWhere {
			t.Errorf("parseIndexDef(%q) = (%v, %v, %q), want (%v, %s, %q)",
				tc.def, uniq, cols, where, tc.wantUniq, tc.wantCols, tc.wantWhere)
		}
	}
}
