package schemadiff_test

import (
	"bytes"
	"go/format"
	"go/parser"
	"go/token"
	"strings"
	"testing"
	"time"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/schemadiff"
)

type widgetModel struct {
	grove.BaseModel `grove:"table:widgets"`

	ID        string         `grove:"id,pk"`
	TenantID  string         `grove:"tenant_id,notnull"`
	ScopeID   string         `grove:"scope_id"`
	Version   int64          `grove:"version,notnull"`
	Name      string         `grove:"name,notnull,index:widgets_name_idx"`
	SKU       string         `grove:"sku,notnull,unique"`
	Price     float64        `grove:"price,default:0"`
	Active    bool           `grove:"active,notnull,default:true"`
	Meta      map[string]any `grove:"meta"`
	DeletedAt *time.Time     `grove:"deleted_at"`
	GroupA    string         `grove:"group_a,composite_idx:widgets_ab_idx"`
	GroupB    string         `grove:"group_b,composite_idx:widgets_ab_idx"`
}

func testRegistry(t *testing.T, opts ...registry.Option) *registry.Registry {
	t.Helper()
	reg := registry.New(opts...)
	reg.MustRegister(registry.EntitySpec{
		Name:  "widget",
		Kind:  registry.KindAggregate,
		Model: (*widgetModel)(nil),
	})
	reg.MustRegister(registry.EntitySpec{
		Name: "order",
		Kind: registry.KindAggregate,
		Schema: &registry.DynamicSchema{
			Table: "ds_orders",
			Columns: []registry.DynamicColumn{
				{Name: "code", Type: registry.ColText, NotNull: true},
				{Name: "qty", Type: registry.ColInt, NotNull: true, Default: "1"},
				{Name: "amount", Type: registry.ColFloat},
				{Name: "paid", Type: registry.ColBool, NotNull: true, Default: "false"},
				{Name: "placed_at", Type: registry.ColTime},
				{Name: "payload", Type: registry.ColJSON},
			},
			Indexes: []registry.DynamicIndex{
				{Name: "ds_orders_code_uniq", Columns: []string{"tenant_id", "code"}, Unique: true},
			},
		},
	})
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate registry: %v", err)
	}
	return reg
}

func findTable(t *testing.T, tables []schemadiff.Table, name string) schemadiff.Table {
	t.Helper()
	for _, tbl := range tables {
		if tbl.Name == name {
			return tbl
		}
	}
	t.Fatalf("table %q not found in %+v", name, tables)
	return schemadiff.Table{}
}

func findCol(t *testing.T, cols []schemadiff.Column, name string) schemadiff.Column {
	t.Helper()
	for _, c := range cols {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("column %q not found in %+v", name, cols)
	return schemadiff.Column{}
}

func findIndex(t *testing.T, idxs []schemadiff.Index, name string) schemadiff.Index {
	t.Helper()
	for _, idx := range idxs {
		if idx.Name == name {
			return idx
		}
	}
	t.Fatalf("index %q not found in %+v", name, idxs)
	return schemadiff.Index{}
}

func TestFromRegistry_NilRejected(t *testing.T) {
	if _, err := schemadiff.FromRegistry(nil); err == nil {
		t.Fatal("expected error for nil registry")
	}
}

func TestFromRegistry_StaticAndDynamicEntities(t *testing.T) {
	reg := testRegistry(t)

	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatalf("FromRegistry: %v", err)
	}
	if len(desired.Tables) != 2 {
		t.Fatalf("got %d tables, want 2", len(desired.Tables))
	}

	// Tables must be sorted alphabetically: ds_orders, widgets.
	if desired.Tables[0].Name != "ds_orders" || desired.Tables[1].Name != "widgets" {
		t.Fatalf("unexpected table order: %s, %s", desired.Tables[0].Name, desired.Tables[1].Name)
	}

	widgets := findTable(t, desired.Tables, "widgets")
	if !widgets.RLSEnabled || !widgets.RLSForced {
		t.Fatalf("widgets must enable and force RLS: %+v", widgets)
	}
	if !widgets.HasScope {
		t.Fatal("widgets declares scope_id, expected HasScope=true")
	}
	if len(widgets.RLSPolicies) != 1 || widgets.RLSPolicies[0].Name != "tenant_isolation" {
		t.Fatalf("widgets policies = %+v", widgets.RLSPolicies)
	}
	if !strings.Contains(widgets.RLSPolicies[0].Using, "app.scope_id") {
		t.Fatalf("scope-aware table policy must check app.scope_id, got %q", widgets.RLSPolicies[0].Using)
	}

	idCol := findCol(t, widgets.Columns, "id")
	if idCol.Type != "TEXT" || !idCol.IsPK || !idCol.NotNull {
		t.Fatalf("unexpected id col: %+v", idCol)
	}
	if ver := findCol(t, widgets.Columns, "version"); ver.Type != "BIGINT" || !ver.NotNull {
		t.Fatalf("unexpected version col: %+v", ver)
	}
	if price := findCol(t, widgets.Columns, "price"); price.Type != "DOUBLE PRECISION" || price.Default != "0" {
		t.Fatalf("unexpected price col: %+v", price)
	}
	if active := findCol(t, widgets.Columns, "active"); active.Type != "BOOLEAN" || !active.NotNull || active.Default != "true" {
		t.Fatalf("unexpected active col: %+v", active)
	}
	if meta := findCol(t, widgets.Columns, "meta"); meta.Type != "JSONB" {
		t.Fatalf("unexpected meta col: %+v", meta)
	}
	if del := findCol(t, widgets.Columns, "deleted_at"); del.Type != "TIMESTAMPTZ" || del.NotNull {
		t.Fatalf("unexpected deleted_at col: %+v", del)
	}

	tenantIdx := findIndex(t, widgets.Indexes, "widgets_tenant_idx")
	if len(tenantIdx.Columns) != 1 || tenantIdx.Columns[0] != "tenant_id" {
		t.Fatalf("unexpected tenant idx: %+v", tenantIdx)
	}
	nameIdx := findIndex(t, widgets.Indexes, "widgets_name_idx")
	if len(nameIdx.Columns) != 1 || nameIdx.Columns[0] != "name" {
		t.Fatalf("unexpected name idx: %+v", nameIdx)
	}
	skuIdx := findIndex(t, widgets.Indexes, "widgets_sku_uniq")
	if !skuIdx.Unique || len(skuIdx.Columns) != 1 || skuIdx.Columns[0] != "sku" {
		t.Fatalf("unexpected sku unique idx: %+v", skuIdx)
	}

	orders := findTable(t, desired.Tables, "ds_orders")
	if orders.HasScope {
		t.Fatal("ds_orders has no scope_id, expected HasScope=false")
	}
	if strings.Contains(orders.RLSPolicies[0].Using, "app.scope_id") {
		t.Fatalf("non-scoped table policy must not mention app.scope_id: %q", orders.RLSPolicies[0].Using)
	}
	if qty := findCol(t, orders.Columns, "qty"); qty.Type != "BIGINT" || !qty.NotNull || qty.Default != "1" {
		t.Fatalf("unexpected qty col: %+v", qty)
	}
	if placed := findCol(t, orders.Columns, "placed_at"); placed.Type != "TIMESTAMPTZ" || placed.NotNull {
		t.Fatalf("unexpected placed_at col: %+v", placed)
	}
	codeIdx := findIndex(t, orders.Indexes, "ds_orders_code_uniq")
	if !codeIdx.Unique || strings.Join(codeIdx.Columns, ",") != "tenant_id,code" {
		t.Fatalf("unexpected code unique idx: %+v", codeIdx)
	}
}

func TestFromRegistry_RespectsTablePrefix(t *testing.T) {
	reg := testRegistry(t, registry.WithTablePrefix("acme_"))
	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatalf("FromRegistry: %v", err)
	}
	tbl := findTable(t, desired.Tables, "acme_widgets")
	findIndex(t, tbl.Indexes, "acme_widgets_tenant_idx")
	// Dynamic ds_ tables are never re-prefixed.
	findTable(t, desired.Tables, "ds_orders")
}

func TestNormalizeType(t *testing.T) {
	cases := map[string]string{
		"text":                        "TEXT",
		"int8":                        "BIGINT",
		"bigint":                      "BIGINT",
		"int4":                        "INTEGER",
		"integer":                     "INTEGER",
		"int":                         "INTEGER",
		"float8":                      "DOUBLE PRECISION",
		"double precision":            "DOUBLE PRECISION",
		"float4":                      "REAL",
		"bool":                        "BOOLEAN",
		"boolean":                     "BOOLEAN",
		"timestamptz":                 "TIMESTAMPTZ",
		"timestamp with time zone":    "TIMESTAMPTZ",
		"timestamp without time zone": "TIMESTAMP",
		"jsonb":                       "JSONB",
		"character varying":           "VARCHAR",
	}
	for in, want := range cases {
		if got := schemadiff.NormalizeType(in); got != want {
			t.Errorf("NormalizeType(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestDiff_AndSafetyClassification(t *testing.T) {
	desired := schemadiff.DesiredSchema{
		Tables: []schemadiff.Table{
			{
				Name:       "new_tbl",
				RLSEnabled: true,
				RLSForced:  true,
				Columns: []schemadiff.Column{
					{Name: "id", Type: "TEXT", IsPK: true, NotNull: true},
					{Name: "tenant_id", Type: "TEXT", NotNull: true},
					{Name: "version", Type: "BIGINT", NotNull: true},
				},
				Indexes: []schemadiff.Index{
					{Name: "new_tbl_tenant_idx", Columns: []string{"tenant_id"}},
				},
				RLSPolicies: []schemadiff.Policy{{Name: "tenant_isolation"}},
			},
			{
				Name:       "items",
				RLSEnabled: true,
				RLSForced:  true,
				Columns: []schemadiff.Column{
					{Name: "id", Type: "TEXT", IsPK: true, NotNull: true},
					{Name: "tenant_id", Type: "TEXT", NotNull: true},
					{Name: "version", Type: "BIGINT", NotNull: true},
					{Name: "note", Type: "TEXT", NotNull: false},
					{Name: "required_no_default", Type: "TEXT", NotNull: true},
					{Name: "required_with_default", Type: "TEXT", NotNull: true, Default: "''"},
					{Name: "qty", Type: "BIGINT", NotNull: true},
					{Name: "label", Type: "TEXT", NotNull: true},
					{Name: "opt", Type: "TEXT", NotNull: false},
					{Name: "status", Type: "TEXT", NotNull: false, Default: "'open'"},
				},
				Indexes: []schemadiff.Index{
					{Name: "items_tenant_idx", Columns: []string{"tenant_id"}},
					{Name: "items_label_idx", Columns: []string{"label"}},
				},
				RLSPolicies: []schemadiff.Policy{{Name: "tenant_isolation"}},
			},
		},
	}

	actual := schemadiff.ActualSchema{
		Tables: []schemadiff.Table{
			{
				Name:       "old_tbl",
				RLSEnabled: true,
				RLSForced:  true,
				Columns:    []schemadiff.Column{{Name: "id", Type: "TEXT", IsPK: true, NotNull: true}},
			},
			{
				Name:       "items",
				RLSEnabled: false,
				RLSForced:  false,
				Columns: []schemadiff.Column{
					{Name: "id", Type: "TEXT", IsPK: true, NotNull: true},
					{Name: "tenant_id", Type: "TEXT", NotNull: true},
					{Name: "version", Type: "int8", NotNull: true},
					{Name: "legacy_col", Type: "TEXT"},
					{Name: "qty", Type: "integer", NotNull: true},
					{Name: "label", Type: "TEXT", NotNull: false},
					{Name: "opt", Type: "TEXT", NotNull: true},
					{Name: "status", Type: "TEXT", NotNull: false},
				},
				Indexes: []schemadiff.Index{
					{Name: "items_pkey", Columns: []string{"id"}, Unique: true},
					{Name: "items_tenant_idx", Columns: []string{"tenant_id"}},
					{Name: "items_obsolete_idx", Columns: []string{"legacy_col"}},
				},
				RLSPolicies: []schemadiff.Policy{{Name: "legacy_policy"}},
			},
		},
	}

	plan := schemadiff.Diff(desired, actual)
	if plan.Empty() {
		t.Fatal("expected non-empty plan")
	}
	if !plan.HasBreaking() || plan.MaxSafety() != schemadiff.SafetyBreaking {
		t.Fatalf("expected breaking max safety, got %s", plan.MaxSafety())
	}

	want := map[string]struct {
		safety schemadiff.Safety
		phase  schemadiff.Phase
	}{
		"add_table:new_tbl:":                   {schemadiff.SafetySafe, schemadiff.PhaseExpand},
		"drop_table:old_tbl:":                  {schemadiff.SafetyBreaking, schemadiff.PhaseContract},
		"add_column:items:note":                {schemadiff.SafetySafe, schemadiff.PhaseExpand},
		"add_column:items:required_no_default": {schemadiff.SafetyBreaking, schemadiff.PhaseExpand},
		"add_column:items:required_with_default": {
			schemadiff.SafetySafe, schemadiff.PhaseExpand,
		},
		"drop_column:items:legacy_col":        {schemadiff.SafetyBreaking, schemadiff.PhaseContract},
		"alter_column_type:items:qty":         {schemadiff.SafetyBreaking, schemadiff.PhaseMigrate},
		"set_not_null:items:label":            {schemadiff.SafetyWarning, schemadiff.PhaseContract},
		"drop_not_null:items:opt":             {schemadiff.SafetySafe, schemadiff.PhaseExpand},
		"set_default:items:status":            {schemadiff.SafetySafe, schemadiff.PhaseExpand},
		"add_index:items:items_label_idx":     {schemadiff.SafetySafe, schemadiff.PhaseExpand},
		"drop_index:items:items_obsolete_idx": {schemadiff.SafetyWarning, schemadiff.PhaseContract},
		"enable_rls:items:":                   {schemadiff.SafetyWarning, schemadiff.PhaseExpand},
		"force_rls:items:":                    {schemadiff.SafetyWarning, schemadiff.PhaseExpand},
		"add_rls_policy:items:tenant_isolation": {
			schemadiff.SafetyWarning, schemadiff.PhaseExpand,
		},
		"drop_rls_policy:items:legacy_policy": {schemadiff.SafetyBreaking, schemadiff.PhaseContract},
	}

	got := make(map[string]schemadiff.Change, len(plan.Changes))
	for _, c := range plan.Changes {
		target := c.Column
		if target == "" {
			target = c.Index
		}
		if target == "" {
			target = c.Policy
		}
		key := string(c.Kind) + ":" + c.Table + ":" + target
		got[key] = c
	}

	// Ensure normalized equal type (BIGINT vs int8) produced no alter_column_type.
	if _, spurious := got["alter_column_type:items:version"]; spurious {
		t.Fatalf("spurious type diff for version (BIGINT vs int8): %+v", got["alter_column_type:items:version"])
	}
	// Ensure implicit _pkey index produced no drop_index.
	if _, spurious := got["drop_index:items:items_pkey"]; spurious {
		t.Fatalf("spurious drop_index for primary key index items_pkey")
	}

	for key, exp := range want {
		c, ok := got[key]
		if !ok {
			t.Errorf("missing expected change %q (got keys: %v)", key, keys(got))
			continue
		}
		if c.Safety != exp.safety || c.Phase != exp.phase {
			t.Errorf("change %q: got (%s, %s), want (%s, %s)", key, c.Safety, c.Phase, exp.safety, exp.phase)
		}
		if c.Reason == "" {
			t.Errorf("change %q has empty reason", key)
		}
	}

	breaking := plan.BySafety(schemadiff.SafetyBreaking)
	if len(breaking) != 5 {
		t.Errorf("expected 5 breaking changes, got %d: %+v", len(breaking), breaking)
	}
}

func TestDiffWithOptions_IgnoreTable(t *testing.T) {
	desired := schemadiff.DesiredSchema{}
	actual := schemadiff.ActualSchema{
		Tables: []schemadiff.Table{
			{Name: "fabriq_outbox"},
			{Name: "stale_domain"},
		},
	}
	plan := schemadiff.DiffWithOptions(desired, actual, schemadiff.DiffOptions{
		IgnoreTable: func(name string) bool { return strings.HasPrefix(name, "fabriq_") },
	})
	if len(plan.Changes) != 1 || plan.Changes[0].Table != "stale_domain" {
		t.Fatalf("expected only stale_domain drop, got %+v", plan.Changes)
	}
}

func TestDiffWithOptions_IgnoreExtraTable(t *testing.T) {
	desired := schemadiff.DesiredSchema{
		Tables: []schemadiff.Table{
			{Name: "fabriq_fs_nodes", Columns: []schemadiff.Column{{Name: "id", Type: "TEXT", IsPK: true, NotNull: true}}},
		},
	}
	actual := schemadiff.ActualSchema{
		Tables: []schemadiff.Table{
			{Name: "fabriq_outbox"},
			{Name: "grove_migrations"},
			{Name: "stale_domain"},
		},
	}
	plan := schemadiff.DiffWithOptions(desired, actual, schemadiff.DiffOptions{
		IgnoreExtraTable: func(name string) bool {
			return strings.HasPrefix(name, "fabriq_") || name == "grove_migrations"
		},
	})
	if len(plan.Changes) != 2 {
		t.Fatalf("expected 2 changes (add fabriq_fs_nodes, drop stale_domain), got %+v", plan.Changes)
	}
	if plan.Changes[0].Kind != schemadiff.ChangeAddTable || plan.Changes[0].Table != "fabriq_fs_nodes" {
		t.Errorf("change[0] = %+v, want add_table fabriq_fs_nodes", plan.Changes[0])
	}
	if plan.Changes[1].Kind != schemadiff.ChangeDropTable || plan.Changes[1].Table != "stale_domain" {
		t.Errorf("change[1] = %+v, want drop_table stale_domain", plan.Changes[1])
	}
}

func TestNormalizeDefaultAndPredicate(t *testing.T) {
	defaultCases := map[string]string{
		"''::text":                    "''",
		"'{}'::jsonb":                 "'{}'",
		"('open'::character varying)": "'open'",
		"FALSE":                       "false",
		"TRUE":                        "true",
		"NOW()":                       "now()",
		"CURRENT_TIMESTAMP":           "current_timestamp",
		"(0)":                         "0",
		"  ''::character varying  ":   "''",
		"NULL::text":                  "null",
	}
	for in, want := range defaultCases {
		if got := schemadiff.NormalizeDefault(in); got != want {
			t.Errorf("NormalizeDefault(%q) = %q, want %q", in, got, want)
		}
	}

	predCases := map[string]string{
		"(deleted_at IS NULL)":    "deleted_at IS NULL",
		"(  scope_id   IS NULL )": "scope_id IS NULL",
		"((a = 1) AND (b = 2))":   "(a = 1) AND (b = 2)",
		"":                        "",
	}
	for in, want := range predCases {
		if got := schemadiff.NormalizePredicate(in); got != want {
			t.Errorf("NormalizePredicate(%q) = %q, want %q", in, got, want)
		}
	}

	desired := schemadiff.DesiredSchema{
		Tables: []schemadiff.Table{{
			Name: "notes",
			Columns: []schemadiff.Column{
				{Name: "id", Type: "TEXT", IsPK: true, NotNull: true},
				{Name: "body", Type: "TEXT", Default: "''"},
				{Name: "meta", Type: "JSONB", Default: "'{}'"},
				{Name: "status", Type: "TEXT", Default: "'open'"},
				{Name: "active", Type: "BOOLEAN", Default: "false"},
				{Name: "created_at", Type: "TIMESTAMPTZ", Default: "now()"},
			},
			Indexes: []schemadiff.Index{
				{Name: "notes_live_idx", Columns: []string{"id"}, Where: "deleted_at IS NULL"},
			},
		}},
	}
	actual := schemadiff.ActualSchema{
		Tables: []schemadiff.Table{{
			Name: "notes",
			Columns: []schemadiff.Column{
				{Name: "id", Type: "TEXT", IsPK: true, NotNull: true},
				{Name: "body", Type: "TEXT", Default: "''::text"},
				{Name: "meta", Type: "JSONB", Default: "'{}'::jsonb"},
				{Name: "status", Type: "TEXT", Default: "('open'::character varying)"},
				{Name: "active", Type: "BOOLEAN", Default: "FALSE"},
				{Name: "created_at", Type: "TIMESTAMPTZ", Default: "NOW()"},
			},
			Indexes: []schemadiff.Index{
				{Name: "notes_live_idx", Columns: []string{"id"}, Where: "(deleted_at IS NULL)"},
			},
		}},
	}
	if plan := schemadiff.Diff(desired, actual); !plan.Empty() {
		t.Fatalf("expected empty plan after normalization, got %+v", plan.Changes)
	}
}

func TestDiff_ScopeAwareRLSUpgrade(t *testing.T) {
	reg := testRegistry(t)
	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatal(err)
	}
	widgets := findTable(t, desired.Tables, "widgets")
	actualTable := widgets
	actualTable.RLSPolicies = []schemadiff.Policy{{
		Name:  "tenant_isolation",
		Using: "(tenant_id = current_setting('app.tenant_id'::text, true))",
	}}
	plan := schemadiff.Diff(
		schemadiff.DesiredSchema{Tables: []schemadiff.Table{widgets}},
		schemadiff.ActualSchema{Tables: []schemadiff.Table{actualTable}},
	)
	if len(plan.Changes) != 1 || plan.Changes[0].Kind != schemadiff.ChangeAddRLSPolicy || plan.Changes[0].Policy != "tenant_isolation" {
		t.Fatalf("expected scope-aware policy upgrade change, got %+v", plan.Changes)
	}
	if plan.Changes[0].NewPolicy == nil || !strings.Contains(plan.Changes[0].NewPolicy.Using, "app.scope_id") {
		t.Fatalf("expected new policy to include app.scope_id, got %+v", plan.Changes[0].NewPolicy)
	}
}

func TestRenderMigration_Hardening(t *testing.T) {
	t.Run("long migration name exceeds 64 chars", func(t *testing.T) {
		src, err := schemadiff.RenderMigration(schemadiff.Plan{}, schemadiff.RenderOptions{
			Package: "migrations",
			Name:    "add_very_long_descriptive_name_for_multiple_entity_tables_and_indexes_v2",
			Version: "202612290041",
		})
		if err != nil {
			t.Fatalf("expected long migration name to succeed, got %v", err)
		}
		if _, err := format.Source(src); err != nil {
			t.Fatalf("invalid gofmt: %v\n%s", err, src)
		}
	})

	t.Run("invalid package rejected", func(t *testing.T) {
		for _, pkg := range []string{"123bad", "func", "my-pkg"} {
			if _, err := schemadiff.RenderMigration(schemadiff.Plan{}, schemadiff.RenderOptions{
				Package: pkg,
				Name:    "ok",
				Version: "202612290041",
			}); err == nil {
				t.Errorf("expected invalid package %q to fail", pkg)
			}
		}
	})

	t.Run("standalone package uses inline exec loop", func(t *testing.T) {
		plan := schemadiff.Plan{
			Changes: []schemadiff.Change{
				schemadiff.Classify(schemadiff.Change{
					Kind:   schemadiff.ChangeAddColumn,
					Table:  "widgets",
					Column: "color",
					To:     &schemadiff.Column{Name: "color", Type: "TEXT"},
				}),
			},
		}
		src, err := schemadiff.RenderMigration(plan, schemadiff.RenderOptions{
			Package: "custommig",
			Name:    "add_color",
			Version: "202612290042",
		})
		if err != nil {
			t.Fatalf("RenderMigration: %v", err)
		}
		text := string(src)
		if !strings.Contains(text, "exec.Exec(ctx, stmt)") || strings.Contains(text, "execAll(") {
			t.Fatalf("standalone package must use inline exec.Exec loop:\n%s", text)
		}
	})

	t.Run("empty and irreversible plans are gofmt-clean", func(t *testing.T) {
		emptySrc, err := schemadiff.RenderMigration(schemadiff.Plan{}, schemadiff.RenderOptions{
			Package: "custommig",
			Name:    "empty",
			Version: "202612290043",
		})
		if err != nil {
			t.Fatalf("empty plan: %v", err)
		}
		if formatted, ferr := format.Source(emptySrc); ferr != nil || !bytes.Equal(emptySrc, formatted) {
			t.Fatalf("empty plan not gofmt-clean: %v\n%s", ferr, emptySrc)
		}

		irrevPlan := schemadiff.Plan{
			Changes: []schemadiff.Change{
				schemadiff.Classify(schemadiff.Change{Kind: schemadiff.ChangeDropTable, Table: "old_tbl"}),
			},
		}
		irrevSrc, err := schemadiff.RenderMigration(irrevPlan, schemadiff.RenderOptions{
			Package: "custommig",
			Name:    "drop_old",
			Version: "202612290044",
		})
		if err != nil {
			t.Fatalf("irreversible plan: %v", err)
		}
		if formatted, ferr := format.Source(irrevSrc); ferr != nil || !bytes.Equal(irrevSrc, formatted) {
			t.Fatalf("irreversible plan not gofmt-clean: %v\n%s", ferr, irrevSrc)
		}
	})
}

func TestRenderMigration_ValidGofmtAndContent(t *testing.T) {
	reg := testRegistry(t)
	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatalf("FromRegistry: %v", err)
	}
	plan := schemadiff.Diff(desired, schemadiff.ActualSchema{})
	// Also append an additive index and column on an existing table to verify ALTER/INDEX rendering.
	plan.Changes = append(plan.Changes,
		schemadiff.Classify(schemadiff.Change{
			Kind:   schemadiff.ChangeAddColumn,
			Table:  "widgets",
			Column: "color",
			To:     &schemadiff.Column{Name: "color", Type: "TEXT", NotNull: true, Default: "'blue'"},
		}),
		schemadiff.Classify(schemadiff.Change{
			Kind:     schemadiff.ChangeAddIndex,
			Table:    "widgets",
			Index:    "widgets_color_idx",
			NewIndex: &schemadiff.Index{Name: "widgets_color_idx", Columns: []string{"tenant_id", "color"}},
		}),
	)

	src, err := schemadiff.RenderMigration(plan, schemadiff.RenderOptions{
		Package:           "migrations",
		Name:              "add_widgets",
		Version:           "202612290041",
		Comment:           "initial widget schema",
		ConcurrentIndexes: true,
	})
	if err != nil {
		t.Fatalf("RenderMigration: %v", err)
	}

	formatted, err := format.Source(src)
	if err != nil {
		t.Fatalf("gofmt failed: %v\n%s", err, src)
	}
	if !bytes.Equal(src, formatted) {
		t.Fatalf("rendered migration is not gofmt-clean:\n%s", src)
	}

	fset := token.NewFileSet()
	if _, err := parser.ParseFile(fset, "0041_add_widgets.go", src, parser.AllErrors); err != nil {
		t.Fatalf("generated migration failed to parse: %v\n%s", err, src)
	}

	text := string(src)
	for _, want := range []string{
		`package migrations`,
		`Name:    "add_widgets"`,
		`Version: "202612290041"`,
		`CREATE TABLE IF NOT EXISTS widgets`,
		`ENABLE ROW LEVEL SECURITY`,
		`FORCE ROW LEVEL SECURITY`,
		`CREATE POLICY tenant_isolation ON widgets`,
		`app.scope_id`,
		`ALTER TABLE widgets ADD COLUMN IF NOT EXISTS color TEXT NOT NULL DEFAULT 'blue'`,
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS widgets_color_idx ON widgets (tenant_id, color)`,
		`DROP TABLE IF EXISTS widgets`,
		`DROP INDEX IF EXISTS widgets_color_idx`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("rendered migration missing %q:\n%s", want, text)
		}
	}
}

func TestRenderMigration_RejectsInvalidIdentifier(t *testing.T) {
	plan := schemadiff.Plan{
		Changes: []schemadiff.Change{
			schemadiff.Classify(schemadiff.Change{
				Kind:  schemadiff.ChangeDropTable,
				Table: "widgets; DROP TABLE users;--",
			}),
		},
	}
	if _, err := schemadiff.RenderMigration(plan, schemadiff.RenderOptions{
		Name:    "bad",
		Version: "202612290041",
	}); err == nil {
		t.Fatal("expected error for invalid SQL identifier")
	}
}

func keys(m map[string]schemadiff.Change) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
