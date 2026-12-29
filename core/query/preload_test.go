package query_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type preloadSite struct {
	grove.BaseModel `grove:"table:sites"`

	ID       string `grove:"id,pk" json:"id"`
	TenantID string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version  int64  `grove:"version,notnull" json:"version"`
	Name     string `grove:"name,notnull" json:"name"`
}

type preloadOwner struct {
	grove.BaseModel `grove:"table:owners"`

	ID       string `grove:"id,pk" json:"id"`
	TenantID string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version  int64  `grove:"version,notnull" json:"version"`
	Email    string `grove:"email,notnull" json:"email"`
}

type preloadAsset struct {
	grove.BaseModel `grove:"table:assets"`

	ID           string  `grove:"id,pk" json:"id"`
	TenantID     string  `grove:"tenant_id,notnull" json:"tenant_id"`
	Version      int64   `grove:"version,notnull" json:"version"`
	SiteID       string  `grove:"site_id" json:"site_id"`
	BackupSiteID *string `grove:"backup_site_id" json:"backup_site_id"`
	OwnerID      string  `grove:"owner_id" json:"owner_id"`
}

type recordingGetManyCall struct {
	entity string
	ids    []string
}

type recordingRelational struct {
	calls   []recordingGetManyCall
	records map[string]map[string]any
	err     error
}

func (r *recordingRelational) Get(context.Context, string, string, any) error {
	return errors.New("unexpected Get call (must batch via GetMany)")
}

func (r *recordingRelational) List(context.Context, string, query.ListQuery, any) error {
	return errors.New("unexpected List call (must batch via GetMany)")
}

func (r *recordingRelational) Query(context.Context, any, string, ...any) error {
	return errors.New("unexpected Query call (must batch via GetMany)")
}

func (r *recordingRelational) GetMany(_ context.Context, entity string, ids []string, into any) error {
	copied := append([]string(nil), ids...)
	r.calls = append(r.calls, recordingGetManyCall{entity: entity, ids: copied})
	if r.err != nil {
		return r.err
	}
	byID := r.records[entity]
	dst := reflect.ValueOf(into).Elem()
	slice := reflect.MakeSlice(dst.Type(), 0, len(ids))
	for _, id := range ids {
		rec, ok := byID[id]
		if !ok {
			continue
		}
		slice = reflect.Append(slice, reflect.ValueOf(rec))
	}
	dst.Set(slice)
	return nil
}

func preloadRegistry(t *testing.T) *registry.Registry {
	t.Helper()
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "site",
		Kind:      registry.KindAggregate,
		Model:     (*preloadSite)(nil),
		GraphNode: "Site",
	})
	reg.MustRegister(registry.EntitySpec{
		Name:      "owner",
		Kind:      registry.KindAggregate,
		Model:     (*preloadOwner)(nil),
		GraphNode: "Owner",
	})
	reg.MustRegister(registry.EntitySpec{
		Name:      "asset",
		Kind:      registry.KindAggregate,
		Model:     (*preloadAsset)(nil),
		GraphNode: "Asset",
		Edges: []registry.EdgeSpec{
			{Field: "site_id", Rel: "LOCATED_AT", Target: "site"},
			{Field: "backup_site_id", Rel: "BACKUP_AT", Target: "site"},
			{Field: "owner_id", Rel: "OWNED_BY", Target: "owner"},
		},
	})
	return reg
}

func strPtr(s string) *string { return &s }

func TestPreloadBatchesByTargetEntityWithoutNPlusOne(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := preloadRegistry(t)
	rel := &recordingRelational{
		records: map[string]map[string]any{
			"site": {
				"s1": &preloadSite{ID: "s1", TenantID: "acme", Version: 1, Name: "North"},
				"s2": &preloadSite{ID: "s2", TenantID: "acme", Version: 1, Name: "South"},
				// s3 intentionally missing to verify missing targets are skipped.
			},
			"owner": {
				"o1": &preloadOwner{ID: "o1", TenantID: "acme", Version: 1, Email: "a@example.com"},
			},
		},
	}

	assets := []*preloadAsset{
		{ID: "a1", TenantID: "acme", Version: 1, SiteID: "s1", BackupSiteID: strPtr("s2"), OwnerID: "o1"},
		{ID: "a2", TenantID: "acme", Version: 1, SiteID: "s1", BackupSiteID: nil, OwnerID: "o1"},
		{ID: "a3", TenantID: "acme", Version: 1, SiteID: "s3", BackupSiteID: strPtr(""), OwnerID: ""},
	}

	repo, err := query.For[preloadAsset](reg, rel)
	if err != nil {
		t.Fatalf("query.For: %v", err)
	}

	loaded, err := repo.Preload(ctx, reg, assets)
	if err != nil {
		t.Fatalf("Preload: %v", err)
	}

	// Must make exactly 2 GetMany calls: one for "owner", one for "site"
	// (LOCATED_AT and BACKUP_AT share target "site" and must coalesce!).
	if len(rel.calls) != 2 {
		t.Fatalf("GetMany call count = %d, want 2: %+v", len(rel.calls), rel.calls)
	}
	if rel.calls[0].entity != "owner" || !reflect.DeepEqual(rel.calls[0].ids, []string{"o1"}) {
		t.Fatalf("call[0] = %+v, want owner [o1]", rel.calls[0])
	}
	if rel.calls[1].entity != "site" || !reflect.DeepEqual(rel.calls[1].ids, []string{"s1", "s2", "s3"}) {
		t.Fatalf("call[1] = %+v, want site [s1 s2 s3]", rel.calls[1])
	}

	s1, ok := query.PreloadAs[preloadSite](loaded, "LOCATED_AT", "s1")
	if !ok || s1.Name != "North" {
		t.Fatalf("PreloadAs(LOCATED_AT, s1) = (%+v, %v), want North", s1, ok)
	}
	s2, ok := query.PreloadAs[preloadSite](loaded, "BACKUP_AT", "s2")
	if !ok || s2.Name != "South" {
		t.Fatalf("PreloadAs(BACKUP_AT, s2) = (%+v, %v), want South", s2, ok)
	}
	if _, ok := loaded.Get("LOCATED_AT", "s3"); ok {
		t.Fatal("missing target s3 must not appear in Preloaded")
	}
	o1, ok := query.PreloadAs[preloadOwner](loaded, "OWNED_BY", "o1")
	if !ok || o1.Email != "a@example.com" {
		t.Fatalf("PreloadAs(OWNED_BY, o1) = (%+v, %v), want a@example.com", o1, ok)
	}
	if loaded.Count("site") != 2 || loaded.Count("owner") != 1 {
		t.Fatalf("counts = (site:%d owner:%d), want (2, 1)", loaded.Count("site"), loaded.Count("owner"))
	}
	if len(loaded.ByRel("OWNED_BY")) != 1 {
		t.Fatalf("ByRel(OWNED_BY) len = %d, want 1", len(loaded.ByRel("OWNED_BY")))
	}
}

func TestPreloadSelectedRelsAndEmptyRows(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := preloadRegistry(t)
	rel := &recordingRelational{
		records: map[string]map[string]any{
			"owner": {
				"o1": &preloadOwner{ID: "o1", TenantID: "acme", Version: 1, Email: "a@example.com"},
			},
		},
	}

	// Empty rows must emit zero GetMany calls.
	loaded, err := query.Preload(ctx, reg, rel, "asset", []*preloadAsset{}, "OWNED_BY")
	if err != nil {
		t.Fatalf("Preload empty: %v", err)
	}
	if len(rel.calls) != 0 {
		t.Fatalf("expected 0 GetMany calls for empty rows, got %+v", rel.calls)
	}
	if loaded.Count("owner") != 0 {
		t.Fatalf("expected 0 loaded rows, got %d", loaded.Count("owner"))
	}

	// Explicit rel subset must only query that rel's target.
	assets := []*preloadAsset{{ID: "a1", TenantID: "acme", Version: 1, SiteID: "s1", OwnerID: "o1"}}
	loaded, err = query.Preload(ctx, reg, rel, "asset", assets, "OWNED_BY")
	if err != nil {
		t.Fatalf("Preload subset: %v", err)
	}
	if len(rel.calls) != 1 || rel.calls[0].entity != "owner" {
		t.Fatalf("expected only owner GetMany call, got %+v", rel.calls)
	}
	if _, ok := loaded.Get("OWNED_BY", "o1"); !ok {
		t.Fatal("expected o1 to be preloaded")
	}
	if _, ok := loaded.Get("LOCATED_AT", "s1"); ok {
		t.Fatal("unrequested rel LOCATED_AT must not be present")
	}
}

func TestPreloadRejectsUnknownRelAndPropagatesErrors(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := preloadRegistry(t)
	rel := &recordingRelational{}
	assets := []*preloadAsset{{ID: "a1", TenantID: "acme", Version: 1, SiteID: "s1"}}

	if _, err := query.Preload(ctx, reg, rel, "asset", assets, "NO_SUCH_REL"); err == nil {
		t.Fatal("expected error for unknown rel")
	}
	if _, err := query.Preload(ctx, reg, rel, "unknown", assets); err == nil {
		t.Fatal("expected error for unknown entity")
	}
	if _, err := query.Preload(ctx, nil, rel, "asset", assets); err == nil {
		t.Fatal("expected error for nil registry")
	}
	if _, err := query.Preload(ctx, reg, nil, "asset", assets); err == nil {
		t.Fatal("expected error for nil relational querier")
	}

	boom := errors.New("db down")
	rel.err = boom
	if _, err := query.Preload(ctx, reg, rel, "asset", assets, "LOCATED_AT"); !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}
}

func TestPreloadDynamicEntities(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "dyn_site",
		Kind:      registry.KindAggregate,
		GraphNode: "DynSite",
		Schema: &registry.DynamicSchema{
			Table:   "ds_sites",
			Columns: []registry.DynamicColumn{{Name: "name", Type: registry.ColText}},
		},
	})
	reg.MustRegister(registry.EntitySpec{
		Name:      "dyn_asset",
		Kind:      registry.KindAggregate,
		GraphNode: "DynAsset",
		Schema: &registry.DynamicSchema{
			Table:   "ds_assets",
			Columns: []registry.DynamicColumn{{Name: "site_id", Type: registry.ColText}},
		},
		Edges: []registry.EdgeSpec{
			{Field: "site_id", Rel: "AT", Target: "dyn_site"},
		},
	})
	rel := &recordingRelational{
		records: map[string]map[string]any{
			"dyn_site": {
				"s1": map[string]any{"id": "s1", "name": "Plant A"},
			},
		},
	}
	rows := []map[string]any{
		{"id": "a1", "site_id": "s1"},
		{"id": "a2", "site_id": "s1"},
	}
	loaded, err := query.Preload(ctx, reg, rel, "dyn_asset", rows)
	if err != nil {
		t.Fatalf("Preload dynamic: %v", err)
	}
	if len(rel.calls) != 1 || rel.calls[0].entity != "dyn_site" {
		t.Fatalf("calls = %+v, want 1 dyn_site call", rel.calls)
	}
	raw, ok := loaded.Get("AT", "s1")
	if !ok {
		t.Fatal("expected dyn_site s1")
	}
	m, ok := raw.(map[string]any)
	if !ok || m["name"] != "Plant A" {
		t.Fatalf("got %#v, want Plant A map", raw)
	}
}

func TestRepoPreloadRows(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := preloadRegistry(t)
	rel := &recordingRelational{
		records: map[string]map[string]any{
			"site": {"s1": &preloadSite{ID: "s1", TenantID: "acme", Version: 1, Name: "North"}},
		},
	}
	repo, err := query.For[preloadAsset](reg, rel)
	if err != nil {
		t.Fatal(err)
	}
	assets := []*preloadAsset{{ID: "a1", TenantID: "acme", Version: 1, SiteID: "s1"}}
	loaded, err := repo.PreloadRows(ctx, assets, "LOCATED_AT")
	if err != nil {
		t.Fatalf("PreloadRows: %v", err)
	}
	site, ok := query.PreloadAs[preloadSite](loaded, "LOCATED_AT", "s1")
	if !ok || site.Name != "North" {
		t.Fatalf("got site=(%v, %v), want North", site, ok)
	}
	if len(rel.calls) != 1 || rel.calls[0].entity != "site" {
		t.Fatalf("calls = %+v, want 1 site call", rel.calls)
	}
}

type preloadNode struct {
	grove.BaseModel `grove:"table:nodes"`

	ID       string `grove:"id,pk" json:"id"`
	TenantID string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version  int64  `grove:"version,notnull" json:"version"`
	ParentID string `grove:"parent_id" json:"parent_id"`
	Label    string `grove:"label" json:"label"`
}

func TestPreloadSelfEdgeAndValueSlice(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "node",
		Kind:      registry.KindAggregate,
		Model:     (*preloadNode)(nil),
		GraphNode: "Node",
		Edges: []registry.EdgeSpec{
			{Field: "parent_id", Rel: "CHILD_OF", Target: "node"},
		},
	})
	rel := &recordingRelational{
		records: map[string]map[string]any{
			"node": {
				"root": &preloadNode{ID: "root", TenantID: "acme", Version: 1, Label: "Root"},
			},
		},
	}

	// Pass a value slice ([]preloadNode) rather than pointer slice ([]*preloadNode).
	children := []preloadNode{
		{ID: "c1", TenantID: "acme", Version: 1, ParentID: "root", Label: "Child 1"},
		{ID: "c2", TenantID: "acme", Version: 1, ParentID: "root", Label: "Child 2"},
	}
	loaded, err := query.Preload(ctx, reg, rel, "node", children, "CHILD_OF")
	if err != nil {
		t.Fatalf("Preload self-edge value slice: %v", err)
	}
	if len(rel.calls) != 1 || rel.calls[0].entity != "node" || !reflect.DeepEqual(rel.calls[0].ids, []string{"root"}) {
		t.Fatalf("calls = %+v, want single deduplicated node [root] call", rel.calls)
	}
	parent, ok := query.PreloadAs[preloadNode](loaded, "CHILD_OF", "root")
	if !ok || parent.Label != "Root" {
		t.Fatalf("PreloadAs(CHILD_OF, root) = (%+v, %v), want Root", parent, ok)
	}
}
