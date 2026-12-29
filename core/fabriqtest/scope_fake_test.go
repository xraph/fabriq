package fabriqtest

import (
	"context"
	"errors"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

func TestFakeVector_ScopeSoftFilter(t *testing.T) {
	f := &FakeVector{data: map[string]map[string]map[string]vecEntry{}}
	base, _ := tenant.WithTenant(context.Background(), "ws_1")
	a, _ := tenant.WithScope(base, "proj_A")
	b, _ := tenant.WithScope(base, "proj_B")
	_ = f.Upsert(a, "node", "ra", []float32{1, 0, 0}, nil)
	_ = f.Upsert(b, "node", "rb", []float32{1, 0, 0}, nil)
	_ = f.Upsert(base, "node", "shared", []float32{1, 0, 0}, nil)
	var got []query.VectorMatch
	_ = f.Similar(a, query.VectorQuery{Entity: "node", Embedding: []float32{1, 0, 0}, K: 10}, &got)
	ids := map[string]bool{}
	for _, m := range got {
		ids[m.ID] = true
	}
	if !ids["ra"] || !ids["shared"] || ids["rb"] {
		t.Fatalf("scoped read want {ra,shared}, got %v", ids)
	}
	var all []query.VectorMatch
	_ = f.Similar(base, query.VectorQuery{Entity: "node", Embedding: []float32{1, 0, 0}, K: 10}, &all)
	if len(all) != 3 {
		t.Fatalf("unscoped read want 3, got %d", len(all))
	}
}

func TestFakeSpatial_ScopeSoftFilter(t *testing.T) {
	f := &FakeSpatial{data: map[string]map[string]map[string]geoEntry{}}
	base, _ := tenant.WithTenant(context.Background(), "ws_1")
	a, _ := tenant.WithScope(base, "proj_A")
	b, _ := tenant.WithScope(base, "proj_B")
	_ = f.Upsert(a, "node", "ra", query.Geometry{WKT: "POINT (0 0)", SRID: 0}, nil)
	_ = f.Upsert(b, "node", "rb", query.Geometry{WKT: "POINT (0 0)", SRID: 0}, nil)
	_ = f.Upsert(base, "node", "shared", query.Geometry{WKT: "POINT (0 0)", SRID: 0}, nil)

	var got []query.SpatialMatch
	_ = f.Within(a, query.SpatialQuery{
		Entity: "node", Center: query.Geometry{WKT: "POINT (0 0)", SRID: 0}, RadiusM: 1, K: 10,
	}, &got)
	ids := map[string]bool{}
	for _, m := range got {
		ids[m.ID] = true
	}
	if !ids["ra"] || !ids["shared"] || ids["rb"] {
		t.Fatalf("scoped spatial read want {ra,shared}, got %v", ids)
	}

	var all []query.SpatialMatch
	_ = f.Within(base, query.SpatialQuery{
		Entity: "node", Center: query.Geometry{WKT: "POINT (0 0)", SRID: 0}, RadiusM: 1, K: 10,
	}, &all)
	if len(all) != 3 {
		t.Fatalf("unscoped spatial read want 3, got %d", len(all))
	}
}

type scopedRow struct {
	grove.BaseModel `grove:"table:scoped_rows"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	ScopeID         string `grove:"scope_id"`
	Name            string `grove:"name,notnull"`
}

func TestFakeStore_ScopeIsolationOnWrites(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "item", Model: (*scopedRow)(nil)})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := NewWorld(reg)
	fab := NewFabric(w)

	base := tenant.MustWithTenant(context.Background(), "ws_1")
	projA := tenant.MustWithScope(base, "proj_A")
	projB := tenant.MustWithScope(base, "proj_B")

	if _, err := fab.Exec(projB, command.Command{
		Entity:  "item",
		Op:      command.OpCreate,
		AggID:   "r_b",
		Payload: &scopedRow{Name: "Secret B"},
	}); err != nil {
		t.Fatalf("seed r_b: %v", err)
	}

	if _, err := fab.Exec(projA, command.Command{Entity: "item", Op: command.OpDelete, AggID: "r_b"}); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Errorf("cross-scope delete got %v, want ErrNotFound", err)
	}
	if _, err := fab.Exec(projA, command.Command{Entity: "item", Op: command.OpUpdate, AggID: "r_b", Payload: &scopedRow{Name: "Hijack"}}); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Errorf("cross-scope update got %v, want ErrNotFound", err)
	}
	if _, err := fab.Exec(projA, command.Command{Entity: "item", Op: command.OpPatch, AggID: "r_b", Patch: map[string]any{"name": "Hijack"}}); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Errorf("cross-scope patch got %v, want ErrNotFound", err)
	}
	if _, err := fab.Exec(projA, command.Command{Entity: "item", Op: command.OpCreate, AggID: "r_b", Payload: &scopedRow{Name: "Collide"}}); !errors.Is(err, fabriqerr.ErrVersionConflict) {
		t.Errorf("cross-scope create PK collision got %v, want ErrVersionConflict", err)
	}
	if _, err := fab.Exec(projA, command.Command{Entity: "item", Op: command.OpUpsert, AggID: "r_b", Payload: &scopedRow{Name: "Collide"}}); !errors.Is(err, fabriqerr.ErrVersionConflict) {
		t.Errorf("cross-scope upsert PK collision got %v, want ErrVersionConflict", err)
	}

	var intact scopedRow
	if err := w.Rel.Get(projB, "item", "r_b", &intact); err != nil {
		t.Fatalf("r_b in proj_B was deleted or corrupted: %v", err)
	}
	if intact.Name != "Secret B" || intact.Version != 1 {
		t.Fatalf("r_b in proj_B modified: %+v", intact)
	}
}
