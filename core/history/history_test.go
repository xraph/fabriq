package history_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/history"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type histAsset struct {
	grove.BaseModel `grove:"table:hist_assets"`

	ID       string `grove:"id,pk" json:"id"`
	TenantID string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version  int64  `grove:"version,notnull" json:"version"`
	Name     string `grove:"name,notnull" json:"name"`
	Status   string `grove:"status,notnull" json:"status"`
}

func testRegistry(t *testing.T) *registry.Registry {
	t.Helper()
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "asset", Kind: registry.KindAggregate, Model: (*histAsset)(nil)})
	reg.MustRegister(registry.EntitySpec{Name: "audit_skip", Kind: registry.KindAggregate, Model: (*struct {
		grove.BaseModel `grove:"table:audit_skip"`
		ID              string `grove:"id,pk" json:"id"`
		TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
		Version         int64  `grove:"version,notnull" json:"version"`
	})(nil)})
	return reg
}

// memRel is a minimal multi-tenant in-memory RelationalQuerier for branch tests.
type memRel struct {
	mu   sync.Mutex
	rows map[string]map[string]map[string]histAsset // tenant -> entity -> id -> row
}

func newMemRel() *memRel {
	return &memRel{rows: map[string]map[string]map[string]histAsset{}}
}

func (m *memRel) put(tid, entity string, row histAsset) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rows[tid] == nil {
		m.rows[tid] = map[string]map[string]histAsset{}
	}
	if m.rows[tid][entity] == nil {
		m.rows[tid][entity] = map[string]histAsset{}
	}
	m.rows[tid][entity][row.ID] = row
}

func (m *memRel) Get(ctx context.Context, entity, id string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[tid][entity][id]
	if !ok {
		return &fabriqerr.NotFoundError{Entity: entity, ID: id}
	}
	*(into.(*histAsset)) = row
	return nil
}

func (m *memRel) GetMany(ctx context.Context, entity string, ids []string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*histAsset
	for _, id := range ids {
		if row, ok := m.rows[tid][entity][id]; ok {
			r := row
			out = append(out, &r)
		}
	}
	*(into.(*[]*histAsset)) = out
	return nil
}

func (m *memRel) List(ctx context.Context, entity string, _ query.ListQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if entity != "asset" {
		return nil
	}
	var out []*histAsset
	for _, row := range m.rows[tid][entity] {
		r := row
		out = append(out, &r)
	}
	*(into.(*[]*histAsset)) = out
	return nil
}

func (m *memRel) Query(context.Context, any, string, ...any) error {
	return fabriqerr.ErrRawSQLUnsupported
}

func TestLifecycleHookRecordsOnlyOptedInEntities(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	reg := testRegistry(t)
	store := history.NewMemoryHistoryStore()
	hook := history.NewLifecycleHook(store, history.WithEntities("asset"))

	assetEnt, _ := reg.Get("asset")
	skipEnt, _ := reg.Get("audit_skip")

	t1 := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)

	changes := []command.Change{
		{
			Entity: assetEnt,
			Op:     command.OpCreate,
			Envelope: event.Envelope{
				ID:        "e1",
				TenantID:  "acme",
				Aggregate: "asset",
				AggID:     "a1",
				Version:   1,
				Type:      "asset.created",
				At:        t1,
				Payload:   json.RawMessage(`{"id":"a1","tenant_id":"acme","version":1,"name":"Pump 1","status":"active"}`),
			},
		},
		{
			Entity: skipEnt,
			Op:     command.OpCreate,
			Envelope: event.Envelope{
				ID:        "e2",
				TenantID:  "acme",
				Aggregate: "audit_skip",
				AggID:     "s1",
				Version:   1,
				Type:      "audit_skip.created",
				At:        t1,
				Payload:   json.RawMessage(`{"id":"s1","tenant_id":"acme","version":1}`),
			},
		},
		{
			Entity: assetEnt,
			Op:     command.OpUpdate,
			Envelope: event.Envelope{
				ID:        "e3",
				TenantID:  "acme",
				Aggregate: "asset",
				AggID:     "a1",
				Version:   2,
				Type:      "asset.updated",
				At:        t2,
				Payload:   json.RawMessage(`{"id":"a1","tenant_id":"acme","version":2,"name":"Pump 1A","status":"active"}`),
			},
		},
		{
			Entity: assetEnt,
			Op:     command.OpDelete,
			Envelope: event.Envelope{
				ID:        "e4",
				TenantID:  "acme",
				Aggregate: "asset",
				AggID:     "a1",
				Version:   3,
				Type:      "asset.deleted",
				At:        t3,
				Payload:   json.RawMessage(`{}`),
			},
		},
	}

	for _, ch := range changes {
		if err := hook.OnChange(ctx, nil, ch); err != nil {
			t.Fatalf("OnChange(%s v%d): %v", ch.Entity.Spec.Name, ch.Envelope.Version, err)
		}
	}

	// Non-opted-in entity must not have been recorded.
	if _, err := store.GetAsOfVersion(ctx, "audit_skip", "s1", 10); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("expected audit_skip not found, got %v", err)
	}

	// AsOfVersion queries.
	v1, err := store.GetAsOfVersion(ctx, "asset", "a1", 1)
	if err != nil {
		t.Fatalf("GetAsOfVersion(1): %v", err)
	}
	if v1.Version != 1 || v1.Deleted || v1.EventID != "e1" {
		t.Fatalf("v1 = %+v", v1)
	}
	v3, err := store.GetAsOfVersion(ctx, "asset", "a1", 99)
	if err != nil {
		t.Fatalf("GetAsOfVersion(99): %v", err)
	}
	if v3.Version != 3 || !v3.Deleted {
		t.Fatalf("v3 = %+v, want deleted v3", v3)
	}

	// AsOfTime queries.
	before, err := store.GetAsOfTime(ctx, "asset", "a1", t1.Add(-time.Second))
	if !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("before creation expected ErrNotFound, got (%+v, %v)", before, err)
	}
	atT2, err := store.GetAsOfTime(ctx, "asset", "a1", t2.Add(30*time.Second))
	if err != nil || atT2.Version != 2 {
		t.Fatalf("GetAsOfTime(t2+30s) = (%+v, %v), want v2", atT2, err)
	}
	versions, err := store.ListVersions(ctx, "asset", "a1")
	if err != nil || len(versions) != 3 {
		t.Fatalf("ListVersions = (%d, %v), want 3", len(versions), err)
	}
}

func TestBranchedRelationalQuerierCopyOnWrite(t *testing.T) {
	reg := testRegistry(t)
	base := newMemRel()
	hist := history.NewMemoryHistoryStore()
	bq := history.NewBranchedRelationalQuerier(base, hist, reg)

	parentCtx := tenant.MustWithTenant(context.Background(), "parent")
	t1 := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	tFork := t1.Add(10 * time.Minute)
	tAfter := tFork.Add(10 * time.Minute)

	// Parent creates a1 (untouched on branch), a2 (updated on branch), a3 (deleted on branch).
	seed := []struct {
		id, name, status string
		at               time.Time
		ver              int64
	}{
		{"a1", "Pump One", "active", t1, 1},
		{"a2", "Valve Two", "active", t1, 1},
		{"a3", "Sensor Three", "active", t1, 1},
	}
	for _, s := range seed {
		row := histAsset{ID: s.id, TenantID: "parent", Version: s.ver, Name: s.name, Status: s.status}
		base.put("parent", "asset", row)
		payload, _ := json.Marshal(row)
		if err := hist.Record(parentCtx, history.VersionRecord{
			TenantID: "parent", Entity: "asset", AggID: s.id, Version: s.ver,
			Op: "created", Payload: payload, RecordedAt: s.at,
		}); err != nil {
			t.Fatalf("Record %s: %v", s.id, err)
		}
	}

	// Fork branch at tFork.
	br, err := bq.ForkTenant(parentCtx, "branch-1", tFork)
	if err != nil {
		t.Fatalf("ForkTenant: %v", err)
	}
	if br.ParentTenantID != "parent" || br.BranchTenantID != "branch-1" || !br.ForkedAt.Equal(tFork) {
		t.Fatalf("unexpected branch: %+v", br)
	}
	// Duplicate branch or self-fork rejected.
	if _, err := bq.ForkTenant(parentCtx, "branch-1", tFork); err == nil {
		t.Fatal("expected duplicate branch error")
	}
	if _, err := bq.ForkTenant(parentCtx, "parent", tFork); err == nil {
		t.Fatal("expected self-fork error")
	}

	// Parent mutates a1 AFTER tFork -> branch must STILL see v1!
	a1v2 := histAsset{ID: "a1", TenantID: "parent", Version: 2, Name: "Pump One Post-Fork", Status: "idle"}
	base.put("parent", "asset", a1v2)
	pA1v2, _ := json.Marshal(a1v2)
	_ = hist.Record(parentCtx, history.VersionRecord{
		TenantID: "parent", Entity: "asset", AggID: "a1", Version: 2,
		Op: "updated", Payload: pA1v2, RecordedAt: tAfter,
	})

	// Branch overrides a2 locally.
	branchCtx := tenant.MustWithTenant(context.Background(), "branch-1")
	a2Branch := histAsset{ID: "a2", TenantID: "branch-1", Version: 2, Name: "Valve Two Branch", Status: "maintenance"}
	base.put("branch-1", "asset", a2Branch)
	pA2b, _ := json.Marshal(a2Branch)
	_ = hist.Record(branchCtx, history.VersionRecord{
		TenantID: "branch-1", Entity: "asset", AggID: "a2", Version: 2,
		Op: "updated", Payload: pA2b, RecordedAt: tAfter,
	})

	// Branch deletes a3 (tombstone in branch history; must NOT resurrect from parent!).
	_ = hist.Record(branchCtx, history.VersionRecord{
		TenantID: "branch-1", Entity: "asset", AggID: "a3", Version: 2,
		Op: "deleted", Deleted: true, Payload: json.RawMessage(`{}`), RecordedAt: tAfter,
	})

	// Get a1 on branch -> parent AsOf(tFork) = v1 ("Pump One").
	var gotA1 histAsset
	if err := bq.Get(branchCtx, "asset", "a1", &gotA1); err != nil {
		t.Fatalf("Get a1 on branch: %v", err)
	}
	if gotA1.Version != 1 || gotA1.Name != "Pump One" {
		t.Fatalf("branch a1 = %+v, want v1 Pump One", gotA1)
	}

	// Get a2 on branch -> branch override ("Valve Two Branch").
	var gotA2 histAsset
	if err := bq.Get(branchCtx, "asset", "a2", &gotA2); err != nil {
		t.Fatalf("Get a2 on branch: %v", err)
	}
	if gotA2.Name != "Valve Two Branch" {
		t.Fatalf("branch a2 = %+v, want Valve Two Branch", gotA2)
	}

	// Get a3 on branch -> ErrNotFound (not resurrected!).
	var gotA3 histAsset
	if err := bq.Get(branchCtx, "asset", "a3", &gotA3); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("branch a3 expected ErrNotFound, got (%+v, %v)", gotA3, err)
	}

	// GetMany preserves id order across branch + parent fallback and skips deleted a3.
	var many []*histAsset
	if err := bq.GetMany(branchCtx, "asset", []string{"a2", "a3", "a1", "missing"}, &many); err != nil {
		t.Fatalf("GetMany on branch: %v", err)
	}
	if len(many) != 2 || many[0].ID != "a2" || many[1].ID != "a1" || many[1].Name != "Pump One" {
		t.Fatalf("GetMany = %+v, want [a2(branch), a1(v1)]", many)
	}

	// List merges branch + parent AsOf(tFork), excludes deleted a3, applies Where/OrderBy.
	var listed []*histAsset
	err = bq.List(branchCtx, "asset", query.ListQuery{
		Where:   query.Where{query.Eq("status", "active")},
		OrderBy: "id ASC",
	}, &listed)
	if err != nil {
		t.Fatalf("List on branch: %v", err)
	}
	if len(listed) != 1 || listed[0].ID != "a1" || listed[0].Name != "Pump One" {
		t.Fatalf("List active on branch = %+v, want [a1(v1)]", listed)
	}

	// Parent still sees its post-fork v2 a1!
	var parentA1 histAsset
	if err := bq.Get(parentCtx, "asset", "a1", &parentA1); err != nil {
		t.Fatalf("Get a1 on parent: %v", err)
	}
	if parentA1.Version != 2 || parentA1.Name != "Pump One Post-Fork" {
		t.Fatalf("parent a1 = %+v, want v2 Post-Fork", parentA1)
	}

	// Raw Query on a branch fails explicitly instead of returning un-branched SQL results.
	if err := bq.Query(branchCtx, &listed, "SELECT * FROM hist_assets"); !errors.Is(err, fabriqerr.ErrRawSQLUnsupported) {
		t.Fatalf("branch Query expected ErrRawSQLUnsupported, got %v", err)
	}

	// Grandchild branch inherits parent AsOf(min(forkedAt)) and honors branch-1 tombstone.
	tGrand := tAfter.Add(time.Minute)
	if _, err := bq.ForkTenant(branchCtx, "branch-2", tGrand); err != nil {
		t.Fatalf("ForkTenant grandchild: %v", err)
	}
	grandCtx := tenant.MustWithTenant(context.Background(), "branch-2")
	var grandA1 histAsset
	if err := bq.Get(grandCtx, "asset", "a1", &grandA1); err != nil {
		t.Fatalf("Get a1 on grandchild: %v", err)
	}
	if grandA1.Version != 1 || grandA1.Name != "Pump One" {
		t.Fatalf("grandchild a1 = %+v, want v1 Pump One", grandA1)
	}
	var grandA3 histAsset
	if err := bq.Get(grandCtx, "asset", "a3", &grandA3); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("grandchild a3 expected ErrNotFound (inherited tombstone), got (%+v, %v)", grandA3, err)
	}
}

func TestForkTenant_RejectsExistingTenantWithData(t *testing.T) {
	reg := testRegistry(t)
	rel := newMemRel()
	hs := history.NewMemoryHistoryStore()

	victimCtx := tenant.MustWithTenant(context.Background(), "victim")
	evilCtx := tenant.MustWithTenant(context.Background(), "evil")
	rel.put("victim", "asset", histAsset{
		ID: "v1", TenantID: "victim", Version: 1, Name: "Victim Secret", Status: "active",
	})

	bq := history.NewBranchedRelationalQuerier(rel, hs, reg)
	if _, ferr := bq.ForkTenant(evilCtx, "victim", time.Now().UTC()); !errors.Is(ferr, fabriqerr.ErrConflict) {
		t.Fatalf("expected ErrConflict when forking onto tenant with live data, got %v", ferr)
	}

	// History-only victim tenant (after live row is deleted) must also be rejected.
	rel.mu.Lock()
	delete(rel.rows, "victim")
	rel.mu.Unlock()
	if err := hs.Record(victimCtx, history.VersionRecord{
		TenantID: "victim", Entity: "asset", AggID: "v1", Version: 1,
		Op: "created", RecordedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	if _, ferr := bq.ForkTenant(evilCtx, "victim", time.Now().UTC()); !errors.Is(ferr, fabriqerr.ErrConflict) {
		t.Fatalf("expected ErrConflict when forking onto tenant with history only, got %v", ferr)
	}
}

func TestForkTenant_HonorsBranchAuthorizer(t *testing.T) {
	reg := testRegistry(t)
	rel := newMemRel()
	hs := history.NewMemoryHistoryStore()
	bq := history.NewBranchedRelationalQuerier(rel, hs, reg, history.WithBranchAuthorizer(history.RequireParentPrefix("__branch_")))

	parentCtx := tenant.MustWithTenant(context.Background(), "acme")
	if _, err := bq.ForkTenant(parentCtx, "other-tenant", time.Now().UTC()); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("expected permission_denied for unprefixed branch, got %v", err)
	}
	if _, err := bq.ForkTenant(parentCtx, "acme__branch_sandbox1", time.Now().UTC()); err != nil {
		t.Fatalf("expected prefixed branch allowed, got %v", err)
	}
}

type rlsSimBranchStore struct {
	mu       sync.Mutex
	branches map[string]history.Branch
}

func (s *rlsSimBranchStore) SaveBranch(_ context.Context, b history.Branch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.branches[b.BranchTenantID]; exists {
		return errors.New("ERROR: duplicate key value violates unique constraint (SQLSTATE 23505)")
	}
	s.branches[b.BranchTenantID] = b
	return nil
}

func (s *rlsSimBranchStore) GetBranch(ctx context.Context, branchTenantID string) (history.Branch, bool, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return history.Branch{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.branches[branchTenantID]
	if !ok || (b.BranchTenantID != tid && b.ParentTenantID != tid) {
		return history.Branch{}, false, nil
	}
	return b, true, nil
}

func (s *rlsSimBranchStore) ListBranches(ctx context.Context, parentTenantID string) ([]history.Branch, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []history.Branch
	for _, b := range s.branches {
		if b.ParentTenantID == parentTenantID && parentTenantID == tid {
			out = append(out, b)
		}
	}
	return out, nil
}

func TestForkTenant_RLSScopedBranchStoreDetectsForeignBranchCollision(t *testing.T) {
	reg := testRegistry(t)
	rel := newMemRel()
	hs := history.NewMemoryHistoryStore()
	bs := &rlsSimBranchStore{branches: map[string]history.Branch{}}
	bq := history.NewBranchedRelationalQuerier(rel, hs, reg, history.WithBranchStore(bs))

	betaCtx := tenant.MustWithTenant(context.Background(), "beta")
	alphaCtx := tenant.MustWithTenant(context.Background(), "alpha")

	if _, err := bq.ForkTenant(betaCtx, "shared-branch", time.Time{}); err != nil {
		t.Fatalf("beta ForkTenant: %v", err)
	}
	if _, err := bq.ForkTenant(alphaCtx, "shared-branch", time.Time{}); !errors.Is(err, fabriqerr.ErrConflict) {
		t.Fatalf("alpha colliding ForkTenant got %v, want errors.Is ErrConflict", err)
	}
}

// groveOnlyAsset intentionally omits json tags on SiteID/CreatedAt to match
// grove-only entity models whose event payloads are column-keyed.
type groveOnlyAsset struct {
	grove.BaseModel `grove:"table:grove_only_assets"`

	ID        string    `grove:"id,pk"`
	TenantID  string    `grove:"tenant_id,notnull"`
	Version   int64     `grove:"version,notnull"`
	SiteID    string    `grove:"site_id"`
	CreatedAt time.Time `grove:"created_at" json:"created_at"`
}

type groveOnlyRel struct {
	mu   sync.Mutex
	rows map[string]map[string]groveOnlyAsset
}

func newGroveOnlyRel() *groveOnlyRel {
	return &groveOnlyRel{rows: map[string]map[string]groveOnlyAsset{}}
}

func (m *groveOnlyRel) Get(ctx context.Context, entity, id string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[tid][id]
	if !ok {
		return &fabriqerr.NotFoundError{Entity: entity, ID: id}
	}
	*(into.(*groveOnlyAsset)) = row
	return nil
}

func (m *groveOnlyRel) GetMany(ctx context.Context, _ string, ids []string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*groveOnlyAsset
	for _, id := range ids {
		if row, ok := m.rows[tid][id]; ok {
			r := row
			out = append(out, &r)
		}
	}
	*(into.(*[]*groveOnlyAsset)) = out
	return nil
}

func (m *groveOnlyRel) List(ctx context.Context, _ string, _ query.ListQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*groveOnlyAsset
	for _, row := range m.rows[tid] {
		r := row
		out = append(out, &r)
	}
	*(into.(*[]*groveOnlyAsset)) = out
	return nil
}

func (m *groveOnlyRel) Query(context.Context, any, string, ...any) error {
	return fabriqerr.ErrRawSQLUnsupported
}

func TestBranchedRelationalQuerierDecodesGroveOnlyModels(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "grove_asset", Kind: registry.KindAggregate, Model: (*groveOnlyAsset)(nil)})

	base := newGroveOnlyRel()
	hist := history.NewMemoryHistoryStore()
	bq := history.NewBranchedRelationalQuerier(base, hist, reg)

	parentCtx := tenant.MustWithTenant(context.Background(), "parent")
	t1 := time.Date(2026, 12, 29, 8, 30, 0, 0, time.UTC)
	payload := json.RawMessage(`{"id":"g1","tenant_id":"parent","version":1,"site_id":"site-west","created_at":"2026-12-29T08:30:00Z"}`)
	if err := hist.Record(parentCtx, history.VersionRecord{
		TenantID: "parent", Entity: "grove_asset", AggID: "g1", Version: 1,
		Op: "created", Payload: payload, RecordedAt: t1,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	if _, err := bq.ForkTenant(parentCtx, "branch-grove", t1.Add(time.Minute)); err != nil {
		t.Fatalf("ForkTenant: %v", err)
	}
	branchCtx := tenant.MustWithTenant(context.Background(), "branch-grove")

	var got groveOnlyAsset
	if err := bq.Get(branchCtx, "grove_asset", "g1", &got); err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.SiteID != "site-west" || !got.CreatedAt.Equal(t1) || got.TenantID != "parent" {
		t.Fatalf("Get decoded = %+v, want site_id=site-west tenant_id=parent created_at=%s", got, t1)
	}

	var many []*groveOnlyAsset
	if err := bq.GetMany(branchCtx, "grove_asset", []string{"g1"}, &many); err != nil {
		t.Fatalf("GetMany: %v", err)
	}
	if len(many) != 1 || many[0].SiteID != "site-west" || !many[0].CreatedAt.Equal(t1) {
		t.Fatalf("GetMany decoded = %+v, want site-west and %s", many, t1)
	}

	var listed []*groveOnlyAsset
	if err := bq.List(branchCtx, "grove_asset", query.ListQuery{Where: query.Where{query.Eq("site_id", "site-west")}}, &listed); err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(listed) != 1 || listed[0].SiteID != "site-west" || !listed[0].CreatedAt.Equal(t1) {
		t.Fatalf("List decoded = %+v, want site-west and %s", listed, t1)
	}
}

type fakeCmdTx struct {
	store *fakeCmdStore
	stage []func()
}

func (tx *fakeCmdTx) CurrentVersion(_ context.Context, ent *registry.Entity, aggID string) (int64, error) {
	tx.store.mu.Lock()
	defer tx.store.mu.Unlock()
	return tx.store.versions[ent.Spec.Name+"/"+aggID], nil
}

func (tx *fakeCmdTx) ApplyChange(_ context.Context, ent *registry.Entity, op command.Op, aggID string, version int64, _ map[string]any) error {
	key := ent.Spec.Name + "/" + aggID
	tx.stage = append(tx.stage, func() {
		if op == command.OpDelete {
			delete(tx.store.versions, key)
			return
		}
		tx.store.versions[key] = version
	})
	return nil
}

func (tx *fakeCmdTx) AppendOutbox(_ context.Context, env event.Envelope) error {
	tx.stage = append(tx.stage, func() { tx.store.outbox = append(tx.store.outbox, env) })
	return nil
}

func (tx *fakeCmdTx) Exec(_ context.Context, sql string, args ...any) error {
	tx.stage = append(tx.stage, func() { tx.store.execs = append(tx.store.execs, sql+" "+strings.Join(make([]string, len(args)), ",")) })
	return nil
}

type fakeCmdStore struct {
	mu       sync.Mutex
	versions map[string]int64
	outbox   []event.Envelope
	execs    []string
}

func newFakeCmdStore() *fakeCmdStore {
	return &fakeCmdStore{versions: map[string]int64{}}
}

func (s *fakeCmdStore) InTenantTx(ctx context.Context, fn func(ctx context.Context, tx command.Tx) error) error {
	tx := &fakeCmdTx{store: s}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, commit := range tx.stage {
		commit()
	}
	return nil
}

type txRecordingHistoryStore struct {
	*history.MemoryHistoryStore
	recordCalls   int
	recordTxCalls int
	vetoErr       error
}

func (s *txRecordingHistoryStore) Record(ctx context.Context, rec history.VersionRecord) error {
	s.recordCalls++
	return s.MemoryHistoryStore.Record(ctx, rec)
}

func (s *txRecordingHistoryStore) RecordTx(ctx context.Context, tx command.Tx, rec history.VersionRecord) error {
	s.recordTxCalls++
	if s.vetoErr != nil {
		return s.vetoErr
	}
	if err := tx.Exec(ctx, "INSERT INTO fabriq_aggregate_history", rec.Entity, rec.AggID, rec.Version); err != nil {
		return err
	}
	return s.MemoryHistoryStore.Record(ctx, rec)
}

func TestLifecycleHookWithCommandExecutorAndTxRecorder(t *testing.T) {
	reg := testRegistry(t)
	cmdStore := newFakeCmdStore()
	histStore := &txRecordingHistoryStore{MemoryHistoryStore: history.NewMemoryHistoryStore()}
	hook := history.NewLifecycleHook(histStore, history.WithEntities("asset"))

	clock := time.Date(2026, 12, 29, 11, 0, 0, 0, time.UTC)
	exec, err := command.NewExecutor(reg, cmdStore,
		command.WithClock(func() time.Time {
			out := clock
			clock = clock.Add(time.Minute)
			return out
		}),
		command.WithHooks(hook),
	)
	if err != nil {
		t.Fatalf("NewExecutor: %v", err)
	}

	ctx := tenant.MustWithTenant(context.Background(), "acme")
	created, err := exec.Exec(ctx, command.Command{
		Entity:  "asset",
		Op:      command.OpCreate,
		AggID:   "a1",
		Payload: &histAsset{Name: "Pump 1", Status: "active"},
	})
	if err != nil {
		t.Fatalf("OpCreate: %v", err)
	}
	if _, err = exec.Exec(ctx, command.Command{
		Entity:  "asset",
		Op:      command.OpUpdate,
		AggID:   created.AggID,
		Payload: &histAsset{Name: "Pump 1B", Status: "idle"},
	}); err != nil {
		t.Fatalf("OpUpdate: %v", err)
	}
	if _, err = exec.Exec(ctx, command.Command{
		Entity: "asset",
		Op:     command.OpDelete,
		AggID:  created.AggID,
	}); err != nil {
		t.Fatalf("OpDelete: %v", err)
	}

	if histStore.recordCalls != 0 {
		t.Fatalf("expected Record NOT called when TxHistoryRecorder is implemented, got %d", histStore.recordCalls)
	}
	if histStore.recordTxCalls != 3 {
		t.Fatalf("recordTxCalls = %d, want 3", histStore.recordTxCalls)
	}
	if len(cmdStore.execs) != 3 {
		t.Fatalf("cmdStore.execs = %d, want 3", len(cmdStore.execs))
	}

	v1, err := histStore.GetAsOfVersion(ctx, "asset", "a1", 1)
	if err != nil || v1.Version != 1 || v1.Deleted {
		t.Fatalf("GetAsOfVersion(1) = (%+v, %v)", v1, err)
	}
	tCreate := time.Date(2026, 12, 29, 11, 0, 30, 0, time.UTC)
	atCreate, err := histStore.GetAsOfTime(ctx, "asset", "a1", tCreate)
	if err != nil || atCreate.Version != 1 {
		t.Fatalf("GetAsOfTime(create+30s) = (%+v, %v), want v1", atCreate, err)
	}
	v3, err := histStore.GetAsOfVersion(ctx, "asset", "a1", 3)
	if err != nil || !v3.Deleted {
		t.Fatalf("GetAsOfVersion(3) = (%+v, %v), want deleted", v3, err)
	}

	// Veto from RecordTx rolls back the command transaction.
	veto := errors.New("history veto")
	histStore.vetoErr = veto
	outboxBefore := len(cmdStore.outbox)
	if _, err := exec.Exec(ctx, command.Command{
		Entity:  "asset",
		Op:      command.OpCreate,
		AggID:   "a2",
		Payload: &histAsset{Name: "Blocked", Status: "active"},
	}); !errors.Is(err, veto) {
		t.Fatalf("expected veto error, got %v", err)
	}
	if len(cmdStore.outbox) != outboxBefore {
		t.Fatalf("outbox grew on veto rollback: %d -> %d", outboxBefore, len(cmdStore.outbox))
	}
	if cmdStore.versions["asset/a2"] != 0 {
		t.Fatalf("version persisted on veto rollback: %d", cmdStore.versions["asset/a2"])
	}
}
