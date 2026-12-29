package wardenauthz_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/xraph/forge"
	"github.com/xraph/grove"
	"github.com/xraph/warden"
	"github.com/xraph/warden/assignment"
	"github.com/xraph/warden/id"
	"github.com/xraph/warden/permission"
	wpolicy "github.com/xraph/warden/policy"
	"github.com/xraph/warden/relation"
	"github.com/xraph/warden/role"
	"github.com/xraph/warden/store"
	"github.com/xraph/warden/store/memory"

	"github.com/xraph/fabriq/adapters/wardenauthz"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/policy"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type dpAsset struct {
	grove.BaseModel `grove:"table:dp_assets"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version         int64  `grove:"version,notnull" json:"version"`
	ScopeID         string `grove:"scope_id" json:"scope_id"`
	SiteID          string `grove:"site_id,notnull" json:"site_id"`
	Classification  string `grove:"classification" json:"classification"`
	Name            string `grove:"name,notnull" json:"name"`
}

func newDPTestSetup(t *testing.T) (*warden.Engine, *memory.Store, *registry.Registry, *fabriqtest.World, query.Fabric, context.Context) {
	t.Helper()
	ms := memory.New()
	eng, err := warden.NewEngine(warden.WithStore(ms))
	if err != nil {
		t.Fatal(err)
	}
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:  "asset",
		Model: (*dpAsset)(nil),
	})
	if err = reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := fabriqtest.NewWorld(reg)
	fab := fabriqtest.NewFabric(w)
	ctx := tenant.MustWithTenant(context.Background(), "t1")
	ctx = warden.WithTenant(ctx, "app1", "t1")
	return eng, ms, reg, w, fab, ctx
}

func subjectCtx(idVal string, attrs map[string]any) wardenauthz.DataPlaneOption {
	return wardenauthz.WithDataPlaneSubjectFunc(func(context.Context) warden.Subject {
		return warden.Subject{Kind: warden.SubjectUser, ID: idVal, Attributes: attrs}
	})
}

func mustGrantRole(t *testing.T, ctx context.Context, ms *memory.Store, slug, subjectID string, perms ...permission.Permission) id.RoleID {
	t.Helper()
	roleID := id.NewRoleID()
	if err := ms.CreateRole(ctx, &role.Role{ID: roleID, TenantID: "t1", Name: slug, Slug: slug}); err != nil {
		t.Fatal(err)
	}
	for _, p := range perms {
		p.ID = id.NewPermissionID()
		p.TenantID = "t1"
		if err := ms.CreatePermission(ctx, &p); err != nil {
			t.Fatal(err)
		}
		if err := ms.AttachPermission(ctx, "t1", roleID, permission.Ref{Name: p.Name}); err != nil {
			t.Fatal(err)
		}
	}
	if err := ms.CreateAssignment(ctx, &assignment.Assignment{
		TenantID:    "t1",
		RoleID:      roleID,
		SubjectKind: string(warden.SubjectUser),
		SubjectID:   subjectID,
	}); err != nil {
		t.Fatal(err)
	}
	return roleID
}

func TestDataPlane_FailClosedSemantics(t *testing.T) {
	eng, _, reg, _, _, _ := newDPTestSetup(t)
	dp := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), wardenauthz.WithAppID("app1"))

	// Missing tenant on ctx fails closed.
	if dec, err := dp.AuthorizeRead(context.Background(), "asset"); err == nil || !dec.IsDeny() {
		t.Fatalf("missing tenant AuthorizeRead = (%+v, %v), want deny + err", dec, err)
	}

	// Tenant mismatch between fabriq tenant and warden tenant fails closed.
	mismatch := tenant.MustWithTenant(context.Background(), "t1")
	mismatch = warden.WithTenant(mismatch, "app1", "t2")
	if dec, err := dp.AuthorizeRead(mismatch, "asset"); err == nil || !dec.IsDeny() {
		t.Fatalf("tenant mismatch AuthorizeRead = (%+v, %v), want deny + err", dec, err)
	}

	// Empty subject ID fails closed.
	ctx := tenant.MustWithTenant(context.Background(), "t1")
	emptySubj := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), wardenauthz.WithAppID("app1"), subjectCtx("", nil))
	if dec, err := emptySubj.AuthorizeRead(ctx, "asset"); err != nil || !dec.IsDeny() {
		t.Fatalf("empty subject AuthorizeRead = (%+v, %v), want deny", dec, err)
	}
	if err := emptySubj.AuthorizeWrite(ctx, command.Command{Entity: "asset", Op: command.OpCreate}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("empty subject AuthorizeWrite code = %q, want permission_denied (err=%v)", fabriqerr.CodeOf(err), err)
	}

	// Unknown user with no grants fails closed (default deny).
	anon := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), wardenauthz.WithAppID("app1"))
	if dec, err := anon.AuthorizeRead(ctx, "asset"); err != nil || !dec.IsDeny() {
		t.Fatalf("anonymous AuthorizeRead = (%+v, %v), want deny", dec, err)
	}
}

func TestDataPlane_TenantAdminShortcut(t *testing.T) {
	eng, ms, reg, _, _, ctx := newDPTestSetup(t)
	mustGrantRole(t, ctx, ms, "tenant-admin", "admin1")

	ctx = forge.WithUserID(ctx, "admin1")
	dp := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg))

	dec, err := dp.AuthorizeRead(ctx, "asset")
	if err != nil || !dec.AllowAll || dec.IsDeny() {
		t.Fatalf("admin AuthorizeRead(asset) = (%+v, %v), want AllowAll", dec, err)
	}
	wild, err := dp.AuthorizeRead(ctx, policy.EntityWildcard)
	if err != nil || !wild.AllowAll {
		t.Fatalf("admin AuthorizeRead(*) = (%+v, %v), want AllowAll", wild, err)
	}
	if err := dp.AuthorizeWrite(ctx, command.Command{Entity: "asset", Op: command.OpDelete, AggID: "a1"}); err != nil {
		t.Fatalf("admin AuthorizeWrite failed: %v", err)
	}
}

func assetIDs(items []dpAsset) []string {
	ids := make([]string, len(items))
	for i, a := range items {
		ids[i] = a.ID
	}
	return ids
}

func TestDataPlane_RBACWithRowLevelABACDenyAndNullSafety(t *testing.T) {
	eng, ms, reg, _, fab, ctx := newDPTestSetup(t)
	mustGrantRole(t, ctx, ms, "reader", "alice",
		permission.Permission{Name: "asset:read", Resource: "asset", Action: "read"},
	)
	if err := ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "deny-secret",
		Effect:    wpolicy.EffectDeny,
		IsActive:  true,
		Actions:   []string{"read"},
		Resources: []string{"asset:*"},
		Conditions: []wpolicy.Condition{
			{ID: id.NewConditionID(), Field: "resource.classification", Operator: wpolicy.OpEquals, Value: "secret"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	_, err := fab.ExecBatch(ctx, []command.Command{
		{Entity: "asset", Op: command.OpCreate, AggID: "a1", Payload: &dpAsset{SiteID: "s1", Classification: "public", Name: "Public"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a2", Payload: &dpAsset{SiteID: "s1", Classification: "secret", Name: "Secret"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a3", Payload: &dpAsset{SiteID: "s1", Classification: "", Name: "Unclassified"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	dp := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), subjectCtx("alice", nil))
	wrapped := policy.Wrap(fab, reg, dp)

	var got []dpAsset
	if err := wrapped.Relational().List(ctx, "asset", query.ListQuery{}, &got); err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if ids := assetIDs(got); !reflect.DeepEqual(ids, []string{"a1", "a3"}) {
		t.Fatalf("List ids = %v, want [a1 a3] (a2 secret excluded, a3 non-secret preserved)", ids)
	}
}

func TestDataPlane_UncompilableDenyFailsClosed(t *testing.T) {
	eng, ms, reg, _, _, ctx := newDPTestSetup(t)
	mustGrantRole(t, ctx, ms, "reader", "alice",
		permission.Permission{Name: "asset:read", Resource: "asset", Action: "read"},
	)
	if err := ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "deny-regex",
		Effect:    wpolicy.EffectDeny,
		IsActive:  true,
		Actions:   []string{"read"},
		Resources: []string{"asset:*"},
		Conditions: []wpolicy.Condition{
			{ID: id.NewConditionID(), Field: "resource.name", Operator: wpolicy.OpRegex, Value: "^secret"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	dp := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), subjectCtx("alice", nil))
	dec, err := dp.AuthorizeRead(ctx, "asset")
	if err != nil || !dec.IsDeny() {
		t.Fatalf("uncompilable deny AuthorizeRead = (%+v, %v), want DenyAll", dec, err)
	}
}

func TestDataPlane_ABACAllowAndReBACUnion(t *testing.T) {
	eng, ms, reg, _, fab, ctx := newDPTestSetup(t)
	// ABAC allow for site_id == "s1" (mapped from resource.site -> site_id via WithColumnMap).
	if err := ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "allow-s1",
		Effect:    wpolicy.EffectAllow,
		IsActive:  true,
		Subjects:  []wpolicy.SubjectMatch{{Kind: "user", ID: "bob"}},
		Actions:   []string{"read"},
		Resources: []string{"asset:*"},
		Conditions: []wpolicy.Condition{
			{ID: id.NewConditionID(), Field: "resource.attributes.site", Operator: wpolicy.OpEquals, Value: "s1"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	// ReBAC direct viewer grant on a2 (which is in s2).
	if err := ms.CreateRelation(ctx, &relation.Tuple{
		ID:          id.NewRelationID(),
		TenantID:    "t1",
		ObjectType:  "asset",
		ObjectID:    "a2",
		Relation:    "viewer",
		SubjectType: string(warden.SubjectUser),
		SubjectID:   "bob",
	}); err != nil {
		t.Fatal(err)
	}
	// Expired/future policy must be ignored.
	future := time.Now().Add(time.Hour)
	if err := ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "future-allow-s3",
		Effect:    wpolicy.EffectAllow,
		IsActive:  true,
		NotBefore: &future,
		Subjects:  []wpolicy.SubjectMatch{{Kind: "user", ID: "bob"}},
		Actions:   []string{"read"},
		Resources: []string{"asset:*"},
		Conditions: []wpolicy.Condition{
			{ID: id.NewConditionID(), Field: "resource.site_id", Operator: wpolicy.OpEquals, Value: "s3"},
		},
	}); err != nil {
		t.Fatal(err)
	}

	_, err := fab.ExecBatch(ctx, []command.Command{
		{Entity: "asset", Op: command.OpCreate, AggID: "a1", Payload: &dpAsset{SiteID: "s1", Name: "One"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a2", Payload: &dpAsset{SiteID: "s2", Name: "Two"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a3", Payload: &dpAsset{SiteID: "s2", Name: "Three"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a4", Payload: &dpAsset{SiteID: "s3", Name: "Four"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	dp := wardenauthz.NewDataPlane(eng,
		wardenauthz.WithRegistry(reg),
		wardenauthz.WithColumnMap(map[string]string{"site": "site_id"}),
		subjectCtx("bob", nil),
	)
	wrapped := policy.Wrap(fab, reg, dp)

	var got []dpAsset
	if err := wrapped.Relational().List(ctx, "asset", query.ListQuery{}, &got); err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if ids := assetIDs(got); !reflect.DeepEqual(ids, []string{"a1", "a2"}) {
		t.Fatalf("List ids = %v, want [a1 a2] (union of ABAC s1 + ReBAC a2)", ids)
	}
}

func TestDataPlane_AttributeFilterAndScopeAndWrite(t *testing.T) {
	eng, ms, reg, _, fab, ctx := newDPTestSetup(t)
	mustGrantRole(t, ctx, ms, "operator", "carol",
		permission.Permission{Name: "asset:read", Resource: "asset", Action: "read"},
		permission.Permission{Name: "asset:create", Resource: "asset", Action: "create"},
		permission.Permission{Name: "asset:delete", Resource: "asset", Action: "delete"},
	)

	sctx := tenant.MustWithScope(ctx, "proj-1")
	_, err := fab.ExecBatch(sctx, []command.Command{
		{Entity: "asset", Op: command.OpCreate, AggID: "a1", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s1", Name: "In"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a2", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s2", Name: "WrongSite"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Missing required subject attribute fails closed on read and delete writes.
	dpMissing := wardenauthz.NewDataPlane(eng,
		wardenauthz.WithRegistry(reg),
		wardenauthz.WithAttributeFilter("site_id", "site_id"),
		subjectCtx("carol", nil),
	)
	if dec, rerr := dpMissing.AuthorizeRead(sctx, "asset"); rerr != nil || !dec.IsDeny() {
		t.Fatalf("missing attribute AuthorizeRead = (%+v, %v), want deny", dec, rerr)
	}
	if err = dpMissing.AuthorizeWrite(sctx, command.Command{Entity: "asset", Op: command.OpDelete, AggID: "a1"}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("missing attribute delete AuthorizeWrite code = %q, want permission_denied (err=%v)", fabriqerr.CodeOf(err), err)
	}

	dp := wardenauthz.NewDataPlane(eng,
		wardenauthz.WithRegistry(reg),
		wardenauthz.WithAttributeFilter("site_id", "site_id"),
		subjectCtx("carol", map[string]any{"site_id": []string{"s1"}}),
	)
	wrapped := policy.Wrap(fab, reg, dp)

	var got []dpAsset
	if err = wrapped.Relational().List(sctx, "asset", query.ListQuery{}, &got); err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(got) != 1 || got[0].ID != "a1" {
		t.Fatalf("List = %+v, want [a1]", got)
	}

	// Write allowed for matching site_id, denied for foreign site_id.
	if _, err = wrapped.Exec(sctx, command.Command{Entity: "asset", Op: command.OpCreate, AggID: "a3", Payload: &dpAsset{SiteID: "s1", Name: "OK"}}); err != nil {
		t.Fatalf("matching write failed: %v", err)
	}
	if _, err = wrapped.Exec(sctx, command.Command{Entity: "asset", Op: command.OpCreate, AggID: "a4", Payload: &dpAsset{SiteID: "s2", Name: "Blocked"}}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("foreign site write code = %q, want permission_denied (err=%v)", fabriqerr.CodeOf(err), err)
	}
}

type failingRoleStore struct {
	store.Store
	err error
}

func (f failingRoleStore) ListRolesForSubject(context.Context, string, []string, string, string) ([]id.RoleID, error) {
	return nil, f.err
}

func TestDataPlane_StoreErrorFailsClosed(t *testing.T) {
	boom := errors.New("db down")
	eng, err := warden.NewEngine(warden.WithStore(failingRoleStore{Store: memory.New(), err: boom}))
	if err != nil {
		t.Fatal(err)
	}
	dp := wardenauthz.NewDataPlane(eng, subjectCtx("alice", nil))
	ctx := warden.WithTenant(context.Background(), "app1", "t1")

	if dec, rerr := dp.AuthorizeRead(ctx, "asset"); !errors.Is(rerr, boom) || !dec.IsDeny() {
		t.Fatalf("store error AuthorizeRead = (%+v, %v), want deny + boom", dec, rerr)
	}
	if werr := dp.AuthorizeWrite(ctx, command.Command{Entity: "asset", Op: command.OpCreate}); !errors.Is(werr, boom) {
		t.Fatalf("store error AuthorizeWrite = %v, want boom", werr)
	}
}

func TestDataPlane_InstanceScopedABACPolicies(t *testing.T) {
	eng, ms, reg, _, fab, ctx := newDPTestSetup(t)
	mustGrantRole(t, ctx, ms, "reader", "alice",
		permission.Permission{Name: "asset:read", Resource: "asset", Action: "read"},
	)
	if err := ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "deny-a2",
		Effect:    wpolicy.EffectDeny,
		IsActive:  true,
		Actions:   []string{"read"},
		Resources: []string{"asset:a2"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "allow-a3",
		Effect:    wpolicy.EffectAllow,
		IsActive:  true,
		Subjects:  []wpolicy.SubjectMatch{{Kind: "user", ID: "bob"}},
		Actions:   []string{"read"},
		Resources: []string{"asset:a3"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := fab.ExecBatch(ctx, []command.Command{
		{Entity: "asset", Op: command.OpCreate, AggID: "a1", Payload: &dpAsset{SiteID: "s1", Name: "One"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a2", Payload: &dpAsset{SiteID: "s1", Name: "Two"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a3", Payload: &dpAsset{SiteID: "s2", Name: "Three"}},
	}); err != nil {
		t.Fatal(err)
	}

	aliceDP := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), subjectCtx("alice", nil))
	var aliceGot []dpAsset
	if err := policy.Wrap(fab, reg, aliceDP).Relational().List(ctx, "asset", query.ListQuery{}, &aliceGot); err != nil {
		t.Fatalf("alice List failed: %v", err)
	}
	if aliceIDs := assetIDs(aliceGot); !reflect.DeepEqual(aliceIDs, []string{"a1", "a3"}) {
		t.Fatalf("alice ids = %v, want [a1 a3] (a2 explicitly denied by asset:a2 policy)", aliceIDs)
	}

	bobDP := wardenauthz.NewDataPlane(eng, wardenauthz.WithRegistry(reg), subjectCtx("bob", nil))
	var bobGot []dpAsset
	if err := policy.Wrap(fab, reg, bobDP).Relational().List(ctx, "asset", query.ListQuery{}, &bobGot); err != nil {
		t.Fatalf("bob List failed: %v", err)
	}
	if bobIDs := assetIDs(bobGot); !reflect.DeepEqual(bobIDs, []string{"a3"}) {
		t.Fatalf("bob ids = %v, want [a3] (granted by asset:a3 policy)", bobIDs)
	}
}

func TestDataPlane_AdversarialPatchScopeAndCrossRowWriteDenied(t *testing.T) {
	eng, ms, reg, _, fab, ctx := newDPTestSetup(t)
	mustGrantRole(t, ctx, ms, "operator", "carol",
		permission.Permission{Name: "asset:read", Resource: "asset", Action: "read"},
		permission.Permission{Name: "asset:create", Resource: "asset", Action: "create"},
		permission.Permission{Name: "asset:update", Resource: "asset", Action: "update"},
		permission.Permission{Name: "asset:delete", Resource: "asset", Action: "delete"},
		permission.Permission{Name: "asset:upsert", Resource: "asset", Action: "upsert"},
	)

	sctx := tenant.MustWithScope(ctx, "proj-1")
	sctx2 := tenant.MustWithScope(ctx, "proj-2")
	_, err := fab.ExecBatch(sctx, []command.Command{
		{Entity: "asset", Op: command.OpCreate, AggID: "a1", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s1", Classification: "public", Name: "In"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a2", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s2", Classification: "public", Name: "ForeignSite"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a_sec", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s1", Classification: "secret", Name: "Secret"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fab.Exec(sctx2, command.Command{Entity: "asset", Op: command.OpCreate, AggID: "a_proj2", Payload: &dpAsset{ScopeID: "proj-2", SiteID: "s1", Classification: "public", Name: "ForeignScope"}}); err != nil {
		t.Fatal(err)
	}

	dp := wardenauthz.NewDataPlane(eng,
		wardenauthz.WithRegistry(reg),
		wardenauthz.WithAttributeFilter("site_id", "site_id"),
		wardenauthz.WithRelational(fab.Relational()),
		subjectCtx("carol", map[string]any{"site_id": []string{"s1"}}),
	)
	wrapped := policy.Wrap(fab, reg, dp)

	// Allowed: OpPatch on a1 changing only non-constrained field maps to "update" action.
	if _, err = wrapped.Exec(sctx, command.Command{
		Entity: "asset",
		Op:     command.OpPatch,
		AggID:  "a1",
		Patch:  map[string]any{"name": "Renamed"},
	}); err != nil {
		t.Fatalf("allowed OpPatch on a1 failed: %v", err)
	}

	deniedCases := []struct {
		name string
		cmd  command.Command
	}{
		{
			name: "patch moves a1 to foreign site s2",
			cmd:  command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a1", Patch: map[string]any{"site_id": "s2"}},
		},
		{
			name: "patch nulls constrained site_id",
			cmd:  command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a1", Patch: map[string]any{"site_id": nil}},
		},
		{
			name: "patch moves a1 to foreign scope proj-2",
			cmd:  command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a1", Patch: map[string]any{"scope_id": "proj-2"}},
		},
		{
			name: "create directly in foreign scope proj-2",
			cmd:  command.Command{Entity: "asset", Op: command.OpCreate, AggID: "a_evil", Payload: &dpAsset{ScopeID: "proj-2", SiteID: "s1", Name: "CrossScopeCreate"}},
		},
		{
			name: "create with nil payload when attr filter set",
			cmd:  command.Command{Entity: "asset", Op: command.OpCreate, AggID: "a_nil", Payload: nil},
		},
		{
			name: "delete foreign site a2",
			cmd:  command.Command{Entity: "asset", Op: command.OpDelete, AggID: "a2"},
		},
		{
			name: "update foreign site a2",
			cmd:  command.Command{Entity: "asset", Op: command.OpUpdate, AggID: "a2", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s1", Name: "Hijack"}},
		},
		{
			name: "patch foreign site a2",
			cmd:  command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a2", Patch: map[string]any{"site_id": "s1"}},
		},
		{
			name: "delete foreign scope a_proj2",
			cmd:  command.Command{Entity: "asset", Op: command.OpDelete, AggID: "a_proj2"},
		},
		{
			name: "update foreign scope a_proj2",
			cmd:  command.Command{Entity: "asset", Op: command.OpUpdate, AggID: "a_proj2", Payload: &dpAsset{ScopeID: "proj-1", SiteID: "s1", Name: "Hijack"}},
		},
		{
			name: "patch foreign scope a_proj2",
			cmd:  command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a_proj2", Patch: map[string]any{"scope_id": "proj-1"}},
		},
	}
	for _, tc := range deniedCases {
		if _, werr := wrapped.Exec(sctx, tc.cmd); fabriqerr.CodeOf(werr) != fabriqerr.CodePermissionDenied {
			t.Errorf("%s: got err=%v (code=%q), want permission_denied", tc.name, werr, fabriqerr.CodeOf(werr))
		}
	}

	// Verify foreign-scope row a_proj2 remains completely intact under proj-2.
	var intactProj2 dpAsset
	if gerr := fab.Relational().Get(sctx2, "asset", "a_proj2", &intactProj2); gerr != nil {
		t.Fatalf("a_proj2 in proj-2 was deleted or corrupted: %v", gerr)
	}
	if intactProj2.ScopeID != "proj-2" || intactProj2.Name != "ForeignScope" || intactProj2.Version != 1 {
		t.Fatalf("a_proj2 in proj-2 was modified: %+v", intactProj2)
	}

	// ABAC deny on action "update" for classification=="secret" must block OpPatch
	// even when "classification" is omitted from the patch map.
	if err = ms.CreatePolicy(ctx, &wpolicy.Policy{
		ID:        id.NewPolicyID(),
		TenantID:  "t1",
		Name:      "deny-update-secret",
		Effect:    wpolicy.EffectDeny,
		IsActive:  true,
		Actions:   []string{"update"},
		Resources: []string{"asset:*"},
		Conditions: []wpolicy.Condition{
			{ID: id.NewConditionID(), Field: "resource.classification", Operator: wpolicy.OpEquals, Value: "secret"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if werr := dp.AuthorizeWrite(sctx, command.Command{
		Entity: "asset",
		Op:     command.OpPatch,
		AggID:  "a_sec",
		Patch:  map[string]any{"name": "Bypass"},
	}); fabriqerr.CodeOf(werr) != fabriqerr.CodePermissionDenied {
		t.Fatalf("OpPatch omitting secret classification: got err=%v (code=%q), want permission_denied", werr, fabriqerr.CodeOf(werr))
	}
}
