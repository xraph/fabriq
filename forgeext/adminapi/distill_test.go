package adminapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/domain"
	"github.com/xraph/fabriq/fabriqtest"
)

// digestNodeSpec returns the typed digest_node entity spec (mirrors
// domain.Register's registration of the distillation Merkle-tree node). Its
// presence is the registry-derived "distillation plane configured" signal.
func digestNodeSpec() registry.EntitySpec {
	return registry.EntitySpec{
		Name:      agent.DigestEntity,
		Kind:      registry.KindAggregate,
		Model:     (*domain.DigestNode)(nil),
		Subscribe: []registry.Scope{registry.ByID, registry.ByTenant},
	}
}

// buildDistillWorld registers the typed digest_node entity (so the distillation
// plane reads as configured) on top of the standard widget world, then seeds a
// tiny three-level tree under the test tenant: an L2 tenant root → one L1 scope
// node → one L0 entity leaf. Seeding goes through the command executor with a
// typed *domain.DigestNode payload, exactly as the core Distiller does.
func buildDistillWorld(t *testing.T) *fabriqtest.World {
	t.Helper()
	reg := registry.New()
	if err := reg.Register(widgetSpec()); err != nil {
		t.Fatalf("register widget: %v", err)
	}
	if err := reg.Register(digestNodeSpec()); err != nil {
		t.Fatalf("register digest_node: %v", err)
	}
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate registry: %v", err)
	}

	world := fabriqtest.NewWorld(reg)
	exec, err := command.NewExecutor(reg, world.Store)
	if err != nil {
		t.Fatalf("new executor: %v", err)
	}
	ctx, err := tenant.WithTenant(t.Context(), testTenantID)
	if err != nil {
		t.Fatalf("with tenant: %v", err)
	}

	scopeID := agent.ScopeID("category", "tools")
	leafID := agent.L0ID("widget", "w1")
	rows := []*domain.DigestNode{
		{
			ID: agent.TenantRootID(), Version: 1, Level: agent.LevelTenant, Kind: agent.KindTenantNode,
			ContentHash: "ch-root", SemHash: "0000000000000001",
			ChildIDs: []string{scopeID}, ParentIDs: []string{},
		},
		{
			ID: scopeID, Version: 1, Level: agent.LevelScope, Kind: agent.KindScopeNode,
			ScopeName: "category", ScopeID: "tools",
			ContentHash: "ch-scope", SemHash: "0000000000000002",
			ChildIDs: []string{leafID}, ParentIDs: []string{agent.TenantRootID()},
		},
		{
			ID: leafID, Version: 1, Level: agent.LevelEntity, Kind: agent.KindEntityNode,
			SourceKind: "widget", SourceID: "w1",
			ContentHash: "ch-leaf", SemHash: "0000000000000003",
			ChildIDs: []string{}, ParentIDs: []string{scopeID},
		},
	}
	for _, n := range rows {
		if _, execErr := exec.Exec(ctx, command.Command{
			Entity:  agent.DigestEntity,
			Op:      command.OpUpsert,
			AggID:   n.ID,
			Payload: n,
		}); execErr != nil {
			t.Fatalf("seed digest node %s: %v", n.ID, execErr)
		}
	}
	return world
}

// TestDistillMap_NotConfigured verifies that GET /admin/distill/map returns 200
// with an empty node list when NO digest_node entity is registered (no
// distillation plane) — the map of a tenant with no digest data is simply empty.
func TestDistillMap_NotConfigured(t *testing.T) {
	world := buildTestWorld(t) // widget-only: no digest plane
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/distill/map")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body = %s", resp.StatusCode, body)
	}
	var got distillMapResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.RootID != agent.TenantRootID() {
		t.Errorf("rootId = %q, want %q", got.RootID, agent.TenantRootID())
	}
	if len(got.Nodes) != 0 {
		t.Errorf("nodes len = %d, want 0", len(got.Nodes))
	}
}

// TestDistillMap_Tree verifies that GET /admin/distill/map returns the seeded
// L2→L1→L0 tree, deterministically sorted by Level ascending then ID.
func TestDistillMap_Tree(t *testing.T) {
	world := buildDistillWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/distill/map")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body = %s", resp.StatusCode, body)
	}
	var got distillMapResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Nodes) != 3 {
		t.Fatalf("nodes len = %d, want 3 (root + scope + leaf)", len(got.Nodes))
	}
	// Sorted by Level ascending: L0 leaf, L1 scope, L2 root.
	wantLevels := []int{agent.LevelEntity, agent.LevelScope, agent.LevelTenant}
	for i, n := range got.Nodes {
		if n.Level != wantLevels[i] {
			t.Errorf("node[%d].level = %d, want %d", i, n.Level, wantLevels[i])
		}
		if n.ContentHash == "" {
			t.Errorf("node[%d] (%s) contentHash must not be empty", i, n.ID)
		}
	}
	if got.Nodes[2].ID != agent.TenantRootID() {
		t.Errorf("top node id = %q, want %q", got.Nodes[2].ID, agent.TenantRootID())
	}
	if got.Nodes[1].Kind != agent.KindScopeNode {
		t.Errorf("scope node kind = %q, want %q", got.Nodes[1].Kind, agent.KindScopeNode)
	}
}

// TestDistillNode_NotConfigured verifies that GET /admin/distill/node/:id
// returns 501 when no digest_node entity is registered (plane not configured).
func TestDistillNode_NotConfigured(t *testing.T) {
	world := buildTestWorld(t) // widget-only: no digest plane
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/distill/node/digest:2:tenant")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotImplemented {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 501, body = %s", resp.StatusCode, body)
	}
}

// TestDistillNode_Root verifies that GET /admin/distill/node/digest:2:tenant
// returns the root node with its single scope child.
func TestDistillNode_Root(t *testing.T) {
	world := buildDistillWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/distill/node/digest:2:tenant")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body = %s", resp.StatusCode, body)
	}
	var got distillNodeResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Node.ID != agent.TenantRootID() {
		t.Errorf("node id = %q, want %q", got.Node.ID, agent.TenantRootID())
	}
	if got.Node.Level != agent.LevelTenant {
		t.Errorf("node level = %d, want %d", got.Node.Level, agent.LevelTenant)
	}
	if len(got.Children) != 1 {
		t.Fatalf("children len = %d, want 1 (the scope node)", len(got.Children))
	}
	if got.Children[0].ID != agent.ScopeID("category", "tools") {
		t.Errorf("child id = %q, want scope node id", got.Children[0].ID)
	}
	if got.Children[0].Kind != agent.KindScopeNode {
		t.Errorf("child kind = %q, want %q", got.Children[0].Kind, agent.KindScopeNode)
	}
}

// TestDistillNode_NotFound verifies that GET /admin/distill/node/:id returns 404
// when the digest plane IS configured but the id names no node in the tree.
func TestDistillNode_NotFound(t *testing.T) {
	world := buildDistillWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/distill/node/digest:0:widget:nope")
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNotFound {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 404, body = %s", resp.StatusCode, body)
	}
}

func TestDistillMap_KnownHashesAndScope(t *testing.T) {
	world := buildDistillWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, `/admin/distill/map?scope=tools&knownHashes=%7B%22digest:1:scope:category:tools%22:%22ch-scope%22%7D`)
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 200, body = %s", resp.StatusCode, body)
	}
	var got distillMapResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got.Nodes) != 2 {
		t.Fatalf("expected 2 scoped nodes (scope + root), got %+v", got.Nodes)
	}
	if !got.Nodes[0].Unchanged {
		t.Fatalf("expected scope node to be marked unchanged, got %+v", got.Nodes[0])
	}
	if got.Nodes[1].Unchanged {
		t.Fatalf("expected root node to be changed, got %+v", got.Nodes[1])
	}

	// Bad knownHashes JSON returns 400.
	badResp := get(t, srv, `/admin/distill/map?knownHashes=not-json`)
	defer badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad knownHashes status = %d, want 400", badResp.StatusCode)
	}
}

func TestDistillNode_EnrichedChildMetadata(t *testing.T) {
	world := buildDistillWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	resp := get(t, srv, "/admin/distill/node/digest:2:tenant")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var got distillNodeResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Node.ChildCount != 1 {
		t.Fatalf("expected root childCount=1, got %+v", got.Node)
	}
	if got.Children[0].Level != agent.LevelScope || got.Children[0].ChildCount != 1 || got.Children[0].Scope != "tools" {
		t.Fatalf("expected enriched scope child metadata, got %+v", got.Children[0])
	}
}

func TestDistillResolve_ExactNearAndNotConfigured(t *testing.T) {
	world := buildDistillWorld(t)
	e := fakeBackedAdminExt(t, world)
	srv := buildServer(t, e)
	defer srv.Close()

	// Exact ContentHash lookup.
	resp := get(t, srv, "/admin/distill/resolve/ch-scope")
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("exact status = %d, want 200, body = %s", resp.StatusCode, body)
	}
	var exactGot distillResolveResponse
	if err := json.NewDecoder(resp.Body).Decode(&exactGot); err != nil {
		t.Fatalf("decode exact: %v", err)
	}
	if exactGot.Exact == nil || exactGot.Exact.ID != agent.ScopeID("category", "tools") {
		t.Fatalf("unexpected exact match: %+v", exactGot)
	}
	if exactGot.Near == nil {
		t.Fatal("near must be non-nil slice")
	}

	// Near SemHash lookup.
	nearResp := get(t, srv, "/admin/distill/resolve/0000000000000001")
	defer nearResp.Body.Close()
	if nearResp.StatusCode != http.StatusOK {
		t.Fatalf("near status = %d, want 200", nearResp.StatusCode)
	}
	var nearGot distillResolveResponse
	if err := json.NewDecoder(nearResp.Body).Decode(&nearGot); err != nil {
		t.Fatalf("decode near: %v", err)
	}
	if len(nearGot.Near) != 3 {
		t.Fatalf("expected 3 near SemHash matches, got %+v", nearGot.Near)
	}

	// Not configured returns 501.
	ncWorld := buildTestWorld(t)
	ncExt := fakeBackedAdminExt(t, ncWorld)
	ncSrv := buildServer(t, ncExt)
	defer ncSrv.Close()
	ncResp := get(t, ncSrv, "/admin/distill/resolve/ch-scope")
	defer ncResp.Body.Close()
	if ncResp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("unconfigured resolve status = %d, want 501", ncResp.StatusCode)
	}
}

func TestDistillLensesAndReground(t *testing.T) {
	world := buildDistillWorld(t)
	ctx, _ := tenant.WithTenant(context.Background(), testTenantID)
	// Seed shadow lens nodes under lens:security:*
	for _, n := range []struct {
		id       string
		level    int
		kind     string
		scope    string
		ch       string
		sh       string
		children []string
		parents  []string
	}{
		{id: "lens:security:digest:2:tenant", level: agent.LevelTenant, kind: agent.KindTenantNode, ch: "lch-root", sh: "0000000000000001", children: []string{"lens:security:digest:1:scope:category:tools"}},
		{id: "lens:security:digest:1:scope:category:tools", level: agent.LevelScope, kind: agent.KindScopeNode, scope: "tools", ch: "lch-scope", sh: "0000000000000002", parents: []string{"lens:security:digest:2:tenant"}},
	} {
		row := map[string]any{
			"id": n.id, "level": n.level, "kind": n.kind, "scope_id": n.scope,
			"content_hash": n.ch, "sem_hash": n.sh, "child_ids": n.children, "parent_ids": n.parents,
		}
		ent, _ := world.Registry.Get(agent.DigestEntity)
		m := ent.Binding.NewModel()
		if err := ent.Binding.Populate(m, row); err != nil {
			t.Fatal(err)
		}
		fab := fabriqtest.NewFabric(world)
		if _, err := fab.Exec(ctx, command.Command{Entity: agent.DigestEntity, Op: command.OpUpsert, AggID: n.id, Payload: m}); err != nil {
			t.Fatal(err)
		}
	}

	e := fakeBackedAdminExt(t, world)
	h := buildHandler(t, e)

	// Invalid lens name -> 400.
	if rec := doInProcess(t, h, http.MethodGet, "/admin/distill/lenses/UPPER/map", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid lens map status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}
	if rec := doInProcess(t, h, http.MethodGet, "/admin/distill/lenses/UPPER/node/digest:2:tenant", nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid lens node status = %d, want 400; body=%s", rec.Code, rec.Body.String())
	}

	// Valid lens map returns canonical stripped IDs.
	recMap := doInProcess(t, h, http.MethodGet, "/admin/distill/lenses/security/map", nil)
	if recMap.Code != http.StatusOK {
		t.Fatalf("lens map status = %d, want 200; body=%s", recMap.Code, recMap.Body.String())
	}
	var mapGot distillMapResponse
	if err := json.Unmarshal(recMap.Body.Bytes(), &mapGot); err != nil {
		t.Fatal(err)
	}
	if len(mapGot.Nodes) != 2 || strings.HasPrefix(mapGot.Nodes[0].ID, "lens:") {
		t.Fatalf("expected 2 stripped lens nodes, got %+v", mapGot.Nodes)
	}

	// Valid lens node drill-down returns 200 with canonical stripped child IDs; missing -> 404.
	recNode := doInProcess(t, h, http.MethodGet, "/admin/distill/lenses/security/node/digest:2:tenant", nil)
	if recNode.Code != http.StatusOK {
		t.Fatalf("lens node status = %d, want 200; body=%s", recNode.Code, recNode.Body.String())
	}
	var nodeGot distillNodeResponse
	if err := json.Unmarshal(recNode.Body.Bytes(), &nodeGot); err != nil {
		t.Fatal(err)
	}
	if nodeGot.Node.ID != agent.TenantRootID() || len(nodeGot.Children) != 1 || nodeGot.Children[0].ID != agent.ScopeID("category", "tools") {
		t.Fatalf("unexpected lens node response: %+v", nodeGot)
	}
	if rec404 := doInProcess(t, h, http.MethodGet, "/admin/distill/lenses/security/node/digest:0:missing:x", nil); rec404.Code != http.StatusNotFound {
		t.Fatalf("missing lens node status = %d, want 404", rec404.Code)
	}

	// POST /admin/distill/reground: turn 1 returns changed nodes + nextCursor; turn 2 reports unchanged.
	recReg1 := doInProcess(t, h, http.MethodPost, "/admin/distill/reground", strings.NewReader(`{}`))
	if recReg1.Code != http.StatusOK {
		t.Fatalf("reground turn 1 status = %d, want 200; body=%s", recReg1.Code, recReg1.Body.String())
	}
	var d1 agent.RegroundDelta
	if err := json.Unmarshal(recReg1.Body.Bytes(), &d1); err != nil {
		t.Fatal(err)
	}
	if len(d1.Changed) == 0 || d1.NextCursor == "" {
		t.Fatalf("expected changed nodes and nextCursor, got %+v", d1)
	}
	recReg2 := doInProcess(t, h, http.MethodPost, "/admin/distill/reground", strings.NewReader(`{"cursor":"`+d1.NextCursor+`"}`))
	if recReg2.Code != http.StatusOK {
		t.Fatalf("reground turn 2 status = %d, want 200; body=%s", recReg2.Code, recReg2.Body.String())
	}
	var d2 agent.RegroundDelta
	if err := json.Unmarshal(recReg2.Body.Bytes(), &d2); err != nil {
		t.Fatal(err)
	}
	if len(d2.Changed) != 0 || d2.Unchanged == 0 {
		t.Fatalf("expected unchanged delta on turn 2, got %+v", d2)
	}

	// Bad cursor -> 400.
	if recBad := doInProcess(t, h, http.MethodPost, "/admin/distill/reground", strings.NewReader(`{"cursor":"!!!not-base64!!!"}`)); recBad.Code != http.StatusBadRequest {
		t.Fatalf("bad cursor status = %d, want 400; body=%s", recBad.Code, recBad.Body.String())
	}
}
