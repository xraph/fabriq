package fabriqtest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type ftSite struct {
	grove.BaseModel `grove:"table:sites"`

	ID       string `grove:"id,pk"`
	TenantID string `grove:"tenant_id,notnull"`
	Version  int64  `grove:"version,notnull"`
	Name     string `grove:"name,notnull"`
}

type ftAsset struct {
	grove.BaseModel `grove:"table:assets"`

	ID       string `grove:"id,pk"`
	TenantID string `grove:"tenant_id,notnull"`
	Version  int64  `grove:"version,notnull"`
	Name     string `grove:"name,notnull"`
	SiteID   string `grove:"site_id"`
	ParentID string `grove:"parent_id"`
}

func ftRegistry(t testing.TB) *registry.Registry {
	t.Helper()
	r := registry.New()
	r.MustRegister(registry.EntitySpec{
		Name: "site", Kind: registry.KindAggregate, Model: (*ftSite)(nil), GraphNode: "Site",
		Search:    registry.SearchSpec{Index: "sites", Fields: []string{"name"}},
		Subscribe: []registry.Scope{registry.ByID, registry.ByTenant},
	})
	r.MustRegister(registry.EntitySpec{
		Name: "asset", Kind: registry.KindAggregate, Model: (*ftAsset)(nil), GraphNode: "Asset",
		Edges: []registry.EdgeSpec{
			{Field: "site_id", Rel: "LOCATED_AT", Target: "site"},
			{Field: "parent_id", Rel: "CHILD_OF", Target: "asset"},
		},
		Search:    registry.SearchSpec{Index: "assets", Fields: []string{"name"}},
		Subscribe: []registry.Scope{registry.ByID, registry.ByField("site", "site_id"), registry.ByTenant},
	})
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	return r
}

func ftCtx(t testing.TB, tid string) context.Context {
	t.Helper()
	ctx, err := tenant.WithTenant(context.Background(), tid)
	if err != nil {
		t.Fatal(err)
	}
	return ctx
}

// --- World: command store + relational share one memory ---------------------

func TestWorld_ExecThenRelationalGet(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	x, err := command.NewExecutor(w.Registry, w.Store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := ftCtx(t, "acme")

	res, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, Payload: &ftSite{Name: "Plant A"}})
	if err != nil {
		t.Fatal(err)
	}

	var got ftSite
	if err := w.Rel.Get(ctx, "site", res.AggID, &got); err != nil {
		t.Fatalf("Rel.Get: %v", err)
	}
	if got.Name != "Plant A" || got.Version != 1 || got.TenantID != "acme" || got.ID != res.AggID {
		t.Fatalf("got %+v", got)
	}
	if len(w.Store.Outbox()) != 1 {
		t.Fatalf("outbox = %d", len(w.Store.Outbox()))
	}
}

func TestWorld_TenantIsolation(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	x, _ := command.NewExecutor(w.Registry, w.Store)

	res, err := x.Exec(ftCtx(t, "acme"), command.Command{Entity: "site", Op: command.OpCreate, Payload: &ftSite{Name: "Secret"}})
	if err != nil {
		t.Fatal(err)
	}

	var leak ftSite
	err = w.Rel.Get(ftCtx(t, "rival"), "site", res.AggID, &leak)
	if !errors.Is(err, fabriqtest.ErrFakeNotFound) {
		t.Fatalf("cross-tenant read must be not-found, got %v (leak=%+v)", err, leak)
	}
}

func TestFakeRelational_GetManyPreservesIDOrder(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	x, _ := command.NewExecutor(w.Registry, w.Store)
	ctx := ftCtx(t, "acme")

	ids := make([]string, 3)
	for i, name := range []string{"A", "B", "C"} {
		res, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, Payload: &ftSite{Name: name}})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = res.AggID
	}

	var got []*ftSite
	if err := w.Rel.GetMany(ctx, "site", []string{ids[2], ids[0], "missing"}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != ids[2] || got[1].ID != ids[0] {
		t.Fatalf("GetMany order/skip wrong: %+v", got)
	}
}

func TestFakeRelational_ListFilterAndLimit(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	x, _ := command.NewExecutor(w.Registry, w.Store)
	ctx := ftCtx(t, "acme")

	site, _ := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, Payload: &ftSite{Name: "S"}})
	for _, name := range []string{"P1", "P2", "P3"} {
		if _, err := x.Exec(ctx, command.Command{Entity: "asset", Op: command.OpCreate,
			Payload: &ftAsset{Name: name, SiteID: site.AggID}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := x.Exec(ctx, command.Command{Entity: "asset", Op: command.OpCreate,
		Payload: &ftAsset{Name: "elsewhere"}}); err != nil {
		t.Fatal(err)
	}

	var got []*ftAsset
	if err := w.Rel.List(ctx, "asset", query.ListQuery{
		Where: query.Eqs(map[string]any{"site_id": site.AggID}), Limit: 2,
	}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("List = %d rows, want 2 (limit)", len(got))
	}
	for _, a := range got {
		if a.SiteID != site.AggID {
			t.Fatalf("filter leak: %+v", a)
		}
	}
}

// --- FakeGraph ---------------------------------------------------------------

func TestFakeGraph_MutationsAndVersionGating(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")
	target := registry.GraphName("acme")

	muts := []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Pump", "version": 2}, Version: 2},
		projection.EdgeUpsert{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S1", Version: 2},
	}
	if err := w.Graph.ApplyMutations(ctx, target, muts); err != nil {
		t.Fatal(err)
	}

	// Stale mutation (v1) must be ignored — idempotency gate.
	stale := []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "OLD", "version": 1}, Version: 1},
	}
	if err := w.Graph.ApplyMutations(ctx, target, stale); err != nil {
		t.Fatal(err)
	}

	node, ok := w.Graph.Node(target, "Asset", "A1")
	if !ok || node.Props["name"] != "Pump" {
		t.Fatalf("stale write won: %+v", node)
	}
	if !w.Graph.HasEdge(target, "LOCATED_AT", "Asset", "A1", "Site", "S1") {
		t.Fatal("edge missing")
	}

	// Delete detaches.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeDelete{Label: "Asset", ID: "A1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Node(target, "Asset", "A1"); ok {
		t.Fatal("node survived delete")
	}
	if w.Graph.HasEdge(target, "LOCATED_AT", "Asset", "A1", "Site", "S1") {
		t.Fatal("edge survived detach-delete")
	}
}

func TestFakeGraph_StaleDeleteLabelsAndReifiedEdges(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")
	target := registry.GraphName("acme")

	// Seed node v3 with extra label Pump.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Pump"}, ID: "A1", Props: map[string]any{"name": "P"}, Version: 3},
	}); err != nil {
		t.Fatal(err)
	}
	if !w.Graph.HasLabel(target, "Asset", "A1", "Pump") {
		t.Fatal("expected Pump extra label")
	}

	// Stale NodeDelete (v2 < v3) must be ignored.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeDelete{Label: "Asset", ID: "A1", Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Node(target, "Asset", "A1"); !ok {
		t.Fatal("stale NodeDelete removed v3 node")
	}

	// ReplaceExtraLabels at v4 removes Pump and sets Valve.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ExtraLabels: []string{"Valve"}, ReplaceExtraLabels: true, ID: "A1", Props: map[string]any{"name": "V"}, Version: 4},
	}); err != nil {
		t.Fatal(err)
	}
	if w.Graph.HasLabel(target, "Asset", "A1", "Pump") || !w.Graph.HasLabel(target, "Asset", "A1", "Valve") {
		t.Fatal("ReplaceExtraLabels did not replace Pump with Valve")
	}

	// Explicit RemoveLabels at v5 removes Valve.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", RemoveLabels: []string{"Valve"}, ID: "A1", Props: map[string]any{"name": "V2"}, Version: 5},
	}); err != nil {
		t.Fatal(err)
	}
	if w.Graph.HasLabel(target, "Asset", "A1", "Valve") {
		t.Fatal("RemoveLabels did not remove Valve")
	}

	// RelUpsert create, update replacing type/props, stale replay ignored, RelDelete gated.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "tentative"}, Version: 1},
		projection.RelUpsert{ID: "E1", Entity: "link", Type: "CONFIRMED", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "confirmed"}, Version: 2},
		projection.RelUpsert{ID: "E1", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"status": "stale"}, Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	rel, ok := w.Graph.Rel(target, "E1")
	if !ok || rel.Type != "CONFIRMED" || rel.Props["status"] != "confirmed" || rel.Entity != "link" {
		t.Fatalf("unexpected rel: %+v ok=%v", rel, ok)
	}
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelDelete{ID: "E1", Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Rel(target, "E1"); !ok {
		t.Fatal("stale RelDelete removed v2 rel")
	}
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelDelete{ID: "E1", Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Rel(target, "E1"); ok {
		t.Fatal("v2 RelDelete did not remove rel")
	}
}

func TestFakeGraph_TombstonesEndpointGhostsAndPropOverlay(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")
	target := registry.GraphName("acme")

	// Node tombstone blocks stale upsert and allows higher-version recreate.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Pump", "tag": "legacy"}, Version: 1},
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"tag": nil}, Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	n, ok := w.Graph.Node(target, "Asset", "A1")
	if !ok || n.Props["name"] != "Pump" {
		t.Fatalf("incremental upsert dropped existing prop: %+v ok=%v", n, ok)
	}
	if _, hasTag := n.Props["tag"]; hasTag {
		t.Fatalf("nil prop value should delete key: %+v", n.Props)
	}

	// Delete A1 at v3 -> stale v2 upsert ignored -> v4 recreate succeeds.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeDelete{Label: "Asset", ID: "A1", Version: 3},
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Ghost"}, Version: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Node(target, "Asset", "A1"); ok {
		t.Fatal("stale upsert resurrected deleted node")
	}
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Reborn"}, Version: 4},
	}); err != nil {
		t.Fatal(err)
	}
	if n, ok := w.Graph.Node(target, "Asset", "A1"); !ok || n.Props["name"] != "Reborn" {
		t.Fatalf("v4 recreate failed: %+v ok=%v", n, ok)
	}

	// Out-of-order delete before create blocks stale create.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeDelete{Label: "Site", ID: "S9", Version: 2},
		projection.NodeUpsert{Label: "Site", ID: "S9", Props: map[string]any{"name": "Late"}, Version: 1},
		projection.EdgeUpsert{Rel: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S9", Version: 4},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Node(target, "Site", "S9"); ok {
		t.Fatal("out-of-order delete did not block stale create")
	}
	if w.Graph.HasEdge(target, "LOCATED_AT", "Asset", "A1", "Site", "S9") {
		t.Fatal("EdgeUpsert created edge to tombstoned node")
	}

	// Rel tombstone blocks stale upsert and allows higher-version recreate.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelUpsert{ID: "E9", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
		projection.RelDelete{ID: "E9", Entity: "link", Version: 2},
		projection.RelUpsert{ID: "E9", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Rel(target, "E9"); ok {
		t.Fatal("stale RelUpsert resurrected deleted reified edge")
	}
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelUpsert{ID: "E9", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 3},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Rel(target, "E9"); !ok {
		t.Fatal("v3 RelUpsert did not recreate deleted reified edge")
	}

	// RelUpsert must not create edge targeting a tombstoned endpoint.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelUpsert{ID: "E10", Entity: "link", Type: "LOCATED_AT", FromLabel: "Asset", FromID: "A1", ToLabel: "Site", ToID: "S9", Version: 5},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := w.Graph.Rel(target, "E10"); ok {
		t.Fatal("RelUpsert created edge to tombstoned endpoint")
	}

	// Empty RelUpsert.ID / RelDelete.ID must be rejected.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelUpsert{ID: "", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Version: 1},
	}); err == nil {
		t.Fatal("expected error for empty RelUpsert.ID")
	}
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelDelete{ID: "", Version: 1},
	}); err == nil {
		t.Fatal("expected error for empty RelDelete.ID")
	}

	// NodeUpsert props["id"] = nil must not delete "id".
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"id": nil}, Version: 5},
	}); err != nil {
		t.Fatal(err)
	}
	if n, ok := w.Graph.Node(target, "Asset", "A1"); !ok || n.Props["id"] != "A1" {
		t.Fatalf("NodeUpsert id=nil clobbered id: %+v ok=%v", n, ok)
	}

	// RelUpsert preserves omitted props when type/endpoints unchanged.
	if err := w.Graph.ApplyMutations(ctx, target, []projection.Mutation{
		projection.RelUpsert{ID: "E9", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"a": "1", "b": "2"}, Version: 4},
		projection.RelUpsert{ID: "E9", Entity: "link", Type: "SIMILAR", FromLabel: "Asset", FromID: "A1", ToLabel: "Asset", ToID: "A2", Props: map[string]any{"a": "new"}, Version: 5},
	}); err != nil {
		t.Fatal(err)
	}
	if rel, ok := w.Graph.Rel(target, "E9"); !ok || rel.Props["a"] != "new" || rel.Props["b"] != "2" {
		t.Fatalf("RelUpsert lost omitted prop on same type/endpoints: %+v ok=%v", rel, ok)
	}
}

func TestFakeGraph_TraverseAndHydrate(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	x, _ := command.NewExecutor(w.Registry, w.Store)
	ctx := ftCtx(t, "acme")

	a1, _ := x.Exec(ctx, command.Command{Entity: "asset", Op: command.OpCreate, Payload: &ftAsset{Name: "P1"}})
	a2, _ := x.Exec(ctx, command.Command{Entity: "asset", Op: command.OpCreate, Payload: &ftAsset{Name: "P2"}})

	cypher := "MATCH (a:Asset)-[:LOCATED_AT]->(s:Site {id:$site}) RETURN a.id"
	w.Graph.Cann(cypher, []string{a1.AggID, a2.AggID})

	var out []*ftAsset
	if err := w.Graph.TraverseAndHydrate(ctx, cypher, map[string]any{"site": "S1"}, &out); err != nil {
		t.Fatal(err)
	}
	if len(out) != 2 || out[0].Name != "P1" || out[1].Name != "P2" {
		t.Fatalf("hydrated = %+v", out)
	}
}

// --- FakeSearch ----------------------------------------------------------------

func TestFakeSearch_IndexSearchDeindex(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")
	alias := registry.SearchIndexAlias("acme", "assets")

	if err := w.Search.ApplyMutations(ctx, alias, []projection.Mutation{
		projection.DocIndex{Index: "assets", ID: "A1", Doc: map[string]any{"id": "A1", "tenant_id": "acme", "name": "Main Pump"}, Version: 1},
		projection.DocIndex{Index: "assets", ID: "A2", Doc: map[string]any{"id": "A2", "tenant_id": "acme", "name": "Backup Valve"}, Version: 1},
	}); err != nil {
		t.Fatal(err)
	}

	var hits []map[string]any
	if err := w.Search.Search(ctx, query.SearchQuery{Entity: "asset", Query: "pump"}, &hits); err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0]["id"] != "A1" {
		t.Fatalf("hits = %v", hits)
	}

	// Cross-tenant search must see nothing.
	var rivalHits []map[string]any
	if err := w.Search.Search(ftCtx(t, "rival"), query.SearchQuery{Entity: "asset", Query: "pump"}, &rivalHits); err != nil {
		t.Fatal(err)
	}
	if len(rivalHits) != 0 {
		t.Fatalf("tenant leak: %v", rivalHits)
	}

	if err := w.Search.ApplyMutations(ctx, alias, []projection.Mutation{
		projection.DocDeindex{Index: "assets", ID: "A1"},
	}); err != nil {
		t.Fatal(err)
	}
	hits = nil
	if err := w.Search.Search(ctx, query.SearchQuery{Entity: "asset", Query: "pump"}, &hits); err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("deindexed doc still found: %v", hits)
	}
}

// --- FakeTS -------------------------------------------------------------------

func TestFakeTS_BulkWriteAndRange(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")
	base := time.Date(2026, 6, 12, 10, 0, 0, 0, time.UTC)

	points := make([]query.Point, 10)
	for i := range points {
		points[i] = query.Point{Key: "tag-1", At: base.Add(time.Duration(i) * time.Minute), Value: float64(i)}
	}
	if err := w.TS.BulkWrite(ctx, "tag_readings", points); err != nil {
		t.Fatal(err)
	}

	var got []query.Point
	if err := w.TS.Range(ctx, query.RangeQuery{
		Series: "tag_readings", Key: "tag-1",
		From: base.Add(2 * time.Minute), To: base.Add(5 * time.Minute),
	}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 { // [from, to): minutes 2,3,4
		t.Fatalf("Range = %d points, want 3: %+v", len(got), got)
	}
}

// --- FakeVector ------------------------------------------------------------------

func TestFakeVector_SimilarOrdersByCosine(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")

	if err := w.Vector.Upsert(ctx, "asset", "A1", []float32{1, 0}, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Vector.Upsert(ctx, "asset", "A2", []float32{0, 1}, nil); err != nil {
		t.Fatal(err)
	}
	if err := w.Vector.Upsert(ctx, "asset", "A3", []float32{0.9, 0.1}, nil); err != nil {
		t.Fatal(err)
	}

	var got []query.VectorMatch
	if err := w.Vector.Similar(ctx, query.VectorQuery{Entity: "asset", Embedding: []float32{1, 0}, K: 2}, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != "A1" || got[1].ID != "A3" {
		t.Fatalf("Similar = %+v", got)
	}
}

// --- FakeDocumentStore -------------------------------------------------------------

func TestFakeDocumentStore_LivePlane(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	ctx := ftCtx(t, "acme")
	// Malformed updates are rejected (must be a non-empty []ChangeRecord)...
	if err := w.Docs.ApplyUpdate(ctx, "D1", []byte{1}); err == nil || !strings.Contains(err.Error(), "ChangeRecord") {
		t.Fatalf("malformed update must be rejected, got %v", err)
	}
	// ...and well-formed ones append and sync back (full contract suite
	// lives in core/document/document_test.go).
	update := []byte(`[{"field":"title","crdt_type":"lww","hlc":{"ts":1,"c":0,"node":"a"},"node_id":"a","value":"hi"}]`)
	if err := w.Docs.ApplyUpdate(ctx, "D1", update); err != nil {
		t.Fatalf("ApplyUpdate: %v", err)
	}
	raw, err := w.Docs.Sync(ctx, "D1", nil)
	if err != nil || !strings.Contains(string(raw), `"title"`) {
		t.Fatalf("Sync = %s (%v)", raw, err)
	}
}

// --- FakeStore failure injection (used by batch-atomicity tests downstream) ---

func TestFakeStore_OutboxFailureInjection(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	w.Store.FailOnOutbox(func() error { return errors.New("boom") })
	x, _ := command.NewExecutor(w.Registry, w.Store)

	_, err := x.Exec(ftCtx(t, "acme"), command.Command{Entity: "site", Op: command.OpCreate, Payload: &ftSite{Name: "A"}})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("want injected failure, got %v", err)
	}
	var ghost ftSite
	if err := w.Rel.Get(ftCtx(t, "acme"), "site", "anything", &ghost); !errors.Is(err, fabriqtest.ErrFakeNotFound) {
		t.Fatal("failed tx must not leave rows behind")
	}
}
