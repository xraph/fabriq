package policy_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/livequery"
	"github.com/xraph/fabriq/core/livequery/match"
	"github.com/xraph/fabriq/core/policy"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type testSite struct {
	grove.BaseModel `grove:"table:sites"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version         int64  `grove:"version,notnull" json:"version"`
	Name            string `grove:"name,notnull" json:"name"`
	Region          string `grove:"region,notnull" json:"region"`
}

type testAsset struct {
	grove.BaseModel `grove:"table:assets"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version         int64  `grove:"version,notnull" json:"version"`
	Name            string `grove:"name,notnull" json:"name"`
	SiteID          string `grove:"site_id,notnull" json:"site_id"`
	Status          string `grove:"status,notnull" json:"status"`
}

type stubPolicy struct {
	read  func(ctx context.Context, entity string) (policy.Decision, error)
	write func(ctx context.Context, cmd command.Command) error
}

func (s stubPolicy) AuthorizeRead(ctx context.Context, entity string) (policy.Decision, error) {
	if s.read == nil {
		return policy.Decision{DenyAll: true}, nil
	}
	return s.read(ctx, entity)
}

func (s stubPolicy) AuthorizeWrite(ctx context.Context, cmd command.Command) error {
	if s.write == nil {
		return fabriqerr.New(fabriqerr.CodePermissionDenied, "write denied")
	}
	return s.write(ctx, cmd)
}

type fixedEmbedder struct {
	vec []float32
}

func (e fixedEmbedder) Dims() int { return len(e.vec) }
func (e fixedEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = append([]float32(nil), e.vec...)
	}
	return out, nil
}

type subFabric struct {
	query.Fabric
	sub func(ctx context.Context, scope query.SubscribeScope) (<-chan query.Delta, error)
}

func (f subFabric) Subscribe(ctx context.Context, scope query.SubscribeScope) (<-chan query.Delta, error) {
	return f.sub(ctx, scope)
}

type spySearch struct {
	query.SearchQuerier
	last query.SearchQuery
}

func (s *spySearch) Search(ctx context.Context, q query.SearchQuery, into any) error {
	s.last = q
	return s.SearchQuerier.Search(ctx, q, into)
}

type spyFabric struct {
	query.Fabric
	search query.SearchQuerier
}

func (f spyFabric) Search() query.SearchQuerier { return f.search }

func newTestEnv(t *testing.T) (*registry.Registry, *fabriqtest.World, query.Fabric, context.Context) {
	t.Helper()
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "site",
		Model:     (*testSite)(nil),
		GraphNode: "Site",
		Search:    registry.SearchSpec{Index: "sites", Fields: []string{"name", "region"}},
	})
	reg.MustRegister(registry.EntitySpec{
		Name:      "asset",
		Model:     (*testAsset)(nil),
		GraphNode: "Asset",
		Edges:     []registry.EdgeSpec{{Field: "site_id", Rel: "LOCATED_AT", Target: "site"}},
		// Intentionally omit site_id from search fields to test non-indexed policy filters.
		Search:    registry.SearchSpec{Index: "assets", Fields: []string{"name", "status"}},
		Subscribe: []registry.Scope{registry.ByID, registry.ByTenant, registry.ByField("site", "site_id")},
	})
	reg.MustRegister(registry.EntitySpec{
		Name: "note",
		Schema: &registry.DynamicSchema{
			Table: "ds_notes",
			Columns: []registry.DynamicColumn{
				{Name: "site_id", Type: registry.ColText, NotNull: true},
				{Name: "body", Type: registry.ColText, NotNull: true},
			},
		},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := fabriqtest.NewWorld(reg)
	ctx := tenant.MustWithTenant(context.Background(), "t1")
	fab := fabriqtest.NewFabric(w)
	return reg, w, fab, ctx
}

func seedWorld(t *testing.T, ctx context.Context, w *fabriqtest.World, fab query.Fabric) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := fab.ExecBatch(ctx, []command.Command{
		{Entity: "site", Op: command.OpCreate, AggID: "s1", Payload: &testSite{Name: "Alpha", Region: "us"}},
		{Entity: "site", Op: command.OpCreate, AggID: "s2", Payload: &testSite{Name: "Beta", Region: "eu"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a1", Payload: &testAsset{Name: "Pump One", SiteID: "s1", Status: "active"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a2", Payload: &testAsset{Name: "Pump Two", SiteID: "s2", Status: "active"}},
		{Entity: "asset", Op: command.OpCreate, AggID: "a3", Payload: &testAsset{Name: "Valve Three", SiteID: "s1", Status: "idle"}},
		{Entity: "note", Op: command.OpCreate, AggID: "n1", Payload: map[string]any{"site_id": "s1", "body": "ok"}},
		{Entity: "note", Op: command.OpCreate, AggID: "n2", Payload: map[string]any{"site_id": "s2", "body": "secret"}},
	})
	must(err)

	must(w.Search.ApplyMutations(ctx, "assets", []projection.Mutation{
		projection.DocIndex{Index: "assets", ID: "a1", Version: 1, Doc: map[string]any{"id": "a1", "tenant_id": "t1", "version": int64(1), "name": "Pump One", "status": "active"}},
		projection.DocIndex{Index: "assets", ID: "a2", Version: 1, Doc: map[string]any{"id": "a2", "tenant_id": "t1", "version": int64(1), "name": "Pump Two", "status": "active"}},
		projection.DocIndex{Index: "assets", ID: "a3", Version: 1, Doc: map[string]any{"id": "a3", "tenant_id": "t1", "version": int64(1), "name": "Valve Three", "status": "idle"}},
	}))
	must(w.Search.ApplyMutations(ctx, "sites", []projection.Mutation{
		projection.DocIndex{Index: "sites", ID: "s1", Version: 1, Doc: map[string]any{"id": "s1", "tenant_id": "t1", "version": int64(1), "name": "Alpha", "region": "us"}},
		projection.DocIndex{Index: "sites", ID: "s2", Version: 1, Doc: map[string]any{"id": "s2", "tenant_id": "t1", "version": int64(1), "name": "Beta", "region": "eu"}},
	}))

	// Give unauthorized a2 a higher cosine score than authorized a1 to verify overfetch.
	must(w.Vector.Upsert(ctx, "asset", "a2", []float32{1.0, 0.0}, map[string]any{"site_id": "s2"}))
	must(w.Vector.Upsert(ctx, "asset", "a1", []float32{0.9, 0.1}, map[string]any{"site_id": "s1"}))
	must(w.Vector.Upsert(ctx, "asset", "a3", []float32{0.8, 0.2}, map[string]any{"site_id": "s1"}))

	w.Graph.Cann("MATCH (n:Asset {id: $id})-[:LOCATED_AT]->(m:Site) RETURN m.id", []string{"s1", "s2"})
	w.Graph.Cann("MATCH (n:Site {id: $id})<-[:LOCATED_AT]-(m:Asset) RETURN m.id", []string{"a1", "a2"})
	w.Graph.Cann("MATCH (n:Asset)-[:LOCATED_AT]->(m:Site) RETURN m.id", []string{"s1", "s2"})
}

func TestDecisionSemantics(t *testing.T) {
	if !(policy.Decision{}).IsDeny() {
		t.Fatal("zero Decision must fail closed (IsDeny == true)")
	}
	if !(policy.Decision{AllowAll: true, DenyAll: true}).IsDeny() {
		t.Fatal("DenyAll must take precedence over AllowAll")
	}
	if !(policy.Decision{AllowedIDs: []string{}}).IsDeny() {
		t.Fatal("empty non-nil AllowedIDs must deny")
	}
	if (policy.Decision{AllowAll: true}).IsDeny() {
		t.Fatal("AllowAll without DenyAll must allow")
	}

	origFilter := query.Where{query.Eq("site_id", "s1")}
	origIDs := []string{"a1", "a2"}
	d := policy.Decision{Filter: origFilter, AllowedIDs: origIDs}
	eff := d.EffectiveFilter()
	if len(eff) != 2 {
		t.Fatalf("EffectiveFilter len = %d, want 2", len(eff))
	}
	origIDs[0] = "tampered"
	if got := eff[1].Value.([]string)[0]; got != "a1" {
		t.Fatalf("EffectiveFilter did not clone AllowedIDs: got %q, want a1", got)
	}
	if len(d.Filter) != 1 {
		t.Fatalf("EffectiveFilter mutated Decision.Filter")
	}
}

func TestWrapNilPolicyFailsClosed(t *testing.T) {
	reg, _, fab, ctx := newTestEnv(t)
	wrapped := policy.Wrap(fab, reg, nil)

	_, err := wrapped.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, AggID: "s1", Payload: &testSite{Name: "X", Region: "us"}})
	if fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("nil policy Exec code = %q, want permission_denied (err=%v)", fabriqerr.CodeOf(err), err)
	}
	var sites []testSite
	err = wrapped.Relational().List(ctx, "site", query.ListQuery{}, &sites)
	if fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("nil policy List code = %q, want permission_denied (err=%v)", fabriqerr.CodeOf(err), err)
	}
}

func TestExecAndExecBatch(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	pol := stubPolicy{
		write: func(_ context.Context, cmd command.Command) error {
			if cmd.AggID == "denied" {
				return fabriqerr.New(fabriqerr.CodePermissionDenied, "blocked")
			}
			return nil
		},
	}
	wrapped := policy.Wrap(fab, reg, pol)

	if _, err := wrapped.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, AggID: "s1", Payload: &testSite{Name: "OK", Region: "us"}}); err != nil {
		t.Fatalf("allowed Exec failed: %v", err)
	}
	if _, err := wrapped.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, AggID: "denied", Payload: &testSite{Name: "No", Region: "eu"}}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("denied Exec code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}

	// Batch must reject before executing the first command when the second is denied.
	_, err := wrapped.ExecBatch(ctx, []command.Command{
		{Entity: "site", Op: command.OpCreate, AggID: "s2", Payload: &testSite{Name: "ShouldNotWrite", Region: "us"}},
		{Entity: "site", Op: command.OpCreate, AggID: "denied", Payload: &testSite{Name: "Denied", Region: "us"}},
	})
	if fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("denied ExecBatch code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}
	var got testSite
	if gerr := w.Rel.Get(ctx, "site", "s2", &got); !errors.Is(gerr, fabriqerr.ErrNotFound) {
		t.Fatalf("ExecBatch leaked write of s2: err=%v row=%+v", gerr, got)
	}
}

func TestRelationalEnforcement(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			switch entity {
			case "asset":
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			case "site":
				return policy.Decision{AllowedIDs: []string{"s1"}}, nil
			case "note":
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			default:
				return policy.Decision{DenyAll: true}, nil
			}
		},
	}
	wrapped := policy.Wrap(fab, reg, pol)

	// Get: allowed vs filtered out (no data leak into into).
	var a testAsset
	if err := wrapped.Relational().Get(ctx, "asset", "a1", &a); err != nil || a.ID != "a1" {
		t.Fatalf("Get(a1) = (%+v, %v), want a1", a, err)
	}
	var leaked testAsset
	if err := wrapped.Relational().Get(ctx, "asset", "a2", &leaked); !errors.Is(err, fabriqerr.ErrNotFound) || leaked.ID != "" {
		t.Fatalf("Get(a2) = (%+v, %v), want ErrNotFound and empty struct", leaked, err)
	}

	// GetMany: preserves order and omits filtered rows.
	var many []testAsset
	if err := wrapped.Relational().GetMany(ctx, "asset", []string{"a3", "a2", "a1"}, &many); err != nil {
		t.Fatalf("GetMany failed: %v", err)
	}
	if len(many) != 2 || many[0].ID != "a3" || many[1].ID != "a1" {
		t.Fatalf("GetMany = %+v, want [a3 a1]", many)
	}

	// List: caller OR group must remain parenthesized and ANDed with policy filter.
	callerWhere := query.Where{query.Or(query.Eq("status", "active"), query.Eq("status", "idle"))}
	var listed []testAsset
	if err := wrapped.Relational().List(ctx, "asset", query.ListQuery{Where: callerWhere}, &listed); err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(callerWhere) != 1 {
		t.Fatal("List mutated caller's Where slice")
	}
	if len(listed) != 2 || listed[0].ID != "a1" || listed[1].ID != "a3" {
		t.Fatalf("List = %+v, want [a1 a3]", listed)
	}

	// Dynamic entity GetMany + List.
	var notes []map[string]any
	if err := wrapped.Relational().GetMany(ctx, "note", []string{"n1", "n2"}, &notes); err != nil {
		t.Fatalf("dynamic GetMany failed: %v", err)
	}
	if len(notes) != 1 || notes[0]["id"] != "n1" {
		t.Fatalf("dynamic GetMany = %+v, want [n1]", notes)
	}

	// AllowedIDs on site.
	var sites []testSite
	if err := wrapped.Relational().List(ctx, "site", query.ListQuery{}, &sites); err != nil {
		t.Fatalf("site List failed: %v", err)
	}
	if len(sites) != 1 || sites[0].ID != "s1" {
		t.Fatalf("site List = %+v, want [s1]", sites)
	}

	// Raw SQL requires AllowAll on "*".
	var raw []testAsset
	if err := wrapped.Relational().Query(ctx, &raw, "SELECT * FROM assets"); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("raw Query code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}

	// Policy error fails closed.
	errPol := stubPolicy{read: func(context.Context, string) (policy.Decision, error) {
		return policy.Decision{AllowAll: true}, errors.New("warden unavailable")
	}}
	if err := policy.Wrap(fab, reg, errPol).Relational().List(ctx, "asset", query.ListQuery{}, &listed); err == nil {
		t.Fatal("expected error from failing policy")
	}
}

func TestSearchPushdownAndPostFilter(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	spy := &spySearch{SearchQuerier: fab.Search()}
	spied := spyFabric{Fabric: fab, search: spy}

	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			if entity == "site" {
				return policy.Decision{Filter: query.Where{query.Eq("region", "us")}}, nil
			}
			if entity == "asset" {
				// site_id is NOT in asset's Search.Fields, so policy must post-filter via relational.
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			}
			return policy.Decision{DenyAll: true}, nil
		},
	}
	wrapped := policy.Wrap(spied, reg, pol)

	// Indexed field: pushed directly into SearchQuery.Filter.
	var siteHits []map[string]any
	callerFilter := query.Where{query.Eq("name", "Alpha")}
	if err := wrapped.Search().Search(ctx, query.SearchQuery{Entity: "site", Filter: callerFilter}, &siteHits); err != nil {
		t.Fatalf("site Search failed: %v", err)
	}
	if len(callerFilter) != 1 {
		t.Fatal("Search mutated caller Filter")
	}
	if len(spy.last.Filter) != 2 {
		t.Fatalf("expected region predicate pushed into SearchQuery.Filter, got %+v", spy.last.Filter)
	}
	if len(siteHits) != 1 || siteHits[0]["id"] != "s1" {
		t.Fatalf("site hits = %+v, want [s1]", siteHits)
	}

	// Non-indexed field: post-filtered via relational without leaking a2.
	var assetHits []map[string]any
	if err := wrapped.Search().Search(ctx, query.SearchQuery{Entity: "asset", Query: "Pump", Limit: 10}, &assetHits); err != nil {
		t.Fatalf("asset Search failed: %v", err)
	}
	if len(assetHits) != 1 || assetHits[0]["id"] != "a1" {
		t.Fatalf("asset hits = %+v, want [a1]", assetHits)
	}

	// ApplyMutations fails closed without wildcard write permission.
	if err := wrapped.Search().ApplyMutations(ctx, "assets", nil); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("Search.ApplyMutations code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}
}

func TestVectorEnforcement(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			if entity == "asset" {
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			}
			return policy.Decision{DenyAll: true}, nil
		},
		write: func(_ context.Context, cmd command.Command) error {
			if cmd.AggID == "a1" {
				return nil
			}
			return fabriqerr.New(fabriqerr.CodePermissionDenied, "denied")
		},
	}
	wrapped := policy.Wrap(fab, reg, pol)

	var matches []query.VectorMatch
	if err := wrapped.Vector().Similar(ctx, query.VectorQuery{Entity: "asset", Embedding: []float32{1.0, 0.0}, K: 1}, &matches); err != nil {
		t.Fatalf("Vector.Similar failed: %v", err)
	}
	if len(matches) != 1 || matches[0].ID != "a1" {
		t.Fatalf("Vector.Similar = %+v, want [a1] (overfetch should skip unauthorized a2)", matches)
	}

	if _, err := wrapped.Vector().Get(ctx, "asset", "a2"); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("Vector.Get(a2) err = %v, want ErrNotFound", err)
	}
	if _, err := wrapped.Vector().Get(ctx, "asset", "a1"); err != nil {
		t.Fatalf("Vector.Get(a1) failed: %v", err)
	}
	if err := wrapped.Vector().Delete(ctx, "asset", "a2"); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("Vector.Delete(a2) code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}
	if err := wrapped.Vector().Upsert(ctx, "asset", "a2", []float32{1, 0}, nil); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("Vector.Upsert(a2) code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}
}

func TestGraphEnforcement(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			switch entity {
			case "site":
				return policy.Decision{Filter: query.Where{query.Eq("region", "us")}}, nil
			case "asset":
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			default:
				return policy.Decision{DenyAll: true}, nil
			}
		},
	}
	wrapped := policy.Wrap(fab, reg, pol)

	// Target filtered: only s1 survives.
	var siteIDs []string
	err := wrapped.Graph().Query(ctx, "MATCH (n:Asset {id: $id})-[:LOCATED_AT]->(m:Site) RETURN m.id", map[string]any{"id": "a1"}, &siteIDs)
	if err != nil {
		t.Fatalf("Graph.Query failed: %v", err)
	}
	if !reflect.DeepEqual(siteIDs, []string{"s1"}) {
		t.Fatalf("Graph.Query siteIDs = %v, want [s1]", siteIDs)
	}

	// Unauthorized seed a2: traversal denied/empty without leaking edges.
	var leakedIDs []string
	err = wrapped.Graph().Query(ctx, "MATCH (n:Asset {id: $id})-[:LOCATED_AT]->(m:Site) RETURN m.id", map[string]any{"id": "a2"}, &leakedIDs)
	if err != nil && fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("Graph.Query unauthorized seed err = %v", err)
	}
	if len(leakedIDs) != 0 {
		t.Fatalf("Graph.Query leaked IDs from unauthorized seed: %v", leakedIDs)
	}

	// TraverseAndHydrate hydrates only authorized sites.
	var sites []testSite
	if err := wrapped.Graph().TraverseAndHydrate(ctx, "MATCH (n:Asset)-[:LOCATED_AT]->(m:Site) RETURN m.id", nil, &sites); err != nil {
		t.Fatalf("TraverseAndHydrate failed: %v", err)
	}
	if len(sites) != 1 || sites[0].ID != "s1" {
		t.Fatalf("TraverseAndHydrate = %+v, want [s1]", sites)
	}

	// TraverseAndHydrate rejects unauthorized seed before returning hydrated rows.
	var seedSites []testSite
	if err := wrapped.Graph().TraverseAndHydrate(ctx, "MATCH (n:Asset {id: $id})-[:LOCATED_AT]->(m:Site) RETURN m.id", map[string]any{"id": "a2"}, &seedSites); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied || len(seedSites) != 0 {
		t.Fatalf("TraverseAndHydrate unauthorized seed = (%+v, %v), want empty + permission_denied", seedSites, err)
	}

	// Unknown label fails closed.
	var unknown []string
	if err := wrapped.Graph().Query(ctx, "MATCH (x:Secret) RETURN x.id", nil, &unknown); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("unknown label Graph.Query code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}

	// Multi-column result fails closed when target is not AllowAll.
	var rows []map[string]any
	if err := wrapped.Graph().Query(ctx, "MATCH (n:Asset)-[:LOCATED_AT]->(m:Site) RETURN m.id, m.name", nil, &rows); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("multi-column Graph.Query code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}

	// Multi-column result also fails closed when target IS AllowAll but another
	// matched node entity carries a row filter (prevents bypassing asset policy).
	mixedPol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			switch entity {
			case "site":
				return policy.Decision{AllowAll: true}, nil
			case "asset":
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			default:
				return policy.Decision{DenyAll: true}, nil
			}
		},
	}
	mixedWrapped := policy.Wrap(fab, reg, mixedPol)
	if err := mixedWrapped.Graph().Query(ctx, "MATCH (n:Asset)-[:LOCATED_AT]->(m:Site) RETURN n.id, m.id", nil, &rows); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("multi-column Graph.Query with filtered non-target code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}
}

type memLiveStore struct {
	rows []livequery.Row
}

func (m *memLiveStore) Snapshot(_ context.Context, q livequery.LiveQuery, limit int) ([]livequery.Row, error) {
	pred, err := match.Compile(q.Where)
	if err != nil {
		return nil, err
	}
	var out []livequery.Row
	for _, r := range m.rows {
		if !pred.Eval(r.Vals) {
			continue
		}
		out = append(out, r)
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out, nil
}

func (m *memLiveStore) After(_ context.Context, _ livequery.LiveQuery, _ livequery.Cursor, _ int) ([]livequery.Row, error) {
	return nil, nil
}

type memLiveFeed struct {
	ch chan livequery.Change
}

func (f *memLiveFeed) Changes(_ context.Context, _ livequery.LiveQuery, _ string) (<-chan livequery.Change, func(), error) {
	return f.ch, func() {}, nil
}

type liveFabric struct {
	query.Fabric
	eng *livequery.Engine
}

func (f liveFabric) LiveQuery(ctx context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error) {
	return f.eng.Subscribe(ctx, q)
}

func TestWrapLiveQuerier(t *testing.T) {
	reg, _, fab, ctx := newTestEnv(t)
	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			if entity == "asset" {
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			}
			return policy.Decision{DenyAll: true}, nil
		},
	}

	// A Fabric without LiveQuerier must NOT gain LiveQuerier when wrapped.
	if _, ok := policy.Wrap(fab, reg, pol).(policy.LiveQuerier); ok {
		t.Fatal("wrapped non-live Fabric unexpectedly implements policy.LiveQuerier")
	}

	store := &memLiveStore{
		rows: []livequery.Row{
			{AggID: "a1", Version: 1, Cursor: livequery.Cursor{Values: []any{"a1"}}, Raw: json.RawMessage(`{"id":"a1","site_id":"s1"}`), Vals: map[string]any{"id": "a1", "site_id": "s1"}},
			{AggID: "a2", Version: 1, Cursor: livequery.Cursor{Values: []any{"a2"}}, Raw: json.RawMessage(`{"id":"a2","site_id":"s2"}`), Vals: map[string]any{"id": "a2", "site_id": "s2"}},
		},
	}
	feed := &memLiveFeed{ch: make(chan livequery.Change, 4)}
	eng := livequery.NewEngine(store, store, feed, livequery.EngineOptions{Buffer: 16})
	wrapped := policy.Wrap(liveFabric{Fabric: fab, eng: eng}, reg, pol)

	lqFab, ok := wrapped.(policy.LiveQuerier)
	if !ok {
		t.Fatal("wrapped LiveQuerier Fabric does not implement policy.LiveQuerier")
	}

	// Denied entity fails closed.
	if _, _, _, err := lqFab.LiveQuery(ctx, livequery.LiveQuery{Entity: "site", Limit: 10}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("denied entity LiveQuery code = %q, want permission_denied (err=%v)", fabriqerr.CodeOf(err), err)
	}

	// Allowed filtered entity pushes policy into both snapshot and live delta matcher.
	snap, deltas, handle, err := lqFab.LiveQuery(ctx, livequery.LiveQuery{Entity: "asset", Limit: 10})
	if err != nil {
		t.Fatalf("LiveQuery failed: %v", err)
	}
	defer handle.Close()
	if len(snap.Rows) != 1 || snap.Rows[0].AggID != "a1" {
		t.Fatalf("LiveQuery snapshot = %+v, want [a1]", snap.Rows)
	}

	feed.ch <- livequery.Change{AggID: "a4", Version: 1, Vals: map[string]any{"id": "a4", "site_id": "s2"}, Raw: json.RawMessage(`{"id":"a4","site_id":"s2"}`), StreamID: "1-0", At: time.Now()}
	feed.ch <- livequery.Change{AggID: "a3", Version: 1, Vals: map[string]any{"id": "a3", "site_id": "s1"}, Raw: json.RawMessage(`{"id":"a3","site_id":"s1"}`), StreamID: "2-0", At: time.Now()}

	select {
	case d := <-deltas:
		if d.AggID != "a3" {
			t.Fatalf("LiveQuery leaked delta %+v, want a3 (unauthorized a4 must be filtered)", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for authorized live delta a3")
	}
}

func TestSubscribeAndLiveQuery(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	ch := make(chan query.Delta, 4)
	ch <- query.Delta{AggID: "a1", Type: "asset.updated", At: time.Now(), Payload: json.RawMessage(`{"id":"a1","site_id":"s1"}`)}
	ch <- query.Delta{AggID: "a2", Type: "asset.updated", At: time.Now(), Payload: json.RawMessage(`{"id":"a2","site_id":"s2"}`)}
	ch <- query.Delta{AggID: "a1", Type: "asset.deleted", At: time.Now(), Payload: nil}
	ch <- query.Delta{AggID: "a3", Type: "asset.updated", At: time.Now(), Payload: json.RawMessage(`{"id":"a3","site_id":"s1"}`)}
	close(ch)

	sf := subFabric{Fabric: fab, sub: func(context.Context, query.SubscribeScope) (<-chan query.Delta, error) {
		return ch, nil
	}}
	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			if entity == "asset" {
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			}
			return policy.Decision{DenyAll: true}, nil
		},
	}
	wrapped := policy.Wrap(sf, reg, pol)

	// ByID on unauthorized aggID fails closed.
	if _, err := wrapped.Subscribe(ctx, query.SubscribeScope{Entity: "asset", Scope: "id", ID: "a2"}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("Subscribe unauthorized ByID code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}

	out, err := wrapped.Subscribe(ctx, query.SubscribeScope{Entity: "asset", Scope: "tenant"})
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	var got []string
	for d := range out {
		got = append(got, d.AggID)
	}
	if !reflect.DeepEqual(got, []string{"a1", "a3"}) {
		t.Fatalf("Subscribe delivered %v, want [a1 a3]", got)
	}

	// ConstrainLiveQuery appends policy filter without mutating caller query.
	lq := livequery.LiveQuery{Entity: "asset", Where: query.Where{query.Eq("status", "active")}, Limit: 10}
	constrained, err := policy.ConstrainLiveQuery(ctx, pol, lq)
	if err != nil {
		t.Fatalf("ConstrainLiveQuery failed: %v", err)
	}
	if len(lq.Where) != 1 || len(constrained.Where) != 2 {
		t.Fatalf("ConstrainLiveQuery mutated or failed to append: orig=%d constrained=%d", len(lq.Where), len(constrained.Where))
	}
	if err := policy.LiveQueryAuthz(pol)(ctx, livequery.LiveQuery{Entity: "secret", Limit: 10}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("LiveQueryAuthz denied entity code = %q, want permission_denied", fabriqerr.CodeOf(err))
	}
}

func TestAgentToolkitRecallRespectsPolicy(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			switch entity {
			case "asset":
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			case "site":
				return policy.Decision{Filter: query.Where{query.Eq("region", "us")}}, nil
			default:
				return policy.Decision{DenyAll: true}, nil
			}
		},
	}
	wrapped := policy.Wrap(fab, reg, pol)
	tk, err := agent.NewToolkit(wrapped, reg, fixedEmbedder{vec: []float32{1.0, 0.0}}, agent.Config{
		K:          5,
		Hops:       1,
		VectorDims: 2,
		Strict:     true,
	})
	if err != nil {
		t.Fatal(err)
	}

	pack, err := tk.Recall(ctx, agent.RecallRequest{
		Query:    "Pump",
		Budget:   4096,
		Entities: []string{"asset"},
		K:        5,
		Hops:     1,
	})
	if err != nil {
		t.Fatalf("Recall failed: %v", err)
	}
	seen := map[string]bool{}
	for _, it := range pack.Items {
		seen[it.Entity+":"+it.ID] = true
	}
	if seen["asset:a2"] || seen["site:s2"] {
		t.Fatalf("Recall leaked unauthorized items: %+v", pack.Items)
	}
	if !seen["asset:a1"] || !seen["site:s1"] {
		t.Fatalf("Recall missing authorized items: %+v", pack.Items)
	}
}

type fakeLiveFabric struct {
	query.Fabric
	lastQuery livequery.LiveQuery
	called    bool
}

func (f *fakeLiveFabric) LiveQuery(_ context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error) {
	f.called = true
	f.lastQuery = q
	ch := make(chan livequery.LiveDelta)
	close(ch)
	return livequery.Snapshot{SubID: "sub-1"}, ch, nil, nil
}

func TestWrap_PreservesAndConstrainsLiveQuery(t *testing.T) {
	reg, _, fab, ctx := newTestEnv(t)
	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			if entity == "asset" {
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			}
			return policy.Decision{DenyAll: true}, nil
		},
	}

	// Base without LiveQuery returns ErrNotImplemented.
	type liveCapable interface {
		LiveQuery(ctx context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error)
	}
	noLive := policy.Wrap(fab, reg, pol).(liveCapable)
	if _, _, _, err := noLive.LiveQuery(ctx, livequery.LiveQuery{Entity: "asset", Limit: 5}); !errors.Is(err, fabriqerr.ErrStoreNotConfigured) {
		t.Fatalf("base without LiveQuery expected ErrStoreNotConfigured, got %v", err)
	}

	// Base with LiveQuery gets policy filter injected and denied entities blocked.
	lf := &fakeLiveFabric{Fabric: fab}
	wrapped := policy.Wrap(lf, reg, pol).(liveCapable)

	if _, _, _, err := wrapped.LiveQuery(ctx, livequery.LiveQuery{Entity: "secret", Limit: 5}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("denied entity expected permission_denied, got %v", err)
	}
	if lf.called {
		t.Fatal("denied LiveQuery must not reach base fabric")
	}

	orig := livequery.LiveQuery{Entity: "asset", Where: query.Where{query.Eq("kind", "pump")}, Limit: 5}
	snap, _, _, err := wrapped.LiveQuery(ctx, orig)
	if err != nil {
		t.Fatalf("allowed LiveQuery failed: %v", err)
	}
	if snap.SubID != "sub-1" || !lf.called {
		t.Fatalf("unexpected LiveQuery result: snap=%+v called=%v", snap, lf.called)
	}
	if len(orig.Where) != 1 || len(lf.lastQuery.Where) != 2 {
		t.Fatalf("expected non-mutating policy filter injection: orig=%d forwarded=%d", len(orig.Where), len(lf.lastQuery.Where))
	}
}

func TestAdversarialCrossRowWriteIDORDenied(t *testing.T) {
	reg, w, fab, ctx := newTestEnv(t)
	seedWorld(t, ctx, w, fab)

	pol := stubPolicy{
		read: func(_ context.Context, entity string) (policy.Decision, error) {
			if entity == "asset" || entity == "note" {
				return policy.Decision{Filter: query.Where{query.Eq("site_id", "s1")}}, nil
			}
			return policy.Decision{DenyAll: true}, nil
		},
		write: func(_ context.Context, cmd command.Command) error {
			// Simulate a payload-only write policy that permits site_id="s1" and deletes.
			if cmd.Op == command.OpDelete {
				return nil
			}
			if cmd.Op == command.OpPatch {
				if sid, ok := cmd.Patch["site_id"]; ok && sid != "s1" {
					return fabriqerr.New(fabriqerr.CodePermissionDenied, "foreign site")
				}
				return nil
			}
			if a, ok := cmd.Payload.(*testAsset); ok && a.SiteID == "s1" {
				return nil
			}
			return fabriqerr.New(fabriqerr.CodePermissionDenied, "denied")
		},
	}
	wrapped := policy.Wrap(fab, reg, pol)

	deniedCases := []struct {
		name string
		cmd  command.Command
	}{
		{
			name: "delete foreign static asset a2",
			cmd:  command.Command{Entity: "asset", Op: command.OpDelete, AggID: "a2"},
		},
		{
			name: "delete foreign dynamic note n2",
			cmd:  command.Command{Entity: "note", Op: command.OpDelete, AggID: "n2"},
		},
		{
			name: "update foreign asset a2 with hijack site_id",
			cmd:  command.Command{Entity: "asset", Op: command.OpUpdate, AggID: "a2", Payload: &testAsset{Name: "Hijacked", SiteID: "s1", Status: "active"}},
		},
		{
			name: "patch foreign asset a2 with hijack site_id",
			cmd:  command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a2", Patch: map[string]any{"name": "Patched", "site_id": "s1"}},
		},
		{
			name: "upsert existing foreign asset a2 with hijack site_id",
			cmd:  command.Command{Entity: "asset", Op: command.OpUpsert, AggID: "a2", Payload: &testAsset{Name: "UpsertHijack", SiteID: "s1", Status: "active"}},
		},
	}
	for _, tc := range deniedCases {
		if _, err := wrapped.Exec(ctx, tc.cmd); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
			t.Errorf("%s: got err=%v (code=%q), want permission_denied", tc.name, err, fabriqerr.CodeOf(err))
		}
	}

	// Atomic batch rejection: cmd 0 patches authorized a1, cmd 1 deletes foreign a2.
	if _, err := wrapped.ExecBatch(ctx, []command.Command{
		{Entity: "asset", Op: command.OpPatch, AggID: "a1", Patch: map[string]any{"status": "compromised"}},
		{Entity: "asset", Op: command.OpDelete, AggID: "a2"},
	}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("batch with foreign delete: got err=%v (code=%q), want permission_denied", err, fabriqerr.CodeOf(err))
	}
	var a1 testAsset
	if err := w.Rel.Get(ctx, "asset", "a1", &a1); err != nil {
		t.Fatalf("reload a1: %v", err)
	}
	if a1.Status != "active" {
		t.Fatalf("ExecBatch leaked patch onto a1: status=%q, want active", a1.Status)
	}

	// Allowed: OpPatch on authorized a1.
	if _, err := wrapped.Exec(ctx, command.Command{Entity: "asset", Op: command.OpPatch, AggID: "a1", Patch: map[string]any{"status": "maintenance"}}); err != nil {
		t.Fatalf("allowed OpPatch on a1 failed: %v", err)
	}
	// Allowed: OpUpsert on non-existent aggID in authorized site.
	if _, err := wrapped.Exec(ctx, command.Command{Entity: "asset", Op: command.OpUpsert, AggID: "a_new", Payload: &testAsset{Name: "New", SiteID: "s1", Status: "active"}}); err != nil {
		t.Fatalf("allowed OpUpsert on new a_new failed: %v", err)
	}
	// Allowed: ExecBatch creates a_batch_new and patches it in the same batch.
	if _, err := wrapped.ExecBatch(ctx, []command.Command{
		{Entity: "asset", Op: command.OpCreate, AggID: "a_batch_new", Payload: &testAsset{Name: "BatchNew", SiteID: "s1", Status: "active"}},
		{Entity: "asset", Op: command.OpPatch, AggID: "a_batch_new", Patch: map[string]any{"status": "ready"}},
	}); err != nil {
		t.Fatalf("allowed create+patch batch failed: %v", err)
	}
}
