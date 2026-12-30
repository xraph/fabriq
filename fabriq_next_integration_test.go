//go:build integration

package fabriq_test

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xraph/grove"
	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/adapters/postgres"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/history"
	"github.com/xraph/fabriq/core/policy"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/reactor"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/schemadiff"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/fabriqtest"
	"github.com/xraph/fabriq/migrations"
)

type nextSite struct {
	grove.BaseModel `grove:"table:next_sites"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version         int64  `grove:"version,notnull" json:"version"`
	ScopeID         string `grove:"scope_id" json:"scope_id"`
	Name            string `grove:"name,notnull" json:"name"`
}

type nextAsset struct {
	grove.BaseModel `grove:"table:next_assets"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version         int64  `grove:"version,notnull" json:"version"`
	ScopeID         string `grove:"scope_id" json:"scope_id"`
	SiteID          string `grove:"site_id,notnull" json:"site_id"`
	Name            string `grove:"name,notnull" json:"name"`
	Status          string `grove:"status,notnull" json:"status"`
}

type staticRowPolicy struct {
	siteID string
}

func (p staticRowPolicy) AuthorizeRead(_ context.Context, entity string) (policy.Decision, error) {
	if entity == "next_asset" {
		return policy.Decision{Filter: query.Where{query.Eq("site_id", p.siteID)}}, nil
	}
	return policy.Decision{AllowAll: true}, nil
}

func (p staticRowPolicy) AuthorizeWrite(_ context.Context, cmd command.Command) error {
	if cmd.Entity == "next_asset" && cmd.Op == command.OpPatch {
		if sid, ok := cmd.Patch["site_id"]; ok && sid != p.siteID {
			return fabriqerr.New(fabriqerr.CodePermissionDenied, "foreign site patch denied")
		}
	}
	return nil
}

func setupNextPostgres(t *testing.T, reg *registry.Registry, start func(testing.TB) string) (superDSN, appDSN string) {
	t.Helper()
	ctx := context.Background()
	superDSN = start(t)

	orch, closeOrch, err := migrations.OpenOrchestrator(ctx, superDSN)
	if err != nil {
		t.Fatalf("open orchestrator: %v", err)
	}
	if _, err := orch.Migrate(ctx); err != nil {
		_ = closeOrch()
		t.Fatalf("migrate: %v", err)
	}
	_ = closeOrch()

	db := pgdriver.New()
	if err := db.Open(ctx, superDSN); err != nil {
		t.Fatalf("open super pg: %v", err)
	}
	ddl := make([]string, 0, 12)
	ddl = append(ddl,
		`CREATE TABLE IF NOT EXISTS next_sites (
			id TEXT PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			version BIGINT NOT NULL,
			scope_id TEXT,
			name TEXT NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS next_sites_tenant_idx ON next_sites (tenant_id)`,
		`CREATE TABLE IF NOT EXISTS next_assets (
			id TEXT PRIMARY KEY,
			tenant_id TEXT NOT NULL,
			version BIGINT NOT NULL,
			scope_id TEXT,
			site_id TEXT NOT NULL,
			name TEXT NOT NULL,
			status TEXT NOT NULL
		)`,
		`CREATE INDEX IF NOT EXISTS next_assets_tenant_idx ON next_assets (tenant_id)`,
	)
	ddl = append(ddl, migrations.ScopeAwareTenantPolicy("next_sites")...)
	ddl = append(ddl, migrations.ScopeAwareTenantPolicy("next_assets")...)
	for _, stmt := range ddl {
		if _, err := db.Exec(ctx, stmt); err != nil {
			_ = db.Close()
			t.Fatalf("apply next DDL: %v\n%s", err, stmt)
		}
	}
	_ = db.Close()

	const role, pass = "fabriq_app", "next-int-password"
	if err := migrations.EnsureAppRole(ctx, superDSN, role, pass); err != nil {
		t.Fatalf("EnsureAppRole: %v", err)
	}
	u, err := url.Parse(superDSN)
	if err != nil {
		t.Fatalf("parse DSN: %v", err)
	}
	u.User = url.UserPassword(role, pass)
	appDSN = u.String()
	_ = reg
	return superDSN, appDSN
}

func TestFabriqNext_EndToEndPostgresIntegration(t *testing.T) {
	runNextEndToEnd(t, fabriqtest.StartPostgres)
}

// TestFabriqNext_EndToEndPlainPostgres runs the same flow on a stock Postgres:
// one database, no TimescaleDB, pgvector or PostGIS, and no other engine.
func TestFabriqNext_EndToEndPlainPostgres(t *testing.T) {
	runNextEndToEnd(t, fabriqtest.StartPlainPostgres)
}

func runNextEndToEnd(t *testing.T, start func(testing.TB) string) {
	t.Helper()
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "next_site",
		Kind:      registry.KindAggregate,
		Model:     (*nextSite)(nil),
		GraphNode: "NextSite",
		Search:    registry.SearchSpec{Index: "next_sites", Fields: []string{"name"}},
	})
	reg.MustRegister(registry.EntitySpec{
		Name:      "next_asset",
		Kind:      registry.KindAggregate,
		Model:     (*nextAsset)(nil),
		GraphNode: "NextAsset",
		Edges:     []registry.EdgeSpec{{Field: "site_id", Rel: "LOCATED_AT", Target: "next_site"}},
		Search:    registry.SearchSpec{Index: "next_assets", Fields: []string{"name", "status"}},
	})
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate registry: %v", err)
	}

	_, appDSN := setupNextPostgres(t, reg, start)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Pillar 1: Open in Postgres-only NativeFallback mode using non-superuser fabriq_app role.
	histStoreHolder := &struct {
		store *postgres.HistoryStore
	}{}
	cfg := fabriq.Config{
		Postgres: fabriq.PostgresConfig{
			DSN:            appDSN,
			NativeFallback: true,
		},
		Projections: fabriq.ProjectionsConfig{
			Graph:  true,
			Search: true,
		},
	}
	fab, stores, err := fabriq.Open(ctx, reg, cfg)
	if err != nil {
		t.Fatalf("fabriq.Open(NativeFallback): %v", err)
	}
	defer func() { _ = fab.Close() }()
	defer func() { _ = stores.Close() }()

	if stores.PGStream == nil || stores.PGGraph == nil || stores.PGSearch == nil {
		t.Fatal("expected PGStream, PGGraph, and PGSearch wired under NativeFallback")
	}
	histStoreHolder.store = postgres.NewHistoryStore(stores.Postgres)
	histStore := histStoreHolder.store
	reactorStore := postgres.NewReactorStore(stores.Postgres)

	// Start outbox relay + pggraph/pgsearch engines.
	relay := postgres.NewRelay(stores.Postgres, reg, stores.EventPublisher(), postgres.WithRelayPollInterval(25*time.Millisecond))
	gEng, err := stores.GraphEngine(reg, nil)
	if err != nil {
		t.Fatalf("GraphEngine: %v", err)
	}
	sEng, err := stores.SearchEngine(reg, nil)
	if err != nil {
		t.Fatalf("SearchEngine: %v", err)
	}

	// Pillar 7: Durable reactor consuming pgstream with Postgres receipt & DLQ stores.
	var mu sync.Mutex
	seenEnv := map[string]event.Envelope{}
	var failOnce atomic.Bool
	failOnce.Store(true)
	rn, err := reactor.NewRunner(
		reactor.Spec{
			Name:       "next_audit",
			EventTypes: []string{"next_asset.updated"},
			Retry:      reactor.RetryPolicy{MaxAttempts: 1, InitialBackoff: time.Millisecond},
			Handle: func(_ context.Context, env event.Envelope) error {
				if failOnce.CompareAndSwap(true, false) {
					return errors.New("transient boom")
				}
				mu.Lock()
				seenEnv[env.ID] = env
				mu.Unlock()
				return nil
			},
		},
		stores.EventSource(),
		reactorStore,
		reactorStore,
	)
	if err != nil {
		t.Fatalf("reactor.NewRunner: %v", err)
	}

	bgCtx, bgCancel := context.WithCancel(ctx)
	defer bgCancel()
	go func() { _ = relay.Run(bgCtx) }()
	go func() { _ = gEng.Run(bgCtx, "w-graph") }()
	go func() { _ = sEng.Run(bgCtx, "w-search") }()
	go func() { _ = rn.Run(bgCtx, "w-reactor") }()

	// Pillar 2: Live schema snapshot + schemadiff against registered entities.
	actual, err := stores.Postgres.SnapshotSchema(ctx, "public")
	if err != nil {
		t.Fatalf("SnapshotSchema: %v", err)
	}
	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatalf("FromRegistry: %v", err)
	}
	plan := schemadiff.DiffWithOptions(desired, actual, schemadiff.DiffOptions{
		IgnoreTable: func(name string) bool { return name != "next_sites" && name != "next_assets" },
	})
	if !plan.Empty() {
		t.Fatalf("expected zero schema drift on fresh migrated DB, got changes: %+v", plan.Changes)
	}

	t1Ctx := tenant.MustWithTenant(ctx, "tenant_a")
	s1Ctx := tenant.MustWithScope(t1Ctx, "proj-1")
	s2Ctx := tenant.MustWithScope(t1Ctx, "proj-2")
	t2Ctx := tenant.MustWithTenant(ctx, "tenant_b")

	// Seed sites and assets across two scopes.
	if _, err := fab.Exec(s1Ctx, command.Command{Entity: "next_site", Op: command.OpCreate, AggID: "site-1", Payload: &nextSite{Name: "North Plant"}}); err != nil {
		t.Fatalf("create site-1: %v", err)
	}
	if _, err := fab.Exec(s2Ctx, command.Command{Entity: "next_site", Op: command.OpCreate, AggID: "site-2", Payload: &nextSite{Name: "South Plant"}}); err != nil {
		t.Fatalf("create site-2: %v", err)
	}
	createRes, err := fab.Exec(s1Ctx, command.Command{
		Entity:         "next_asset",
		Op:             command.OpCreate,
		AggID:          "asset-1",
		IdempotencyKey: "idem-asset-1",
		Payload:        &nextAsset{SiteID: "site-1", Name: "Primary Centrifugal Pump", Status: "active"},
	})
	if err != nil {
		t.Fatalf("create asset-1: %v", err)
	}
	if createRes.Bookmark == "" {
		t.Fatal("expected non-empty bookmark on create")
	}

	// Pillar 3: Idempotent replay returns identical result; mismatched payload returns ErrConflict.
	replayRes, err := fab.Exec(s1Ctx, command.Command{
		Entity:         "next_asset",
		Op:             command.OpCreate,
		AggID:          "asset-1",
		IdempotencyKey: "idem-asset-1",
		Payload:        &nextAsset{SiteID: "site-1", Name: "Primary Centrifugal Pump", Status: "active"},
	})
	if err != nil || replayRes.EventID != createRes.EventID {
		t.Fatalf("idempotent replay = (%+v, %v), want event %s", replayRes, err, createRes.EventID)
	}
	if _, err := fab.Exec(s1Ctx, command.Command{
		Entity:         "next_asset",
		Op:             command.OpCreate,
		AggID:          "asset-1",
		IdempotencyKey: "idem-asset-1",
		Payload:        &nextAsset{SiteID: "site-1", Name: "Different Name", Status: "active"},
	}); !errors.Is(err, fabriqerr.ErrConflict) {
		t.Fatalf("idempotency conflict got %v, want ErrConflict", err)
	}

	if _, err := fab.Exec(s2Ctx, command.Command{
		Entity:  "next_asset",
		Op:      command.OpCreate,
		AggID:   "asset-2",
		Payload: &nextAsset{SiteID: "site-2", Name: "Secondary Turbine Pump", Status: "active"},
	}); err != nil {
		t.Fatalf("create asset-2: %v", err)
	}

	// Pillar 3: Simulate rolls back without persisting.
	sim, err := fab.Simulate(s1Ctx, []command.Command{
		{Entity: "next_asset", Op: command.OpPatch, AggID: "asset-1", Patch: map[string]any{"status": "simulated"}},
	})
	if err != nil || len(sim.ValidationErrors) != 0 || len(sim.Diffs) != 1 || len(sim.Events) != 1 || sim.Events[0].Version != 2 {
		t.Fatalf("Simulate = (%+v, %v), want v2 dry-run", sim, err)
	}
	var afterSim nextAsset
	if err := fab.Relational().Get(s1Ctx, "next_asset", "asset-1", &afterSim); err != nil || afterSim.Status != "active" || afterSim.Version != 1 {
		t.Fatalf("Simulate leaked state: %+v (err=%v)", afterSim, err)
	}

	// Pillar 3: OpPatch updates status and carries actor/causation/correlation + changed_fields into outbox.
	patchRes, err := fab.Exec(s1Ctx, command.Command{
		Entity:        "next_asset",
		Op:            command.OpPatch,
		AggID:         "asset-1",
		Patch:         map[string]any{"status": "maintenance"},
		ActorID:       "operator-7",
		CausationID:   createRes.EventID,
		CorrelationID: "corr-next-1",
	})
	if err != nil || patchRes.Version != 2 {
		t.Fatalf("OpPatch = (%+v, %v), want v2", patchRes, err)
	}

	// Record history for Pillar 6 checks.
	tFork := time.Now().UTC().Truncate(time.Microsecond)
	if err := histStore.Record(t1Ctx, history.VersionRecord{
		TenantID: "tenant_a", Entity: "next_asset", AggID: "asset-1", Version: 1,
		Op: "created", Payload: []byte(`{"id":"asset-1","tenant_id":"tenant_a","version":1,"scope_id":"proj-1","site_id":"site-1","name":"Primary Centrifugal Pump","status":"active"}`),
		EventID: createRes.EventID, RecordedAt: tFork.Add(-time.Second),
	}); err != nil {
		t.Fatalf("Record history v1: %v", err)
	}

	// Wait for pggraph and pgsearch projections to catch up.
	if err := fab.WaitForProjection(s1Ctx, "search", "next_asset", "asset-1", 2); err != nil {
		t.Fatalf("WaitForProjection(search): %v", err)
	}
	if err := fab.WaitForProjection(s1Ctx, "graph", "next_asset", "asset-1", 2); err != nil {
		t.Fatalf("WaitForProjection(graph): %v", err)
	}

	// Pillar 1: Search and Graph respect scope RLS under fabriq_app.
	var searchHits []map[string]any
	if err := fab.Search().Search(s1Ctx, query.SearchQuery{Entity: "next_asset", Query: "Pump", Limit: 10}, &searchHits); err != nil {
		t.Fatalf("pgsearch Search: %v", err)
	}
	if len(searchHits) != 1 || searchHits[0]["id"] != "asset-1" {
		t.Fatalf("pgsearch s1 hits = %+v, want [asset-1] only (scope RLS)", searchHits)
	}

	var graphIDs []string
	if err := fab.Graph().Query(s1Ctx, `MATCH (a:NextAsset)-[:LOCATED_AT]->(s:NextSite) RETURN s.id`, nil, &graphIDs); err != nil {
		t.Fatalf("pggraph Query: %v", err)
	}
	if len(graphIDs) != 1 || graphIDs[0] != "site-1" {
		t.Fatalf("pggraph s1 siteIDs = %v, want [site-1] only (scope RLS)", graphIDs)
	}

	// Pillar 4: Policy decorator denies cross-site & cross-scope writes over real Postgres.
	wrapped := policy.Wrap(fab, reg, staticRowPolicy{siteID: "site-1"})
	if _, err := wrapped.Exec(s1Ctx, command.Command{Entity: "next_asset", Op: command.OpDelete, AggID: "asset-2"}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("cross-scope delete got %v (code=%q), want permission_denied", err, fabriqerr.CodeOf(err))
	}
	if _, err := wrapped.Exec(s1Ctx, command.Command{Entity: "next_asset", Op: command.OpPatch, AggID: "asset-1", Patch: map[string]any{"site_id": "site-2"}}); fabriqerr.CodeOf(err) != fabriqerr.CodePermissionDenied {
		t.Fatalf("foreign site patch got %v (code=%q), want permission_denied", err, fabriqerr.CodeOf(err))
	}

	// Pillar 6: PreloadRows + History + Copy-on-Write Branching under real Postgres RLS.
	repo, err := query.For[nextAsset](reg, fab.Relational())
	if err != nil {
		t.Fatalf("query.For: %v", err)
	}
	s1Assets, err := repo.List(s1Ctx, query.ListQuery{})
	if err != nil {
		t.Fatalf("list s1 assets: %v", err)
	}
	pre, err := repo.PreloadRows(s1Ctx, s1Assets, "LOCATED_AT")
	if err != nil {
		t.Fatalf("PreloadRows: %v", err)
	}
	if siteRow, ok := pre.Get("LOCATED_AT", "site-1"); !ok || siteRow == nil {
		t.Fatalf("PreloadRows missing LOCATED_AT site-1: (%v, %v)", siteRow, ok)
	}

	bq := history.NewBranchedRelationalQuerier(fab.Relational(), histStore, reg, history.WithBranchStore(histStore))
	if _, err := bq.ForkTenant(t1Ctx, "shared-branch", tFork); err != nil {
		t.Fatalf("tenant_a ForkTenant: %v", err)
	}
	if _, err := bq.ForkTenant(t2Ctx, "shared-branch", tFork); !errors.Is(err, fabriqerr.ErrConflict) {
		t.Fatalf("tenant_b colliding ForkTenant got %v, want ErrConflict", err)
	}

	var branchedAsset nextAsset
	branchCtx := tenant.MustWithTenant(ctx, "shared-branch")
	if err := bq.Get(branchCtx, "next_asset", "asset-1", &branchedAsset); err != nil {
		t.Fatalf("branch Get asset-1: %v", err)
	}
	if branchedAsset.Version != 1 || branchedAsset.Status != "active" {
		t.Fatalf("branch asset-1 = %+v, want v1 active", branchedAsset)
	}

	// Pillar 7: Wait for reactor to park first failed delivery in Postgres DLQ, then ReplayDLQ and verify outbox metadata.
	var dlqEntries []reactor.DLQEntry
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		dlqEntries, err = rn.ListDLQ(ctx, reactor.DLQFilter{TenantID: "tenant_a", Status: reactor.DLQStatusPending})
		if err == nil && len(dlqEntries) > 0 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(dlqEntries) != 1 {
		t.Fatalf("expected 1 parked DLQ entry, got %d (err=%v)", len(dlqEntries), err)
	}
	if _, err := rn.ReplayDLQ(ctx, "tenant_a", dlqEntries[0].ID); err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	mu.Lock()
	replayed, ok := seenEnv[patchRes.EventID]
	mu.Unlock()
	if !ok {
		t.Fatalf("replayed event %s not seen by reactor", patchRes.EventID)
	}
	if replayed.ActorID != "operator-7" || replayed.CausationID != createRes.EventID || replayed.CorrelationID != "corr-next-1" {
		t.Fatalf("outbox metadata lost across relay+pgstream+DLQ: %+v", replayed)
	}
	if !replayed.TouchesAny([]string{"status"}) {
		t.Fatalf("changed_fields lost across relay+pgstream+DLQ: %+v", replayed.ChangedFields)
	}
}
