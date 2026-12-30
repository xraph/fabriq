package fabriq

import (
	"context"
	"fmt"
	"sort"

	"github.com/xraph/fabriq/adapters/postgres"
	"github.com/xraph/fabriq/adapters/shard"
	"github.com/xraph/fabriq/core/catalog"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/insights"
	"github.com/xraph/fabriq/core/projection"
)

// This file holds the tenant-routing of the WORKER plane. The facade's
// capability ports route through adapters/shard; the worker plane reads and
// writes Postgres by a tenant carried in a method argument (projection
// bookkeeping, snapshots, reconcile truth/repair), so it routes on that
// argument to the owning shard's concrete adapter. The relay and document
// plane are not here — they are per-shard / primary-shard runners wired in
// the worker, not tenant-routed.

// ShardPG pairs a shard id with its concrete Postgres adapter — what the
// worker iterates to start a per-shard relay.
type ShardPG struct {
	ID string
	PG *postgres.Adapter
}

// ShardPGs returns the source-of-truth shards in id order.
func (s *Stores) ShardPGs() []ShardPG {
	ids := s.Shards.IDs()
	out := make([]ShardPG, 0, len(ids))
	for _, id := range ids {
		out = append(out, ShardPG{ID: id, PG: s.shardPG[id]})
	}
	return out
}

// BackstopTrips sums the tenant-guard backstop trips counted by every static
// shard adapter in this process. Catalog mode pools its tenant adapters and
// reports zero here.
func (s *Stores) BackstopTrips() int64 {
	var n int64
	for _, a := range s.shardPG {
		n += a.BackstopTrips()
	}
	return n
}

// shardForTenant resolves the concrete adapter that owns a tenant.
func (s *Stores) shardForTenant(ctx context.Context, tenantID string) (*postgres.Adapter, error) {
	id, err := s.Shards.ResolveID(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	pg, ok := s.shardPG[id]
	if !ok {
		return nil, fmt.Errorf("fabriq: tenant %q routed to unknown shard %q", tenantID, id)
	}
	return pg, nil
}

// AllTenants is every tenant the reconciler and rebuild --all-tenants scan.
// Sorted, deduped. In static mode it unions the tenant registry on the
// primary shard (fabriq_tenant, so a registered tenant counts before it
// writes anything) with every shard's outbox-derived tenants. In catalog mode
// the catalog IS the tenant authority: the active entries, without dialing
// 10k databases to ask each one.
func (s *Stores) AllTenants(ctx context.Context) ([]string, error) {
	if s.Catalog != nil {
		return allTenantsFromCatalog(ctx, s.Catalog)
	}
	seen := map[string]struct{}{}
	var out []string
	add := func(ts []string) {
		for _, t := range ts {
			if _, ok := seen[t]; !ok {
				seen[t] = struct{}{}
				out = append(out, t)
			}
		}
	}
	if s.Postgres != nil {
		ts, err := s.Postgres.RegisteredTenants(ctx)
		if err != nil {
			return nil, err
		}
		add(ts)
	}
	for _, sp := range s.ShardPGs() {
		ts, err := sp.PG.ProjectionState().Tenants(ctx)
		if err != nil {
			return nil, err
		}
		add(ts)
	}
	sort.Strings(out)
	return out, nil
}

// allTenantsFromCatalog pages the catalog's active entries — already in
// tenant-id order, no database dials.
func allTenantsFromCatalog(ctx context.Context, cat catalog.Catalog) ([]string, error) {
	var out []string
	cursor := catalog.Cursor("")
	for {
		page, next, err := cat.List(ctx, cursor, 500)
		if err != nil {
			return nil, err
		}
		for _, e := range page {
			if e.State == catalog.StateActive {
				out = append(out, e.TenantID)
			}
		}
		if next == "" {
			return out, nil
		}
		cursor = next
	}
}

// RollupSurfaceFor resolves tenantID's rollup-maintenance surface — the
// concrete Postgres capability behind Shard.Analytics for that tenant's
// shard (static sharding) or tenant database (catalog / db-per-tenant
// mode) — through the same router seam InsightsConsumer's FactSink uses, so
// a rollup:insights maintainer pass (forgeext) always lands on the tenant's
// own shard/database, exactly like proj:insights' per-event writes.
//
// Returns the routing context to use downstream (schema-per-tenant mode
// stamps search_path onto it; every other router returns ctx unchanged) and
// a release func that MUST be called when the pass completes (no-op in
// static mode; refcounted in catalog mode so the pool cannot evict the
// shard mid-operation). On error, release is always safe to call (a no-op).
func (s *Stores) RollupSurfaceFor(ctx context.Context, tenantID string) (insights.RollupSurface, context.Context, func(), error) {
	router := s.router
	if router == nil {
		router = s.Shards
	}
	if router == nil {
		return nil, ctx, func() {}, fmt.Errorf("fabriq: rollup maintainer needs a shard router configured")
	}
	sh, sctx, release, err := router.AcquireFor(ctx, tenantID)
	if err != nil {
		return nil, ctx, func() {}, err
	}
	rs, ok := sh.Analytics.(insights.RollupSurface)
	if !ok {
		release()
		return nil, ctx, func() {}, fmt.Errorf("fabriq: tenant %q shard has no rollup-capable analytics surface configured", tenantID)
	}
	return rs, sctx, release, nil
}

// withReplay runs fn against the tenant's event-truth surface — the
// static shardPG adapter, or (catalog mode) the tenant's pooled shard,
// held for exactly the call so the pool cannot evict it mid-operation.
// fn receives the routing context to use with the surface — schema-per-tenant
// stamps search_path onto it, so raw event SQL targets the tenant's schema.
func (s *Stores) withReplay(ctx context.Context, tenantID string, fn func(ctx context.Context, rs shard.ReplaySource) error) error {
	if s.router != nil {
		sh, sctx, release, err := s.router.AcquireFor(ctx, tenantID)
		if err != nil {
			return err
		}
		defer release()
		if sh.Replay == nil {
			return fmt.Errorf("fabriq: shard %q has no replay surface", sh.ID)
		}
		return fn(sctx, sh.Replay)
	}
	pg, err := s.shardForTenant(ctx, tenantID)
	if err != nil {
		return err
	}
	return fn(ctx, pg) // *postgres.Adapter satisfies shard.ReplaySource
}

// truthVersions is the reconciler's TruthVersions, routed to the tenant's
// shard.
func (s *Stores) truthVersions(ctx context.Context, tenantID, entity string) (out map[string]int64, err error) {
	err = s.withReplay(ctx, tenantID, func(ctx context.Context, rs shard.ReplaySource) error {
		var ferr error
		out, ferr = rs.AggregateVersions(ctx, tenantID, entity)
		return ferr
	})
	return out, err
}

// repair is the reconciler's RepairFunc, routed to the tenant's shard (the
// synthetic event lands on that shard's outbox, where its relay republishes
// it).
func (s *Stores) repair(ctx context.Context, tenantID string, d projection.Drift) error {
	return s.withReplay(ctx, tenantID, func(ctx context.Context, rs shard.ReplaySource) error {
		return rs.Repair(ctx, tenantID, d)
	})
}

// routingState is the projection.StateRepo seen by the engines, rebuilder
// and WaitForProjection: each call routes on its tenant argument to the
// owning shard's bookkeeping. Projection_applied/_state stay co-located with
// the aggregates they track, so this write stream shards with the data
// instead of re-centralising on one database.
type routingState struct{ stores *Stores }

var (
	_ projection.StateRepo            = routingState{}
	_ projection.ConditionalStateRepo = routingState{}
	_ projection.AppliedRecorder      = routingState{}
)

// withState runs fn against the tenant's projection bookkeeping — the
// static shard map, or (catalog mode) the tenant's pooled shard, held for
// exactly the duration of the call so the pool cannot evict it mid-query.
// fn receives the routing context to use with the surface — schema-per-tenant
// stamps search_path onto it so projection_state/_applied land in the
// tenant's schema.
func (r routingState) withState(ctx context.Context, tenantID string, fn func(ctx context.Context, repo shard.ProjectionStateStore) error) error {
	if r.stores.router != nil {
		sh, sctx, release, err := r.stores.router.AcquireFor(ctx, tenantID)
		if err != nil {
			return err
		}
		defer release()
		if sh.Projection == nil {
			return fmt.Errorf("fabriq: shard %q has no projection bookkeeping surface", sh.ID)
		}
		return fn(sctx, sh.Projection)
	}
	pg, err := r.stores.shardForTenant(ctx, tenantID)
	if err != nil {
		return err
	}
	return fn(ctx, pg.ProjectionState())
}

func (r routingState) AppliedVersion(ctx context.Context, tenantID, proj, aggregate, aggID string) (version int64, err error) {
	err = r.withState(ctx, tenantID, func(ctx context.Context, repo shard.ProjectionStateStore) error {
		var ferr error
		version, ferr = repo.AppliedVersion(ctx, tenantID, proj, aggregate, aggID)
		return ferr
	})
	return version, err
}

func (r routingState) SetApplied(ctx context.Context, tenantID, proj, aggregate, aggID string, version int64) error {
	return r.withState(ctx, tenantID, func(ctx context.Context, repo shard.ProjectionStateStore) error {
		return repo.SetApplied(ctx, tenantID, proj, aggregate, aggID, version)
	})
}

func (r routingState) Get(ctx context.Context, tenantID, proj string) (st projection.State, err error) {
	err = r.withState(ctx, tenantID, func(ctx context.Context, repo shard.ProjectionStateStore) error {
		var ferr error
		st, ferr = repo.Get(ctx, tenantID, proj)
		return ferr
	})
	return st, err
}

func (r routingState) Upsert(ctx context.Context, st projection.State) error {
	err := r.withState(ctx, st.TenantID, func(ctx context.Context, repo shard.ProjectionStateStore) error {
		return repo.Upsert(ctx, st)
	})
	if err == nil && r.stores != nil {
		r.stores.stateCache.invalidate(st.TenantID, st.Projection)
	}
	return err
}

func (r routingState) TryStartRebuild(ctx context.Context, tenantID, proj string) (prev projection.State, acquired bool, err error) {
	err = r.withState(ctx, tenantID, func(ctx context.Context, repo shard.ProjectionStateStore) error {
		if cs, ok := repo.(projection.ConditionalStateRepo); ok {
			var cerr error
			prev, acquired, cerr = cs.TryStartRebuild(ctx, tenantID, proj)
			return cerr
		}
		if r.stores != nil {
			r.stores.stateFallbackMu.Lock()
			defer r.stores.stateFallbackMu.Unlock()
		}
		st, gerr := repo.Get(ctx, tenantID, proj)
		if gerr != nil {
			return gerr
		}
		if st.Status == "building" {
			prev = st
			return nil
		}
		building := st
		building.Status = "building"
		if uerr := repo.Upsert(ctx, building); uerr != nil {
			return uerr
		}
		prev = st
		acquired = true
		return nil
	})
	if err == nil && acquired && r.stores != nil {
		r.stores.stateCache.invalidate(tenantID, proj)
	}
	return prev, acquired, err
}

func (r routingState) CompareAndSwap(ctx context.Context, expected, next projection.State) (swapped bool, err error) {
	err = r.withState(ctx, expected.TenantID, func(ctx context.Context, repo shard.ProjectionStateStore) error {
		if cs, ok := repo.(projection.ConditionalStateRepo); ok {
			var cerr error
			swapped, cerr = cs.CompareAndSwap(ctx, expected, next)
			return cerr
		}
		if r.stores != nil {
			r.stores.stateFallbackMu.Lock()
			defer r.stores.stateFallbackMu.Unlock()
		}
		cur, gerr := repo.Get(ctx, expected.TenantID, expected.Projection)
		if gerr != nil {
			return gerr
		}
		if cur.ModelVersion != expected.ModelVersion || cur.Status != expected.Status || cur.TargetName != expected.TargetName {
			return nil
		}
		if cur.EventVersion > next.EventVersion {
			next.EventVersion = cur.EventVersion
		}
		if uerr := repo.Upsert(ctx, next); uerr != nil {
			return uerr
		}
		swapped = true
		return nil
	})
	if err == nil && swapped && r.stores != nil {
		r.stores.stateCache.invalidate(expected.TenantID, expected.Projection)
	}
	return swapped, err
}

// routingSnapshot is the projection.Snapshotter seen by the rebuilder: a
// tenant's snapshot replays from the shard that holds its aggregates.
type routingSnapshot struct{ stores *Stores }

var _ projection.Snapshotter = routingSnapshot{}

func (r routingSnapshot) SnapshotEntities(ctx context.Context, tenantID string, fn func(env event.Envelope) error) error {
	return r.stores.withReplay(ctx, tenantID, func(ctx context.Context, rs shard.ReplaySource) error {
		return rs.SnapshotEntities(ctx, tenantID, fn)
	})
}
