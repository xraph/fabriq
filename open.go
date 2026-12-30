package fabriq

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"encoding/base64"

	gometrics "github.com/xraph/go-utils/metrics"

	fcache "github.com/xraph/fabriq/adapters/cache"
	"github.com/xraph/fabriq/adapters/chanalytics"
	"github.com/xraph/fabriq/adapters/elastic"
	"github.com/xraph/fabriq/adapters/falkordb"
	"github.com/xraph/fabriq/adapters/memgraph"
	"github.com/xraph/fabriq/adapters/opensearch"
	"github.com/xraph/fabriq/adapters/pganalytics"
	"github.com/xraph/fabriq/adapters/pggraph"
	"github.com/xraph/fabriq/adapters/pgsearch"
	"github.com/xraph/fabriq/adapters/pgstream"
	"github.com/xraph/fabriq/adapters/postgres"
	"github.com/xraph/fabriq/adapters/redis"
	"github.com/xraph/fabriq/adapters/search"
	"github.com/xraph/fabriq/adapters/shard"
	trovestore "github.com/xraph/fabriq/adapters/trove"
	"github.com/xraph/fabriq/cachequery"
	"github.com/xraph/fabriq/core/analytics"
	corecache "github.com/xraph/fabriq/core/cache"
	"github.com/xraph/fabriq/core/catalog"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/crypto"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/insights"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/subscribe"
	"github.com/xraph/fabriq/core/sweep"
	"github.com/xraph/fabriq/core/telemetry"
	"github.com/xraph/fabriq/internal/metrics"
)

// Open dials the configured stores and assembles a Fabriq:
//
//   - Postgres (required): command store, relational/timeseries/vector/spatial
//     ports, projection bookkeeping.
//   - Redis (optional but required for live subscriptions and
//     projections): change-channel tailer feeding the hub.
//   - FalkorDB / Elasticsearch ports come with phases 4–5; until then
//     Graph()/Search() return ErrStoreNotConfigured.
//
// The returned Stores handle also exposes the adapters the worker plane
// needs (relay, elector, consumer groups) — application services should
// only ever hold the *Fabriq.
func Open(ctx context.Context, reg *registry.Registry, cfg Config, opts ...Option) (*Fabriq, *Stores, error) {
	if reg == nil {
		return nil, nil, fmt.Errorf("fabriq: Open needs a registry (register your domain pack first)")
	}
	if err := cfg.Validate(); err != nil {
		return nil, nil, err
	}

	// Catalog mode (db-per-tenant) is a separate assembly: no boot-time
	// shard list — the catalog is the routing authority and tenant
	// databases dial lazily.
	if cfg.Catalog.Enabled() {
		return openCatalogMode(ctx, reg, cfg, opts...)
	}

	// WithMetrics: every grove handle dialed below records its query
	// durations on this sink (nil records nothing), with the collection
	// label held to a fixed set (boundCollections).
	groveMetrics := openGroveMetrics(opts, reg)

	// Dial the source-of-truth shard(s). Config.Shards routes tenants across
	// several Postgres databases (ADR 0007); a bare Postgres.DSN is the
	// degenerate one-shard deployment. The facade ports route through the
	// resulting shard.Set, so call sites are identical for 1 or N shards.
	shardCfgs := cfg.Shards
	if len(shardCfgs) == 0 {
		shardCfgs = []ShardConfig{{ID: "0", DSN: cfg.Postgres.DSN, PoolSize: cfg.Postgres.PoolSize}}
	}
	shardPG := make(map[string]*postgres.Adapter, len(shardCfgs))
	closeDialed := func() {
		for _, a := range shardPG {
			_ = a.Close()
		}
	}
	ids := make([]string, 0, len(shardCfgs))
	shardList := make([]shard.Shard, 0, len(shardCfgs))
	for _, sc := range shardCfgs {
		var a *postgres.Adapter
		var oerr error
		if cfg.primaryGrove != nil && len(cfg.Shards) == 0 {
			// Single-shard deployment backed by a grove.DB resolved from a host
			// DI container: borrow it instead of dialing a DSN. fabriq never
			// closes a borrowed handle (the host owns its lifecycle).
			a, oerr = postgres.OpenWithGrove(cfg.primaryGrove, reg,
				postgres.WithGuardedTables(cfg.guardedTables()...),
			)
		} else {
			a, oerr = postgres.Open(ctx, sc.DSN, reg,
				postgres.WithPoolSize(sc.PoolSize),
				postgres.WithGuardedTables(cfg.guardedTables()...),
				postgres.WithMetrics(groveMetrics),
			)
		}
		if oerr != nil {
			closeDialed()
			return nil, nil, oerr
		}
		shardPG[sc.ID] = a
		ids = append(ids, sc.ID)
		shardList = append(shardList, shard.Shard{ID: sc.ID, Store: a, Relational: a, Vector: postgres.NewVectorAdapter(a), Timeseries: a, Spatial: postgres.NewSpatialAdapter(a), Analytics: postgres.NewInsightsAdapter(a)})
	}
	sort.Strings(ids)
	pg := shardPG[ids[0]] // primary: health, migrations CLI, document plane

	var set *shard.Set
	if len(shardList) == 1 {
		set = shard.Single(shardList[0])
	} else {
		var serr error
		set, serr = shard.New(shard.Cached(shardDirectory(ids, cfg.ShardPins), 30*time.Second), shardList...)
		if serr != nil {
			closeDialed()
			return nil, nil, serr
		}
	}

	if err := validateArchiveConfig(cfg, reg); err != nil {
		closeDialed()
		return nil, nil, err
	}

	stores := &Stores{Postgres: pg, Shards: set, shardPG: shardPG, customAppliers: cfg.CustomAppliers, groveMetrics: groveMetrics}
	stores.state = routingState{stores: stores}
	docStore := pg.Documents()
	stores.Docs = docStore
	ports := Ports{
		Store:           shard.NewStore(set),
		Relational:      shard.NewRelational(set),
		Timeseries:      shard.NewTimeseries(set),
		Vector:          shard.NewVector(set),
		Spatial:         shard.NewSpatial(set),
		Documents:       docStore,
		ProjectionState: stores.state,
	}
	if cfg.Insights.Enabled {
		ports.Analytics = shard.NewAnalytics(set)
	}
	if len(shardList) == 1 {
		// Live queries read snapshots/refills straight from the single shard's
		// adapter (Postgres is the exact-top-N oracle). Multi-shard live
		// routing lands in a later phase; until then LiveQuery returns a typed
		// not-configured error on sharded deployments rather than wrong reads.
		ports.Live = pg.NewLiveStore()
	}

	allOpts := append(cfg.Options(), opts...)

	if cfg.Encryption.Key != "" {
		keyBytes, derr := base64.StdEncoding.DecodeString(cfg.Encryption.Key)
		if derr != nil {
			_ = stores.Close()
			return nil, nil, fmt.Errorf("fabriq: decode encryption key: %w", derr)
		}
		enc, eerr := crypto.NewAESGCM(keyBytes)
		if eerr != nil {
			_ = stores.Close()
			return nil, nil, fmt.Errorf("fabriq: encryption: %w", eerr)
		}
		allOpts = append(allOpts, WithEncryptor(enc))
	}

	if cfg.Redis.Addr != "" {
		rd, rerr := redis.Open(ctx, redis.Config{
			Addr: cfg.Redis.Addr, DB: cfg.Redis.DB,
			Username: cfg.Redis.Username, Password: cfg.Redis.Password,
			TLSMode: cfg.Redis.TLSMode, CACert: []byte(cfg.Redis.CACert),
		}, redis.WithChannelMaxLen(cfg.Subscriptions.StreamMaxLen))
		if rerr != nil {
			closeDialed()
			return nil, nil, rerr
		}
		stores.Redis = rd
		stores.stream = rd
		allOpts = append(allOpts, withTailer(rd))
		// With a transport available, document updates fan out live. The
		// document plane stays on the primary shard (ADR 0007 step 2).
		ports.Documents = &syncingDocStore{seqDocStore: docStore, pub: rd, reg: reg}

		ca, cerr := fcache.Open(ctx, fcache.Config{
			Addr:     cfg.Redis.Addr,
			DB:       cfg.Redis.DB,
			Username: cfg.Redis.Username,
			Password: cfg.Redis.Password,
			TLSMode:  cfg.Redis.TLSMode,
			CACert:   []byte(cfg.Redis.CACert),
			Metrics:  groveMetrics,
		})
		if cerr != nil {
			closeDialed()
			return nil, nil, fmt.Errorf("fabriq: open cache: %w", cerr)
		}
		// Wrap the shared L2 cache with an optional per-node L1 LRU tier.
		// When disabled (default), engineCache == ca and behaviour is P1-P3.
		var engineCache corecache.Cache = ca
		if cfg.Cache.L1Enabled {
			size := cfg.Cache.L1Size
			if size <= 0 {
				size = 10000
			}
			ttl := cfg.Cache.L1TTL
			if ttl <= 0 {
				ttl = 5 * time.Minute
			}
			l1 := fcache.NewL1(ca, reg, size, ttl)
			engineCache = l1
			// Per-node broadcast eviction: tails the event stream and calls
			// l1.EvictLocal for each committed change. The goroutine is
			// detached from the request ctx (WithoutCancel) so it outlives
			// individual requests, but remains cancellable via tctx so that
			// Stores.Close() can stop it before tearing down the connection.
			// It drops the caller's span too: under forge, Open runs inside
			// the "start fabriq" boot span, and the tailer outlives it.
			tctx, cancel := backgroundCtx(ctx) // #nosec G118 -- cancel is retained in cancelFns and invoked by Stores.Close()
			// Cold-start window: commits between Open() returning and the tailer's
			// first XRead attach are missed on this node and bounded by L1TTL (not
			// stream lag). L1 is opt-in and TTL-backstopped; acceptable for P4a.
			go func() { _ = fcache.RunL1EvictTailer(tctx, rd, l1) }()
			stores.cancelFns = append(stores.cancelFns, cancel)
		}
		stores.Cache = engineCache
		ports.Cache = engineCache
		// Route relational reads through the opt-in row cache.
		ports.Relational = cachequery.New(ports.Relational, engineCache, reg)
		// Bust cached reads of any entity a committed write touches.
		allOpts = append(allOpts, func(s *settings) {
			s.executorOptions = append(s.executorOptions,
				command.WithPostCommitHooks(newCacheInvalidator(engineCache)))
		})
	}

	if err := openGraph(ctx, cfg, reg, stores, &ports); err != nil {
		_ = stores.Close()
		return nil, nil, err
	}

	if err := openSearch(ctx, cfg, reg, stores, &ports); err != nil {
		_ = stores.Close()
		return nil, nil, err
	}

	allOpts = append(allOpts, wireNativeFallback(cfg, reg, stores, &ports)...)

	if err := openAnalytics(ctx, cfg, reg, stores); err != nil {
		_ = stores.Close()
		return nil, nil, err
	}

	if cfg.Storage.StorageDriver != "" {
		ba, berr := trovestore.Open(ctx, trovestore.Config{
			StorageDriver: cfg.Storage.StorageDriver,
			DefaultBucket: cfg.Storage.DefaultBucket,
		})
		if berr != nil {
			_ = stores.Close()
			return nil, nil, fmt.Errorf("fabriq: open storage: %w", berr)
		}
		stores.Blob = ba
		ports.Blob = ba
		docStore.EnableArchive(ba, cfg.Documents.ArchiveHistory)
		if cfg.Storage.EnableCas {
			cs := trovestore.NewCASStore(ba.Driver(), trovestore.NewCASIndex(pg), cfg.Storage.DefaultBucket)
			stores.CAS = cs
			ports.CAS = cs
		}
	}

	f, err := New(reg, ports, allOpts...)
	if err != nil {
		_ = stores.Close()
		return nil, nil, err
	}
	f.stores = stores
	if ds, ok := ports.Documents.(*syncingDocStore); ok {
		ds.authz = f.settings.docAuthz
	}
	if cfg.Dynamic.Persist && stores.Postgres != nil {
		f.persistDynamic = true
		if _, err := f.SyncPersistedDynamic(ctx); err != nil {
			_ = f.Close()
			return nil, nil, fmt.Errorf("fabriq: load persisted dynamic entities (has \"fabriq migrate up\" run?): %w", err)
		}
	}
	if err := validateAnalyticsHashSalt(cfg.Analytics, reg); err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	return f, stores, nil
}

// backgroundCtx derives the ctx for a goroutine that outlives the call that
// starts it: the caller's values (tenant, schema) stay, its cancellation and
// its span go, and the returned cancel stops it. Under forge, Open runs inside
// the "start fabriq" boot span; a goroutine that kept it would file its work
// under a trace that ended at boot.
func backgroundCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(telemetry.Detach(context.WithoutCancel(ctx)))
}

// openAnalytics validates and dials the analytics sink into stores when
// configured. Shared by Open and openCatalogMode so the sink is available
// in every tenancy mode. No-op (nil sink) when analytics is disabled.
func openAnalytics(ctx context.Context, cfg Config, reg *registry.Registry, stores *Stores) error {
	if !cfg.Analytics.Enabled() {
		return nil
	}
	if err := ValidateAnalyticsConfig(cfg); err != nil {
		return err
	}
	if err := validateAnalyticsHashSalt(cfg.Analytics, reg); err != nil {
		return err
	}
	scheme := analyticsScheme(cfg.Analytics.DSN)
	if cfg.Analytics.PartitionEvents && scheme != "postgres" && scheme != "postgresql" && scheme != "" {
		return fmt.Errorf("fabriq: analytics PartitionEvents is only supported on the postgres backend (DSN scheme %q)", scheme)
	}
	var as analytics.Sink
	var err error
	switch scheme {
	case "postgres", "postgresql", "":
		aopts := []pganalytics.Option{pganalytics.WithMetrics(stores.groveMetrics)}
		if cfg.Analytics.PartitionEvents {
			aopts = append(aopts, pganalytics.WithEventPartitioning())
		}
		as, err = pganalytics.Open(ctx, cfg.Analytics.DSN, aopts...)
	case "clickhouse":
		as, err = chanalytics.Open(ctx, cfg.Analytics.DSN)
	case "duckdb":
		as, err = openDuckAnalytics(ctx, cfg.Analytics.DSN)
	default:
		return fmt.Errorf("fabriq: unknown analytics DSN scheme %q", scheme)
	}
	if err != nil {
		return err
	}
	stores.Analytics = as
	stores.analyticsSalt = cfg.Analytics.HashSalt
	return nil
}

// analyticsScheme returns the lowercased URL scheme of an analytics DSN, or ""
// for a bare Postgres keyword DSN (host=… dbname=…). It selects the sink
// adapter, mirroring how Storage.StorageDriver picks a blob backend.
func analyticsScheme(dsn string) string {
	if i := strings.Index(dsn, "://"); i >= 0 {
		return strings.ToLower(dsn[:i])
	}
	return ""
}

// validateArchiveConfig fails fast when CRDT history offload is requested —
// globally or by any document entity — but no blob storage is configured.
// Silent degradation would keep the DB bloating exactly when offload was asked
// for, so this is a hard error at Open.
func validateArchiveConfig(cfg Config, reg *registry.Registry) error {
	requested := cfg.Documents.ArchiveHistory
	if !requested {
		for _, ent := range reg.All() {
			if ent.Spec.CRDT != nil && ent.Spec.CRDT.ArchiveHistory != nil && *ent.Spec.CRDT.ArchiveHistory {
				requested = true
				break
			}
		}
	}
	if requested && cfg.Storage.StorageDriver == "" {
		return fmt.Errorf("fabriq: Documents.ArchiveHistory requires Storage to be configured (no storage driver set)")
	}
	return nil
}

// shardDirectory builds the tenant→shard directory for a multi-shard set:
// hash placement, with config-pinned tenants (Config.ShardPins) overriding.
// Validate has already checked every pin against the configured shard ids, so
// the pins are trusted here. The caller keeps the Cached wrapper outermost.
func shardDirectory(ids []string, pins map[string]string) shard.Directory {
	dir := shard.HashDirectory(ids...)
	if len(pins) > 0 {
		dir = shard.PinnedDirectory(pins, dir)
	}
	return dir
}

// Stores exposes the opened adapters for worker-plane wiring (relay,
// electors, projection consumers) and shutdown.
type Stores struct {
	// Postgres is the PRIMARY shard: health checks, the migrations CLI, and
	// the document plane (which stays single-shard in step 2) use it. For
	// per-tenant work use Shards / ShardPGs.
	Postgres *postgres.Adapter
	// Catalog is the db-per-tenant control plane (nil outside catalog mode).
	Catalog *postgres.CatalogStore
	// catalogReplicas are read-only control-DB standbys backing the routing
	// Failover (empty outside HA catalog mode). Closed on shutdown.
	catalogReplicas []*postgres.CatalogStore
	// catalogRoutes is the routing directory's Failover view (nil when no
	// replicas are configured). Exposed for observability only.
	catalogRoutes *catalog.Failover
	// pool owns catalog-mode tenant pools (nil outside catalog mode).
	pool *shard.PoolManager
	// metricsMu guards metrics, which is attached late (post-Open, once the
	// worker plane builds the registry). See AttachMetrics.
	metricsMu sync.Mutex
	metrics   *metrics.Metrics
	// router is the catalog-mode DynamicSet the sweeper acquires tenant
	// shards through (nil outside catalog mode).
	router shard.Router
	// Docs is the document-plane store on the primary shard, with history
	// archiving wired when Storage is configured. The worker plane must use
	// this instance — Postgres.Documents() mints a fresh store without the
	// blob handle, which would silently skip history sealing on compaction.
	Docs     *postgres.DocStore
	Redis    *redis.Adapter
	Falkor   *falkordb.Adapter
	Elastic  *elastic.Adapter
	PGStream *pgstream.Adapter
	PGGraph  *pggraph.Adapter
	PGSearch *pgsearch.Adapter
	stream   streamBackend
	graph    graphBackend
	search   searchBackend
	// Analytics is the opt-in cross-tenant analytics sink (nil unless
	// Config.Analytics is configured).
	Analytics     analytics.Sink
	analyticsSalt string
	Blob          *trovestore.Adapter // nil when Storage not configured
	// CAS is the content-addressable store (nil when EnableCas is false).
	CAS *trovestore.CASStore
	// Cache is the engine cache (nil when Redis is not configured).
	Cache corecache.Cache
	// Shards is the tenant -> source-of-truth routing table backing the
	// facade's relational/command/vector/timeseries/spatial ports (ADR 0007).
	Shards *shard.Set

	// shardPG is the concrete per-shard adapter behind each Shards id, for
	// the worker plane (per-shard relay, tenant-routed reconcile/snapshot).
	shardPG map[string]*postgres.Adapter
	// state is the tenant-routed projection bookkeeping the engines,
	// rebuilder and WaitForProjection read through. The concrete type
	// satisfies StateReader, StateRepo, ConditionalStateRepo AND
	// AppliedRecorder, which the various consumers each require a different
	// subset of.
	state routingState
	// stateCache memoizes projection_state reads briefly and is invalidated
	// immediately when routingState writes/transitions state.
	stateCache stateCache
	// stateFallbackMu serializes routingState's non-CAS fallback when a
	// shard's ProjectionStateStore does not implement ConditionalStateRepo.
	stateFallbackMu sync.Mutex
	// customAppliers are consumer-supplied projection appliers passed in via
	// Config.CustomAppliers. They are forwarded to all four engine/rebuilder
	// constructors so live and rebuilt projections stay identical.
	customAppliers []projection.CustomApplier
	// cancelFns stop background workers (e.g. the L1 evict tailer) on Close.
	cancelFns []func()
	// groveMetrics is the WithMetrics sink every grove handle Open dials
	// records on (nil records nothing).
	groveMetrics gometrics.Metrics
}

// TenantSweeper returns the catalog-mode per-tenant maintenance seam for
// the sweep engine: acquire the tenant's shard through the router (which
// enforces the catalog's active-state and version gates), run one
// claim-guarded pass, release. Nil outside catalog mode.
func (s *Stores) TenantSweeper() sweep.TenantSweeper {
	if s.router == nil {
		return nil
	}
	return func(ctx context.Context, tenantID string, compact bool) (sweep.Result, error) {
		sh, sctx, release, err := s.router.AcquireFor(ctx, tenantID)
		if err != nil {
			return sweep.Result{}, err
		}
		defer release()
		if sh.Maintenance == nil {
			return sweep.Result{}, nil
		}
		// sctx carries the tenant's search_path in schema mode, so the
		// maintenance pass (relay/materialize/compact) targets its schema.
		return sh.Maintenance.Sweep(sctx, compact)
	}
}

// PoolStats reports the catalog-mode shard pool's live counters
// (observability). ok is false outside catalog mode.
func (s *Stores) PoolStats() (open, held int, ok bool) {
	if s.pool == nil {
		return 0, 0, false
	}
	open, held = s.pool.Stats()
	return open, held, true
}

// AttachMetrics wires the metrics registry after the worker plane builds it
// (post-Open, from another package — e.g. forgeext). Scale events before
// this are not recorded (startup only).
func (s *Stores) AttachMetrics(m *metrics.Metrics) {
	s.metricsMu.Lock()
	s.metrics = m
	s.metricsMu.Unlock()
}

// relayMetricsOptions are the relay callbacks for relays built inside Open
// (the catalog-mode sweeper's per-tenant relays). Metrics attach after Open,
// so each callback reads them when it fires and records nothing until then.
func (s *Stores) relayMetricsOptions() []postgres.RelayOption {
	return []postgres.RelayOption{
		postgres.WithRelayOnPublish(s.recordRelayPublished),
		postgres.WithRelayOnBatch(s.recordRelayBatch),
	}
}

func (s *Stores) currentMetrics() *metrics.Metrics {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	return s.metrics
}

// recordRelayPublished counts events a sweeper relay published.
func (s *Stores) recordRelayPublished(n int) {
	if m := s.currentMetrics(); m != nil {
		m.RelayPublished.Add(float64(n))
	}
}

// recordRelayBatch records one sweeper relay batch's duration and result.
func (s *Stores) recordRelayBatch(result string, elapsed time.Duration) {
	if m := s.currentMetrics(); m != nil {
		m.ObserveRelayBatch(result, elapsed)
	}
}

// recordScale is the pool autoscaler's OnScale hook: reflect the new cap and
// count the decision. Best-effort; never blocks the controller.
func (s *Stores) recordScale(ev shard.ScaleEvent) {
	s.metricsMu.Lock()
	m := s.metrics
	s.metricsMu.Unlock()
	if m == nil {
		return
	}
	m.PoolCap.Set(float64(ev.NewCap))
	m.PoolScaleEvents.WithLabelValues(ev.Direction.String()).Inc()
}

// PoolCap reports the pool's current effective cap. ok is false outside
// catalog mode.
func (s *Stores) PoolCap() (int, bool) {
	if s.pool == nil {
		return 0, false
	}
	return s.pool.Cap(), true
}

// CatalogReadStats returns cumulative routing-read counters from the HA
// Failover view (ok=false when no replicas are configured — the single-Postgres
// default, where every read is the primary and there is nothing to distinguish).
func (s *Stores) CatalogReadStats() (primary, replica, failover int64, ok bool) {
	if s.catalogRoutes == nil {
		return 0, 0, 0, false
	}
	p, r, f := s.catalogRoutes.ReadStats()
	return p, r, f, true
}

// Close releases every opened adapter (every shard, plus the projections).
func (s *Stores) Close() error {
	// Cancel background workers first so they stop blocking on their
	// connections before we close those connections below.
	for _, cancel := range s.cancelFns {
		cancel()
	}
	var firstErr error
	if backend := s.searchAdapter(); backend != nil {
		if err := backend.Close(); err != nil {
			firstErr = err
		}
	}
	if s.Blob != nil {
		if err := s.Blob.Close(context.Background()); err != nil {
			firstErr = err
		}
	}
	if backend := s.graphAdapter(); backend != nil {
		if err := backend.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.Analytics != nil {
		if err := s.Analytics.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.Cache != nil {
		if err := s.Cache.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if backend := s.streamAdapter(); backend != nil {
		if err := backend.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, a := range s.shardPG {
		if err := a.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.pool != nil {
		if err := s.pool.CloseAll(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	for _, r := range s.catalogReplicas {
		if err := r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if s.Catalog != nil {
		if err := s.Catalog.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if len(s.shardPG) == 0 && s.Postgres != nil {
		if err := s.Postgres.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

const (
	stateCacheTTL      = 250 * time.Millisecond
	stateCacheMaxItems = 1024
)

type stateCacheEntry struct {
	st  projection.State
	exp time.Time
}

// stateCache memoizes projection_state lookups briefly so engines and read
// resolvers avoid a Postgres round-trip per event/query, while allowing
// immediate invalidation when routingState mutates a tenant's state. A per-key
// generation counter prevents an in-flight read started before invalidate()
// from populating the cache with stale data.
type stateCache struct {
	mu      sync.Mutex
	entries map[string]stateCacheEntry
	gen     map[string]uint64
}

func stateCacheKey(tenantID, proj string) string {
	return tenantID + "\x00" + proj
}

func (c *stateCache) get(ctx context.Context, repo projection.StateRepo, tenantID, proj string) (projection.State, error) {
	if c == nil {
		return repo.Get(ctx, tenantID, proj)
	}
	key := stateCacheKey(tenantID, proj)
	c.mu.Lock()
	now := time.Now()
	if e, ok := c.entries[key]; ok && now.Before(e.exp) {
		c.mu.Unlock()
		return e.st, nil
	}
	gen := c.gen[key]
	c.mu.Unlock()
	st, err := repo.Get(ctx, tenantID, proj)
	if err != nil {
		return projection.State{}, err
	}
	c.mu.Lock()
	if c.gen[key] == gen {
		if c.entries == nil {
			c.entries = map[string]stateCacheEntry{}
		}
		if len(c.entries) >= stateCacheMaxItems {
			ts := time.Now()
			for k, e := range c.entries {
				if !ts.Before(e.exp) {
					delete(c.entries, k)
				}
			}
		}
		c.entries[key] = stateCacheEntry{st: st, exp: time.Now().Add(stateCacheTTL)}
	}
	c.mu.Unlock()
	return st, nil
}

func (c *stateCache) invalidate(tenantID, proj string) {
	if c == nil {
		return
	}
	key := stateCacheKey(tenantID, proj)
	c.mu.Lock()
	if c.gen == nil {
		c.gen = map[string]uint64{}
	}
	c.gen[key]++
	delete(c.entries, key)
	c.mu.Unlock()
}

// cachedState wraps projection_state lookups through sc (or a fresh local
// cache when sc is nil).
func cachedState(sc *stateCache, repo projection.StateRepo, proj string) func(ctx context.Context, tenantID string) (projection.State, error) {
	if sc == nil {
		sc = &stateCache{}
	}
	return func(ctx context.Context, tenantID string) (projection.State, error) {
		return sc.get(ctx, repo, tenantID, proj)
	}
}

// GraphEngine assembles the graph projection consumer over the opened
// stores: Redis consumer group -> registry-derived applier -> FalkorDB
// sink, with projection_state bookkeeping and rebuild-aware dual targets.
// Run one per worker replica (consumer groups scale without election).
func (s *Stores) GraphEngine(reg *registry.Registry, upcasters *event.UpcasterChain) (*projection.Engine, error) {
	gb := s.graphAdapter()
	if s.streamAdapter() == nil || gb == nil || (s.Postgres == nil && s.router == nil) {
		return nil, fmt.Errorf("fabriq: graph engine needs postgres (or a tenant catalog), redis and a graph backend configured")
	}
	repo := s.state
	stateFor := cachedState(&s.stateCache, repo, "graph")
	return &projection.Engine{
		Projection: "graph",
		Group:      "proj:graph",
		Source:     s.streamAdapter(),
		Sink:       gb,
		Applier:    projection.GraphApplier(reg),
		Upcasters:  upcasters,
		State:      repo,
		Custom:     s.customAppliers,
		TargetsFor: func(ctx context.Context, tenantID string) ([]string, error) {
			st, err := stateFor(ctx, tenantID)
			if err != nil {
				return nil, err
			}
			if st.Status == "building" {
				// Live catch-up: feed the building target alongside live.
				return []string{"", registry.GraphNameVersioned(tenantID, st.ModelVersion+1)}, nil
			}
			return []string{""}, nil
		},
	}, nil
}

// AnalyticsConsumer assembles the proj:analytics consumer: the shared Redis
// stream -> registry-driven applier -> analytics sink. Run one per worker
// replica. Requires redis and a configured analytics sink.
func (s *Stores) AnalyticsConsumer(reg *registry.Registry, upcasters *event.UpcasterChain) (*analytics.Consumer, error) {
	if s.streamAdapter() == nil || s.Analytics == nil {
		return nil, fmt.Errorf("fabriq: analytics consumer needs redis and an analytics sink configured")
	}
	return &analytics.Consumer{
		Group:     "proj:analytics",
		Source:    s.streamAdapter(),
		Applier:   analytics.NewApplier(reg, analytics.WithHashSalt(s.analyticsSalt)),
		Sink:      s.Analytics,
		Upcasters: upcasters,
	}, nil
}

// InsightsConsumer assembles the per-tenant proj:insights projection
// consumer: the shared Redis stream -> registry-driven applier -> the
// caller tenant's own store. Unlike AnalyticsConsumer (one shared
// cross-tenant sink), the FactSink here is resolved PER TENANT from the
// shard set/router — the same routing static Store/Relational/Vector/
// Timeseries/Spatial/Analytics ports use (adapters/shard/ports.go), so the
// write lands on the ctx tenant's shard and goes through inTenantTx/RLS
// exactly as every other per-tenant write does. Run one per worker replica.
// Requires redis; the shard router is always present once Open succeeds
// (static Shards or catalog-mode router), so this only fails if Redis is
// unconfigured.
func (s *Stores) InsightsConsumer(reg *registry.Registry) (*insights.Consumer, error) {
	if s.streamAdapter() == nil {
		return nil, fmt.Errorf("fabriq: insights consumer needs redis configured")
	}
	router := s.router
	if router == nil {
		router = s.Shards
	}
	if router == nil {
		return nil, fmt.Errorf("fabriq: insights consumer needs a shard router configured")
	}
	// shard.NewAnalytics wraps the router as a query.AnalyticsQuerier AND
	// (via its UpsertInsightFacts passthrough) an insights.FactSink: each
	// call resolves the ctx tenant's shard and delegates to that shard's
	// *postgres.InsightsAdapter, so this is the same per-tenant routing
	// mechanism f.Analytics() uses for Track/Query/QueryRaw.
	sink := shard.NewAnalytics(router)
	return &insights.Consumer{
		Group:   "proj:insights",
		Source:  s.streamAdapter(),
		Applier: insights.NewApplier(reg),
		Sink:    sink,
	}, nil
}

// AnalyticsBackfiller assembles a backfiller that replays each tenant's
// current-state snapshot (routed per tenant, all tenancy modes) through the
// analytics applier into the sink. Requires a configured analytics sink.
func (s *Stores) AnalyticsBackfiller(reg *registry.Registry) (*analytics.Backfiller, error) {
	if s.Analytics == nil {
		return nil, fmt.Errorf("fabriq: analytics backfiller needs an analytics sink configured")
	}
	return &analytics.Backfiller{
		Snapshot: routingSnapshot{stores: s}.SnapshotEntities,
		Applier:  analytics.NewApplier(reg, analytics.WithHashSalt(s.analyticsSalt)),
		Sink:     s.Analytics,
	}, nil
}

// AnalyticsReprojector assembles a reprojector that re-applies each marked
// entity's CURRENT redaction allow-list to already-stored analytics rows — the
// retroactive privacy correction for a tightened `Include`. Requires a
// configured analytics sink.
func (s *Stores) AnalyticsReprojector(reg *registry.Registry) (*analytics.Reprojector, error) {
	if s.Analytics == nil {
		return nil, fmt.Errorf("fabriq: analytics reprojector needs an analytics sink configured")
	}
	return &analytics.Reprojector{Reg: reg, Sink: s.Analytics, Salt: s.analyticsSalt}, nil
}

// AnalyticsReconciler assembles a reconciler that heals divergence between the
// source databases and the analytics store (facts a skipped/poison event left
// missing or stale) — the analytics equivalent of the graph/search reconcilers.
// Requires a configured analytics sink.
func (s *Stores) AnalyticsReconciler(reg *registry.Registry) (*analytics.Reconciler, error) {
	if s.Analytics == nil {
		return nil, fmt.Errorf("fabriq: analytics reconciler needs an analytics sink configured")
	}
	return &analytics.Reconciler{
		Snapshot: routingSnapshot{stores: s}.SnapshotEntities,
		Applier:  analytics.NewApplier(reg, analytics.WithHashSalt(s.analyticsSalt)),
		Sink:     s.Analytics,
	}, nil
}

// GraphRebuilder assembles the blue-green rebuilder for the graph
// projection (used by `fabriq rebuild` and tests).
func (s *Stores) GraphRebuilder(reg *registry.Registry) (*projection.Rebuilder, error) {
	gb := s.graphAdapter()
	if gb == nil || (s.Postgres == nil && s.router == nil) {
		return nil, fmt.Errorf("fabriq: graph rebuilder needs postgres (or a tenant catalog) and a graph backend configured")
	}
	return &projection.Rebuilder{
		Projection: "graph",
		State:      s.state,
		Sink:       gb,
		Applier:    projection.GraphApplier(reg),
		Snapshot:   routingSnapshot{stores: s},
		TargetName: registry.GraphNameVersioned,
		Custom:     s.customAppliers,
	}, nil
}

// SearchEngine assembles the search projection consumer: Redis consumer
// group -> registry-derived applier -> Elasticsearch sink with external
// version gating. Run one per worker replica.
func (s *Stores) SearchEngine(reg *registry.Registry, upcasters *event.UpcasterChain) (*projection.Engine, error) {
	if s.streamAdapter() == nil || s.searchAdapter() == nil || (s.Postgres == nil && s.router == nil) {
		return nil, fmt.Errorf("fabriq: search engine needs postgres (or a tenant catalog), redis and a search backend configured")
	}
	repo := s.state
	stateFor := cachedState(&s.stateCache, repo, "search")
	return &projection.Engine{
		Projection: "search",
		Group:      "proj:search",
		Source:     s.streamAdapter(),
		Sink:       s.searchAdapter(),
		Applier:    projection.SearchApplier(reg),
		Upcasters:  upcasters,
		State:      repo,
		Custom:     s.customAppliers,
		TargetsFor: func(ctx context.Context, tenantID string) ([]string, error) {
			st, err := stateFor(ctx, tenantID)
			if err != nil {
				return nil, err
			}
			if st.Status == "building" {
				return []string{"", search.TargetName(tenantID, st.ModelVersion+1)}, nil
			}
			return []string{""}, nil
		},
	}, nil
}

// SearchRebuilder assembles the blue-green rebuilder for the search
// projection; the alias swap rides the flip (OnFlip).
func (s *Stores) SearchRebuilder(reg *registry.Registry) (*projection.Rebuilder, error) {
	if s.searchAdapter() == nil || (s.Postgres == nil && s.router == nil) {
		return nil, fmt.Errorf("fabriq: search rebuilder needs postgres (or a tenant catalog) and a search backend configured")
	}
	return &projection.Rebuilder{
		Projection: "search",
		State:      s.state,
		Sink:       s.searchAdapter(),
		Applier:    projection.SearchApplier(reg),
		Snapshot:   routingSnapshot{stores: s},
		TargetName: search.TargetName,
		OnFlip:     s.searchAdapter().FlipAliases,
		Custom:     s.customAppliers,
	}, nil
}

// GraphReconciler assembles drift detection + repair for the graph
// projection.
func (s *Stores) GraphReconciler(reg *registry.Registry) (*projection.Reconciler, error) {
	gb := s.graphAdapter()
	if gb == nil || (s.Postgres == nil && s.router == nil) {
		return nil, fmt.Errorf("fabriq: graph reconciler needs postgres (or a tenant catalog) and a graph backend configured")
	}
	return &projection.Reconciler{
		Projection: "graph",
		Registry:   reg,
		Include:    func(ent *registry.Entity) bool { return ent.Spec.GraphNode != "" || ent.Spec.GraphEdge != nil },
		Truth:      s.truthVersions, // tenant-routed to the owning shard
		Projected:  gb.AggregateVersions,
		Repair:     s.repair, // synthetic event lands on the tenant's shard outbox
	}, nil
}

// SearchReconciler assembles drift detection + repair for the search
// projection.
func (s *Stores) SearchReconciler(reg *registry.Registry) (*projection.Reconciler, error) {
	if s.searchAdapter() == nil || (s.Postgres == nil && s.router == nil) {
		return nil, fmt.Errorf("fabriq: search reconciler needs postgres (or a tenant catalog) and a search backend configured")
	}
	return &projection.Reconciler{
		Projection: "search",
		Registry:   reg,
		Include:    func(ent *registry.Entity) bool { return ent.Spec.Search.Index != "" },
		Truth:      s.truthVersions, // tenant-routed to the owning shard
		Projected:  s.searchAdapter().AggregateVersions,
		Repair:     s.repair, // synthetic event lands on the tenant's shard outbox
	}, nil
}

// BlobReconciler assembles the per-tenant blob CAS reconciler (ref-count
// recompute, byte GC, broken-row + orphan detection). Returns an error when
// the CAS layer is not configured (Storage.EnableCas false).
func (s *Stores) BlobReconciler(grace time.Duration) (*trovestore.BlobReconciler, error) {
	if s.CAS == nil || s.Postgres == nil {
		return nil, fmt.Errorf("fabriq: blob reconciler needs storage with enableCas and postgres configured")
	}
	return trovestore.NewBlobReconciler(s.CAS, s.Postgres, grace), nil
}

// liveSearchModelVersion resolves the live search model version through
// projection_state, sharing the invalidatable stateCache.
func liveSearchModelVersion(sc *stateCache, repo projection.StateRepo) search.ModelVersionResolver {
	stateFor := cachedState(sc, repo, "search")
	return func(ctx context.Context, tenantID string) (int, error) {
		st, err := stateFor(ctx, tenantID)
		if err != nil {
			return 0, err
		}
		if st.ModelVersion < 1 {
			return 1, nil
		}
		return st.ModelVersion, nil
	}
}

// liveGraphResolver resolves a tenant's live graph through
// projection_state (blue-green pointer), sharing the invalidatable stateCache.
func liveGraphResolver(sc *stateCache, repo projection.StateRepo) falkordb.TargetResolver {
	stateFor := cachedState(sc, repo, "graph")
	return func(ctx context.Context, tenantID string) (string, error) {
		st, err := stateFor(ctx, tenantID)
		if err != nil {
			return "", err
		}
		if st.TargetName == "" {
			return registry.GraphName(tenantID), nil
		}
		return st.TargetName, nil
	}
}

// guardedTables lists tenant tables outside RLS that the raw-SQL guard
// must cover. The Timescale readings table is the standing member, alongside
// the worker-plane stream and reactor tables that store tenant_id without RLS.
func (c Config) guardedTables() []string {
	return []string{
		"tag_readings",
		"fabriq_pg_streams",
		"fabriq_pg_consumer_offsets",
		"fabriq_reactor_receipts",
		"fabriq_reactor_dlq",
	}
}

// withTailer is the internal option wiring the hub pump (kept off the
// public Option surface; transports are chosen by Open).
func withTailer(t subscribe.Tailer) Option {
	return func(s *settings) { s.tailer = t }
}

// graphBackend abstracts FalkorDB, Postgres, and in-memory graph adapters.
type graphBackend interface {
	query.GraphQuerier
	projection.TargetSink
	Close() error
	Ping(context.Context) error
	PingReadiness(context.Context) error
	AggregateVersions(context.Context, string, *registry.Entity) (map[string]int64, error)
}

func openGraph(ctx context.Context, cfg Config, reg *registry.Registry, stores *Stores, ports *Ports) error {
	resolve := liveGraphResolver(&stores.stateCache, stores.state)
	switch cfg.Graph.Backend {
	case "memory":
		mg := memgraph.New(reg, ports.Relational, memgraph.WithLiveTargetResolver(mgResolver(resolve)))
		stores.graph = mg
		ports.Graph = mg
		return nil
	case "postgres":
		dsn := cfg.Graph.DSN
		if dsn == "" {
			dsn = cfg.Postgres.DSN
		}
		if dsn == "" && cfg.primaryGrove != nil {
			pg, err := pggraph.OpenWithGrove(ctx, cfg.primaryGrove, reg, ports.Relational, pggraph.WithLiveTargetResolver(pgResolver(resolve)))
			if err != nil {
				return err
			}
			stores.graph = pg
			ports.Graph = pg
			return nil
		}
		pg, err := pggraph.Open(ctx, pggraph.Config{DSN: dsn}, reg, ports.Relational, pggraph.WithLiveTargetResolver(pgResolver(resolve)))
		if err != nil {
			return err
		}
		stores.graph = pg
		ports.Graph = pg
		return nil
	case "", "falkordb":
		if cfg.FalkorDB.Addr == "" {
			return nil
		}
		fk, ferr := falkordb.Open(ctx, falkordb.Config{
			Addr: cfg.FalkorDB.Addr, Username: cfg.FalkorDB.Username, Password: cfg.FalkorDB.Password,
			TLSMode: cfg.FalkorDB.TLSMode, CACert: []byte(cfg.FalkorDB.CACert),
		}, reg, ports.Relational, falkordb.WithLiveTargetResolver(resolve))
		if ferr != nil {
			return ferr
		}
		stores.Falkor = fk
		stores.graph = fk
		ports.Graph = fk
		return nil
	default:
		return fmt.Errorf("fabriq: unsupported graph backend %q", cfg.Graph.Backend)
	}
}

func mgResolver(fn falkordb.TargetResolver) memgraph.TargetResolver {
	return memgraph.TargetResolver(fn)
}

func pgResolver(fn falkordb.TargetResolver) pggraph.TargetResolver {
	return pggraph.TargetResolver(fn)
}

// searchBackend keeps native engine selection private while preserving Elastic.
type searchBackend interface {
	query.SearchQuerier
	projection.TargetSink
	Close() error
	Ping(context.Context) error
	FlipAliases(context.Context, string, int, int) error
	AggregateVersions(context.Context, string, *registry.Entity) (map[string]int64, error)
}

func openSearch(ctx context.Context, cfg Config, reg *registry.Registry, stores *Stores, ports *Ports) error {
	resolver := liveSearchModelVersion(&stores.stateCache, stores.state)
	switch {
	case len(cfg.OpenSearch.Addrs) > 0:
		a, err := opensearch.Open(ctx, opensearch.Config{Addrs: cfg.OpenSearch.Addrs, Username: cfg.OpenSearch.Username, Password: cfg.OpenSearch.Password, CAFile: cfg.OpenSearch.CAFile, CACert: []byte(cfg.OpenSearch.CACert)}, reg, opensearch.WithModelVersionResolver(resolver))
		if err != nil {
			return err
		}
		stores.search = a
	case len(cfg.Elasticsearch.Addrs) > 0:
		a, err := elastic.Open(ctx, elastic.Config{Addrs: cfg.Elasticsearch.Addrs, Username: cfg.Elasticsearch.Username, Password: cfg.Elasticsearch.Password, CACert: []byte(cfg.Elasticsearch.CACert)}, reg, elastic.WithModelVersionResolver(resolver))
		if err != nil {
			return err
		}
		stores.Elastic = a
		stores.search = a
	}
	if stores.search != nil {
		ports.Search = stores.search
	}
	return nil
}

func (s *Stores) searchAdapter() searchBackend {
	if s.search != nil {
		return s.search
	}
	if s.Elastic != nil {
		return s.Elastic
	}
	return nil
}

// streamBackend keeps event-stream engine selection private while preserving Redis.
type streamBackend interface {
	event.Publisher
	subscribe.Tailer
	projection.Source
	Close() error
	Ping(context.Context) error
}

// wireNativeFallback attaches Postgres-native stream, graph, and search
// adapters whenever Config.Postgres.NativeFallback is true and the
// corresponding external engine is unset.
func wireNativeFallback(cfg Config, reg *registry.Registry, stores *Stores, ports *Ports) []Option {
	if !cfg.Postgres.NativeFallback {
		return nil
	}
	var opts []Option
	if cfg.Redis.Addr == "" && stores.streamAdapter() == nil {
		var ps *pgstream.Adapter
		if stores.Postgres != nil {
			ps = pgstream.New(stores.Postgres.Driver())
		} else {
			ps = pgstream.New(nil)
		}
		stores.PGStream = ps
		stores.stream = ps
		opts = append(opts, withTailer(ps))
	}
	if cfg.Graph.Backend == "" && cfg.FalkorDB.Addr == "" && stores.graphAdapter() == nil {
		baseRes := liveGraphResolver(&stores.stateCache, stores.state)
		res := func(ctx context.Context, tenantID string) (string, error) {
			return baseRes(ctx, tenantID)
		}
		var pgGraph *pggraph.Adapter
		if stores.Postgres != nil {
			pgGraph = pggraph.New(stores.Postgres.Driver(), reg, ports.Relational, pggraph.WithLiveTargetResolver(res))
		} else {
			pgGraph = pggraph.New(nil, reg, ports.Relational, pggraph.WithLiveTargetResolver(res))
		}
		stores.PGGraph = pgGraph
		stores.graph = pgGraph
		ports.Graph = pgGraph
	}
	if len(cfg.Elasticsearch.Addrs) == 0 && len(cfg.OpenSearch.Addrs) == 0 && stores.searchAdapter() == nil {
		baseRes := liveSearchModelVersion(&stores.stateCache, stores.state)
		res := func(ctx context.Context, tenantID string) (int, error) {
			return baseRes(ctx, tenantID)
		}
		var pgSearch *pgsearch.Adapter
		if stores.Postgres != nil {
			pgSearch = pgsearch.New(stores.Postgres.Driver(), reg, pgsearch.WithModelVersionResolver(res))
		} else {
			pgSearch = pgsearch.New(nil, reg, pgsearch.WithModelVersionResolver(res))
		}
		stores.PGSearch = pgSearch
		stores.search = pgSearch
		ports.Search = pgSearch
	}
	return opts
}

func (s *Stores) streamAdapter() streamBackend {
	if s.stream != nil {
		return s.stream
	}
	if s.Redis != nil {
		return s.Redis
	}
	return nil
}

func (s *Stores) graphAdapter() graphBackend {
	if s.graph != nil {
		return s.graph
	}
	if s.Falkor != nil {
		return s.Falkor
	}
	return nil
}

// EventPublisher returns the active event publisher (Redis or Postgres-native).
func (s *Stores) EventPublisher() event.Publisher {
	a := s.streamAdapter()
	if a == nil {
		return nil
	}
	return a
}

// EventSource returns the active event consumer source (Redis or Postgres-native).
func (s *Stores) EventSource() projection.Source {
	a := s.streamAdapter()
	if a == nil {
		return nil
	}
	return a
}

// StreamConfigured reports whether an event stream backend is available.
func (s *Stores) StreamConfigured() bool { return s.streamAdapter() != nil }

// PingStream probes the configured event stream backend.
func (s *Stores) PingStream(ctx context.Context) error {
	if a := s.streamAdapter(); a != nil {
		return a.Ping(ctx)
	}
	return ErrStoreNotConfigured
}

// GraphConfigured reports whether a graph backend (FalkorDB or Postgres-native) is available.
func (s *Stores) GraphConfigured() bool { return s.graphAdapter() != nil }

// PingGraph probes the configured graph backend with the caller's deadline.
func (s *Stores) PingGraph(ctx context.Context) error {
	if a := s.graphAdapter(); a != nil {
		return a.Ping(ctx)
	}
	return ErrStoreNotConfigured
}

// PingGraphReadiness probes the configured graph backend for readiness.
func (s *Stores) PingGraphReadiness(ctx context.Context) error {
	if a := s.graphAdapter(); a != nil {
		return a.PingReadiness(ctx)
	}
	return ErrStoreNotConfigured
}

// SearchConfigured reports whether either native search backend is available.
func (s *Stores) SearchConfigured() bool { return s.searchAdapter() != nil }

// PingSearch probes the configured search backend with the caller's deadline.
func (s *Stores) PingSearch(ctx context.Context) error {
	if a := s.searchAdapter(); a != nil {
		return a.Ping(ctx)
	}
	return ErrStoreNotConfigured
}

// PingAnalytics probes the configured sink using the caller's deadline.
// Custom sinks without a Ping method are probed through their lag query.
// Disabled analytics does not affect application readiness.
func (s *Stores) PingAnalytics(ctx context.Context) error {
	if s.Analytics == nil {
		return nil
	}
	var err error
	if probe, ok := s.Analytics.(interface{ Ping(context.Context) error }); ok {
		err = probe.Ping(ctx)
	} else {
		_, err = s.Analytics.LagByTenant(ctx)
	}
	if err != nil {
		return fmt.Errorf("fabriq: analytics is not reachable: %w", err)
	}
	return nil
}

func validateAnalyticsHashSalt(cfg AnalyticsConfig, reg *registry.Registry) error {
	if cfg.Enabled() && cfg.HashSalt == "" {
		for _, ent := range reg.All() {
			if ent.Spec.Analytics != nil && len(ent.Spec.Analytics.Hash) > 0 {
				return fmt.Errorf("fabriq: entity %q uses Analytics.Hash but Config.Analytics.HashSalt is empty", ent.Spec.Name)
			}
		}
	}
	return nil
}
