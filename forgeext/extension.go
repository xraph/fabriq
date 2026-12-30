package forgeext

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/xraph/forge"
	"github.com/xraph/grove"
	"github.com/xraph/vessel"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/adapters/postgres"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/provision"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/internal/metrics"
	"github.com/xraph/fabriq/remote"
)

// Version is the fabriq forge extension version.
const Version = "0.1.0"

// RegistryServiceName is the DI name the entity registry is registered under.
// Consumers resolve it with vessel.InjectNamed[*registry.Registry](c, name);
// it is re-exported from core/registry so they can name the key without
// importing this package or the composition root.
const RegistryServiceName = registry.ServiceName

// Extension exposes the fabriq data fabric as a first-class Forge extension:
// the facade as a DI service (alias "fabriq"), auto health, fabriq's migrations
// (Task 3), and an opt-in background worker (Task 4).
type Extension struct {
	forge.BaseExtension
	reg *registry.Registry
	cfg Config

	mu      sync.Mutex
	fab     *fabriq.Fabriq
	stores  *fabriq.Stores
	cancel  context.CancelFunc
	done    chan struct{}
	metrics *metrics.Metrics

	// fabriq's private Prometheus registry (GET /metrics), built once by
	// initMetrics and mounted once by mountMetrics.
	metricsOnce    sync.Once
	promReg        *prometheus.Registry
	metricsMounted bool
}

// Compile-time interface assertions: if Extension drifts from any of these
// contracts the build fails immediately rather than at runtime.
var (
	_ forge.Extension           = (*Extension)(nil)
	_ forge.RunnableExtension   = (*Extension)(nil)
	_ forge.MigratableExtension = (*Extension)(nil)
)

// New creates a new Extension with the given registry and options.
func New(reg *registry.Registry, opts ...Option) *Extension {
	var cfg Config
	for _, o := range opts {
		o(&cfg)
	}
	return &Extension{reg: reg, cfg: cfg}
}

// Provisioner builds a tenant provisioner over the ALREADY-OPEN catalog
// store (reused, not a second connection) and the configured clusters.
// Nil outside catalog mode — the admin API uses that to gate its tenant
// endpoints. Safe to call per request: New is cheap (no I/O).
func (e *Extension) Provisioner() *provision.Provisioner {
	e.mu.Lock()
	stores := e.stores
	clusters := e.cfg.Fabriq.Catalog.ClusterDSNs
	e.mu.Unlock()
	if stores == nil || stores.Catalog == nil {
		return nil
	}
	return provision.New(stores.Catalog, postgres.NewClusterOps(clusters))
}

// SchemaMode reports whether catalog mode uses schema-per-tenant isolation.
func (e *Extension) SchemaMode() bool { return e.cfg.Fabriq.Catalog.SchemaMode() }

// SchemaProvisioner builds a schema-per-tenant provisioner over the
// already-open catalog store. Nil outside schema-isolation catalog mode — the
// admin API uses that to pick the provisioning path.
func (e *Extension) SchemaProvisioner() *provision.SchemaProvisioner {
	e.mu.Lock()
	stores := e.stores
	cat := e.cfg.Fabriq.Catalog
	e.mu.Unlock()
	if stores == nil || stores.Catalog == nil || !cat.SchemaMode() {
		return nil
	}
	return provision.NewSchemaProvisioner(stores.Catalog, postgres.NewClusterOps(cat.ClusterDSNs), cat.SharedSchema)
}

func (e *Extension) Name() string    { return "fabriq" }
func (e *Extension) Version() string { return Version }
func (e *Extension) Description() string {
	return "fabriq data fabric: command plane, query ports, projections, worker"
}
func (e *Extension) Dependencies() []string { return nil }

// Register implements forge.Extension. It MUST call e.BaseExtension.Register first.
func (e *Extension) Register(app forge.App) error {
	if err := e.BaseExtension.Register(app); err != nil {
		return err
	}

	// Overlay extensions.fabriq.* when no explicit datastore config was given.
	if cm := app.Config(); cm != nil {
		if e.cfg.Fabriq.Postgres.DSN == "" && len(e.cfg.Fabriq.Shards) == 0 {
			loaded := LoadConfig(cm, "extensions.fabriq.")
			// keep custom appliers from options; only fill the data-fabric config.
			loaded.CustomAppliers = e.cfg.Fabriq.CustomAppliers
			e.cfg.Fabriq = loaded
		}
		// The grove-database selector is a forge-extension knob (not part of the
		// fabriq data-fabric config), so overlay it separately when an option
		// did not already set it.
		if e.cfg.GroveDatabase == "" && cm.IsSet("extensions.fabriq.groveDatabase") {
			_ = cm.Bind("extensions.fabriq.groveDatabase", &e.cfg.GroveDatabase)
		}
	}

	return e.provideFacade(app.Container())
}

// provideFacade registers the facade as a lazy DI service under three keys:
// the concrete *fabriq.Fabriq, the name "fabriq", and the core/query.Fabric
// port.
//
// The port key is the one that matters for consumers. Resolving by interface
// means a dependent module (cortex, weave, kgkit) never imports the fabriq
// composition root, which links every adapter — ClickHouse, Elasticsearch,
// pgx, Redis, Trove, FalkorDB — purely to name a DI key. It is also the seam
// that makes the engine location-transparent: a deployment fronting a remote
// engine registers *remote.Fabric under the same key (ADR 0009) and consumer
// call sites do not change.
func (e *Extension) provideFacade(c vessel.Vessel) error {
	if err := vessel.Provide(c, func() (*fabriq.Fabriq, error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.fab == nil {
			return nil, fmt.Errorf("fabriq: facade not started yet")
		}
		return e.fab, nil
	}, vessel.WithAliases("fabriq"), vessel.As(new(query.Fabric))); err != nil {
		return err
	}

	// The entity registry, under a name only. query.Fabric deliberately has no
	// Registry() method — entity declarations are a client-side concern, and
	// *remote.Fabric cannot serve them over the wire — so consumers that need
	// the registry (typed repositories, the agent toolkit) resolve it here
	// instead of reaching through the facade.
	//
	// Name-keyed, not type-keyed: a WithName-only registration leaves the bare
	// *registry.Registry type key free, so a host app that provides its own
	// registry still registers cleanly.
	return vessel.Provide(c, func() (*registry.Registry, error) {
		if e.reg == nil {
			return nil, fmt.Errorf("fabriq: no entity registry configured")
		}
		return e.reg, nil
	}, vessel.WithName(RegistryServiceName))
}

// Start implements forge.Extension. Opens the fabriq facade.
func (e *Extension) Start(ctx context.Context) error {
	cfg := e.cfg.Fabriq
	if cfg.Postgres.DSN == "" && len(cfg.Shards) == 0 && !cfg.Catalog.Enabled() {
		// No explicit source of truth: borrow a *grove.DB from the host's DI
		// container, the same way xraph/authsome auto-discovers the shared
		// grove. This lets fabriq serve inside an app that already owns a
		// Postgres/grove handle without duplicating the DSN.
		//
		// Catalog mode (db-per-tenant) is the third source of truth: the
		// tenant catalog is the routing authority and tenant databases dial
		// lazily, so no primary DSN / shards / host grove is needed here —
		// fabriq.Open routes to openCatalogMode.
		if gdb := e.resolveGrove(); gdb != nil {
			cfg = cfg.WithInjectedGrove(gdb)
			if log := e.Logger(); log != nil {
				log.Info("fabriq: resolved grove.DB from the host container; using it as the source of truth")
			}
		} else {
			return fmt.Errorf("fabriq: a Postgres source of truth is required to serve (set postgres.dsn / FABRIQ_POSTGRES_DSN, or shards, or register a *grove.DB in the host container)")
		}
	}
	if e.cfg.RunWorker && cfg.Redis.Addr == "" && !cfg.Postgres.NativeFallback {
		return fmt.Errorf("fabriq: a Redis address is required to serve (set redis.addr / FABRIQ_REDIS_ADDR)")
	}
	fab, stores, err := fabriq.Open(ctx, e.reg, cfg, e.openOptions()...)
	if err != nil {
		return err
	}
	if e.cfg.RequireRLS {
		if err := requireRLS(ctx, stores); err != nil {
			_ = fab.Close()
			return err
		}
	}
	e.mu.Lock()
	e.fab, e.stores = fab, stores
	e.mu.Unlock()
	if log := e.Logger(); log != nil {
		for name, reason := range fab.LastDynamicSync().Skipped {
			log.Warn("fabriq: dynamic entity skipped",
				forge.String("entity", name), forge.String("reason", reason))
		}
	}
	e.MarkStarted()
	return nil
}

// openOptions are the facade options Start passes to fabriq.Open: the
// lifecycle hooks, the command-duration observer on fabriq's registry, and
// the app's metrics for every grove database and KV store Open dials (their
// db_client_operation_duration_seconds lands on forge's /_/metrics).
func (e *Extension) openOptions() []fabriq.Option {
	opts := []fabriq.Option{fabriq.WithLifecycleHook(e.cfg.LifecycleHooks...)}
	if m := e.initMetrics(); m != nil {
		opts = append(opts, fabriq.WithCommandObserver(m))
	}
	if gm := e.Metrics(); gm != nil {
		opts = append(opts, fabriq.WithMetrics(gm))
	}
	return opts
}

// Stop implements forge.Extension. Closes the fabriq facade.
func (e *Extension) Stop(_ context.Context) error {
	e.mu.Lock()
	fab := e.fab
	e.mu.Unlock()
	var err error
	if fab != nil {
		err = fab.Close()
	}
	e.MarkStopped()
	return err
}

// Health implements forge.Extension. It probes the source and configured analytics.
func (e *Extension) Health(ctx context.Context) error {
	e.mu.Lock()
	stores := e.stores
	e.mu.Unlock()
	if err := sourceHealth(ctx, stores); err != nil {
		return err
	}
	return stores.PingAnalytics(ctx)
}

func sourceHealth(ctx context.Context, stores *fabriq.Stores) error {
	switch {
	case stores == nil:
		return errors.New("fabriq: stores not open")
	case stores.Postgres != nil:
		if err := stores.Postgres.Ping(ctx); err != nil {
			return fmt.Errorf("fabriq: postgres is not reachable: %w", err)
		}
	case stores.Catalog != nil:
		if _, _, err := stores.Catalog.List(ctx, "", 1); err != nil {
			return fmt.Errorf("fabriq: catalog is not reachable: %w", err)
		}
	default:
		return errors.New("fabriq: stores not open")
	}
	return nil
}

// requireRLS refuses a Postgres role that bypasses row-level security. It
// checks every source-of-truth shard, since each may connect as its own role.
// Catalog mode has no shared Postgres store and is not checked here.
func requireRLS(ctx context.Context, stores *fabriq.Stores) error {
	if stores == nil || stores.Postgres == nil {
		return nil
	}
	for _, sp := range stores.ShardPGs() {
		bypass, err := sp.PG.BypassesRLS(ctx)
		if err != nil {
			return err
		}
		if bypass {
			return errors.New("fabriq: the serving role bypasses row-level security (superuser or BYPASSRLS), so tenants would not be isolated; connect as a NOSUPERUSER NOBYPASSRLS role (fabriq migrate app-role) or set FABRIQ_ALLOW_RLS_BYPASS=true for local development")
		}
	}
	return nil
}

// Ready reports whether the extension can serve. It checks that the facade is
// open and probes the source (Postgres or catalog) and any configured Redis,
// analytics, FalkorDB or search stores. The caller bounds the checks with ctx.
func (e *Extension) Ready(ctx context.Context) error {
	e.mu.Lock()
	fab, stores := e.fab, e.stores
	e.mu.Unlock()
	if fab == nil || stores == nil {
		return errors.New("fabriq: not started")
	}
	if err := sourceHealth(ctx, stores); err != nil {
		return err
	}
	if stores.StreamConfigured() {
		if err := stores.PingStream(ctx); err != nil {
			if stores.Redis != nil {
				return fmt.Errorf("fabriq: redis is not reachable: %w", err)
			}
			return fmt.Errorf("fabriq: event stream is not reachable: %w", err)
		}
	}
	if err := stores.PingAnalytics(ctx); err != nil {
		return err
	}
	if stores.GraphConfigured() {
		if err := stores.PingGraphReadiness(ctx); err != nil {
			if stores.Falkor != nil {
				return errors.New("fabriq: falkordb is not reachable")
			}
			return errors.New("fabriq: graph store is not reachable")
		}
	}
	if stores.SearchConfigured() {
		if err := stores.PingSearch(ctx); err != nil {
			code := fabriqerr.CodeOf(err)
			if code == "" {
				code = fabriqerr.CodeUnavailable
			}
			return fmt.Errorf("fabriq: search is not reachable: %w", fabriqerr.New(code, fabriqerr.SafeMessage(code)))
		}
	}
	return nil
}

// Fabriq returns the opened facade (nil before Start).
func (e *Extension) Fabriq() *fabriq.Fabriq {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.fab
}

// RemoteHandler returns a remote.Handler that serves this extension's embedded
// facade over the fabriq remote protocol (ADR 0009). It is the grpc-free half of
// the server topology: a *grpc.Server is stood up over it by remotegrpc.NewServer
// in the remote/grpc module, keeping google.golang.org/grpc out of this module.
// Nil before Start (no facade yet), mirroring Fabriq().
func (e *Extension) RemoteHandler() *remote.Handler {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.fab == nil {
		return nil
	}
	return remote.NewHandler(e.fab, e.reg)
}

// Stores returns the opened adapters (nil before Start). The gateway extension
// reads Stores().Redis to build the live-query cluster transport.
func (e *Extension) Stores() *fabriq.Stores {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stores
}

// Config returns the resolved fabriq data-fabric config (datastore DSNs,
// catalog clusters, store addresses) after the Register-time overlay. The
// adminapi connection-info endpoints read it to surface REDACTED topology; it
// carries secrets, so callers MUST redact before serializing. Locked read: the
// overlay in Register may replace it before Start.
func (e *Extension) Config() fabriq.Config {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cfg.Fabriq
}

// ResolveGrove best-effort resolves a *grove.DB from the host app's DI
// container (honouring GroveDatabase), returning nil when none is available.
// It is the exported seam wrapping extensions (e.g. a consuming app's fabriqkg) use to
// borrow the same handle fabriq serves and migrates against.
func (e *Extension) ResolveGrove() *grove.DB { return e.resolveGrove() }

// resolveGrove best-effort resolves a *grove.DB from the host app's DI
// container, returning nil when no app/container is wired or none is
// registered. It mirrors how xraph/authsome discovers the shared grove.
func (e *Extension) resolveGrove() *grove.DB {
	app := e.App()
	if app == nil {
		return nil
	}
	return e.resolveGroveFrom(app.Container())
}

// resolveGroveFrom resolves a *grove.DB from the given container. When
// GroveDatabase is set it looks up that named handle; otherwise it resolves the
// default (unnamed) one. Resolution failures yield nil (best-effort).
func (e *Extension) resolveGroveFrom(c forge.Container) *grove.DB {
	if c == nil {
		return nil
	}
	if name := e.cfg.GroveDatabase; name != "" {
		if db, err := vessel.InjectNamed[*grove.DB](c, name); err == nil {
			return db
		}
		return nil
	}
	if db, err := vessel.Inject[*grove.DB](c); err == nil {
		return db
	}
	return nil
}
