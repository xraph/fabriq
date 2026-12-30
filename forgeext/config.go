package forgeext

import (
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/xraph/forge"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/projection"
)

// Config is the fabriq forge extension's configuration: the data-fabric config
// plus worker knobs. Build it with options; the extension overlays values from
// the config manager under extensions.fabriq.* at Register (options win).
type Config struct {
	LifecycleHooks    []command.LifecycleHook
	Fabriq            fabriq.Config
	RunWorker         bool
	ReconcileInterval time.Duration
	// DocCompactInterval is how often the document-plane loop runs the
	// SnapshotEvery compaction sweep (the sweep scans and aggregates the
	// whole update-log table, so it is deliberately much slower than the
	// per-second materializer). Zero falls back to 30s at run time.
	DocCompactInterval time.Duration
	// BlobGCGrace protects freshly-created CAS entries and orphan bytes from
	// collection for this window. Zero falls back to 1h at run time.
	BlobGCGrace time.Duration
	// RollupInterval is how often the leader-elected rollup:insights
	// maintainer runs one pass over every materialized metric (phase 2b).
	// Unlike ReconcileInterval (opt-in, disabled at zero), this job defaults
	// ON once Insights is enabled and at least one metric declares a Rollup:
	// zero falls back to 1 minute at run time, so materialized rollups stay
	// current without extra configuration.
	RollupInterval time.Duration
	// Embedder enables the embedding worker: each write to an entity with an
	// EmbedSpec is embedded + vector-upserted asynchronously. Nil = disabled.
	Embedder agent.Embedder
	// Summarizer enables the distillation worker: each write to an entity with
	// a DistillSpec is summarized into its digest tree asynchronously (debounced,
	// per-tenant single-flight). Nil = distillation disabled.
	Summarizer agent.Summarizer
	// Guard is the optional PII/guardrail seam for distillation (nil = identity).
	Guard agent.Guard
	// DistillFailOpenGuard flips the guard from fail-closed (default) to fail-open.
	DistillFailOpenGuard bool
	// DistillRecipeVersion salts the digest ContentHash; bump to rebuild the tree.
	DistillRecipeVersion string
	// DistillDebounce is the per-tenant coalescing window for L0+rollup sweeps.
	DistillDebounce time.Duration
	// DistillMaxWait caps how long a continuously-written tenant's sweep can be
	// deferred by debounce resets. Zero falls back to 10×DistillDebounce.
	// A value smaller than DistillDebounce is clamped up to DistillDebounce.
	DistillMaxWait time.Duration
	// Clusterer overrides the default in-core multi-probe SimHash clusterer.
	Clusterer agent.Clusterer
	// GroveDatabase names the *grove.DB to borrow from the host DI container
	// when no Postgres DSN/shards are configured. Empty resolves the default
	// (unnamed) grove.DB. Mirrors xraph/authsome's GroveDatabase knob. Read
	// from extensions.fabriq.groveDatabase when unset programmatically.
	GroveDatabase string
	// RequireRLS makes Start refuse a Postgres role that bypasses row-level
	// security (a superuser or a BYPASSRLS role). In the shared-database modes
	// RLS is the only tenant fence, so a hosted server sets this unless an
	// operator opts out for local development. It has no effect in catalog
	// mode, where isolation is per database or schema.
	RequireRLS bool
}

// Option is a functional option for Config.
type Option func(*Config)

// WithConfig sets the underlying fabriq data-fabric configuration.
func WithConfig(c fabriq.Config) Option { return func(o *Config) { o.Fabriq = c } }

// WithGroveDatabase names the *grove.DB to borrow from the host DI container
// when no Postgres DSN/shards are configured (empty = the default unnamed
// grove.DB). Mirrors xraph/authsome's grove-database selection.
func WithGroveDatabase(name string) Option { return func(o *Config) { o.GroveDatabase = name } }

// WithRequireRLS makes Start refuse to serve when the Postgres role bypasses
// row-level security (a superuser or a BYPASSRLS role). Pass false to allow it,
// for local development against a superuser DSN.
func WithRequireRLS(on bool) Option { return func(o *Config) { o.RequireRLS = on } }

// WithWorker enables or disables the background reconcile worker.
func WithWorker(on bool) Option { return func(o *Config) { o.RunWorker = on } }

// WithReconcileInterval sets the interval at which the background worker
// reconciles projection state.
func WithReconcileInterval(d time.Duration) Option {
	return func(o *Config) { o.ReconcileInterval = d }
}

// WithDocCompactInterval sets how often the document-plane loop runs the
// SnapshotEvery compaction sweep (default 30s; integration tests use a
// fast interval).
func WithDocCompactInterval(d time.Duration) Option {
	return func(o *Config) { o.DocCompactInterval = d }
}

// WithBlobGCGrace sets the grace window before an unreferenced CAS entry or
// orphan byte becomes GC-eligible. Defaults to 1h when zero.
func WithBlobGCGrace(d time.Duration) Option {
	return func(o *Config) { o.BlobGCGrace = d }
}

// WithRollupInterval sets how often the rollup:insights maintainer runs a
// pass over every materialized metric. Zero falls back to 1 minute at run
// time (integration tests use a fast interval so the pass fires promptly).
func WithRollupInterval(d time.Duration) Option {
	return func(o *Config) { o.RollupInterval = d }
}

// WithEmbedder enables the embedding worker: each write to an entity with an
// EmbedSpec is embedded + vector-upserted asynchronously. Nil = disabled.
func WithEmbedder(e agent.Embedder) Option { return func(o *Config) { o.Embedder = e } }

// WithSummarizer enables the distillation worker: each write to an entity with
// a DistillSpec is summarized into its digest tree asynchronously. Nil = disabled.
func WithSummarizer(s agent.Summarizer) Option { return func(o *Config) { o.Summarizer = s } }

// WithGuard sets the optional PII/guardrail seam for distillation.
func WithGuard(g agent.Guard) Option { return func(o *Config) { o.Guard = g } }

// WithDistillFailOpenGuard flips the guard from fail-closed (default) to fail-open.
func WithDistillFailOpenGuard(v bool) Option { return func(o *Config) { o.DistillFailOpenGuard = v } }

// WithDistillRecipeVersion salts the digest ContentHash; bump to rebuild the tree.
func WithDistillRecipeVersion(v string) Option { return func(o *Config) { o.DistillRecipeVersion = v } }

// WithDistillDebounce sets the per-tenant coalescing window for L0+rollup sweeps.
func WithDistillDebounce(d time.Duration) Option { return func(o *Config) { o.DistillDebounce = d } }

// WithDistillMaxWait caps how long a continuously-written tenant's sweep can be
// deferred by debounce resets. Zero falls back to 10×DistillDebounce.
// A value smaller than DistillDebounce is clamped up to DistillDebounce.
func WithDistillMaxWait(d time.Duration) Option { return func(o *Config) { o.DistillMaxWait = d } }

// WithClusterer overrides the default multi-probe SimHash clusterer (e.g. a
// vector-based gmmclusterer). Nil = default.
func WithClusterer(c agent.Clusterer) Option { return func(o *Config) { o.Clusterer = c } }

// WithCustomAppliers appends consumer-supplied projection appliers to the
// fabriq config. They are unioned after the built-in declarative applier for
// their Target and MUST be pure (see projection.CustomApplier).
func WithCustomAppliers(a ...projection.CustomApplier) Option {
	return func(o *Config) { o.Fabriq.CustomAppliers = append(o.Fabriq.CustomAppliers, a...) }
}

// LoadConfig builds a fabriq.Config from a forge ConfigManager. prefix is ""
// for the top-level key contract (cmd/fabriq serve) or "extensions.fabriq."
// for the first-class host-app convention. Relocated and parameterized from
// cmd/fabriq's loadFabriqConfig; the elasticsearch.addrs GetStringSlice
// handling is preserved (confy does not split a comma env string into a Go
// slice).
//
// With prefix "" the store credentials are also read from the bare FABRIQ_*
// variables (see overlayStoreCredentialsFromEnv). A host app's
// extensions.fabriq.* config never picks those up.
func LoadConfig(cm forge.ConfigManager, prefix string) fabriq.Config {
	var cfg fabriq.Config
	if cm == nil {
		return cfg
	}
	bind := func(key string, target any) {
		if cm.IsSet(prefix + key) {
			_ = cm.Bind(prefix+key, target)
		}
	}
	bind("postgres", &cfg.Postgres)
	// shards is a struct list and shardPins a map — confy's Bind decodes those
	// only through struct fields, not into a bare slice/map target, so they
	// bind via a wrapper struct at the parent key (the same kind of special
	// case as elasticsearch.addrs below).
	if cm.IsSet(prefix+"shards") || cm.IsSet(prefix+"shardPins") {
		var wrap struct {
			Shards    []fabriq.ShardConfig `yaml:"shards"`
			ShardPins map[string]string    `yaml:"shardPins"`
		}
		_ = cm.Bind(strings.TrimSuffix(prefix, "."), &wrap)
		cfg.Shards = wrap.Shards
		cfg.ShardPins = wrap.ShardPins
	}
	bind("redis", &cfg.Redis)
	bind("graph", &cfg.Graph)
	bind("falkordb", &cfg.FalkorDB)
	bind("elasticsearch", &cfg.Elasticsearch)
	bind("opensearch", &cfg.OpenSearch)
	bind("projections", &cfg.Projections)
	bind("subscriptions", &cfg.Subscriptions)
	bind("storage", &cfg.Storage)
	bind("dynamic", &cfg.Dynamic)
	bind("analytics", &cfg.Analytics)
	if cm.IsSet(prefix + "elasticsearch.addrs") {
		cfg.Elasticsearch.Addrs = cm.GetStringSlice(prefix + "elasticsearch.addrs")
	}
	if cm.IsSet(prefix + "opensearch.addrs") {
		cfg.OpenSearch.Addrs = cm.GetStringSlice(prefix + "opensearch.addrs")
	}
	if prefix == "" {
		overlayStoreCredentialsFromEnv(&cfg, os.Getenv)
	}
	return cfg
}

// overlayStoreCredentialsFromEnv binds standalone credentials and trust
// settings whose environment keys need an explicit mapping. Nonempty values
// override config.yaml. The overlay preserves multiline PEM bytes.
func overlayStoreCredentialsFromEnv(cfg *fabriq.Config, getenv func(string) string) {
	set := func(target *string, key string) {
		if v := getenv(key); v != "" {
			*target = v
		}
	}
	set(&cfg.Analytics.DSN, "FABRIQ_ANALYTICS_DSN")
	set(&cfg.Analytics.HashSalt, "FABRIQ_ANALYTICS_HASH_SALT")
	if v := getenv("FABRIQ_POSTGRES_NATIVE_FALLBACK"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.Postgres.NativeFallback = b
		}
	}
	set(&cfg.Redis.Username, "FABRIQ_REDIS_USERNAME")
	set(&cfg.Redis.Password, "FABRIQ_REDIS_PASSWORD")
	set(&cfg.Redis.TLSMode, "FABRIQ_REDIS_TLS_MODE")
	set(&cfg.Redis.CACert, "FABRIQ_REDIS_CA_CERT")
	set(&cfg.Graph.Backend, "FABRIQ_GRAPH_BACKEND")
	set(&cfg.Graph.DSN, "FABRIQ_GRAPH_DSN")
	set(&cfg.FalkorDB.Username, "FABRIQ_FALKORDB_USERNAME")
	set(&cfg.FalkorDB.Password, "FABRIQ_FALKORDB_PASSWORD")
	set(&cfg.FalkorDB.TLSMode, "FABRIQ_FALKORDB_TLS_MODE")
	set(&cfg.FalkorDB.CACert, "FABRIQ_FALKORDB_CA_CERT")
	if v := getenv("FABRIQ_OPENSEARCH_ADDRS"); v != "" {
		cfg.OpenSearch.Addrs = nil
		for _, addr := range strings.Split(v, ",") {
			if addr = strings.TrimSpace(addr); addr != "" {
				cfg.OpenSearch.Addrs = append(cfg.OpenSearch.Addrs, addr)
			}
		}
	}
	set(&cfg.OpenSearch.Username, "FABRIQ_OPENSEARCH_USERNAME")
	set(&cfg.OpenSearch.Password, "FABRIQ_OPENSEARCH_PASSWORD")
	set(&cfg.OpenSearch.CAFile, "FABRIQ_OPENSEARCH_CA_FILE")
	set(&cfg.OpenSearch.CACert, "FABRIQ_OPENSEARCH_CA_CERT")
	set(&cfg.Elasticsearch.Username, "FABRIQ_ELASTICSEARCH_USERNAME")
	set(&cfg.Elasticsearch.Password, "FABRIQ_ELASTICSEARCH_PASSWORD")
	set(&cfg.Elasticsearch.CACert, "FABRIQ_ELASTICSEARCH_CA_CERT")
}

// WithLifecycleHooks installs transaction hooks on the command executor.
func WithLifecycleHooks(hooks ...command.LifecycleHook) Option {
	return func(c *Config) { c.LifecycleHooks = append(c.LifecycleHooks, hooks...) }
}
