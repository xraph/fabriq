package fabriq

import (
	"testing"

	"github.com/xraph/fabriq/adapters/pggraph"
	"github.com/xraph/fabriq/adapters/pgsearch"
	"github.com/xraph/fabriq/adapters/pgstream"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/domain"
)

func TestConfigValidate_NativeFallback(t *testing.T) {
	cfg := Config{
		Postgres: PostgresConfig{
			DSN:            "postgres://u:p@localhost:5432/fabriq?sslmode=disable",
			NativeFallback: true,
		},
		Projections: ProjectionsConfig{
			Graph:  true,
			Search: true,
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("valid NativeFallback config rejected: %v", err)
	}

	// Without NativeFallback, missing external stores must still fail.
	cfg.Postgres.NativeFallback = false
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected Validate to fail without NativeFallback when external stores are unset")
	}

	// NativeFallback with multi-shard must be rejected.
	multiShard := Config{
		Shards: []ShardConfig{
			{ID: "s1", DSN: "postgres://u:p@localhost:5432/s1?sslmode=disable"},
			{ID: "s2", DSN: "postgres://u:p@localhost:5432/s2?sslmode=disable"},
		},
		Postgres:    PostgresConfig{NativeFallback: true},
		Projections: ProjectionsConfig{Graph: true, Search: true},
	}
	if err := multiShard.Validate(); err == nil {
		t.Fatal("expected Validate to reject NativeFallback with multiple shards")
	}

	// NativeFallback with catalog mode must be rejected.
	catalogCfg := Config{
		Catalog: CatalogConfig{
			DSN:         "postgres://u:p@localhost:5432/cat?sslmode=disable",
			ClusterDSNs: map[string]string{"c1": "postgres://u:p@localhost:5432/c1?sslmode=disable"},
		},
		Postgres:    PostgresConfig{NativeFallback: true},
		Projections: ProjectionsConfig{Graph: true, Search: true},
	}
	if err := catalogCfg.Validate(); err == nil {
		t.Fatal("expected Validate to reject NativeFallback with catalog mode")
	}
}

func TestStores_NativeAccessors_NoTypedNil(t *testing.T) {
	var s Stores
	if s.EventPublisher() != nil {
		t.Fatal("EventPublisher must be nil when unconfigured")
	}
	if s.EventSource() != nil {
		t.Fatal("EventSource must be nil when unconfigured")
	}
	if s.StreamConfigured() {
		t.Fatal("StreamConfigured must be false when unconfigured")
	}
	if s.GraphConfigured() {
		t.Fatal("GraphConfigured must be false when unconfigured")
	}
	if s.SearchConfigured() {
		t.Fatal("SearchConfigured must be false when unconfigured")
	}
}

func TestWireNativeFallback_SelectiveAndEngineAssembly(t *testing.T) {
	reg := registry.New()
	if err := domain.RegisterAll(reg); err != nil {
		t.Fatalf("RegisterAll: %v", err)
	}

	// Case 1: all external stores unset -> wires pgstream, pggraph, pgsearch.
	s := &Stores{}
	ports := &Ports{}
	cfg := Config{Postgres: PostgresConfig{DSN: "postgres://local/db", NativeFallback: true}}
	opts := wireNativeFallback(cfg, reg, s, ports)

	if s.PGStream == nil || !s.StreamConfigured() || s.EventPublisher() == nil || s.EventSource() == nil {
		t.Fatal("expected pgstream to be wired when Redis is unset")
	}
	if len(opts) == 0 {
		t.Fatal("expected withTailer option to be returned when pgstream is wired")
	}
	if s.PGGraph == nil || !s.GraphConfigured() || ports.Graph == nil {
		t.Fatal("expected pggraph to be wired when FalkorDB is unset")
	}
	if s.PGSearch == nil || !s.SearchConfigured() || ports.Search == nil {
		t.Fatal("expected pgsearch to be wired when Elasticsearch/OpenSearch are unset")
	}

	// Engine/rebuilder/reconciler constructors must accept Postgres-native stores
	// once a primary Postgres handle marker is present.
	// Here we verify the exact nil-guard error does NOT mention redis/falkordb/search.
	if _, err := s.GraphEngine(reg, nil); err == nil {
		t.Fatal("expected error without Postgres/router")
	} else if want := "postgres (or a tenant catalog)"; !containsSub(err.Error(), want) {
		t.Fatalf("GraphEngine err = %q, want it to accept native stream+graph and only miss %q", err, want)
	}
	if _, err := s.SearchEngine(reg, nil); err == nil {
		t.Fatal("expected error without Postgres/router")
	} else if want := "postgres (or a tenant catalog)"; !containsSub(err.Error(), want) {
		t.Fatalf("SearchEngine err = %q, want it to accept native stream+search and only miss %q", err, want)
	}
	if _, err := s.AnalyticsConsumer(reg, nil); err == nil {
		t.Fatal("expected error without Analytics sink")
	} else if want := "analytics sink"; !containsSub(err.Error(), want) {
		t.Fatalf("AnalyticsConsumer err = %q, want it to accept native stream and only miss %q", err, want)
	}

	// Case 2: disabled NativeFallback -> wires nothing.
	sOff := &Stores{}
	portsOff := &Ports{}
	optsOff := wireNativeFallback(Config{Postgres: PostgresConfig{DSN: "postgres://local/db"}}, reg, sOff, portsOff)
	if len(optsOff) != 0 || sOff.PGStream != nil || sOff.PGGraph != nil || sOff.PGSearch != nil {
		t.Fatal("NativeFallback=false must not wire native adapters")
	}

	// Case 3: external search already populated -> PGSearch must not overwrite it.
	existingSearch := pgsearch.New(nil, reg)
	existingGraph := pggraph.New(nil, reg, nil)
	existingStream := pgstream.New(nil)
	sKeep := &Stores{stream: existingStream, graph: existingGraph, search: existingSearch}
	portsKeep := &Ports{Graph: existingGraph, Search: existingSearch}
	optsKeep := wireNativeFallback(Config{
		Postgres:      PostgresConfig{DSN: "postgres://local/db", NativeFallback: true},
		Redis:         RedisConfig{Addr: "localhost:6379"},
		FalkorDB:      FalkorDBConfig{Addr: "localhost:6380"},
		Elasticsearch: ElasticsearchConfig{Addrs: []string{"http://localhost:9200"}},
	}, reg, sKeep, portsKeep)
	if len(optsKeep) != 0 || sKeep.PGStream != nil || sKeep.PGGraph != nil || sKeep.PGSearch != nil {
		t.Fatal("external store addresses must prevent native fallback from overwriting them")
	}
}

func TestGuardedTablesCoversWorkerNoRLSTables(t *testing.T) {
	cfg := Config{}
	got := make(map[string]bool)
	for _, tbl := range cfg.guardedTables() {
		got[tbl] = true
	}
	for _, want := range []string{
		"tag_readings",
		"fabriq_pg_streams",
		"fabriq_pg_consumer_offsets",
		"fabriq_reactor_receipts",
		"fabriq_reactor_dlq",
	} {
		if !got[want] {
			t.Errorf("guardedTables() missing %q (got %v)", want, cfg.guardedTables())
		}
	}
}

func containsSub(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || indexSub(s, sub) >= 0)
}

func indexSub(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
