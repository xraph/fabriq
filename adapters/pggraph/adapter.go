// Package pggraph is a lightweight Postgres-backed GraphQuerier and projection
// target sink. It stores tenant-scoped nodes and edges in self-provisioned
// tables (fabriq_graph_nodes / fabriq_graph_edges) and evaluates read-only
// openCypher queries through internal/cypher, giving smaller deployments a
// zero-extra-service graph projection that passes adapters/graphtest.
package pggraph

import (
	"context"
	"fmt"
	"strings"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/internal/cypher"
)

// Config configures the Postgres graph adapter. Provide either DSN or an
// existing borrowed *grove.DB via WithGroveDB.
type Config struct {
	DSN string
}

// TargetResolver maps a tenant onto its live graph name.
type TargetResolver func(ctx context.Context, tenantID string) (string, error)

// Option customizes a pggraph Adapter.
type Option func(*Adapter)

// WithLiveTargetResolver overrides live-graph resolution (default: tenant_{id}).
func WithLiveTargetResolver(fn TargetResolver) Option {
	return func(a *Adapter) {
		if fn != nil {
			a.liveTarget = fn
		}
	}
}

type store interface {
	applyMutations(ctx context.Context, target string, muts []projection.Mutation) error
	loadGraph(ctx context.Context, target string) (*cypher.Graph, error)
	dropTarget(ctx context.Context, target string) error
	ping(ctx context.Context) error
	close() error
}

// Adapter implements query.GraphQuerier and projection.TargetSink over Postgres.
type Adapter struct {
	reg        *registry.Registry
	rel        query.RelationalQuerier
	store      store
	liveTarget TargetResolver
}

var (
	_ query.GraphQuerier    = (*Adapter)(nil)
	_ projection.TargetSink = (*Adapter)(nil)
)

// Open connects to Postgres using cfg.DSN, ensures the graph projection tables
// exist, and returns an Adapter.
func Open(ctx context.Context, cfg Config, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) (*Adapter, error) {
	if cfg.DSN == "" {
		return nil, fmt.Errorf("fabriq: pggraph requires a Postgres DSN")
	}
	st, err := openPGStore(ctx, cfg.DSN)
	if err != nil {
		return nil, err
	}
	return newAdapter(st, reg, rel, opts...), nil
}

// OpenWithGrove wraps a borrowed *grove.DB backed by pgdriver, ensuring the
// graph projection tables exist. Close does not close the borrowed handle.
func OpenWithGrove(ctx context.Context, db *grove.DB, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) (*Adapter, error) {
	if db == nil {
		return nil, fmt.Errorf("fabriq: pggraph requires a non-nil grove.DB")
	}
	st, err := newPGStoreFromGrove(ctx, db)
	if err != nil {
		return nil, err
	}
	return newAdapter(st, reg, rel, opts...), nil
}

// NewWithMemoryStore builds an Adapter backed by an in-memory store for
// unit-level conformance testing without Docker.
func NewWithMemoryStore(reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	return newAdapter(newMemStore(), reg, rel, opts...)
}

func newAdapter(st store, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	a := &Adapter{
		reg:   reg,
		rel:   rel,
		store: st,
		liveTarget: func(_ context.Context, tenantID string) (string, error) {
			return registry.GraphName(tenantID), nil
		},
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Ping checks backing store reachability.
func (a *Adapter) Ping(ctx context.Context) error { return a.store.ping(ctx) }

// PingReadiness checks backing store reachability for readiness probes.
func (a *Adapter) PingReadiness(ctx context.Context) error { return a.store.ping(ctx) }

// Close releases resources owned by the adapter.
func (a *Adapter) Close() error { return a.store.close() }

// Query executes a read-only openCypher query over the tenant's live graph.
func (a *Adapter) Query(ctx context.Context, q string, params map[string]any, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	target, err := a.liveTarget(ctx, tid)
	if err != nil {
		return err
	}
	g, err := a.store.loadGraph(ctx, target)
	if err != nil {
		return err
	}
	params = scopeParams(ctx, params)
	cols, rows, err := cypher.Eval(g, q, params)
	if err != nil {
		return err
	}
	return query.ScanGraphRows(cols, rows, into)
}

// TraverseAndHydrate runs an id-returning traversal and hydrates rows in one
// batched relational query.
func (a *Adapter) TraverseAndHydrate(ctx context.Context, q string, params map[string]any, into any) error {
	if a.rel == nil {
		return fmt.Errorf("fabriq: TraverseAndHydrate needs a relational querier")
	}
	return query.TraverseAndHydrate(ctx, a.reg, a, a.rel, q, params, into)
}

// ApplyMutations persists engine-neutral mutations to target ("" = live graph).
func (a *Adapter) ApplyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	if target == "" {
		tid, err := tenant.Require(ctx)
		if err != nil {
			return err
		}
		live, err := a.liveTarget(ctx, tid)
		if err != nil {
			return err
		}
		target = live
	} else if err := validateTargetTenant(ctx, target); err != nil {
		return err
	}
	return a.store.applyMutations(ctx, target, muts)
}

// DropTarget deletes all nodes and edges for target.
func (a *Adapter) DropTarget(ctx context.Context, target string) error {
	if err := validateTargetTenant(ctx, target); err != nil {
		return err
	}
	return a.store.dropTarget(ctx, target)
}

func validateTargetTenant(ctx context.Context, target string) error {
	if !strings.HasPrefix(target, "tenant_") {
		return nil
	}
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	base := registry.GraphName(tid)
	if target == base {
		return nil
	}
	prefix := base + "_v"
	if strings.HasPrefix(target, prefix) && isAllDigits(target[len(prefix):]) {
		return nil
	}
	return fmt.Errorf("fabriq: target graph %q does not belong to tenant %q", target, tid)
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// AggregateVersions returns id -> version for one entity inside tenantID's live graph.
func (a *Adapter) AggregateVersions(ctx context.Context, tenantID string, ent *registry.Entity) (map[string]int64, error) {
	tctx, err := tenant.WithTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	target, err := a.liveTarget(tctx, tenantID)
	if err != nil {
		return nil, err
	}
	g, err := a.store.loadGraph(tctx, target)
	if err != nil {
		return nil, err
	}
	return cypher.AggregateVersions(g, a.reg, ent), nil
}

func scopeParams(ctx context.Context, params map[string]any) map[string]any {
	scope, ok := tenant.ScopeFromContext(ctx)
	if !ok {
		return params
	}
	merged := make(map[string]any, len(params)+1)
	for k, v := range params {
		merged[k] = v
	}
	merged["scope"] = scope
	return merged
}
