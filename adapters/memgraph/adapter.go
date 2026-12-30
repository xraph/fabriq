// Package memgraph is an embedded, in-memory GraphQuerier and projection
// target sink backed by internal/cypher. It requires no external database and
// passes the full adapters/graphtest conformance suite on every `make test`.
package memgraph

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/internal/cypher"
)

// TargetResolver maps a tenant onto its live graph name.
type TargetResolver func(ctx context.Context, tenantID string) (string, error)

// Option customizes a memgraph Adapter.
type Option func(*Adapter)

// WithLiveTargetResolver overrides live-graph resolution (default: tenant_{id}).
func WithLiveTargetResolver(fn TargetResolver) Option {
	return func(a *Adapter) {
		if fn != nil {
			a.liveTarget = fn
		}
	}
}

// Adapter implements query.GraphQuerier and projection.TargetSink in memory.
type Adapter struct {
	mu         sync.RWMutex
	reg        *registry.Registry
	rel        query.RelationalQuerier
	liveTarget TargetResolver
	graphs     map[string]*cypher.Graph
}

var (
	_ query.GraphQuerier    = (*Adapter)(nil)
	_ projection.TargetSink = (*Adapter)(nil)
)

// New creates a new in-memory graph adapter.
func New(reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	a := &Adapter{
		reg:    reg,
		rel:    rel,
		graphs: map[string]*cypher.Graph{},
		liveTarget: func(_ context.Context, tenantID string) (string, error) {
			return registry.GraphName(tenantID), nil
		},
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Ping reports readiness (always nil for the in-memory adapter).
func (a *Adapter) Ping(context.Context) error { return nil }

// PingReadiness reports readiness (always nil for the in-memory adapter).
func (a *Adapter) PingReadiness(context.Context) error { return nil }

// Close releases resources (no-op for the in-memory adapter).
func (a *Adapter) Close() error { return nil }

// Query executes a read-only openCypher query against the tenant's live graph.
func (a *Adapter) Query(ctx context.Context, q string, params map[string]any, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	target, err := a.liveTarget(ctx, tid)
	if err != nil {
		return err
	}
	a.mu.RLock()
	g := a.graphs[target]
	var snap *cypher.Graph
	if g != nil {
		snap = g.Clone()
	} else {
		snap = cypher.NewGraph()
	}
	a.mu.RUnlock()

	params = scopeParams(ctx, params)
	cols, rows, err := cypher.Eval(snap, q, params)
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

// ApplyMutations applies engine-neutral mutations to target ("" = live graph).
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
	a.mu.Lock()
	defer a.mu.Unlock()
	g, ok := a.graphs[target]
	if !ok {
		g = cypher.NewGraph()
		a.graphs[target] = g
	}
	return cypher.ApplyMutations(g, muts)
}

// DropTarget deletes a target graph (no-op if absent).
func (a *Adapter) DropTarget(ctx context.Context, target string) error {
	if err := validateTargetTenant(ctx, target); err != nil {
		return err
	}
	a.mu.Lock()
	delete(a.graphs, target)
	a.mu.Unlock()
	return nil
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
	a.mu.RLock()
	defer a.mu.RUnlock()
	return cypher.AggregateVersions(a.graphs[target], a.reg, ent), nil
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
