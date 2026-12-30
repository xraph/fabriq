// Package pggraph implements query.GraphQuerier and projection.TargetSink
// over Postgres. It supports two modes on a single Adapter:
//
//   - Store mode (Open, OpenWithGrove, NewWithMemoryStore): self-provisioned
//     RLS-enforced tables (fabriq_graph_nodes / fabriq_graph_edges /
//     fabriq_graph_tombstones) evaluated through internal/cypher, passing the
//     full adapters/graphtest conformance suite.
//   - Native-fallback DB mode (New): recursive CTE SQL over migration 0037's
//     fabriq_pg_graph_nodes and fabriq_pg_graph_edges tables without runtime
//     DDL, backing Config.Postgres.NativeFallback without FalkorDB.
package pggraph

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/xraph/grove"
	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/internal/cypher"
)

var (
	_ query.GraphQuerier    = (*Adapter)(nil)
	_ projection.Sink       = (*Adapter)(nil)
	_ projection.TargetSink = (*Adapter)(nil)
)

// Config configures the Postgres graph adapter in store mode.
type Config struct {
	DSN string
}

// TargetResolver maps a tenant ID to its live graph name.
type TargetResolver func(ctx context.Context, tenantID string) (string, error)

// Option customizes a pggraph Adapter.
type Option func(*Adapter)

// WithLiveTargetResolver overrides live-graph resolution (production wires a
// projection_state-backed resolver; default derives tenant_{id}).
func WithLiveTargetResolver(fn TargetResolver) Option {
	return func(a *Adapter) {
		if fn != nil {
			a.liveTarget = fn
		}
	}
}

type statement struct {
	sql  string
	args []any
}

type db interface {
	ExecInTenant(ctx context.Context, tenantID, scopeID string, stmts []statement) error
	QueryInTenant(ctx context.Context, tenantID, scopeID string, sql string, args []any, scan func(cols []string, rows [][]any) error) error
	Ping(ctx context.Context) error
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
	db         db
	liveTarget TargetResolver
}

// Open connects to Postgres using cfg.DSN, ensures the store-mode graph
// projection tables exist, and returns an Adapter.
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
// store-mode graph projection tables exist. Close does not close the borrowed
// handle.
func OpenWithGrove(ctx context.Context, gdb *grove.DB, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) (*Adapter, error) {
	if gdb == nil {
		return nil, fmt.Errorf("fabriq: pggraph requires a non-nil grove.DB")
	}
	st, err := newPGStoreFromGrove(ctx, gdb)
	if err != nil {
		return nil, err
	}
	return newAdapter(st, reg, rel, opts...), nil
}

// NewWithMemoryStore builds a store-mode Adapter backed by an in-memory store
// for unit-level conformance testing without Docker.
func NewWithMemoryStore(reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	return newAdapter(newMemStore(), reg, rel, opts...)
}

// New constructs a native-fallback Adapter over an open *pgdriver.PgDB using
// migration 0037's fabriq_pg_graph_nodes / fabriq_pg_graph_edges tables. It
// borrows the handle, so Close is a no-op.
func New(pg *pgdriver.PgDB, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	return newWithDB(&pgDB{pg: pg}, reg, rel, opts...)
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

func newWithDB(backend db, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	a := &Adapter{
		db:  backend,
		reg: reg,
		rel: rel,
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
func (a *Adapter) Ping(ctx context.Context) error {
	if a.store != nil {
		return a.store.ping(ctx)
	}
	return a.db.Ping(ctx)
}

// PingReadiness checks backing store reachability for readiness probes.
func (a *Adapter) PingReadiness(ctx context.Context) error { return a.Ping(ctx) }

// Close releases resources owned by the adapter.
func (a *Adapter) Close() error {
	if a.store != nil {
		return a.store.close()
	}
	return nil
}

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
	params = scopeParams(ctx, params)
	if a.store != nil {
		g, lerr := a.store.loadGraph(ctx, target)
		if lerr != nil {
			return lerr
		}
		cols, rows, eerr := cypher.Eval(g, q, params)
		if eerr != nil {
			return eerr
		}
		return query.ScanGraphRows(cols, rows, into)
	}
	sql, args, terr := translateCypher(tid, target, q, params)
	if terr != nil {
		return terr
	}
	return a.db.QueryInTenant(ctx, tid, tenant.ScopeOrEmpty(ctx), sql, args, func(cols []string, rows [][]any) error {
		return scanRows(cols, rows, into)
	})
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
	if a.store != nil {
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
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	if target == "" {
		target, err = a.liveTarget(ctx, tid)
		if err != nil {
			return err
		}
	}
	var stmts []statement
	for _, m := range muts {
		ms, merr := statementsFor(tid, target, m)
		if merr != nil {
			return merr
		}
		stmts = append(stmts, ms...)
	}
	return a.db.ExecInTenant(ctx, tid, "", stmts)
}

// DropTarget deletes all nodes and edges for target.
func (a *Adapter) DropTarget(ctx context.Context, target string) error {
	if a.store != nil {
		if err := validateTargetTenant(ctx, target); err != nil {
			return err
		}
		return a.store.dropTarget(ctx, target)
	}
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	if target == "" {
		return fmt.Errorf("fabriq: pggraph DropTarget requires a non-empty target")
	}
	return a.db.ExecInTenant(ctx, tid, "", []statement{
		{sql: `DELETE FROM fabriq_pg_graph_edges WHERE tenant_id = $1 AND graph = $2`, args: []any{tid, target}},
		{sql: `DELETE FROM fabriq_pg_graph_nodes WHERE tenant_id = $1 AND graph = $2`, args: []any{tid, target}},
	})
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
	if a.store != nil {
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
	if ent.Spec.GraphNode == "" {
		return nil, nil
	}
	if !validIdent(ent.Spec.GraphNode) {
		return nil, fmt.Errorf("fabriq: invalid graph label %q", ent.Spec.GraphNode)
	}
	tctx, err := tenant.WithTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	var rows []map[string]any
	q := fmt.Sprintf(`MATCH (n:%s) RETURN n.id AS id, n.version AS version`, ent.Spec.GraphNode)
	if err := a.Query(tctx, q, nil, &rows); err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		id, _ := r["id"].(string)
		if id == "" {
			continue
		}
		switch v := r["version"].(type) {
		case int64:
			out[id] = v
		case int32:
			out[id] = int64(v)
		case float64:
			out[id] = int64(v)
		case string:
			if n, perr := strconv.ParseInt(v, 10, 64); perr == nil {
				out[id] = n
			}
		}
	}
	return out, nil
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

func scanRows(cols []string, rows [][]any, into any) error {
	switch dest := into.(type) {
	case *[]string:
		if len(rows) > 0 && len(cols) != 1 {
			return fmt.Errorf("fabriq: scanning %d columns into *[]string; single-column traversals only", len(cols))
		}
		for _, row := range rows {
			if len(row) == 0 || row[0] == nil {
				continue
			}
			*dest = append(*dest, cellString(row[0]))
		}
		return nil
	case *[]map[string]any:
		for _, row := range rows {
			m := make(map[string]any, len(cols))
			for i, col := range cols {
				if i < len(row) {
					m[col] = row[i]
				}
			}
			*dest = append(*dest, m)
		}
		return nil
	default:
		return fmt.Errorf("fabriq: graph queries scan into *[]string or *[]map[string]any, got %T", into)
	}
}

func cellString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case []byte:
		return string(val)
	default:
		return fmt.Sprintf("%v", val)
	}
}

type pgDB struct {
	pg *pgdriver.PgDB
}

func (p *pgDB) ExecInTenant(ctx context.Context, tenantID, scopeID string, stmts []statement) error {
	tx, err := p.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err = tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenantID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `SELECT set_config('app.scope_id', $1, true)`, scopeID); err != nil {
		return err
	}
	for _, s := range stmts {
		if _, err = tx.Exec(ctx, s.sql, s.args...); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (p *pgDB) QueryInTenant(ctx context.Context, tenantID, scopeID, sql string, args []any, scan func(cols []string, rows [][]any) error) error {
	tx, err := p.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err = tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tenantID); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `SELECT set_config('app.scope_id', $1, true)`, scopeID); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()

	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if serr := rows.Scan(ptrs...); serr != nil {
			return serr
		}
		out = append(out, vals)
	}
	if rerr := rows.Err(); rerr != nil {
		return rerr
	}
	return scan(cols, out)
}

func (p *pgDB) Ping(ctx context.Context) error {
	var one int
	return p.pg.QueryRow(ctx, `SELECT 1`).Scan(&one)
}
