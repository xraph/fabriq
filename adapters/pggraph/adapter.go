// Package pggraph implements query.GraphQuerier and projection.TargetSink
// over Postgres tables (fabriq_pg_graph_nodes and fabriq_pg_graph_edges) using
// recursive CTE traversals for the openCypher common subset, backing
// Config.Postgres.NativeFallback without FalkorDB.
package pggraph

import (
	"context"
	"fmt"
	"strconv"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

var (
	_ query.GraphQuerier    = (*Adapter)(nil)
	_ projection.Sink       = (*Adapter)(nil)
	_ projection.TargetSink = (*Adapter)(nil)
)

// TargetResolver maps a tenant ID to its live graph name.
type TargetResolver func(ctx context.Context, tenantID string) (string, error)

// Option configures an Adapter.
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

// Adapter implements query.GraphQuerier and projection.TargetSink over
// Postgres. It borrows the caller's *pgdriver.PgDB, so Close is a no-op.
type Adapter struct {
	db         db
	reg        *registry.Registry
	rel        query.RelationalQuerier
	liveTarget TargetResolver
}

// New constructs a pggraph Adapter over an open *pgdriver.PgDB.
func New(pg *pgdriver.PgDB, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) *Adapter {
	return newWithDB(&pgDB{pg: pg}, reg, rel, opts...)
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

// Query implements query.GraphQuerier for the openCypher common subset. into
// may be *[]string (single-column traversals) or *[]map[string]any.
func (a *Adapter) Query(ctx context.Context, cypher string, params map[string]any, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	graph, err := a.liveTarget(ctx, tid)
	if err != nil {
		return err
	}
	params = scopeParams(ctx, params)
	sql, args, err := translateCypher(tid, graph, cypher, params)
	if err != nil {
		return err
	}
	return a.db.QueryInTenant(ctx, tid, tenant.ScopeOrEmpty(ctx), sql, args, func(cols []string, rows [][]any) error {
		return scanRows(cols, rows, into)
	})
}

// TraverseAndHydrate implements query.GraphQuerier by delegating to
// query.TraverseAndHydrate so hydration runs in one batched GetMany query.
func (a *Adapter) TraverseAndHydrate(ctx context.Context, cypher string, params map[string]any, into any) error {
	if a.rel == nil {
		return fmt.Errorf("fabriq: TraverseAndHydrate needs a relational querier")
	}
	return query.TraverseAndHydrate(ctx, a.reg, a, a.rel, cypher, params, into)
}

// ApplyMutations implements projection.Sink for all six graph mutations.
func (a *Adapter) ApplyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	if len(muts) == 0 {
		return nil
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

// DropTarget deletes all nodes and edges belonging to target.
func (a *Adapter) DropTarget(ctx context.Context, target string) error {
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

// AggregateVersions returns node_id -> version for one entity's nodes in the
// tenant's live graph, backing projection.Reconciler.
func (a *Adapter) AggregateVersions(ctx context.Context, tenantID string, ent *registry.Entity) (map[string]int64, error) {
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
	cypher := fmt.Sprintf(`MATCH (n:%s) RETURN n.id AS id, n.version AS version`, ent.Spec.GraphNode)
	if err := a.Query(tctx, cypher, nil, &rows); err != nil {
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

// Ping verifies Postgres reachability.
func (a *Adapter) Ping(ctx context.Context) error { return a.db.Ping(ctx) }

// PingReadiness mirrors falkordb.Adapter.PingReadiness for readiness probes.
func (a *Adapter) PingReadiness(ctx context.Context) error { return a.Ping(ctx) }

// Close is a no-op because Adapter borrows its *pgdriver.PgDB handle.
func (a *Adapter) Close() error { return nil }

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
