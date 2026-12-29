// Package pgsearch implements query.SearchQuerier and projection.TargetSink
// over Postgres using tsvector (websearch_to_tsquery + ts_rank_cd) and JSONB
// filtering, backing Config.Postgres.NativeFallback without Elasticsearch or
// OpenSearch.
package pgsearch

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

const (
	defaultLimit     = 25
	defaultRegConfig = "english"
)

var (
	_ query.SearchQuerier   = (*Adapter)(nil)
	_ projection.Sink       = (*Adapter)(nil)
	_ projection.TargetSink = (*Adapter)(nil)
)

// ModelVersionResolver resolves a tenant's live search model version.
type ModelVersionResolver func(ctx context.Context, tenantID string) (int, error)

// Option configures an Adapter.
type Option func(*Adapter)

// WithModelVersionResolver overrides live model-version resolution (production
// wires a projection_state-backed resolver; default is version 1).
func WithModelVersionResolver(fn ModelVersionResolver) Option {
	return func(a *Adapter) {
		if fn != nil {
			a.modelVersion = fn
		}
	}
}

// WithTextSearchConfig sets the Postgres text search dictionary ("english" or
// "simple"). Unknown values fall back to "english".
func WithTextSearchConfig(cfg string) Option {
	return func(a *Adapter) {
		if cfg == "english" || cfg == "simple" {
			a.regConfig = cfg
		}
	}
}

type statement struct {
	sql  string
	args []any
}

type db interface {
	ExecInTenant(ctx context.Context, tenantID, scopeID string, stmts []statement) error
	QueryInTenant(ctx context.Context, tenantID, scopeID string, sql string, args []any, scan func(rows [][]any) error) error
	Ping(ctx context.Context) error
}

// Adapter implements query.SearchQuerier and projection.TargetSink over
// fabriq_pg_search_docs. It borrows the caller's *pgdriver.PgDB, so Close is a
// no-op.
type Adapter struct {
	db           db
	reg          *registry.Registry
	modelVersion ModelVersionResolver
	regConfig    string
}

// New constructs a pgsearch Adapter over an open *pgdriver.PgDB.
func New(pg *pgdriver.PgDB, reg *registry.Registry, opts ...Option) *Adapter {
	return newWithDB(&pgDB{pg: pg}, reg, opts...)
}

func newWithDB(backend db, reg *registry.Registry, opts ...Option) *Adapter {
	a := &Adapter{
		db:           backend,
		reg:          reg,
		regConfig:    defaultRegConfig,
		modelVersion: func(context.Context, string) (int, error) { return 1, nil },
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Search implements query.SearchQuerier using websearch_to_tsquery, ts_rank_cd,
// JSONB query.Where filtering, soft secondary-scope filtering, sorting, and
// pagination.
func (a *Adapter) Search(ctx context.Context, q query.SearchQuery, into any) error {
	tenantID, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	ent, ok := a.reg.Get(q.Entity)
	if !ok || ent.Spec.Search.Index == "" {
		return fmt.Errorf("fabriq: entity %q is not searchable", q.Entity)
	}
	dest, ok := into.(*[]map[string]any)
	if !ok {
		return fmt.Errorf("fabriq: Search scans into *[]map[string]any, got %T", into)
	}
	if verr := query.ValidateSearchQuery(q, ent.Spec.Search.Fields); verr != nil {
		return verr
	}
	version, err := a.modelVersion(ctx, tenantID)
	if err != nil {
		return err
	}
	if version < 1 {
		version = 1
	}

	targetIndex := registry.SearchIndexVersioned(tenantID, ent.Spec.Search.Index, version)
	sql, args, err := a.buildSearchSQL(ctx, tenantID, targetIndex, q)
	if err != nil {
		return err
	}

	scopeID := tenant.ScopeOrEmpty(ctx)
	return a.db.QueryInTenant(ctx, tenantID, scopeID, sql, args, func(rows [][]any) error {
		for _, row := range rows {
			if len(row) == 0 || row[0] == nil {
				continue
			}
			var raw string
			switch v := row[0].(type) {
			case string:
				raw = v
			case []byte:
				raw = string(v)
			default:
				return fmt.Errorf("fabriq: pgsearch unexpected doc column type %T", row[0])
			}
			var doc map[string]any
			if uerr := json.Unmarshal([]byte(raw), &doc); uerr != nil {
				return fmt.Errorf("fabriq: pgsearch decode doc: %w", uerr)
			}
			*dest = append(*dest, doc)
		}
		return nil
	})
}

func (a *Adapter) buildSearchSQL(ctx context.Context, tenantID, targetIndex string, q query.SearchQuery) (sqlText string, args []any, err error) {
	argN := 1
	next := func() string {
		p := fmt.Sprintf("$%d", argN)
		argN++
		return p
	}
	addArg := func(v any) string {
		p := next()
		args = append(args, v)
		return p
	}

	var sb strings.Builder
	var queryParam string
	if strings.TrimSpace(q.Query) != "" {
		cfgParam := addArg(a.regConfig)
		queryParam = addArg(q.Query)
		fmt.Fprintf(&sb,
			"SELECT doc::text, ts_rank_cd(search_vec, websearch_to_tsquery(%s::regconfig, %s)) AS rank FROM fabriq_pg_search_docs WHERE tenant_id = %s AND target_index = %s AND search_vec @@ websearch_to_tsquery(%s::regconfig, %s)",
			cfgParam, queryParam, addArg(tenantID), addArg(targetIndex), cfgParam, queryParam,
		)
	} else {
		fmt.Fprintf(&sb,
			"SELECT doc::text FROM fabriq_pg_search_docs WHERE tenant_id = %s AND target_index = %s",
			addArg(tenantID), addArg(targetIndex),
		)
	}

	if scope, ok := tenant.ScopeFromContext(ctx); ok {
		fmt.Fprintf(&sb, " AND (scope_id IS NULL OR scope_id = %s)", addArg(scope))
	}

	for _, c := range q.Filter {
		frag, fargs, ferr := condJSONBSQL(c, &argN)
		if ferr != nil {
			return "", nil, ferr
		}
		sb.WriteString(" AND ")
		sb.WriteString(frag)
		args = append(args, fargs...)
	}

	switch {
	case q.Sort != "":
		col, desc := query.SortField(q.Sort)
		dir := "ASC"
		if desc {
			dir = "DESC"
		}
		expr, eargs := sortExpr(col, &argN)
		fmt.Fprintf(&sb, " ORDER BY %s %s, doc_id ASC", expr, dir)
		args = append(args, eargs...)
	case queryParam != "":
		sb.WriteString(" ORDER BY rank DESC, doc_id ASC")
	default:
		sb.WriteString(" ORDER BY doc_id ASC")
	}

	limit := q.Limit
	if limit <= 0 {
		limit = defaultLimit
	}
	fmt.Fprintf(&sb, " LIMIT %s", addArg(limit))
	if q.Offset > 0 {
		fmt.Fprintf(&sb, " OFFSET %s", addArg(q.Offset))
	}
	return sb.String(), args, nil
}

// AggregateVersions returns doc_id -> version for one entity's live search
// projection, backing projection.Reconciler.
func (a *Adapter) AggregateVersions(ctx context.Context, tenantID string, ent *registry.Entity) (map[string]int64, error) {
	if ent.Spec.Search.Index == "" {
		return nil, nil
	}
	version, err := a.modelVersion(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if version < 1 {
		version = 1
	}
	targetIndex := registry.SearchIndexVersioned(tenantID, ent.Spec.Search.Index, version)
	out := map[string]int64{}
	err = a.db.QueryInTenant(ctx, tenantID, "",
		`SELECT doc_id, version FROM fabriq_pg_search_docs WHERE tenant_id = $1 AND target_index = $2`,
		[]any{tenantID, targetIndex},
		func(rows [][]any) error {
			for _, row := range rows {
				if len(row) < 2 {
					continue
				}
				id, _ := row[0].(string)
				if id == "" {
					continue
				}
				switch v := row[1].(type) {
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
			return nil
		},
	)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FlipAliases is a no-op for pgsearch because readers resolve target_index
// directly from projection_state.model_version.
func (a *Adapter) FlipAliases(_ context.Context, _ string, _, newVersion int) error {
	if newVersion < 1 {
		return fmt.Errorf("fabriq: pgsearch flip target version %d < 1", newVersion)
	}
	return nil
}

// DropTarget deletes indexed documents belonging to the given target index (or
// version tag such as "v1", expanded across each searchable entity in the
// registry without LIKE wildcard matching).
func (a *Adapter) DropTarget(ctx context.Context, target string) error {
	tenantID, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	if target == "" {
		return fmt.Errorf("fabriq: pgsearch DropTarget requires a non-empty target")
	}
	if strings.HasPrefix(target, "v") {
		version, verr := parseTargetVersion(target)
		if verr != nil || version < 1 {
			return fmt.Errorf("fabriq: invalid pgsearch target %q", target)
		}
		var stmts []statement
		if a.reg != nil {
			for _, ent := range a.reg.All() {
				if ent.Spec.Search.Index == "" {
					continue
				}
				idx := registry.SearchIndexVersioned(tenantID, ent.Spec.Search.Index, version)
				stmts = append(stmts, statement{
					sql:  `DELETE FROM fabriq_pg_search_docs WHERE tenant_id = $1 AND target_index = $2`,
					args: []any{tenantID, idx},
				})
			}
		}
		if len(stmts) == 0 {
			return nil
		}
		return a.db.ExecInTenant(ctx, tenantID, "", stmts)
	}
	stmt := statement{
		sql:  `DELETE FROM fabriq_pg_search_docs WHERE tenant_id = $1 AND target_index = $2`,
		args: []any{tenantID, target},
	}
	return a.db.ExecInTenant(ctx, tenantID, "", []statement{stmt})
}

// Ping verifies Postgres reachability.
func (a *Adapter) Ping(ctx context.Context) error { return a.db.Ping(ctx) }

// Close is a no-op because Adapter borrows its *pgdriver.PgDB handle.
func (a *Adapter) Close() error { return nil }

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

func (p *pgDB) QueryInTenant(ctx context.Context, tenantID, scopeID, sql string, args []any, scan func(rows [][]any) error) error {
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
	return scan(out)
}

func (p *pgDB) Ping(ctx context.Context) error {
	var one int
	return p.pg.QueryRow(ctx, `SELECT 1`).Scan(&one)
}
