// Package falkordb is fabriq's graph adapter. FalkorDB speaks RESP, so it
// rides go-redis (GRAPH.QUERY / GRAPH.RO_QUERY); the Cypher dialect lives
// exclusively in mutate.go and stays inside the openCypher common subset
// gated by adapters/graphtest — the engine-swap contract.
//
// Tenancy: reads resolve the tenant's LIVE graph through the injected
// resolver (fabriq.Open wires one over projection_state, so blue-green
// rebuilds flip readers atomically); projection writes receive an
// explicit target ("" = live). Graph names only ever come from
// core/registry derivations.
package falkordb

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/internal/enginetrust"
)

// Config locates the FalkorDB instance. TLSMode is empty, disable or
// verify-full. CACert supplies optional PEM trust roots for verify-full.
type Config struct {
	Addr     string
	Username string
	Password string
	TLSMode  string
	CACert   []byte
}

// TargetResolver maps a tenant onto its live graph name.
type TargetResolver func(ctx context.Context, tenantID string) (string, error)

// pipelineChunkSize caps how many GRAPH.QUERY statements are sent per Redis
// pipeline round-trip.
const pipelineChunkSize = 256

// Adapter implements query.GraphQuerier against FalkorDB.
type Adapter struct {
	client     *redis.Client
	reg        *registry.Registry
	rel        query.RelationalQuerier // hydration source for TraverseAndHydrate
	liveTarget TargetResolver

	indexMu  sync.Mutex
	indexed  map[string]struct{} // "target\x00label"
	indexGen map[string]uint64   // per-target generation bumped on DropTarget

	readinessMu     sync.RWMutex
	readinessCtx    context.Context
	cancelReadiness context.CancelFunc
}

var _ query.GraphQuerier = (*Adapter)(nil)

// Option customizes the adapter.
type Option func(*Adapter)

// WithLiveTargetResolver overrides live-graph resolution (production wires
// a projection_state-backed resolver; the default derives tenant_{id}).
func WithLiveTargetResolver(fn TargetResolver) Option {
	return func(a *Adapter) {
		if fn != nil {
			a.liveTarget = fn
		}
	}
}

// Open dials FalkorDB.
func Open(ctx context.Context, cfg Config, reg *registry.Registry, rel query.RelationalQuerier, opts ...Option) (*Adapter, error) {
	tlsConfig, err := enginetrust.FalkorTLS(cfg.Addr, cfg.TLSMode, cfg.CACert)
	if err != nil {
		return nil, err
	}
	redisOpts := &redis.Options{Addr: cfg.Addr, Username: cfg.Username, Password: cfg.Password, TLSConfig: tlsConfig}
	if tlsConfig != nil {
		const dialTimeout = 5 * time.Second
		redisOpts.DialTimeout = dialTimeout
		// Readiness also uses this dialer, so cancellation can interrupt the TLS handshake.
		redisOpts.Dialer = enginetrust.TLSDialer(tlsConfig, dialTimeout)
	}
	client := redis.NewClient(redisOpts)
	if pingErr := client.Ping(ctx).Err(); pingErr != nil {
		_ = client.Close()
		return nil, fmt.Errorf("fabriq: falkordb ping: %w", pingErr)
	}
	readinessCtx, cancelReadiness := context.WithCancel(context.Background())
	a := &Adapter{
		client:          client,
		reg:             reg,
		rel:             rel,
		indexed:         map[string]struct{}{},
		indexGen:        map[string]uint64{},
		readinessCtx:    readinessCtx,
		cancelReadiness: cancelReadiness,
		liveTarget: func(_ context.Context, tenantID string) (string, error) {
			return registry.GraphName(tenantID), nil
		},
	}
	for _, opt := range opts {
		opt(a)
	}
	return a, nil
}

// Ping reports FalkorDB reachability, bounded by ctx. It backs the adminapi
// connection-info health probe.
func (a *Adapter) Ping(ctx context.Context) error { return a.client.Ping(ctx).Err() }

// Close stops readiness probes and releases the client.
func (a *Adapter) Close() error {
	a.cancelReadiness()
	// The write lock waits for the canceled probes to close their sockets.
	a.readinessMu.Lock()
	defer a.readinessMu.Unlock()
	return a.client.Close()
}

// Query implements query.GraphQuerier: a read-only openCypher query
// against the tenant's live graph. into may be *[]string (single-column
// traversals) or *[]map[string]any (column-keyed rows).
//
// Scope-aware reads: FalkorDB has no RLS; scope is a node property. This
// adapter operates on raw caller-supplied Cypher, so it CANNOT auto-inject
// a scope predicate. Instead, when a scope is present on ctx, it is injected
// into params as "$scope" so callers can reference it directly in their
// Cypher: WHERE n.scope_id IS NULL OR n.scope_id = $scope. An unscoped
// context omits "scope" from params (absent key = see all within tenant).
// The graph consumer (kgkit) adds the predicate in its generated traversals.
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
	cols, rows, err := a.run(ctx, "GRAPH.RO_QUERY", graph, cypher, params)
	if err != nil {
		return err
	}
	return query.ScanGraphRows(cols, rows, into)
}

// scopeParams returns a copy of params with "scope" injected when the context
// carries a secondary scope. The caller's Cypher can then use $scope as a
// predicate: WHERE n.scope_id IS NULL OR n.scope_id = $scope. When the
// context is unscoped the original params map is returned unchanged.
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

// TraverseAndHydrate implements query.GraphQuerier: traversal returns ids,
// hydration is ONE batched relational query. Never N+1.
func (a *Adapter) TraverseAndHydrate(ctx context.Context, cypher string, params map[string]any, into any) error {
	if a.rel == nil {
		return fmt.Errorf("fabriq: TraverseAndHydrate needs a relational querier")
	}
	return query.TraverseAndHydrate(ctx, a.reg, a, a.rel, cypher, params, into)
}

// ApplyMutations implements the projection write path: engine-neutral
// mutations onto an explicit target graph ("" = the tenant's live graph,
// resolved from the event's tenant on ctx). Version gating in the dialect
// makes replays idempotent. Mutations are pipelined in chunks for throughput,
// and missing (target, label) indexes are created lazily once per target.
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
	if err := a.ensureIndexes(ctx, target, muts); err != nil {
		return err
	}

	type compiledStmt struct {
		fullQuery string
		mutType   string
	}
	queue := make([]compiledStmt, 0, min(len(muts), pipelineChunkSize))
	flush := func() error {
		if len(queue) == 0 {
			return nil
		}
		if len(queue) == 1 {
			if _, err := a.client.Do(ctx, "GRAPH.QUERY", target, queue[0].fullQuery).Result(); err != nil {
				return fmt.Errorf("fabriq: apply %s to %s: %w", queue[0].mutType, target, translateGraph("GRAPH.QUERY "+target, err))
			}
			queue = queue[:0]
			return nil
		}
		pipe := a.client.Pipeline()
		cmds := make([]*redis.Cmd, len(queue))
		for i, stmt := range queue {
			cmds[i] = pipe.Do(ctx, "GRAPH.QUERY", target, stmt.fullQuery)
		}
		_, _ = pipe.Exec(ctx)
		for i, cmd := range cmds {
			if err := cmd.Err(); err != nil {
				queue = queue[:0]
				return fmt.Errorf("fabriq: apply %s to %s: %w", queue[i].mutType, target, translateGraph("GRAPH.QUERY "+target, err))
			}
		}
		queue = queue[:0]
		return nil
	}

	for _, m := range muts {
		if nu, ok := m.(projection.NodeUpsert); ok && nu.ReplaceExtraLabels {
			if err := flush(); err != nil {
				return err
			}
			if err := a.applyReplaceExtraLabels(ctx, target, nu); err != nil {
				return fmt.Errorf("fabriq: replace labels for %s/%s: %w", nu.Label, nu.ID, err)
			}
			continue
		}
		cy, params, err := cypherFor(m)
		if err != nil {
			return err
		}
		prefix, err := cypherParams(params)
		if err != nil {
			return err
		}
		queue = append(queue, compiledStmt{fullQuery: prefix + cy, mutType: fmt.Sprintf("%T", m)})
		if len(queue) >= pipelineChunkSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}

const maxLabelCASRetries = 5

func (a *Adapter) applyReplaceExtraLabels(ctx context.Context, target string, nu projection.NodeUpsert) error {
	if !validIdent(nu.Label) {
		return fmt.Errorf("fabriq: invalid graph label %q", nu.Label)
	}
	keep := make(map[string]struct{}, 1+len(nu.ExtraLabels))
	keep[nu.Label] = struct{}{}
	for _, l := range nu.ExtraLabels {
		keep[l] = struct{}{}
	}
	readCy := fmt.Sprintf("MATCH (n:%s {id: $id}) RETURN labels(n) AS labels, coalesce(n.version, 0) AS ver", nu.Label)
	tombCy := fmt.Sprintf("OPTIONAL MATCH (t:%s {id: $tomb_id}) RETURN coalesce(t.version, 0) AS tomb_v", tombstoneLabel)
	tombID := nodeTombstoneID(nu.Label, nu.ID)

	for attempt := 0; attempt < maxLabelCASRetries; attempt++ {
		_, rows, err := a.run(ctx, "GRAPH.RO_QUERY", target, readCy, map[string]any{"id": nu.ID})
		if err != nil {
			return err
		}
		var (
			observedExists bool
			hasObservedVer bool
			observedVer    int64
			observedLabels []string
			stale          []string
		)
		if len(rows) > 0 && len(rows[0]) > 0 {
			observedExists = true
			for _, l := range decodeLabelList(rows[0][0]) {
				if !validIdent(l) {
					return fmt.Errorf("fabriq: node %s/%s has unsupported label %q", nu.Label, nu.ID, l)
				}
				observedLabels = append(observedLabels, l)
				if _, ok := keep[l]; !ok {
					stale = append(stale, l)
				}
			}
			if len(rows[0]) >= 2 {
				if ver, ok := parseInt64Cell(rows[0][1]); ok {
					hasObservedVer = true
					observedVer = ver
				}
			}
		}
		if observedExists && hasObservedVer && observedVer > nu.Version {
			return nil
		}

		cand := nu
		if len(stale) > 0 {
			cand.RemoveLabels = append(append([]string(nil), nu.RemoveLabels...), stale...)
		}

		// Legacy single-column mock fallback preserves compatibility when the
		// server response omits the version column.
		if observedExists && !hasObservedVer {
			cy, params, cerr := cypherFor(cand)
			if cerr != nil {
				return cerr
			}
			_, _, rerr := a.run(ctx, "GRAPH.QUERY", target, cy, params)
			return rerr
		}

		cy, params, cerr := cypherForReplaceLabelsCAS(cand, observedExists, observedVer, observedLabels)
		if cerr != nil {
			return cerr
		}
		wcols, wrows, werr := a.run(ctx, "GRAPH.QUERY", target, cy, params)
		if werr != nil {
			return werr
		}
		if len(wcols) == 0 || len(wrows) > 0 {
			return nil
		}
		// 0 rows returned: distinguish a tombstone-blocked no-op from a
		// concurrent label/version change that deserves a retry.
		_, trows, terr := a.run(ctx, "GRAPH.RO_QUERY", target, tombCy, map[string]any{"tomb_id": tombID})
		if terr != nil {
			return terr
		}
		if len(trows) > 0 && len(trows[0]) > 0 {
			if tombV, ok := parseInt64Cell(trows[0][0]); ok && tombV >= nu.Version {
				return nil
			}
		}
	}
	return fmt.Errorf("fabriq: label replacement CAS conflict for %s/%s after %d attempts", nu.Label, nu.ID, maxLabelCASRetries)
}

func parseInt64Cell(v any) (int64, bool) {
	switch n := v.(type) {
	case int64:
		return n, true
	case int:
		return int64(n), true
	case float64:
		return int64(n), true
	case string:
		var parsed int64
		if _, err := fmt.Sscanf(strings.TrimSpace(n), "%d", &parsed); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

func decodeLabelList(v any) []string {
	switch raw := v.(type) {
	case []string:
		return raw
	case []any:
		out := make([]string, 0, len(raw))
		for _, item := range raw {
			if s, ok := item.(string); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	case string:
		s := strings.TrimSpace(raw)
		s = strings.TrimPrefix(s, "[")
		s = strings.TrimSuffix(s, "]")
		s = strings.TrimSpace(s)
		if s == "" {
			return nil
		}
		return strings.FieldsFunc(s, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r'
		})
	default:
		return nil
	}
}

func (a *Adapter) ensureIndexes(ctx context.Context, target string, muts []projection.Mutation) error {
	labelSet := map[string]struct{}{
		tombstoneLabel: {},
	}
	if a.reg != nil {
		for _, ent := range a.reg.All() {
			if ent.Spec.GraphNode != "" && validIdent(ent.Spec.GraphNode) {
				labelSet[ent.Spec.GraphNode] = struct{}{}
			}
			if ent.Spec.GraphEdge != nil {
				if validIdent(ent.Spec.GraphEdge.SourceLabel) {
					labelSet[ent.Spec.GraphEdge.SourceLabel] = struct{}{}
				}
				if validIdent(ent.Spec.GraphEdge.TargetLabel) {
					labelSet[ent.Spec.GraphEdge.TargetLabel] = struct{}{}
				}
			}
		}
	}
	for _, m := range muts {
		switch mut := m.(type) {
		case projection.NodeUpsert:
			if validIdent(mut.Label) {
				labelSet[mut.Label] = struct{}{}
			}
		case projection.EdgeUpsert:
			if validIdent(mut.FromLabel) {
				labelSet[mut.FromLabel] = struct{}{}
			}
			if validIdent(mut.ToLabel) {
				labelSet[mut.ToLabel] = struct{}{}
			}
		case projection.RelUpsert:
			if validIdent(mut.FromLabel) {
				labelSet[mut.FromLabel] = struct{}{}
			}
			if validIdent(mut.ToLabel) {
				labelSet[mut.ToLabel] = struct{}{}
			}
		}
	}
	if len(labelSet) == 0 {
		return nil
	}

	a.indexMu.Lock()
	gen := a.indexGen[target]
	var missing []string
	for l := range labelSet {
		key := target + "\x00" + l
		if _, ok := a.indexed[key]; !ok {
			missing = append(missing, l)
		}
	}
	a.indexMu.Unlock()
	if len(missing) == 0 {
		return nil
	}

	pipe := a.client.Pipeline()
	type idxCmd struct {
		label string
		cmd   *redis.Cmd
	}
	cmds := make([]idxCmd, 0, len(missing)*2)
	for _, l := range missing {
		props := []string{"id", "scope_id"}
		if l == tombstoneLabel {
			props = []string{"id"}
		}
		for _, prop := range props {
			q := fmt.Sprintf("CREATE INDEX FOR (n:%s) ON (n.%s)", l, prop)
			cmds = append(cmds, idxCmd{label: l, cmd: pipe.Do(ctx, "GRAPH.QUERY", target, q)})
		}
	}
	_, _ = pipe.Exec(ctx)
	failed := map[string]struct{}{}
	var firstErr error
	for _, ic := range cmds {
		if err := ic.cmd.Err(); err != nil && !isAlreadyIndexedErr(err) {
			failed[ic.label] = struct{}{}
			if firstErr == nil {
				firstErr = translateGraph("CREATE INDEX "+target, err)
			}
		}
	}

	a.indexMu.Lock()
	if a.indexGen[target] == gen {
		for _, l := range missing {
			if _, bad := failed[l]; !bad {
				a.indexed[target+"\x00"+l] = struct{}{}
			}
		}
	}
	a.indexMu.Unlock()
	return firstErr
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

func isAlreadyIndexedErr(err error) bool {
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "already indexed") || strings.Contains(msg, "already exists")
}

// DropTarget removes a graph (rebuild old-target cleanup). Dropping a
// graph that never received a write is a no-op.
func (a *Adapter) DropTarget(ctx context.Context, target string) error {
	if err := validateTargetTenant(ctx, target); err != nil {
		return err
	}
	err := a.client.Do(ctx, "GRAPH.DELETE", target).Err()
	if err == nil || strings.Contains(err.Error(), "empty key") {
		a.indexMu.Lock()
		a.indexGen[target]++
		prefix := target + "\x00"
		for k := range a.indexed {
			if strings.HasPrefix(k, prefix) {
				delete(a.indexed, k)
			}
		}
		a.indexMu.Unlock()
		return nil
	}
	return translateGraph("GRAPH.DELETE "+target, err)
}

// run executes one GRAPH.* command and decodes header + rows.
func (a *Adapter) run(ctx context.Context, cmd, graph, cypher string, params map[string]any) (cols []string, rows [][]any, err error) {
	prefix, err := cypherParams(params)
	if err != nil {
		return nil, nil, err
	}
	res, err := a.client.Do(ctx, cmd, graph, prefix+cypher).Result()
	if err != nil {
		return nil, nil, translateGraph(cmd+" "+graph, err)
	}
	top, ok := res.([]any)
	if !ok || len(top) < 3 {
		// Write-only result sets ([stats]) have no rows.
		return nil, nil, nil
	}
	header, _ := top[0].([]any)
	cols = make([]string, 0, len(header))
	for _, h := range header {
		switch v := h.(type) {
		case string:
			cols = append(cols, v)
		case []any:
			// Compact-mode header entry: [type, name].
			if len(v) > 0 {
				if name, ok := v[len(v)-1].(string); ok {
					cols = append(cols, name)
				}
			}
		}
	}
	rawRows, _ := top[1].([]any)
	rows = make([][]any, 0, len(rawRows))
	for _, rr := range rawRows {
		cells, ok := rr.([]any)
		if !ok {
			continue
		}
		rows = append(rows, cells)
	}
	return cols, rows, nil
}
