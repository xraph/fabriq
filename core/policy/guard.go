package policy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"

	"github.com/xraph/fabriq/core/blob"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/document"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/livequery"
	"github.com/xraph/fabriq/core/livequery/match"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

const (
	overfetchMultiplier = 4
	overfetchCap        = 1000
)

// LiveQuerier is the optional maintained-result-set surface exposed by
// *fabriq.Fabriq. When the Fabric passed to Wrap implements LiveQuerier,
// the wrapped Fabric preserves it and enforces RowPolicy via
// ConstrainLiveQuery before delegating.
type LiveQuerier interface {
	LiveQuery(ctx context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error)
}

// Wrap decorates f so every Exec, ExecBatch, Relational, Search, Vector, Graph,
// and Subscribe call (and transitively agent.Toolkit.Recall) enforces pol.
// When f also implements LiveQuerier, the returned Fabric preserves LiveQuerier
// and pushes pol down via ConstrainLiveQuery. A nil pol fails closed on every
// guarded operation.
//
// Timeseries, Spatial, Document, Blob, Analytics, and WaitForProjection are
// delegated directly to f.
func Wrap(f query.Fabric, reg *registry.Registry, pol RowPolicy) query.Fabric {
	if f == nil {
		return nil
	}
	p := normalizePolicy(pol)
	rel := &guardedRelational{base: f.Relational(), reg: reg, pol: p}
	gf := &guardedFabric{
		base:   f,
		reg:    reg,
		pol:    p,
		rel:    rel,
		search: &guardedSearch{base: f.Search(), rel: f.Relational(), reg: reg, pol: p},
		vector: &guardedVector{base: f.Vector(), rel: f.Relational(), reg: reg, pol: p},
		graph:  &guardedGraph{base: f.Graph(), rel: f.Relational(), guardedRel: rel, reg: reg, pol: p},
	}
	if lq, ok := f.(LiveQuerier); ok {
		return &guardedLiveFabric{guardedFabric: gf, live: lq}
	}
	return gf
}

type guardedLiveFabric struct {
	*guardedFabric
	live LiveQuerier
}

func (f *guardedLiveFabric) LiveQuery(ctx context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error) {
	constrained, err := ConstrainLiveQuery(ctx, f.pol, q)
	if err != nil {
		return livequery.Snapshot{}, nil, nil, err
	}
	return f.live.LiveQuery(ctx, constrained)
}

// ConstrainLiveQuery checks pol for q.Entity and returns a copy of q with the
// policy's EffectiveFilter appended to q.Where without mutating q.Where.
func ConstrainLiveQuery(ctx context.Context, pol RowPolicy, q livequery.LiveQuery) (livequery.LiveQuery, error) {
	dec, err := checkRead(ctx, normalizePolicy(pol), q.Entity)
	if err != nil {
		return livequery.LiveQuery{}, err
	}
	if dec.AllowAll {
		return q, nil
	}
	q.Where = appendWhere(q.Where, dec.EffectiveFilter())
	return q, nil
}

// LiveQueryAuthz adapts pol to livequery.AuthzFunc, rejecting denied entities
// and policy errors before a live snapshot executes. Callers enforcing row-level
// predicates should also rewrite the query via ConstrainLiveQuery.
func LiveQueryAuthz(pol RowPolicy) livequery.AuthzFunc {
	p := normalizePolicy(pol)
	return func(ctx context.Context, q livequery.LiveQuery) error {
		_, err := checkRead(ctx, p, q.Entity)
		return err
	}
}

type guardedFabric struct {
	base   query.Fabric
	reg    *registry.Registry
	pol    RowPolicy
	rel    *guardedRelational
	search *guardedSearch
	vector *guardedVector
	graph  *guardedGraph
}

func (f *guardedFabric) Exec(ctx context.Context, cmd command.Command) (command.Result, error) {
	if err := f.authorizeWriteCmd(ctx, cmd); err != nil {
		return command.Result{}, err
	}
	return f.base.Exec(ctx, cmd)
}

func (f *guardedFabric) ExecBatch(ctx context.Context, cmds []command.Command) ([]command.Result, error) {
	for _, cmd := range cmds {
		if err := f.authorizeWriteCmd(ctx, cmd); err != nil {
			return nil, err
		}
	}
	return f.base.ExecBatch(ctx, cmds)
}

func (f *guardedFabric) authorizeWriteCmd(ctx context.Context, cmd command.Command) error {
	if err := f.pol.AuthorizeWrite(ctx, cmd); err != nil {
		return err
	}
	switch cmd.Op {
	case command.OpUpdate, command.OpPatch, command.OpDelete, command.OpUpsert:
	default:
		return nil
	}
	if cmd.AggID == "" || cmd.Entity == "" || cmd.Entity == EntityWildcard || f.base.Relational() == nil || f.reg == nil {
		return nil
	}
	exists, rerr := rowExists(tenant.WithoutScope(ctx), f.base.Relational(), f.reg, cmd.Entity, cmd.AggID)
	if rerr != nil {
		return rerr
	}
	if !exists {
		return nil
	}
	dec, derr := f.pol.AuthorizeRead(ctx, cmd.Entity)
	if derr != nil {
		return derr
	}
	if dec.IsDeny() {
		return permissionDenied(cmd.Entity, cmd.AggID, "write target outside authorized row visibility")
	}
	if dec.AllowAll {
		return nil
	}
	allowed, ferr := filterAuthorizedIDs(ctx, f.base.Relational(), f.reg, cmd.Entity, []string{cmd.AggID}, dec)
	if ferr != nil {
		return ferr
	}
	if !allowed[cmd.AggID] {
		return permissionDenied(cmd.Entity, cmd.AggID, "write target outside authorized row visibility")
	}
	return nil
}

func rowExists(ctx context.Context, rel query.RelationalQuerier, reg *registry.Registry, entity, id string) (bool, error) {
	ent, ok := reg.Get(entity)
	if !ok {
		return false, nil
	}
	if ent.Binding.IsDynamic() {
		var rows []map[string]any
		if gerr := rel.GetMany(ctx, entity, []string{id}, &rows); gerr != nil {
			return false, gerr
		}
		return len(rows) > 0, nil
	}
	model := ent.Binding.NewModel()
	gerr := rel.Get(ctx, entity, id, model)
	if errors.Is(gerr, fabriqerr.ErrNotFound) {
		return false, nil
	}
	if gerr != nil {
		return false, gerr
	}
	return true, nil
}

func (f *guardedFabric) Relational() query.RelationalQuerier { return f.rel }
func (f *guardedFabric) Graph() query.GraphQuerier           { return f.graph }
func (f *guardedFabric) Search() query.SearchQuerier         { return f.search }
func (f *guardedFabric) Timeseries() query.TSQuerier         { return f.base.Timeseries() }
func (f *guardedFabric) Vector() query.VectorQuerier         { return f.vector }
func (f *guardedFabric) Spatial() query.SpatialQuerier       { return f.base.Spatial() }
func (f *guardedFabric) Document() document.Store            { return f.base.Document() }
func (f *guardedFabric) Blob() blob.Store                    { return f.base.Blob() }
func (f *guardedFabric) Analytics() query.AnalyticsQuerier   { return f.base.Analytics() }

func (f *guardedFabric) WaitForProjection(ctx context.Context, projectionName, aggregate, aggID string, version int64) error {
	return f.base.WaitForProjection(ctx, projectionName, aggregate, aggID, version)
}

type liveQuerier interface {
	LiveQuery(ctx context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error)
}

// LiveQuery delegates to the wrapped fabric's LiveQuery method when present,
// enforcing pol via ConstrainLiveQuery before execution.
func (f *guardedFabric) LiveQuery(ctx context.Context, q livequery.LiveQuery) (livequery.Snapshot, <-chan livequery.LiveDelta, *livequery.Handle, error) {
	lq, ok := f.base.(liveQuerier)
	if !ok {
		return livequery.Snapshot{}, nil, nil, fmt.Errorf("fabriq: live queries not configured on wrapped fabric: %w", fabriqerr.ErrStoreNotConfigured)
	}
	constrained, err := ConstrainLiveQuery(ctx, f.pol, q)
	if err != nil {
		return livequery.Snapshot{}, nil, nil, err
	}
	return lq.LiveQuery(ctx, constrained)
}

func (f *guardedFabric) Subscribe(ctx context.Context, scope query.SubscribeScope) (<-chan query.Delta, error) {
	dec, err := checkRead(ctx, f.pol, scope.Entity)
	if err != nil {
		return nil, err
	}
	if dec.AllowAll {
		return f.base.Subscribe(ctx, scope)
	}
	if scope.Scope == registry.ByID.Name && scope.ID != "" {
		allowed, aerr := filterAuthorizedIDs(ctx, f.base.Relational(), f.reg, scope.Entity, []string{scope.ID}, dec)
		if aerr != nil {
			return nil, aerr
		}
		if !allowed[scope.ID] {
			return nil, permissionDenied(scope.Entity, scope.ID, "subscription denied")
		}
	}
	var pred match.Predicate
	if len(dec.Filter) > 0 {
		var cerr error
		pred, cerr = match.Compile(dec.Filter)
		if cerr != nil {
			return nil, cerr
		}
	}
	inCh, err := f.base.Subscribe(ctx, scope)
	if err != nil {
		return nil, err
	}
	allowedSet := stringSet(dec.AllowedIDs)
	outCh := make(chan query.Delta)
	go func() {
		defer close(outCh)
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-inCh:
				if !ok {
					return
				}
				if len(allowedSet) > 0 && !allowedSet[d.AggID] {
					continue
				}
				if len(dec.Filter) > 0 && !deltaMatches(pred, d) {
					continue
				}
				select {
				case outCh <- d:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return outCh, nil
}

func deltaMatches(pred match.Predicate, d query.Delta) bool {
	if len(d.Payload) == 0 {
		// Fail closed: deletions or empty payloads carry no attributes to verify.
		return false
	}
	var vals map[string]any
	if err := json.Unmarshal(d.Payload, &vals); err != nil || vals == nil {
		return false
	}
	return pred.Eval(vals)
}

// --- Relational ---

type guardedRelational struct {
	base query.RelationalQuerier
	reg  *registry.Registry
	pol  RowPolicy
}

func (r *guardedRelational) Get(ctx context.Context, entity, id string, into any) error {
	dec, err := checkRead(ctx, r.pol, entity)
	if err != nil {
		return err
	}
	if dec.AllowAll {
		return r.base.Get(ctx, entity, id, into)
	}
	if len(dec.AllowedIDs) > 0 && !containsString(dec.AllowedIDs, id) {
		return &fabriqerr.NotFoundError{Entity: entity, ID: id}
	}
	if len(dec.Filter) == 0 {
		return r.base.Get(ctx, entity, id, into)
	}
	rv := reflect.ValueOf(into)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("fabriq: Get target must be a non-nil pointer, got %T", into)
	}
	slicePtr := reflect.New(reflect.SliceOf(rv.Elem().Type()))
	where := appendWhere(dec.Filter, query.Where{query.Eq(registry.ColumnID, id)})
	if lerr := r.base.List(ctx, entity, query.ListQuery{Where: where, Limit: 1}, slicePtr.Interface()); lerr != nil {
		return lerr
	}
	slice := slicePtr.Elem()
	if slice.Len() == 0 {
		return &fabriqerr.NotFoundError{Entity: entity, ID: id}
	}
	rv.Elem().Set(slice.Index(0))
	return nil
}

func (r *guardedRelational) GetMany(ctx context.Context, entity string, ids []string, into any) error {
	dec, err := checkRead(ctx, r.pol, entity)
	if err != nil {
		return err
	}
	if dec.AllowAll {
		return r.base.GetMany(ctx, entity, ids, into)
	}
	filteredIDs := intersectIDs(ids, dec.AllowedIDs)
	if len(filteredIDs) == 0 {
		return nil
	}
	if len(dec.Filter) == 0 {
		return r.base.GetMany(ctx, entity, filteredIDs, into)
	}
	rv := reflect.ValueOf(into)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Slice {
		return fmt.Errorf("fabriq: GetMany target must be a pointer to slice, got %T", into)
	}
	tmpPtr := reflect.New(rv.Elem().Type())
	where := appendWhere(dec.Filter, query.Where{query.In(registry.ColumnID, filteredIDs)})
	if lerr := r.base.List(ctx, entity, query.ListQuery{Where: where, Limit: len(filteredIDs)}, tmpPtr.Interface()); lerr != nil {
		return lerr
	}
	reordered, oerr := reorderByIDs(r.reg, entity, tmpPtr.Elem(), filteredIDs)
	if oerr != nil {
		return oerr
	}
	rv.Elem().Set(reflect.AppendSlice(rv.Elem(), reordered))
	return nil
}

func (r *guardedRelational) List(ctx context.Context, entity string, q query.ListQuery, into any) error {
	dec, err := checkRead(ctx, r.pol, entity)
	if err != nil {
		return err
	}
	if !dec.AllowAll {
		q.Where = appendWhere(q.Where, dec.EffectiveFilter())
	}
	return r.base.List(ctx, entity, q, into)
}

func (r *guardedRelational) Query(ctx context.Context, into any, sql string, args ...any) error {
	if err := requireWildcardRead(ctx, r.pol, "raw SQL query requires unrestricted read access"); err != nil {
		return err
	}
	return r.base.Query(ctx, into, sql, args...)
}

// --- Search ---

type guardedSearch struct {
	base query.SearchQuerier
	rel  query.RelationalQuerier
	reg  *registry.Registry
	pol  RowPolicy
}

func (s *guardedSearch) Search(ctx context.Context, q query.SearchQuery, into any) error {
	dec, err := checkRead(ctx, s.pol, q.Entity)
	if err != nil {
		return err
	}
	if dec.AllowAll {
		return s.base.Search(ctx, q, into)
	}

	eff := dec.EffectiveFilter()
	pushable, postFilter := splitSearchFilter(s.reg, q.Entity, eff)
	q.Filter = appendWhere(q.Filter, pushable)
	if len(postFilter) == 0 {
		return s.base.Search(ctx, q, into)
	}

	dest, ok := into.(*[]map[string]any)
	if !ok {
		return permissionDenied(q.Entity, "", "post-filtered search requires *[]map[string]any target")
	}
	origOffset, origLimit := q.Offset, q.Limit
	if origLimit > 0 {
		q.Offset = 0
		q.Limit = overfetchLimit(origOffset + origLimit)
	}
	var raw []map[string]any
	if serr := s.base.Search(ctx, q, &raw); serr != nil {
		return serr
	}
	ids := make([]string, 0, len(raw))
	for _, hit := range raw {
		if id, okStr := hit[registry.ColumnID].(string); okStr && id != "" {
			ids = append(ids, id)
		}
	}
	allowed, aerr := filterAuthorizedIDs(ctx, s.rel, s.reg, q.Entity, ids, Decision{Filter: postFilter})
	if aerr != nil {
		return aerr
	}
	kept := make([]map[string]any, 0, len(raw))
	for _, hit := range raw {
		id, _ := hit[registry.ColumnID].(string)
		if allowed[id] {
			kept = append(kept, hit)
		}
	}
	kept = slicePage(kept, origOffset, origLimit)
	*dest = append(*dest, kept...)
	return nil
}

func (s *guardedSearch) ApplyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	if err := s.pol.AuthorizeWrite(ctx, command.Command{Entity: EntityWildcard, Op: command.OpUpdate}); err != nil {
		return err
	}
	return s.base.ApplyMutations(ctx, target, muts)
}

func splitSearchFilter(reg *registry.Registry, entity string, where query.Where) (pushable, post query.Where) {
	if len(where) == 0 {
		return nil, nil
	}
	indexed := map[string]struct{}{
		registry.ColumnID:      {},
		registry.ColumnTenant:  {},
		registry.ColumnVersion: {},
	}
	if reg != nil {
		if ent, ok := reg.Get(entity); ok {
			for _, f := range ent.Spec.Search.Fields {
				indexed[f] = struct{}{}
			}
		}
	}
	has := func(col string) bool {
		_, ok := indexed[col]
		return ok
	}
	for _, c := range where {
		if condIndexed(c, has) {
			pushable = append(pushable, c)
		} else {
			post = append(post, c)
		}
	}
	return pushable, post
}

func condIndexed(c query.Cond, has func(string) bool) bool {
	if c.IsGroup() {
		for _, sub := range c.Or {
			if !condIndexed(sub, has) {
				return false
			}
		}
		return true
	}
	return has(c.Column)
}

// --- Vector ---

type guardedVector struct {
	base query.VectorQuerier
	rel  query.RelationalQuerier
	reg  *registry.Registry
	pol  RowPolicy
}

func (v *guardedVector) Upsert(ctx context.Context, entity, id string, embedding []float32, meta map[string]any) error {
	if err := v.pol.AuthorizeWrite(ctx, command.Command{Entity: entity, Op: command.OpUpsert, AggID: id, Payload: meta}); err != nil {
		return err
	}
	return v.base.Upsert(ctx, entity, id, embedding, meta)
}

func (v *guardedVector) Similar(ctx context.Context, q query.VectorQuery, into any) error {
	dec, err := checkRead(ctx, v.pol, q.Entity)
	if err != nil {
		return err
	}
	if dec.AllowAll {
		return v.base.Similar(ctx, q, into)
	}
	dest, ok := into.(*[]query.VectorMatch)
	if !ok {
		return permissionDenied(q.Entity, "", "filtered vector search requires *[]query.VectorMatch target")
	}
	origK := q.K
	if origK > 0 {
		q.K = overfetchLimit(origK)
	}
	var candidates []query.VectorMatch
	if serr := v.base.Similar(ctx, q, &candidates); serr != nil {
		return serr
	}
	ids := make([]string, len(candidates))
	for i, c := range candidates {
		ids[i] = c.ID
	}
	allowed, aerr := filterAuthorizedIDs(ctx, v.rel, v.reg, q.Entity, ids, dec)
	if aerr != nil {
		return aerr
	}
	kept := make([]query.VectorMatch, 0, len(candidates))
	for _, c := range candidates {
		if !allowed[c.ID] {
			continue
		}
		kept = append(kept, c)
		if origK > 0 && len(kept) == origK {
			break
		}
	}
	*dest = append(*dest, kept...)
	return nil
}

func (v *guardedVector) Delete(ctx context.Context, entity, id string) error {
	if err := v.pol.AuthorizeWrite(ctx, command.Command{Entity: entity, Op: command.OpDelete, AggID: id}); err != nil {
		return err
	}
	return v.base.Delete(ctx, entity, id)
}

func (v *guardedVector) Get(ctx context.Context, entity, id string) ([]float32, error) {
	dec, err := checkRead(ctx, v.pol, entity)
	if err != nil {
		return nil, err
	}
	if !dec.AllowAll {
		allowed, aerr := filterAuthorizedIDs(ctx, v.rel, v.reg, entity, []string{id}, dec)
		if aerr != nil {
			return nil, aerr
		}
		if !allowed[id] {
			return nil, &fabriqerr.NotFoundError{Entity: entity, ID: id}
		}
	}
	return v.base.Get(ctx, entity, id)
}

func (v *guardedVector) DeleteByMeta(ctx context.Context, entity string, filter map[string]string) error {
	if err := v.pol.AuthorizeWrite(ctx, command.Command{Entity: entity, Op: command.OpDelete}); err != nil {
		return err
	}
	return v.base.DeleteByMeta(ctx, entity, filter)
}

// --- Graph ---

type guardedGraph struct {
	base       query.GraphQuerier
	rel        query.RelationalQuerier
	guardedRel query.RelationalQuerier
	reg        *registry.Registry
	pol        RowPolicy
}

var (
	returnAliasRe  = regexp.MustCompile(`(?i)\bRETURN\s+(?:DISTINCT\s+)?([A-Za-z_][A-Za-z0-9_]*)(?:\.[A-Za-z_][A-Za-z0-9_]*)?(?:\s*(?:LIMIT|ORDER|SKIP|$))`)
	returnClauseRe = regexp.MustCompile(`(?i)\bRETURN\s+(.*?)(?:\bORDER\b|\bLIMIT\b|\bSKIP\b|;|$)`)
	nodePatternRe  = regexp.MustCompile(`\(\s*([A-Za-z_][A-Za-z0-9_]*)?\s*:\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:\{([^}]*)\})?\s*\)`)
	idParamRe      = regexp.MustCompile(`\bid\s*:\s*(?:\$([A-Za-z_][A-Za-z0-9_]*)|'([^']*)'|"([^"]*)")`)
)

func isMultiColumnReturn(cypher string) bool {
	m := returnClauseRe.FindStringSubmatch(cypher)
	if m == nil {
		return false
	}
	for _, ch := range m[1] {
		if ch == ',' {
			return true
		}
	}
	return false
}

type cypherNodeRef struct {
	alias  string
	label  string
	seedID string
	hasID  bool
}

func (g *guardedGraph) Query(ctx context.Context, cypher string, params map[string]any, into any) error {
	targetEnt, nodes, ok := resolveCypherEntities(g.reg, cypher, params)
	if !ok {
		if err := requireWildcardRead(ctx, g.pol, "unrecognized graph query requires unrestricted read access"); err != nil {
			return err
		}
		return g.base.Query(ctx, cypher, params, into)
	}

	targetDec, err := checkRead(ctx, g.pol, targetEnt.Spec.Name)
	if err != nil {
		return err
	}
	allAllowAll, nerr := g.authorizeCypherNodes(ctx, nodes)
	if nerr != nil {
		return nerr
	}

	dest, isIDs := into.(*[]string)
	if !isIDs || isMultiColumnReturn(cypher) {
		if !allAllowAll || !targetDec.AllowAll {
			return permissionDenied(targetEnt.Spec.Name, "", "multi-column graph query requires unrestricted read access on all matched entities")
		}
		return g.base.Query(ctx, cypher, params, into)
	}
	if targetDec.AllowAll {
		return g.base.Query(ctx, cypher, params, into)
	}
	var rawIDs []string
	if qerr := g.base.Query(ctx, cypher, params, &rawIDs); qerr != nil {
		return qerr
	}
	allowed, aerr := filterAuthorizedIDs(ctx, g.rel, g.reg, targetEnt.Spec.Name, rawIDs, targetDec)
	if aerr != nil {
		return aerr
	}
	for _, id := range rawIDs {
		if allowed[id] {
			*dest = append(*dest, id)
		}
	}
	return nil
}

func (g *guardedGraph) TraverseAndHydrate(ctx context.Context, cypher string, params map[string]any, into any) error {
	ent, err := entityForHydrationSlice(g.reg, into)
	if err != nil {
		return err
	}
	dec, derr := checkRead(ctx, g.pol, ent.Spec.Name)
	if derr != nil {
		return derr
	}
	_, nodes, ok := resolveCypherEntities(g.reg, cypher, params)
	if !ok {
		if werr := requireWildcardRead(ctx, g.pol, "unrecognized graph query requires unrestricted read access"); werr != nil {
			return werr
		}
	} else if _, nerr := g.authorizeCypherNodes(ctx, nodes); nerr != nil {
		return nerr
	}
	if dec.AllowAll {
		return g.base.TraverseAndHydrate(ctx, cypher, params, into)
	}
	return query.TraverseAndHydrate(ctx, g.reg, g.base, g.guardedRel, cypher, params, into)
}

func (g *guardedGraph) authorizeCypherNodes(ctx context.Context, nodes []cypherNodeRef) (bool, error) {
	allAllowAll := true
	// Authorize every matched node label, and verify any bound seed id.
	for _, n := range nodes {
		ent, found := entityByGraphLabel(g.reg, n.label)
		if !found {
			return false, permissionDenied(EntityWildcard, "", fmt.Sprintf("unknown graph label %q", n.label))
		}
		dec, nerr := checkRead(ctx, g.pol, ent.Spec.Name)
		if nerr != nil {
			return false, nerr
		}
		if !dec.AllowAll {
			allAllowAll = false
		}
		if n.hasID && !dec.AllowAll {
			allowed, aerr := filterAuthorizedIDs(ctx, g.rel, g.reg, ent.Spec.Name, []string{n.seedID}, dec)
			if aerr != nil {
				return false, aerr
			}
			if !allowed[n.seedID] {
				return false, permissionDenied(ent.Spec.Name, n.seedID, "graph seed access denied")
			}
		}
	}
	return allAllowAll, nil
}

func (g *guardedGraph) ApplyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	if err := g.pol.AuthorizeWrite(ctx, command.Command{Entity: EntityWildcard, Op: command.OpUpdate}); err != nil {
		return err
	}
	return g.base.ApplyMutations(ctx, target, muts)
}

func resolveCypherEntities(reg *registry.Registry, cypher string, params map[string]any) (*registry.Entity, []cypherNodeRef, bool) {
	if reg == nil {
		return nil, nil, false
	}
	matches := nodePatternRe.FindAllStringSubmatch(cypher, -1)
	if len(matches) == 0 {
		return nil, nil, false
	}
	nodes := make([]cypherNodeRef, 0, len(matches))
	for _, m := range matches {
		nr := cypherNodeRef{alias: m[1], label: m[2]}
		if props := m[3]; props != "" {
			if im := idParamRe.FindStringSubmatch(props); im != nil {
				switch {
				case im[1] != "":
					if v, exists := params[im[1]]; exists {
						nr.seedID = fmt.Sprint(v)
						nr.hasID = true
					}
				case im[2] != "":
					nr.seedID = im[2]
					nr.hasID = true
				case im[3] != "":
					nr.seedID = im[3]
					nr.hasID = true
				}
			}
		}
		nodes = append(nodes, nr)
	}

	targetLabel := ""
	if rm := returnAliasRe.FindStringSubmatch(cypher); rm != nil {
		alias := rm[1]
		for _, n := range nodes {
			if n.alias == alias {
				targetLabel = n.label
				break
			}
		}
	}
	if targetLabel == "" {
		targetLabel = nodes[len(nodes)-1].label
	}
	ent, ok := entityByGraphLabel(reg, targetLabel)
	if !ok {
		return nil, nil, false
	}
	return ent, nodes, true
}

func entityByGraphLabel(reg *registry.Registry, label string) (*registry.Entity, bool) {
	if reg == nil || label == "" {
		return nil, false
	}
	for _, e := range reg.All() {
		if e.Spec.GraphNode == label {
			return e, true
		}
	}
	return nil, false
}

func entityForHydrationSlice(reg *registry.Registry, into any) (*registry.Entity, error) {
	if reg == nil {
		return nil, permissionDenied(EntityWildcard, "", "registry is required for graph hydration")
	}
	t := reflect.TypeOf(into)
	if t == nil || t.Kind() != reflect.Pointer || t.Elem().Kind() != reflect.Slice {
		return nil, fmt.Errorf("fabriq: hydration target must be a pointer to slice, got %T", into)
	}
	elem := t.Elem().Elem()
	for elem.Kind() == reflect.Pointer {
		elem = elem.Elem()
	}
	ent, ok := reg.GetByModelType(elem)
	if !ok {
		return nil, fmt.Errorf("fabriq: no registered entity for model type %s", elem)
	}
	return ent, nil
}

// --- Shared helpers ---

func checkRead(ctx context.Context, pol RowPolicy, entity string) (Decision, error) {
	dec, err := pol.AuthorizeRead(ctx, entity)
	if err != nil {
		return Decision{DenyAll: true}, err
	}
	if dec.IsDeny() {
		return Decision{DenyAll: true}, permissionDenied(entity, "", "access denied")
	}
	return dec, nil
}

func requireWildcardRead(ctx context.Context, pol RowPolicy, msg string) error {
	dec, err := pol.AuthorizeRead(ctx, EntityWildcard)
	if err != nil {
		return err
	}
	if !dec.AllowAll || dec.DenyAll {
		return permissionDenied(EntityWildcard, "", msg)
	}
	return nil
}

func filterAuthorizedIDs(ctx context.Context, rel query.RelationalQuerier, reg *registry.Registry, entity string, ids []string, dec Decision) (map[string]bool, error) {
	candidates := intersectIDs(ids, dec.AllowedIDs)
	out := make(map[string]bool, len(candidates))
	if len(candidates) == 0 {
		return out, nil
	}
	if len(dec.Filter) == 0 {
		for _, id := range candidates {
			out[id] = true
		}
		return out, nil
	}
	if reg == nil {
		return nil, permissionDenied(entity, "", "registry is required to evaluate row filter")
	}
	ent, ok := reg.Get(entity)
	if !ok {
		return nil, permissionDenied(entity, "", "unknown entity for row filter")
	}
	where := appendWhere(dec.Filter, query.Where{query.In(registry.ColumnID, candidates)})
	q := query.ListQuery{Where: where, Limit: len(candidates)}
	if ent.Binding.IsDynamic() {
		var rows []map[string]any
		if err := rel.List(ctx, entity, q, &rows); err != nil {
			return nil, err
		}
		for _, row := range rows {
			if id, okStr := row[registry.ColumnID].(string); okStr && id != "" {
				out[id] = true
			}
		}
		return out, nil
	}
	slicePtr := reflect.New(reflect.SliceOf(ent.Binding.ModelType()))
	if err := rel.List(ctx, entity, q, slicePtr.Interface()); err != nil {
		return nil, err
	}
	slice := slicePtr.Elem()
	for i := 0; i < slice.Len(); i++ {
		id, err := extractRowID(ent, slice.Index(i).Interface())
		if err != nil {
			return nil, err
		}
		if id != "" {
			out[id] = true
		}
	}
	return out, nil
}

func reorderByIDs(reg *registry.Registry, entity string, slice reflect.Value, ids []string) (reflect.Value, error) {
	if slice.Len() == 0 {
		return slice, nil
	}
	byID := make(map[string]reflect.Value, slice.Len())
	var ent *registry.Entity
	if reg != nil {
		ent, _ = reg.Get(entity)
	}
	for i := 0; i < slice.Len(); i++ {
		item := slice.Index(i)
		id, err := extractRowID(ent, item.Interface())
		if err != nil {
			return reflect.Value{}, err
		}
		if id != "" {
			byID[id] = item
		}
	}
	if len(byID) == 0 {
		return slice, nil
	}
	out := reflect.MakeSlice(slice.Type(), 0, slice.Len())
	for _, id := range ids {
		if v, ok := byID[id]; ok {
			out = reflect.Append(out, v)
		}
	}
	return out, nil
}

func extractRowID(ent *registry.Entity, row any) (string, error) {
	if m, ok := row.(map[string]any); ok {
		id, _ := m[registry.ColumnID].(string)
		return id, nil
	}
	if ent == nil || ent.Binding.IsDynamic() {
		return "", nil
	}
	vals, err := ent.Binding.ValuesByColumn(row)
	if err != nil {
		return "", err
	}
	id, _ := vals[registry.ColumnID].(string)
	return id, nil
}

func intersectIDs(ids, allowed []string) []string {
	if len(ids) == 0 {
		return nil
	}
	if len(allowed) == 0 {
		out := make([]string, len(ids))
		copy(out, ids)
		return out
	}
	set := stringSet(allowed)
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if set[id] {
			out = append(out, id)
		}
	}
	return out
}

func stringSet(items []string) map[string]bool {
	if len(items) == 0 {
		return nil
	}
	s := make(map[string]bool, len(items))
	for _, item := range items {
		s[item] = true
	}
	return s
}

func containsString(items []string, target string) bool {
	for _, item := range items {
		if item == target {
			return true
		}
	}
	return false
}

func overfetchLimit(want int) int {
	if want <= 0 {
		return 0
	}
	if want >= overfetchCap {
		return want
	}
	n := want * overfetchMultiplier
	if n < want || n > overfetchCap {
		return overfetchCap
	}
	return n
}

func slicePage[T any](items []T, offset, limit int) []T {
	if offset > 0 {
		if offset >= len(items) {
			return nil
		}
		items = items[offset:]
	}
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items
}
