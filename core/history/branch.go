package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/livequery/match"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

const maxBranchDepth = 16

var farFuture = time.Date(9999, 12, 31, 23, 59, 59, 0, time.UTC)

// Branch records a copy-on-write tenant fork anchored to a parent tenant at
// ForkedAt.
type Branch struct {
	BranchTenantID string    `json:"branch_tenant_id"`
	ParentTenantID string    `json:"parent_tenant_id"`
	ForkedAt       time.Time `json:"forked_at"`
	CreatedAt      time.Time `json:"created_at"`
}

// BranchStore persists tenant branch metadata.
type BranchStore interface {
	SaveBranch(ctx context.Context, b Branch) error
	GetBranch(ctx context.Context, branchTenantID string) (Branch, bool, error)
	ListBranches(ctx context.Context, parentTenantID string) ([]Branch, error)
}

// BranchAuthorizer validates whether parentTenantID may fork a new branch
// named branchTenantID.
type BranchAuthorizer func(ctx context.Context, parentTenantID, branchTenantID string) error

// RequireParentPrefix returns a BranchAuthorizer requiring branchTenantID to
// start with parentTenantID + sep (defaulting sep to "__" when empty).
func RequireParentPrefix(sep string) BranchAuthorizer {
	if sep == "" {
		sep = "__"
	}
	return func(_ context.Context, parentTenantID, branchTenantID string) error {
		if !strings.HasPrefix(branchTenantID, parentTenantID+sep) {
			return fabriqerr.New(
				fabriqerr.CodePermissionDenied,
				fmt.Sprintf("branch tenant %q must start with prefix %q", branchTenantID, parentTenantID+sep),
			)
		}
		return nil
	}
}

// BranchOption configures a BranchedRelationalQuerier.
type BranchOption func(*BranchedRelationalQuerier)

// WithBranchStore supplies a persistent BranchStore implementation.
func WithBranchStore(store BranchStore) BranchOption {
	return func(q *BranchedRelationalQuerier) { q.branches = store }
}

// WithBranchAuthorizer installs a hook authorizing ForkTenant requests.
func WithBranchAuthorizer(fn BranchAuthorizer) BranchOption {
	return func(q *BranchedRelationalQuerier) { q.authorizer = fn }
}

// WithBranchClock overrides the clock used for CreatedAt and zero fork times.
func WithBranchClock(now func() time.Time) BranchOption {
	return func(q *BranchedRelationalQuerier) {
		if now != nil {
			q.now = now
		}
	}
}

// BranchedRelationalQuerier wraps a RelationalQuerier with copy-on-write
// tenant branching backed by HistoryStore. Reads for non-branch tenants pass
// straight through; reads for branch tenants check branch writes first, honor
// branch tombstones, and fall back to parent AsOf(forkedAt) for untouched rows.
type BranchedRelationalQuerier struct {
	base       query.RelationalQuerier
	history    HistoryStore
	reg        *registry.Registry
	branches   BranchStore
	authorizer BranchAuthorizer
	now        func() time.Time
}

var _ query.RelationalQuerier = (*BranchedRelationalQuerier)(nil)

// NewBranchedRelationalQuerier constructs a copy-on-write branched querier.
func NewBranchedRelationalQuerier(base query.RelationalQuerier, hist HistoryStore, reg *registry.Registry, opts ...BranchOption) *BranchedRelationalQuerier {
	q := &BranchedRelationalQuerier{
		base:     base,
		history:  hist,
		reg:      reg,
		branches: newMemoryBranchStore(),
		now:      time.Now,
	}
	for _, opt := range opts {
		opt(q)
	}
	return q
}

// ForkTenant creates a new copy-on-write branch tenant anchored to the caller's
// tenant at the given timestamp (defaulting to now when zero).
func (q *BranchedRelationalQuerier) ForkTenant(ctx context.Context, branchTenantID string, at time.Time) (Branch, error) {
	parentID, err := tenant.Require(ctx)
	if err != nil {
		return Branch{}, err
	}
	if !tenant.Valid(branchTenantID) {
		return Branch{}, fmt.Errorf("fabriq: invalid branch tenant id %q", branchTenantID)
	}
	if branchTenantID == parentID {
		return Branch{}, fmt.Errorf("fabriq: branch tenant %q cannot fork from itself", branchTenantID)
	}
	if q.authorizer != nil {
		if aerr := q.authorizer(ctx, parentID, branchTenantID); aerr != nil {
			return Branch{}, aerr
		}
	}
	// Query under branchTenantID so Postgres RLS (branch_tenant_id = app.tenant_id
	// OR parent_tenant_id = app.tenant_id) reveals collisions owned by other parents.
	if _, exists, gerr := q.branches.GetBranch(tenant.MustWithTenant(ctx, branchTenantID), branchTenantID); gerr != nil {
		return Branch{}, gerr
	} else if exists {
		return Branch{}, fmt.Errorf("fabriq: branch tenant %q already exists: %w", branchTenantID, fabriqerr.ErrConflict)
	}
	if cerr := q.ensureBranchEmpty(ctx, branchTenantID); cerr != nil {
		return Branch{}, cerr
	}
	now := q.now().UTC()
	if at.IsZero() {
		at = now
	}
	b := Branch{
		BranchTenantID: branchTenantID,
		ParentTenantID: parentID,
		ForkedAt:       at.UTC(),
		CreatedAt:      now,
	}
	if err := q.branches.SaveBranch(ctx, b); err != nil {
		return Branch{}, err
	}
	return b, nil
}

func (q *BranchedRelationalQuerier) ensureBranchEmpty(ctx context.Context, branchTenantID string) error {
	if q.reg == nil {
		return nil
	}
	branchCtx := tenant.MustWithTenant(ctx, branchTenantID)
	lister, hasLister := q.history.(EntityHistoryLister)
	for _, ent := range q.reg.All() {
		if ent.Binding == nil {
			continue
		}
		if ent.Binding.IsDynamic() {
			var dynRows []map[string]any
			if err := q.base.List(branchCtx, ent.Spec.Name, query.ListQuery{Limit: 1}, &dynRows); err != nil {
				return err
			}
			if len(dynRows) > 0 {
				return fmt.Errorf("fabriq: branch tenant %q already contains data: %w", branchTenantID, fabriqerr.ErrConflict)
			}
		} else {
			slicePtr := reflect.New(reflect.SliceOf(reflect.PointerTo(ent.Binding.ModelType())))
			if err := q.base.List(branchCtx, ent.Spec.Name, query.ListQuery{Limit: 1}, slicePtr.Interface()); err != nil {
				return err
			}
			if slicePtr.Elem().Len() > 0 {
				return fmt.Errorf("fabriq: branch tenant %q already contains data: %w", branchTenantID, fabriqerr.ErrConflict)
			}
		}
		if hasLister {
			recs, err := lister.ListAsOfTime(branchCtx, ent.Spec.Name, farFuture)
			if err != nil {
				return err
			}
			if len(recs) > 0 {
				return fmt.Errorf("fabriq: branch tenant %q already contains data: %w", branchTenantID, fabriqerr.ErrConflict)
			}
		}
	}
	return nil
}

// Get implements query.RelationalQuerier.
func (q *BranchedRelationalQuerier) Get(ctx context.Context, entity, id string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	chain, err := q.resolveChain(ctx, tid)
	if err != nil {
		return err
	}
	if len(chain) == 0 {
		return q.base.Get(ctx, entity, id, into)
	}
	err = q.base.Get(ctx, entity, id, into)
	if err == nil {
		return nil
	}
	if !errors.Is(err, fabriqerr.ErrNotFound) {
		return err
	}
	deleted, derr := q.isLocallyDeleted(ctx, entity, id)
	if derr != nil {
		return derr
	}
	if deleted {
		return &fabriqerr.NotFoundError{Entity: entity, ID: id}
	}
	ent, ok := q.reg.Get(entity)
	if !ok {
		return fmt.Errorf("fabriq: unknown entity %q", entity)
	}
	for _, hop := range chain {
		parentCtx := tenant.MustWithTenant(ctx, hop.ParentTenantID)
		rec, rerr := q.history.GetAsOfTime(parentCtx, entity, id, hop.ForkedAt)
		if errors.Is(rerr, fabriqerr.ErrNotFound) {
			continue
		}
		if rerr != nil {
			return rerr
		}
		if rec.Deleted {
			return &fabriqerr.NotFoundError{Entity: entity, ID: id}
		}
		return decodeRecordInto(ent, rec.Payload, into)
	}
	return &fabriqerr.NotFoundError{Entity: entity, ID: id}
}

// GetMany implements query.RelationalQuerier.
func (q *BranchedRelationalQuerier) GetMany(ctx context.Context, entity string, ids []string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	chain, err := q.resolveChain(ctx, tid)
	if err != nil {
		return err
	}
	if len(chain) == 0 {
		return q.base.GetMany(ctx, entity, ids, into)
	}
	if len(ids) == 0 {
		return nil
	}
	ent, ok := q.reg.Get(entity)
	if !ok {
		return fmt.Errorf("fabriq: unknown entity %q", entity)
	}
	if gerr := q.base.GetMany(ctx, entity, ids, into); gerr != nil {
		return gerr
	}

	resolved, err := indexLoadedSlice(ent, into)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, found := resolved[id]; found {
			continue
		}
		deleted, derr := q.isLocallyDeleted(ctx, entity, id)
		if derr != nil {
			return derr
		}
		if deleted {
			continue
		}
		for _, hop := range chain {
			parentCtx := tenant.MustWithTenant(ctx, hop.ParentTenantID)
			rec, rerr := q.history.GetAsOfTime(parentCtx, entity, id, hop.ForkedAt)
			if errors.Is(rerr, fabriqerr.ErrNotFound) {
				continue
			}
			if rerr != nil {
				return rerr
			}
			if rec.Deleted {
				break
			}
			val, decErr := decodeRecordElem(ent, rec.Payload)
			if decErr != nil {
				return decErr
			}
			resolved[id] = val
			break
		}
	}

	ordered := make([]any, 0, len(ids))
	for _, id := range ids {
		if val, found := resolved[id]; found {
			ordered = append(ordered, val)
		}
	}
	return assignSlice(into, ordered)
}

// List implements query.RelationalQuerier.
func (q *BranchedRelationalQuerier) List(ctx context.Context, entity string, lq query.ListQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	chain, err := q.resolveChain(ctx, tid)
	if err != nil {
		return err
	}
	if len(chain) == 0 {
		return q.base.List(ctx, entity, lq, into)
	}
	lister, ok := q.history.(EntityHistoryLister)
	if !ok {
		return q.base.List(ctx, entity, lq, into)
	}
	ent, ok := q.reg.Get(entity)
	if !ok {
		return fmt.Errorf("fabriq: unknown entity %q", entity)
	}
	if verr := query.ValidateConds(lq.Where, ent.Binding.HasColumn); verr != nil {
		return verr
	}
	pred, err := match.Compile(lq.Where)
	if err != nil {
		return err
	}
	orders, err := parseOrderBy(lq.OrderBy, ent.Binding.HasColumn)
	if err != nil {
		return err
	}

	if lerr := q.base.List(ctx, entity, query.ListQuery{}, into); lerr != nil {
		return lerr
	}
	merged, err := indexLoadedSlice(ent, into)
	if err != nil {
		return err
	}
	tombstones, err := q.localTombstones(ctx, entity, lister)
	if err != nil {
		return err
	}

	for _, hop := range chain {
		parentCtx := tenant.MustWithTenant(ctx, hop.ParentTenantID)
		recs, lerr := lister.ListAsOfTime(parentCtx, entity, hop.ForkedAt)
		if lerr != nil {
			return lerr
		}
		for _, rec := range recs {
			if _, exists := merged[rec.AggID]; exists {
				continue
			}
			if tombstones[rec.AggID] {
				continue
			}
			if rec.Deleted {
				tombstones[rec.AggID] = true
				continue
			}
			elem, decErr := decodeRecordElem(ent, rec.Payload)
			if decErr != nil {
				return decErr
			}
			merged[rec.AggID] = elem
		}
	}

	type keyedRow struct {
		id   string
		elem any
		vals map[string]any
	}
	rows := make([]keyedRow, 0, len(merged))
	for id, elem := range merged {
		vals, verr := ent.Binding.ValuesByColumn(elem)
		if verr != nil {
			return verr
		}
		if !pred.Eval(vals) {
			continue
		}
		rows = append(rows, keyedRow{id: id, elem: elem, vals: vals})
	}
	sort.Slice(rows, func(i, j int) bool {
		for _, term := range orders {
			cmp := match.Order(rows[i].vals[term.col], rows[j].vals[term.col])
			if term.desc {
				cmp = -cmp
			}
			if cmp != 0 {
				return cmp < 0
			}
		}
		return rows[i].id < rows[j].id
	})

	start := lq.Offset
	if start < 0 {
		start = 0
	}
	if start >= len(rows) {
		return assignSlice(into, nil)
	}
	rows = rows[start:]
	if lq.Limit > 0 && lq.Limit < len(rows) {
		rows = rows[:lq.Limit]
	}
	ordered := make([]any, len(rows))
	for i, r := range rows {
		ordered[i] = r.elem
	}
	return assignSlice(into, ordered)
}

// Query implements query.RelationalQuerier. Raw SQL is rejected on branch
// tenants because arbitrary SQL cannot safely apply copy-on-write fallback.
func (q *BranchedRelationalQuerier) Query(ctx context.Context, into any, sql string, args ...any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	chain, err := q.resolveChain(ctx, tid)
	if err != nil {
		return err
	}
	if len(chain) > 0 {
		return fmt.Errorf("fabriq: raw SQL on branched tenant %q: %w", tid, fabriqerr.ErrRawSQLUnsupported)
	}
	return q.base.Query(ctx, into, sql, args...)
}

func (q *BranchedRelationalQuerier) resolveChain(ctx context.Context, tid string) ([]Branch, error) {
	var chain []Branch
	cur := tid
	var ceiling time.Time
	for depth := 0; depth < maxBranchDepth; depth++ {
		hopCtx := tenant.MustWithTenant(ctx, cur)
		b, ok, err := q.branches.GetBranch(hopCtx, cur)
		if err != nil {
			return nil, err
		}
		if !ok {
			return chain, nil
		}
		if ceiling.IsZero() || b.ForkedAt.Before(ceiling) {
			ceiling = b.ForkedAt
		}
		b.ForkedAt = ceiling
		chain = append(chain, b)
		cur = b.ParentTenantID
	}
	return nil, fmt.Errorf("fabriq: branch depth exceeded %d for tenant %q", maxBranchDepth, tid)
}

func (q *BranchedRelationalQuerier) isLocallyDeleted(ctx context.Context, entity, id string) (bool, error) {
	if q.history == nil {
		return false, nil
	}
	versions, err := q.history.ListVersions(ctx, entity, id)
	if err != nil {
		return false, err
	}
	if len(versions) == 0 {
		return false, nil
	}
	return versions[len(versions)-1].Deleted, nil
}

func (q *BranchedRelationalQuerier) localTombstones(ctx context.Context, entity string, lister EntityHistoryLister) (map[string]bool, error) {
	out := make(map[string]bool)
	recs, err := lister.ListAsOfTime(ctx, entity, farFuture)
	if err != nil {
		return nil, err
	}
	for _, rec := range recs {
		if rec.Deleted {
			out[rec.AggID] = true
		}
	}
	return out, nil
}

type orderTerm struct {
	col  string
	desc bool
}

func parseOrderBy(spec string, hasColumn func(string) bool) ([]orderTerm, error) {
	if strings.TrimSpace(spec) == "" {
		return nil, nil
	}
	parts := strings.Split(spec, ",")
	terms := make([]orderTerm, 0, len(parts))
	for _, part := range parts {
		fields := strings.Fields(strings.TrimSpace(part))
		if len(fields) == 0 {
			continue
		}
		if len(fields) > 2 || !hasColumn(fields[0]) {
			return nil, fmt.Errorf("fabriq: invalid order column %q", part)
		}
		desc := false
		if len(fields) == 2 {
			switch strings.ToUpper(fields[1]) {
			case "ASC":
			case "DESC":
				desc = true
			default:
				return nil, fmt.Errorf("fabriq: invalid order direction %q", fields[1])
			}
		}
		terms = append(terms, orderTerm{col: fields[0], desc: desc})
	}
	return terms, nil
}

func decodeRecordInto(ent *registry.Entity, payload json.RawMessage, into any) error {
	if ent.Binding.IsDynamic() {
		var m map[string]any
		if err := json.Unmarshal(payload, &m); err != nil {
			return err
		}
		switch dst := into.(type) {
		case *map[string]any:
			*dst = m
			return nil
		case **map[string]any:
			*dst = &m
			return nil
		default:
			return fmt.Errorf("fabriq: dynamic branch Get target must be *map[string]any, got %T", into)
		}
	}
	return decodeStaticRecord(ent, payload, into)
}

func decodeRecordElem(ent *registry.Entity, payload json.RawMessage) (any, error) {
	if ent.Binding.IsDynamic() {
		var m map[string]any
		if err := json.Unmarshal(payload, &m); err != nil {
			return nil, err
		}
		return m, nil
	}
	elem := ent.Binding.NewModel()
	if err := decodeStaticRecord(ent, payload, elem); err != nil {
		return nil, err
	}
	return elem, nil
}

// decodeStaticRecord decodes a column-keyed JSON snapshot into a bound struct
// pointer. It runs json.Unmarshal first (for json tags, time.Time, pointers,
// and nested values), then populates any remaining grove-only columns without
// clobbering fields already decoded by JSON.
func decodeStaticRecord(ent *registry.Entity, payload json.RawMessage, into any) error {
	if err := json.Unmarshal(payload, into); err != nil {
		return err
	}
	var vals map[string]any
	if err := json.Unmarshal(payload, &vals); err != nil {
		return err
	}
	for col, v := range vals {
		if v == nil {
			continue
		}
		_ = ent.Binding.Populate(into, map[string]any{col: v})
	}
	return nil
}

func indexLoadedSlice(ent *registry.Entity, into any) (map[string]any, error) {
	rv := reflect.ValueOf(into)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Slice {
		return nil, fmt.Errorf("fabriq: branch read target must be pointer to slice, got %T", into)
	}
	slice := rv.Elem()
	out := make(map[string]any, slice.Len())
	for i := 0; i < slice.Len(); i++ {
		elem := slice.Index(i).Interface()
		vals, err := ent.Binding.ValuesByColumn(elem)
		if err != nil {
			return nil, err
		}
		if id, ok := vals[registry.ColumnID].(string); ok && id != "" {
			out[id] = elem
		}
	}
	return out, nil
}

func assignSlice(into any, items []any) error {
	rv := reflect.ValueOf(into)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Slice {
		return fmt.Errorf("fabriq: branch read target must be pointer to slice, got %T", into)
	}
	dst := rv.Elem()
	slice := reflect.MakeSlice(dst.Type(), 0, len(items))
	elemType := dst.Type().Elem()
	for _, item := range items {
		iv := reflect.ValueOf(item)
		switch {
		case iv.Type().AssignableTo(elemType):
			slice = reflect.Append(slice, iv)
		case iv.Kind() == reflect.Pointer && iv.Elem().Type().AssignableTo(elemType):
			slice = reflect.Append(slice, iv.Elem())
		default:
			return fmt.Errorf("fabriq: branch element %T not assignable to %s", item, elemType)
		}
	}
	dst.Set(slice)
	return nil
}

type memoryBranchStore struct {
	mu       sync.RWMutex
	branches map[string]Branch
}

func newMemoryBranchStore() *memoryBranchStore {
	return &memoryBranchStore{branches: make(map[string]Branch)}
}

func (s *memoryBranchStore) SaveBranch(_ context.Context, b Branch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.branches[b.BranchTenantID]; exists {
		return fmt.Errorf("fabriq: branch %q already exists", b.BranchTenantID)
	}
	s.branches[b.BranchTenantID] = b
	return nil
}

func (s *memoryBranchStore) GetBranch(_ context.Context, branchTenantID string) (Branch, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.branches[branchTenantID]
	return b, ok, nil
}

func (s *memoryBranchStore) ListBranches(_ context.Context, parentTenantID string) ([]Branch, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []Branch
	for _, b := range s.branches {
		if b.ParentTenantID == parentTenantID {
			out = append(out, b)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BranchTenantID < out[j].BranchTenantID })
	return out, nil
}
