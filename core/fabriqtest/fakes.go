// Package fabriqtest is fabriq's exported test kit: in-memory fakes for
// every port, a combined World wiring them over shared memory, and (in
// later phases) the testcontainers harness and seeded fixtures.
//
// Downstream services unit-test against these fakes; the same behavioral
// contracts are enforced on real adapters by the integration suites.
package fabriqtest

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xraph/grove/crdt"

	"github.com/xraph/fabriq/core/blob"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/document"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// ErrFakeNotFound is the not-found error returned by fakes; it is the
// canonical fabriq ErrNotFound so errors.Is works either way.
var ErrFakeNotFound = fabriqerr.ErrNotFound

// scopeVisible reports whether a stored row with rowScope is visible to ctx
// under the soft scope rule: an unscoped reader sees all; a scoped reader sees
// its own scope plus shared ("") rows.
func scopeVisible(ctx context.Context, rowScope string) bool {
	s, ok := tenant.ScopeFromContext(ctx)
	if !ok {
		return true
	}
	return rowScope == "" || rowScope == s
}

// World wires all fakes over one shared in-memory store, so a command
// executed against Store is immediately visible through Rel, and graph /
// search fakes can hydrate from the same rows.
type World struct {
	Registry    *registry.Registry
	Store       *FakeStore
	Rel         *FakeRelational
	Graph       *FakeGraph
	Search      *FakeSearch
	TS          *FakeTS
	Vector      *FakeVector
	Spatial     *FakeSpatial
	Docs        *FakeDocumentStore
	Projections *FakeProjectionState
	Blob        *FakeBlob
	Analytics   *FakeAnalytics
}

// NewWorld builds the linked fake set for a registry.
func NewWorld(reg *registry.Registry) *World {
	db := &memdb{rows: map[string]map[string]map[string]memRow{}}
	rel := &FakeRelational{reg: reg, db: db}
	return &World{
		Registry:    reg,
		Store:       &FakeStore{db: db},
		Rel:         rel,
		Graph:       NewFakeGraph(reg, rel),
		Search:      NewFakeSearch(reg),
		TS:          &FakeTS{data: map[string]map[string]map[string][]tsPoint{}},
		Vector:      &FakeVector{data: map[string]map[string]map[string]vecEntry{}},
		Spatial:     &FakeSpatial{data: map[string]map[string]map[string]geoEntry{}},
		Docs:        &FakeDocumentStore{},
		Projections: &FakeProjectionState{applied: map[string]int64{}},
		Blob:        NewFakeBlob(),
		Analytics:   NewFakeAnalytics(reg),
	}
}

// Executor returns a command executor wired to the world's store.
func (w *World) Executor() *command.Executor {
	x, err := command.NewExecutor(w.Registry, w.Store)
	if err != nil {
		panic(err) // registry and store are never nil here
	}
	return x
}

// --- shared memory ---------------------------------------------------------

type memRow struct {
	vals    map[string]any
	version int64
	scope   string
}

type memdb struct {
	mu   sync.RWMutex
	rows map[string]map[string]map[string]memRow // tenant -> entity -> id -> row
}

func (db *memdb) clone() map[string]map[string]map[string]memRow {
	out := make(map[string]map[string]map[string]memRow, len(db.rows))
	for t, entities := range db.rows {
		out[t] = make(map[string]map[string]memRow, len(entities))
		for e, rows := range entities {
			out[t][e] = make(map[string]memRow, len(rows))
			for id, r := range rows {
				out[t][e][id] = r
			}
		}
	}
	return out
}

// --- FakeStore (command.Store) ----------------------------------------------

// FakeStore implements command.Store with real transactional semantics:
// changes stage into a snapshot and merge only on success, so batch
// atomicity behaves like the Postgres adapter.
type FakeStore struct {
	db           *memdb
	mu           sync.Mutex
	outbox       []event.Envelope
	idempotency  map[string]map[string]command.IdempotencyRecord // tenant -> key -> record
	failOnOutbox func() error
}

// Outbox returns every envelope committed so far, in order.
func (s *FakeStore) Outbox() []event.Envelope {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]event.Envelope, len(s.outbox))
	copy(out, s.outbox)
	return out
}

// FailOnOutbox injects an outbox failure (nil to clear).
func (s *FakeStore) FailOnOutbox(fn func() error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failOnOutbox = fn
}

// InTenantTx implements command.Store. Fakes run transactions one at a
// time; concurrency tests belong to the real adapter's integration suite.
func (s *FakeStore) InTenantTx(ctx context.Context, fn func(ctx context.Context, tx command.Tx) error) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	s.db.mu.RLock()
	stage := s.db.clone()
	s.db.mu.RUnlock()

	idemStage := cloneIdempotencyMap(s.idempotency, tid)
	tx := &fakeTx{store: s, tenantID: tid, stage: stage, idempotency: idemStage}
	if err := fn(ctx, tx); err != nil {
		return err // staged copy dropped = rollback
	}

	s.db.mu.Lock()
	s.db.rows = stage
	s.db.mu.Unlock()
	if len(tx.idempotency) > 0 {
		if s.idempotency == nil {
			s.idempotency = map[string]map[string]command.IdempotencyRecord{}
		}
		s.idempotency[tid] = tx.idempotency
	}
	s.outbox = append(s.outbox, tx.outbox...)
	return nil
}

type fakeTx struct {
	store       *FakeStore
	tenantID    string
	stage       map[string]map[string]map[string]memRow
	idempotency map[string]command.IdempotencyRecord
	outbox      []event.Envelope
}

var (
	_ command.RowReaderTx   = (*fakeTx)(nil)
	_ command.IdempotencyTx = (*fakeTx)(nil)
)

func cloneIdempotencyMap(all map[string]map[string]command.IdempotencyRecord, tenantID string) map[string]command.IdempotencyRecord {
	src := all[tenantID]
	out := make(map[string]command.IdempotencyRecord, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (t *fakeTx) CurrentRow(ctx context.Context, ent *registry.Entity, aggID string) (map[string]any, error) {
	row, ok := t.stage[t.tenantID][ent.Spec.Name][aggID]
	if !ok || !scopeVisible(ctx, row.scope) {
		return nil, nil
	}
	out := make(map[string]any, len(row.vals))
	for k, v := range row.vals {
		out[k] = v
	}
	return out, nil
}

func (t *fakeTx) LookupIdempotency(_ context.Context, key string) (command.IdempotencyRecord, bool, error) {
	rec, ok := t.idempotency[key]
	return rec, ok, nil
}

func (t *fakeTx) RecordIdempotency(_ context.Context, rec command.IdempotencyRecord) error {
	if t.idempotency == nil {
		t.idempotency = map[string]command.IdempotencyRecord{}
	}
	t.idempotency[rec.Key] = rec
	return nil
}

func (t *fakeTx) CurrentVersion(ctx context.Context, ent *registry.Entity, aggID string) (int64, error) {
	row, ok := t.stage[t.tenantID][ent.Spec.Name][aggID]
	if !ok || !scopeVisible(ctx, row.scope) {
		return 0, nil
	}
	return row.version, nil
}

func (t *fakeTx) ApplyChange(ctx context.Context, ent *registry.Entity, op command.Op, aggID string, version int64, vals map[string]any) error {
	entities, ok := t.stage[t.tenantID]
	if !ok {
		entities = map[string]map[string]memRow{}
		t.stage[t.tenantID] = entities
	}
	rows, ok := entities[ent.Spec.Name]
	if !ok {
		rows = map[string]memRow{}
		entities[ent.Spec.Name] = rows
	}
	switch op {
	case command.OpDelete:
		if existing, exists := rows[aggID]; exists && scopeVisible(ctx, existing.scope) {
			delete(rows, aggID)
		}
		return nil
	case command.OpCreate:
		if existing, exists := rows[aggID]; exists {
			return &fabriqerr.VersionConflictError{
				Aggregate: ent.Spec.Name,
				AggID:     aggID,
				Expected:  0,
				Actual:    existing.version,
			}
		}
	case command.OpUpdate:
		if existing, exists := rows[aggID]; !exists || !scopeVisible(ctx, existing.scope) {
			return &fabriqerr.NotFoundError{Entity: ent.Spec.Name, ID: aggID}
		}
	}
	rowScope := ""
	if ent.Binding.HasColumn(registry.ColumnScope) {
		rowScope = tenant.ScopeOrEmpty(ctx)
	}
	rows[aggID] = memRow{vals: vals, version: version, scope: rowScope}
	return nil
}

func (t *fakeTx) AppendOutbox(_ context.Context, env event.Envelope) error {
	if t.store.failOnOutbox != nil {
		if err := t.store.failOnOutbox(); err != nil {
			return err
		}
	}
	t.outbox = append(t.outbox, env)
	return nil
}

// Exec implements command.Tx. The in-memory fake has no SQL engine, so raw
// transactional statements (the LifecycleHook participation escape hatch) are
// not supported here — they belong to the postgres adapter integration suite.
// Wrapping ErrRawSQLUnsupported (same sentinel FakeRelational.Query uses)
// lets SQL-optional hooks detect the degrade and take a portable fallback.
func (t *fakeTx) Exec(_ context.Context, _ string, _ ...any) error {
	return fmt.Errorf("fabriq: FakeStore.Tx does not execute raw SQL; use the postgres adapter integration harness: %w", fabriqerr.ErrRawSQLUnsupported)
}

// --- FakeRelational (query.RelationalQuerier) --------------------------------

// FakeRelational reads the world's shared memory, tenant-scoped from ctx.
type FakeRelational struct {
	reg *registry.Registry
	db  *memdb
}

func (r *FakeRelational) entity(name string) (*registry.Entity, error) {
	ent, ok := r.reg.Get(name)
	if !ok {
		return nil, fabriqerr.New(fabriqerr.CodeInvalidInput,
			"Unknown entity type.", fabriqerr.WithEntity(name, ""))
	}
	return ent, nil
}

// Get implements query.RelationalQuerier.
func (r *FakeRelational) Get(ctx context.Context, entity, id string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	ent, err := r.entity(entity)
	if err != nil {
		return err
	}
	r.db.mu.RLock()
	row, ok := r.db.rows[tid][entity][id]
	r.db.mu.RUnlock()
	if !ok || !scopeVisible(ctx, row.scope) {
		return &fabriqerr.NotFoundError{Entity: entity, ID: id}
	}
	return ent.Binding.Populate(into, row.vals)
}

// GetMany implements the batched hydration contract: one logical lookup,
// results in ids order, missing ids skipped.
func (r *FakeRelational) GetMany(ctx context.Context, entity string, ids []string, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	ent, err := r.entity(entity)
	if err != nil {
		return err
	}
	// Dynamic entities use map-native hydration: into must be *[]map[string]any.
	if ent.Binding.IsDynamic() {
		dest, ok := into.(*[]map[string]any)
		if !ok {
			return fmt.Errorf("fabriq: dynamic entity %q GetMany target must be *[]map[string]any, got %T", entity, into)
		}
		r.db.mu.RLock()
		defer r.db.mu.RUnlock()
		for _, id := range ids {
			row, ok := r.db.rows[tid][entity][id]
			if !ok || !scopeVisible(ctx, row.scope) {
				continue
			}
			cp := make(map[string]any, len(row.vals))
			for k, v := range row.vals {
				cp[k] = v
			}
			*dest = append(*dest, cp)
		}
		return nil
	}
	slice, elemIsPtr, elemType, err := sliceTarget(into, ent)
	if err != nil {
		return err
	}
	r.db.mu.RLock()
	defer r.db.mu.RUnlock()
	for _, id := range ids {
		row, ok := r.db.rows[tid][entity][id]
		if !ok || !scopeVisible(ctx, row.scope) {
			continue
		}
		if err := appendRow(slice, elemIsPtr, elemType, ent, row.vals); err != nil {
			return err
		}
	}
	return nil
}

// List implements equality-filtered paging.
func (r *FakeRelational) List(ctx context.Context, entity string, q query.ListQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	ent, err := r.entity(entity)
	if err != nil {
		return err
	}

	if verr := query.ValidateConds(q.Where, ent.Binding.HasColumn); verr != nil {
		return verr
	}

	// Dynamic entities use map-native hydration: into must be *[]map[string]any.
	if ent.Binding.IsDynamic() {
		dest, ok := into.(*[]map[string]any)
		if !ok {
			return fmt.Errorf("fabriq: dynamic entity %q List target must be *[]map[string]any, got %T", entity, into)
		}
		r.db.mu.RLock()
		rows := r.db.rows[tid][entity]
		ids := make([]string, 0, len(rows))
		for id, row := range rows {
			if !scopeVisible(ctx, row.scope) {
				continue
			}
			ok, evErr := evalConds(row.vals, q.Where)
			if evErr != nil {
				r.db.mu.RUnlock()
				return evErr
			}
			if ok {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		r.db.mu.RUnlock()
		if q.Offset > 0 {
			if q.Offset >= len(ids) {
				return nil
			}
			ids = ids[q.Offset:]
		}
		if q.Limit > 0 && len(ids) > q.Limit {
			ids = ids[:q.Limit]
		}
		r.db.mu.RLock()
		defer r.db.mu.RUnlock()
		for _, id := range ids {
			row := r.db.rows[tid][entity][id]
			cp := make(map[string]any, len(row.vals))
			for k, v := range row.vals {
				cp[k] = v
			}
			*dest = append(*dest, cp)
		}
		return nil
	}

	slice, elemIsPtr, elemType, err := sliceTarget(into, ent)
	if err != nil {
		return err
	}

	r.db.mu.RLock()
	rows := r.db.rows[tid][entity]
	ids := make([]string, 0, len(rows))
	for id, row := range rows {
		if !scopeVisible(ctx, row.scope) {
			continue
		}
		ok, evErr := evalConds(row.vals, q.Where)
		if evErr != nil {
			r.db.mu.RUnlock()
			return evErr
		}
		if ok {
			ids = append(ids, id)
		}
	}
	// Order by the requested column (ties and the default break by id) so
	// the fake mirrors the adapter's deterministic ordering.
	orderCol, desc := parseOrderBy(q.OrderBy)
	if orderCol != "" && !ent.Binding.HasColumn(orderCol) {
		r.db.mu.RUnlock()
		return fmt.Errorf("fabriq: entity %q has no order column %q", entity, orderCol)
	}
	sort.SliceStable(ids, func(i, j int) bool {
		if orderCol != "" {
			cmp, ok := compareVals(rows[ids[i]].vals[orderCol], rows[ids[j]].vals[orderCol])
			if ok && cmp != 0 {
				if desc {
					return cmp > 0
				}
				return cmp < 0
			}
		}
		return ids[i] < ids[j]
	})
	r.db.mu.RUnlock()

	if q.Offset > 0 {
		if q.Offset >= len(ids) {
			return nil
		}
		ids = ids[q.Offset:]
	}
	if q.Limit > 0 && len(ids) > q.Limit {
		ids = ids[:q.Limit]
	}
	r.db.mu.RLock()
	defer r.db.mu.RUnlock()
	for _, id := range ids {
		if err := appendRow(slice, elemIsPtr, elemType, ent, r.db.rows[tid][entity][id].vals); err != nil {
			return err
		}
	}
	return nil
}

// Query is unsupported in the fake — raw SQL belongs to integration tests
// against the real adapter. Callers may detect this via errors.Is(err,
// fabriqerr.ErrRawSQLUnsupported) and fall back to a portable List/Get-based
// read.
func (r *FakeRelational) Query(context.Context, any, string, ...any) error {
	return fmt.Errorf("fabriqtest: %w", fabriqerr.ErrRawSQLUnsupported)
}

func sliceTarget(into any, ent *registry.Entity) (reflect.Value, bool, reflect.Type, error) {
	v := reflect.ValueOf(into)
	if v.Kind() != reflect.Pointer || v.Elem().Kind() != reflect.Slice {
		return reflect.Value{}, false, nil, fmt.Errorf("fabriq: target must be a pointer to slice, got %T", into)
	}
	elem := v.Elem().Type().Elem()
	isPtr := elem.Kind() == reflect.Pointer
	t := elem
	if isPtr {
		t = elem.Elem()
	}
	if t != ent.Binding.ModelType() {
		return reflect.Value{}, false, nil, fmt.Errorf("fabriq: slice element %s does not match entity %q model %s",
			elem, ent.Spec.Name, ent.Binding.ModelType())
	}
	return v.Elem(), isPtr, t, nil
}

func appendRow(slice reflect.Value, elemIsPtr bool, elemType reflect.Type, ent *registry.Entity, vals map[string]any) error {
	m := reflect.New(elemType)
	if err := ent.Binding.Populate(m.Interface(), vals); err != nil {
		return err
	}
	if elemIsPtr {
		slice.Set(reflect.Append(slice, m))
	} else {
		slice.Set(reflect.Append(slice, m.Elem()))
	}
	return nil
}

// --- FakeGraph (query.GraphQuerier) -------------------------------------------

// FakeNode is an inspectable graph node.
type FakeNode struct {
	Props       map[string]any
	ExtraLabels []string
	Version     int64
}

// FakeRel is an inspectable reified relationship.
type FakeRel struct {
	ID        string
	Entity    string
	Type      string
	FromLabel string
	FromID    string
	ToLabel   string
	ToID      string
	Props     map[string]any
	Version   int64
}

type edgeKey struct {
	rel, fromLabel, fromID, toLabel, toID string
}

type relMapKey struct {
	entity, id string
}

func nodeTombKey(label, id string) string {
	return fmt.Sprintf("node:%d:%s:%d:%s", len(label), label, len(id), id)
}

func relTombKey(entity, id string) string {
	return fmt.Sprintf("rel:%d:%s:%d:%s", len(entity), entity, len(id), id)
}

type memGraph struct {
	nodes      map[string]map[string]FakeNode // label -> id -> node
	edges      map[edgeKey]int64              // -> version
	rels       map[relMapKey]FakeRel          // (entity, rel id) -> reified rel
	tombstones map[string]int64               // tombstone key -> max deleted version
}

type cannedTable struct {
	cols []string
	rows [][]any
}

// FakeGraph applies engine-neutral mutations to an in-memory property
// graph with the same version gating real adapters implement, and serves
// canned responses for raw Cypher (fakes do not parse Cypher).
type FakeGraph struct {
	mu         sync.RWMutex
	reg        *registry.Registry
	rel        query.RelationalQuerier
	graphs     map[string]*memGraph
	canned     map[string][]string
	cannedRows map[string]cannedTable
}

// NewFakeGraph builds a graph fake hydrating through rel.
func NewFakeGraph(reg *registry.Registry, rel query.RelationalQuerier) *FakeGraph {
	return &FakeGraph{
		reg:        reg,
		rel:        rel,
		graphs:     map[string]*memGraph{},
		canned:     map[string][]string{},
		cannedRows: map[string]cannedTable{},
	}
}

// Cann registers the id list a Cypher string returns (exact match).
func (g *FakeGraph) Cann(cypher string, ids []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.canned[cypher] = ids
}

// CannRows registers a tabular result for a Cypher string (exact match).
func (g *FakeGraph) CannRows(cypher string, cols []string, rows [][]any) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.cannedRows[cypher] = cannedTable{cols: cols, rows: rows}
}

// Query implements query.GraphQuerier for canned traversals.
func (g *FakeGraph) Query(_ context.Context, cypher string, _ map[string]any, into any) error {
	g.mu.RLock()
	tbl, hasRows := g.cannedRows[cypher]
	ids, hasIDs := g.canned[cypher]
	g.mu.RUnlock()
	if hasRows {
		return query.ScanGraphRows(tbl.cols, tbl.rows, into)
	}
	if !hasIDs {
		return fmt.Errorf("fabriq: FakeGraph has no canned response for query %q; register one with Cann", cypher)
	}
	rows := make([][]any, len(ids))
	for i, id := range ids {
		rows[i] = []any{id}
	}
	return query.ScanGraphRows([]string{"id"}, rows, into)
}

// TraverseAndHydrate composes the canned traversal with one batched
// relational hydration (the no-N+1 contract).
func (g *FakeGraph) TraverseAndHydrate(ctx context.Context, cypher string, params map[string]any, into any) error {
	return query.TraverseAndHydrate(ctx, g.reg, g, g.rel, cypher, params, into)
}

// ApplyMutations implements the projection write path with version gating.
// target "" resolves to the tenant's live graph (tenant from ctx), the
// same contract real sinks implement.
func (g *FakeGraph) ApplyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	if target == "" {
		tid, err := tenant.Require(ctx)
		if err != nil {
			return err
		}
		target = registry.GraphName(tid)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	mg, ok := g.graphs[target]
	if !ok {
		mg = &memGraph{
			nodes:      map[string]map[string]FakeNode{},
			edges:      map[edgeKey]int64{},
			rels:       map[relMapKey]FakeRel{},
			tombstones: map[string]int64{},
		}
		g.graphs[target] = mg
	} else if mg.tombstones == nil {
		mg.tombstones = map[string]int64{}
	}
	setTombstone := func(key string, version int64) {
		if version > mg.tombstones[key] {
			mg.tombstones[key] = version
		}
	}
	for _, m := range muts {
		switch mut := m.(type) {
		case projection.NodeUpsert:
			if mg.tombstones[nodeTombKey(mut.Label, mut.ID)] >= mut.Version {
				continue // tombstoned at >= incoming version
			}
			byID, ok := mg.nodes[mut.Label]
			if !ok {
				byID = map[string]FakeNode{}
				mg.nodes[mut.Label] = byID
			}
			cur, exists := byID[mut.ID]
			if exists && cur.Version > mut.Version {
				continue // idempotency gate
			}
			props := make(map[string]any, len(cur.Props)+len(mut.Props))
			if exists {
				for k, v := range cur.Props {
					props[k] = v
				}
			}
			for k, v := range mut.Props {
				if k == "id" || k == "version" {
					continue
				}
				if v == nil {
					delete(props, k)
					continue
				}
				props[k] = v
			}
			props["id"] = mut.ID
			props["version"] = mut.Version
			labelSet := map[string]struct{}{}
			if exists && !mut.ReplaceExtraLabels {
				for _, l := range cur.ExtraLabels {
					labelSet[l] = struct{}{}
				}
			}
			for _, l := range mut.RemoveLabels {
				if l != mut.Label {
					delete(labelSet, l)
				}
			}
			for _, l := range mut.ExtraLabels {
				if l != "" && l != mut.Label {
					labelSet[l] = struct{}{}
				}
			}
			var extras []string
			for l := range labelSet {
				extras = append(extras, l)
			}
			byID[mut.ID] = FakeNode{Props: props, ExtraLabels: extras, Version: mut.Version}
		case projection.EdgeUpsert:
			from, hasFrom := mg.nodes[mut.FromLabel][mut.FromID]
			if !hasFrom || from.Version > mut.Version {
				continue
			}
			k := edgeKey{mut.Rel, mut.FromLabel, mut.FromID, mut.ToLabel, mut.ToID}
			if cur, exists := mg.edges[k]; exists && cur > mut.Version {
				continue
			}
			// An aggregate has at most one outgoing edge per relationship
			// (FK semantics): replace any previous target whose version <= mut.Version.
			skip := false
			for old, ov := range mg.edges {
				if old.rel == mut.Rel && old.fromLabel == mut.FromLabel && old.fromID == mut.FromID && old != k {
					if ov > mut.Version {
						skip = true
						break
					}
					delete(mg.edges, old)
				}
			}
			if skip {
				continue
			}
			_, hasTo := mg.nodes[mut.ToLabel][mut.ToID]
			if !hasTo && mg.tombstones[nodeTombKey(mut.ToLabel, mut.ToID)] > 0 {
				delete(mg.edges, k)
				continue
			}
			mg.edges[k] = mut.Version
		case projection.NodeDelete:
			if mut.Version > 0 {
				setTombstone(nodeTombKey(mut.Label, mut.ID), mut.Version)
			}
			if cur, exists := mg.nodes[mut.Label][mut.ID]; exists && mut.Version > 0 && cur.Version > mut.Version {
				continue // stale delete ignored
			}
			delete(mg.nodes[mut.Label], mut.ID)
			for k := range mg.edges {
				if (k.fromLabel == mut.Label && k.fromID == mut.ID) || (k.toLabel == mut.Label && k.toID == mut.ID) {
					delete(mg.edges, k)
				}
			}
			for id, r := range mg.rels {
				if (r.FromLabel == mut.Label && r.FromID == mut.ID) || (r.ToLabel == mut.Label && r.ToID == mut.ID) {
					delete(mg.rels, id)
				}
			}
		case projection.EdgeDelete:
			for k, v := range mg.edges {
				if k.rel == mut.Rel && k.fromLabel == mut.FromLabel && k.fromID == mut.FromID {
					if v > mut.Version {
						continue
					}
					delete(mg.edges, k)
				}
			}
		case projection.RelUpsert:
			if mut.ID == "" {
				return fmt.Errorf("fabriq: rel upsert requires non-empty id")
			}
			tombV := mg.tombstones[relTombKey(mut.Entity, mut.ID)]
			if mut.Entity != "" {
				if anyV := mg.tombstones[relTombKey("", mut.ID)]; anyV > tombV {
					tombV = anyV
				}
			}
			if tombV >= mut.Version {
				continue // tombstoned at >= incoming version
			}
			rk := relMapKey{entity: mut.Entity, id: mut.ID}
			var prevRel FakeRel
			var hadSameShape bool
			if cur, exists := mg.rels[rk]; exists {
				if cur.Version > mut.Version {
					continue // stale replay ignored
				}
				if cur.Type == mut.Type && cur.FromLabel == mut.FromLabel && cur.FromID == mut.FromID &&
					cur.ToLabel == mut.ToLabel && cur.ToID == mut.ToID {
					prevRel = cur
					hadSameShape = true
				}
			}
			// Guard against stale cross-entity legacy entry when Entity is set.
			if mut.Entity != "" {
				legacy := relMapKey{entity: "", id: mut.ID}
				if cur, exists := mg.rels[legacy]; exists && cur.Version > mut.Version {
					continue
				}
				delete(mg.rels, legacy)
			}
			delete(mg.rels, rk)
			_, hasFrom := mg.nodes[mut.FromLabel][mut.FromID]
			_, hasTo := mg.nodes[mut.ToLabel][mut.ToID]
			if (!hasFrom && mg.tombstones[nodeTombKey(mut.FromLabel, mut.FromID)] > 0) ||
				(!hasTo && mg.tombstones[nodeTombKey(mut.ToLabel, mut.ToID)] > 0) {
				continue
			}
			rprops := make(map[string]any, len(prevRel.Props)+len(mut.Props))
			if hadSameShape {
				for k, v := range prevRel.Props {
					rprops[k] = v
				}
			}
			for k, v := range mut.Props {
				if v == nil {
					delete(rprops, k)
					continue
				}
				rprops[k] = v
			}
			mg.rels[rk] = FakeRel{
				ID:        mut.ID,
				Entity:    mut.Entity,
				Type:      mut.Type,
				FromLabel: mut.FromLabel,
				FromID:    mut.FromID,
				ToLabel:   mut.ToLabel,
				ToID:      mut.ToID,
				Props:     rprops,
				Version:   mut.Version,
			}
		case projection.RelDelete:
			if mut.ID == "" {
				return fmt.Errorf("fabriq: rel delete requires non-empty id")
			}
			if mut.Version > 0 && (mut.Entity != "" || (mut.FromLabel == "" && mut.ToLabel == "")) {
				setTombstone(relTombKey(mut.Entity, mut.ID), mut.Version)
			}
			for rk, cur := range mg.rels {
				if rk.id != mut.ID {
					continue
				}
				if cur.Version > mut.Version {
					continue
				}
				if mut.Entity != "" && cur.Entity != "" && cur.Entity != mut.Entity {
					continue
				}
				if mut.FromLabel != "" && cur.FromLabel != mut.FromLabel {
					continue
				}
				if mut.ToLabel != "" && cur.ToLabel != mut.ToLabel {
					continue
				}
				if mut.Version > 0 && mut.Entity == "" && cur.Entity != "" {
					setTombstone(relTombKey(cur.Entity, mut.ID), mut.Version)
				}
				delete(mg.rels, rk)
			}
		case projection.DocIndex, projection.DocDeindex:
			return fmt.Errorf("fabriq: search mutations sent to the graph port")
		default:
			return fmt.Errorf("fabriq: unknown mutation %T", m)
		}
	}
	return nil
}

// HasLabel reports whether the node carries extraLabel (or matches primaryLabel).
func (g *FakeGraph) HasLabel(target, primaryLabel, id, extraLabel string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	mg, ok := g.graphs[target]
	if !ok {
		return false
	}
	n, ok := mg.nodes[primaryLabel][id]
	if !ok {
		return false
	}
	if extraLabel == primaryLabel {
		return true
	}
	for _, l := range n.ExtraLabels {
		if l == extraLabel {
			return true
		}
	}
	return false
}

// Rel inspects a reified relationship by id in a target graph.
func (g *FakeGraph) Rel(target, id string) (FakeRel, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	mg, ok := g.graphs[target]
	if !ok {
		return FakeRel{}, false
	}
	for rk, r := range mg.rels {
		if rk.id == id {
			return r, true
		}
	}
	return FakeRel{}, false
}

// Node inspects a node in a target graph.
func (g *FakeGraph) Node(target, label, id string) (FakeNode, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	mg, ok := g.graphs[target]
	if !ok {
		return FakeNode{}, false
	}
	n, ok := mg.nodes[label][id]
	return n, ok
}

// HasEdge inspects an edge in a target graph.
func (g *FakeGraph) HasEdge(target, rel, fromLabel, fromID, toLabel, toID string) bool {
	g.mu.RLock()
	defer g.mu.RUnlock()
	mg, ok := g.graphs[target]
	if !ok {
		return false
	}
	_, ok = mg.edges[edgeKey{rel, fromLabel, fromID, toLabel, toID}]
	return ok
}

// --- FakeSearch (query.SearchQuerier) ------------------------------------------

type searchDoc struct {
	doc     map[string]any
	version int64
}

// FakeSearch is a substring-matching search fake with version gating and
// ctx-tenant scoping.
type FakeSearch struct {
	mu      sync.RWMutex
	reg     *registry.Registry
	indexes map[string]map[string]searchDoc // base index -> doc id -> doc
}

// NewFakeSearch builds a search fake.
func NewFakeSearch(reg *registry.Registry) *FakeSearch {
	return &FakeSearch{reg: reg, indexes: map[string]map[string]searchDoc{}}
}

// ApplyMutations implements the projection write path.
func (s *FakeSearch) ApplyMutations(_ context.Context, _ string, muts []projection.Mutation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range muts {
		switch mut := m.(type) {
		case projection.DocIndex:
			docs, ok := s.indexes[mut.Index]
			if !ok {
				docs = map[string]searchDoc{}
				s.indexes[mut.Index] = docs
			}
			if cur, exists := docs[mut.ID]; exists && cur.version >= mut.Version {
				continue
			}
			doc := make(map[string]any, len(mut.Doc))
			for k, v := range mut.Doc {
				doc[k] = v
			}
			docs[mut.ID] = searchDoc{doc: doc, version: mut.Version}
		case projection.DocDeindex:
			delete(s.indexes[mut.Index], mut.ID)
		default:
			return fmt.Errorf("fabriq: non-search mutation %T sent to the search port", m)
		}
	}
	return nil
}

// Search implements substring match over the entity's declared fields,
// narrowed by the structured Filter, ordered by Sort (id when empty, since
// the fake has no relevance score) and paginated by Offset/Limit. It
// mirrors the ES adapter's neutral contract closely enough for unit tests;
// the integration suite is the source of truth for scoring and analysis.
func (s *FakeSearch) Search(ctx context.Context, q query.SearchQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	ent, ok := s.reg.Get(q.Entity)
	if !ok || ent.Spec.Search.Index == "" {
		return fmt.Errorf("fabriq: entity %q is not searchable", q.Entity)
	}
	dest, ok := into.(*[]map[string]any)
	if !ok {
		return fmt.Errorf("fabriq: FakeSearch scans into *[]map[string]any, got %T", into)
	}
	if err := query.ValidateSearchQuery(q, ent.Spec.Search.Fields); err != nil {
		return err
	}
	needle := strings.ToLower(q.Query)

	s.mu.RLock()
	defer s.mu.RUnlock()
	matched := make([]map[string]any, 0)
	for _, d := range s.indexes[ent.Spec.Search.Index] {
		if d.doc[registry.ColumnTenant] != tid {
			continue
		}
		if !scopeVisible(ctx, asString(d.doc[registry.ColumnScope])) {
			continue
		}
		if needle != "" && !matchesText(d.doc, ent.Spec.Search.Fields, needle) {
			continue
		}
		if len(q.Filter) > 0 {
			pass, err := evalConds(d.doc, q.Filter)
			if err != nil {
				return err
			}
			if !pass {
				continue
			}
		}
		matched = append(matched, d.doc)
	}

	sortCol, desc := query.SortField(q.Sort)
	if sortCol == "" {
		sortCol = registry.ColumnID // no score in the fake: stable id order
	}
	sort.SliceStable(matched, func(i, j int) bool {
		cmp, _ := compareVals(matched[i][sortCol], matched[j][sortCol])
		if desc {
			return cmp > 0
		}
		return cmp < 0
	})

	if q.Offset > 0 {
		if q.Offset >= len(matched) {
			return nil
		}
		matched = matched[q.Offset:]
	}
	if q.Limit > 0 && len(matched) > q.Limit {
		matched = matched[:q.Limit]
	}
	*dest = append(*dest, matched...)
	return nil
}

// asString returns v as a string, or "" if v is nil or not a string.
func asString(v any) string {
	s, _ := v.(string)
	return s
}

// matchesText reports whether any declared field contains the needle.
func matchesText(doc map[string]any, fields []string, needle string) bool {
	for _, f := range fields {
		if sv, isStr := doc[f].(string); isStr && strings.Contains(strings.ToLower(sv), needle) {
			return true
		}
	}
	return false
}

// --- FakeTS (query.TSQuerier) ----------------------------------------------------

// tsPoint wraps a query.Point with the scope it was written under.
type tsPoint struct {
	p     query.Point
	scope string
}

// FakeTS stores points per (tenant, series, key), time-sorted.
type FakeTS struct {
	mu   sync.RWMutex
	data map[string]map[string]map[string][]tsPoint
}

// BulkWrite implements the event-bypass telemetry ingest.
func (f *FakeTS) BulkWrite(ctx context.Context, series string, points []query.Point) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	sc := tenant.ScopeOrEmpty(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	byseries, ok := f.data[tid]
	if !ok {
		byseries = map[string]map[string][]tsPoint{}
		f.data[tid] = byseries
	}
	bykey, ok := byseries[series]
	if !ok {
		bykey = map[string][]tsPoint{}
		byseries[series] = bykey
	}
	for _, p := range points {
		bykey[p.Key] = append(bykey[p.Key], tsPoint{p: p, scope: sc})
	}
	for k := range bykey {
		pts := bykey[k]
		sort.Slice(pts, func(i, j int) bool { return pts[i].p.At.Before(pts[j].p.At) })
	}
	return nil
}

// Range implements raw-point reads over [From, To).
func (f *FakeTS) Range(ctx context.Context, q query.RangeQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	dest, ok := into.(*[]query.Point)
	if !ok {
		return fmt.Errorf("fabriq: FakeTS scans into *[]query.Point, got %T", into)
	}
	if q.Bucket > 0 {
		return fmt.Errorf("fabriq: FakeTS does not bucket; aggregate queries belong to the timescale adapter")
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	for _, tp := range f.data[tid][q.Series][q.Key] {
		if !scopeVisible(ctx, tp.scope) {
			continue
		}
		if !tp.p.At.Before(q.From) && tp.p.At.Before(q.To) {
			*dest = append(*dest, tp.p)
		}
	}
	return nil
}

// --- FakeVector (query.VectorQuerier) ----------------------------------------------

type vecEntry struct {
	emb   []float32
	meta  map[string]any
	scope string
}

// FakeVector is an exact cosine-similarity store.
type FakeVector struct {
	mu   sync.RWMutex
	data map[string]map[string]map[string]vecEntry // tenant -> entity -> id
}

// Upsert implements query.VectorQuerier.
func (f *FakeVector) Upsert(ctx context.Context, entity, id string, embedding []float32, meta map[string]any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	byEntity, ok := f.data[tid]
	if !ok {
		byEntity = map[string]map[string]vecEntry{}
		f.data[tid] = byEntity
	}
	byID, ok := byEntity[entity]
	if !ok {
		byID = map[string]vecEntry{}
		byEntity[entity] = byID
	}
	emb := make([]float32, len(embedding))
	copy(emb, embedding)
	byID[id] = vecEntry{emb: emb, meta: meta, scope: tenant.ScopeOrEmpty(ctx)}
	return nil
}

// Similar implements exact top-K cosine search.
func (f *FakeVector) Similar(ctx context.Context, q query.VectorQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	dest, ok := into.(*[]query.VectorMatch)
	if !ok {
		return fmt.Errorf("fabriq: FakeVector scans into *[]query.VectorMatch, got %T", into)
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	matches := make([]query.VectorMatch, 0)
	for id, e := range f.data[tid][q.Entity] {
		if !scopeVisible(ctx, e.scope) {
			continue
		}
		if !metaContains(e.meta, q.Filter) {
			continue
		}
		matches = append(matches, query.VectorMatch{ID: id, Score: cosine(q.Embedding, e.emb), Meta: e.meta})
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Score != matches[j].Score {
			return matches[i].Score > matches[j].Score
		}
		return matches[i].ID < matches[j].ID
	})
	if q.K > 0 && len(matches) > q.K {
		matches = matches[:q.K]
	}
	*dest = append(*dest, matches...)
	return nil
}

// Delete implements query.VectorQuerier.
func (f *FakeVector) Delete(ctx context.Context, entity, id string) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if byEntity, ok := f.data[tid]; ok {
		if byID, ok := byEntity[entity]; ok {
			delete(byID, id)
		}
	}
	return nil
}

// Get implements query.VectorQuerier. Returns a copy of the stored embedding
// for (entity, id), or *fabriqerr.NotFoundError on miss.
func (f *FakeVector) Get(ctx context.Context, entity, id string) ([]float32, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	if byEntity, ok := f.data[tid]; ok {
		if byID, ok := byEntity[entity]; ok {
			if e, ok := byID[id]; ok {
				out := make([]float32, len(e.emb))
				copy(out, e.emb)
				return out, nil
			}
		}
	}
	return nil, &fabriqerr.NotFoundError{Entity: entity, ID: id}
}

// DeleteByMeta implements query.VectorQuerier.
func (f *FakeVector) DeleteByMeta(ctx context.Context, entity string, filter map[string]string) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if byEntity, ok := f.data[tid]; ok {
		if byID, ok := byEntity[entity]; ok {
			for id, e := range byID {
				if metaContains(e.meta, filter) {
					delete(byID, id)
				}
			}
		}
	}
	return nil
}

var _ query.VectorQuerier = (*FakeVector)(nil)

// metaContains reports whether meta contains every key/value in filter
// (stringified exact-match). An empty filter matches everything.
func metaContains(meta map[string]any, filter map[string]string) bool {
	for k, v := range filter {
		mv, ok := meta[k]
		if !ok || fmt.Sprint(mv) != v {
			return false
		}
	}
	return true
}

func cosine(a, b []float32) float64 {
	if len(a) != len(b) || len(a) == 0 {
		return -1
	}
	var dot, na, nb float64
	for i := range a {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return -1
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// --- FakeProjectionState (projection.StateReader) ------------------------------------

// FakeProjectionState tracks applied versions per aggregate for
// WaitForProjection tests and projection_state bookkeeping for Rebuilder tests;
// projection consumers (or tests) advance applied versions with SetApplied.
type FakeProjectionState struct {
	mu      sync.RWMutex
	applied map[string]int64            // tenant|projection|aggregate|aggID -> version
	states  map[string]projection.State // tenant|projection -> state
}

var (
	_ projection.StateRepo            = (*FakeProjectionState)(nil)
	_ projection.ConditionalStateRepo = (*FakeProjectionState)(nil)
)

func stateKey(tenantID, proj, aggregate, aggID string) string {
	return tenantID + "|" + proj + "|" + aggregate + "|" + aggID
}

func projStateKey(tenantID, proj string) string {
	return tenantID + "|" + proj
}

// SetApplied records that a projection has applied an aggregate version
// (implements projection.AppliedRecorder; the watermark never regresses).
func (f *FakeProjectionState) SetApplied(_ context.Context, tenantID, proj, aggregate, aggID string, version int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.applied == nil {
		f.applied = map[string]int64{}
	}
	if version > f.applied[stateKey(tenantID, proj, aggregate, aggID)] {
		f.applied[stateKey(tenantID, proj, aggregate, aggID)] = version
	}
	return nil
}

// AppliedVersion implements projection.StateReader.
func (f *FakeProjectionState) AppliedVersion(_ context.Context, tenantID, proj, aggregate, aggID string) (int64, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.applied[stateKey(tenantID, proj, aggregate, aggID)], nil
}

// Get implements projection.StateRepo.
func (f *FakeProjectionState) Get(_ context.Context, tenantID, proj string) (projection.State, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if st, ok := f.states[projStateKey(tenantID, proj)]; ok {
		return st, nil
	}
	return projection.State{TenantID: tenantID, Projection: proj, ModelVersion: 1, Status: "live"}, nil
}

// Upsert implements projection.StateRepo.
func (f *FakeProjectionState) Upsert(_ context.Context, s projection.State) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		f.states = map[string]projection.State{}
	}
	f.states[projStateKey(s.TenantID, s.Projection)] = s
	return nil
}

// TryStartRebuild implements projection.ConditionalStateRepo.
func (f *FakeProjectionState) TryStartRebuild(_ context.Context, tenantID, proj string) (prev projection.State, acquired bool, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		f.states = map[string]projection.State{}
	}
	key := projStateKey(tenantID, proj)
	cur, ok := f.states[key]
	if !ok {
		cur = projection.State{TenantID: tenantID, Projection: proj, ModelVersion: 1, Status: "live"}
	}
	if cur.Status == "building" {
		return cur, false, nil
	}
	building := cur
	building.Status = "building"
	f.states[key] = building
	return cur, true, nil
}

// CompareAndSwap implements projection.ConditionalStateRepo.
func (f *FakeProjectionState) CompareAndSwap(_ context.Context, expected, next projection.State) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.states == nil {
		f.states = map[string]projection.State{}
	}
	key := projStateKey(expected.TenantID, expected.Projection)
	cur, ok := f.states[key]
	if !ok {
		cur = projection.State{TenantID: expected.TenantID, Projection: expected.Projection, ModelVersion: 1, Status: "live"}
	}
	if cur.ModelVersion != expected.ModelVersion || cur.Status != expected.Status || cur.TargetName != expected.TargetName {
		return false, nil
	}
	if cur.EventVersion > next.EventVersion {
		next.EventVersion = cur.EventVersion
	}
	f.states[key] = next
	return true, nil
}

// --- FakeDocumentStore (document.Store) ----------------------------------------------

// FakeDocumentStore is a real in-memory document plane: an append-only
// per-doc update log with monotonic seqs, seq-vector Sync (snapshot + tail,
// mirroring the postgres wire shape), grove-engine folds via
// crdt.ApplyChange, and log-into-snapshot compaction — the contract suite
// in core/document runs against it.
//
// It additionally implements the optional history-offload capabilities
// (document.SegmentLister, document.HistoryReader, document.HistoryPurger)
// against in-memory seeded state, so adminapi handlers that type-assert for
// those capabilities can be unit-tested without a real offload-backed store.
// Tests seed state via SeedSegments/SeedHistory and observe purges via
// DeletedHistory.
type FakeDocumentStore struct {
	mu       sync.Mutex
	docs     map[string]*fakeDoc
	segments map[string][]document.SegmentInfo
	history  map[string][]document.HistoryUpdate
	purged   map[string]bool
}

type fakeDoc struct {
	log      []fakeUpdate
	nextSeq  int64
	snapSeq  int64
	snapshot *crdt.State
}

type fakeUpdate struct {
	seq  int64
	data []byte
}

func (f *FakeDocumentStore) doc(docID string) *fakeDoc {
	if f.docs == nil {
		f.docs = map[string]*fakeDoc{}
	}
	d, ok := f.docs[docID]
	if !ok {
		d = &fakeDoc{nextSeq: 1}
		f.docs[docID] = d
	}
	return d
}

// ApplyUpdate implements document.Store: append one encoded update
// (a non-empty JSON []crdt.ChangeRecord) to the doc's log.
func (f *FakeDocumentStore) ApplyUpdate(_ context.Context, docID string, update []byte) error {
	var changes []crdt.ChangeRecord
	if err := json.Unmarshal(update, &changes); err != nil || len(changes) == 0 {
		return fmt.Errorf("fabriq: update for %s is not a non-empty []ChangeRecord: %w", docID, err)
	}
	if err := document.ValidateUpdate(crdt.NewMergeEngine(), changes); err != nil {
		return fmt.Errorf("fabriq: invalid update for %s: %w", docID, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.doc(docID)
	d.log = append(d.log, fakeUpdate{seq: d.nextSeq, data: append([]byte(nil), update...)})
	d.nextSeq++
	return nil
}

// Sync implements document.Store: 8-byte big-endian last-seen seq in,
// JSON {seq, snapshot?, updates[]} out (snapshot when the client is
// behind the compaction floor) — the postgres adapter's wire shape.
func (f *FakeDocumentStore) Sync(_ context.Context, docID string, stateVector []byte) ([]byte, error) {
	since := int64(0)
	if len(stateVector) == 8 {
		since = int64(binary.BigEndian.Uint64(stateVector)) // #nosec G115 -- test fake; seqs are tiny
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.doc(docID)

	payload := struct {
		Seq      int64             `json:"seq"`
		Snapshot json.RawMessage   `json:"snapshot,omitempty"`
		Updates  []json.RawMessage `json:"updates"`
	}{Seq: since}

	if since < d.snapSeq && d.snapshot != nil {
		raw, err := json.Marshal(d.snapshot)
		if err != nil {
			return nil, err
		}
		payload.Snapshot = raw
		payload.Seq = d.snapSeq
		since = d.snapSeq
	}
	for _, u := range d.log {
		if u.seq > since {
			payload.Updates = append(payload.Updates, json.RawMessage(u.data))
			payload.Seq = u.seq
		}
	}
	return json.Marshal(payload)
}

// mergedStateLocked folds snapshot + log tail through grove's engine.
func (d *fakeDoc) mergedStateLocked(docID string) (*crdt.State, error) {
	state := crdt.NewState("fabriq_docs", docID)
	if d.snapshot != nil {
		raw, err := json.Marshal(d.snapshot)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, state); err != nil {
			return nil, err
		}
	}
	engine := crdt.NewMergeEngine()
	for _, u := range d.log {
		if u.seq <= d.snapSeq {
			continue
		}
		var changes []crdt.ChangeRecord
		if err := json.Unmarshal(u.data, &changes); err != nil {
			return nil, fmt.Errorf("fabriq: corrupt update %d for %s: %w", u.seq, docID, err)
		}
		for i := range changes {
			// The shared document-plane fold — identical degradation
			// semantics to the postgres adapter (contract parity).
			document.FoldChange(engine, state, &changes[i])
		}
	}
	return state, nil
}

// Snapshot implements document.Store: merged state projected onto
// column-keyed values.
func (f *FakeDocumentStore) Snapshot(_ context.Context, docID string) (document.Materialized, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.doc(docID)
	state, err := d.mergedStateLocked(docID)
	if err != nil {
		return document.Materialized{}, err
	}
	raw, err := json.Marshal(document.ProjectValues(state))
	if err != nil {
		return document.Materialized{}, err
	}
	return document.Materialized{DocID: docID, Snapshot: raw}, nil
}

// Compact implements document.Store: fold the log into the snapshot and
// trim it (storage-only; Sync output is unchanged).
func (f *FakeDocumentStore) Compact(_ context.Context, docID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.doc(docID)
	state, err := d.mergedStateLocked(docID)
	if err != nil {
		return err
	}
	maxSeq := d.snapSeq
	for _, u := range d.log {
		if u.seq > maxSeq {
			maxSeq = u.seq
		}
	}
	d.snapshot = state
	d.snapSeq = maxSeq
	d.log = nil
	return nil
}

// SeedSegments seeds the sealed-segment metadata ListSegments returns for
// docID, replacing any previously seeded segments for that doc.
func (f *FakeDocumentStore) SeedSegments(docID string, segs []document.SegmentInfo) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.segments == nil {
		f.segments = map[string][]document.SegmentInfo{}
	}
	cp := make([]document.SegmentInfo, len(segs))
	copy(cp, segs)
	f.segments[docID] = cp
}

// SeedHistory seeds the raw update history ReadHistory filters over for
// docID, replacing any previously seeded history for that doc.
func (f *FakeDocumentStore) SeedHistory(docID string, ups []document.HistoryUpdate) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.history == nil {
		f.history = map[string][]document.HistoryUpdate{}
	}
	cp := make([]document.HistoryUpdate, len(ups))
	copy(cp, ups)
	f.history[docID] = cp
}

// DeletedHistory reports whether DeleteHistory has been called for docID.
func (f *FakeDocumentStore) DeletedHistory(docID string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.purged[docID]
}

// ListSegments implements document.SegmentLister over seeded state.
func (f *FakeDocumentStore) ListSegments(_ context.Context, docID string) ([]document.SegmentInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	segs := f.segments[docID]
	out := make([]document.SegmentInfo, len(segs))
	copy(out, segs)
	return out, nil
}

// ReadHistory implements document.HistoryReader over seeded state, filtering
// to updates with seqLo <= seq <= seqHi and returning them in seq order.
func (f *FakeDocumentStore) ReadHistory(_ context.Context, docID string, seqLo, seqHi int64) ([]document.HistoryUpdate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	all := append([]document.HistoryUpdate(nil), f.history[docID]...)
	sort.Slice(all, func(i, j int) bool { return all[i].Seq < all[j].Seq })
	out := make([]document.HistoryUpdate, 0, len(all))
	for _, u := range all {
		if u.Seq >= seqLo && u.Seq <= seqHi {
			out = append(out, u)
		}
	}
	return out, nil
}

// DeleteHistory implements document.HistoryPurger: it clears docID's seeded
// segments and history and records the purge for DeletedHistory to observe.
func (f *FakeDocumentStore) DeleteHistory(_ context.Context, docID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.segments, docID)
	delete(f.history, docID)
	if f.purged == nil {
		f.purged = map[string]bool{}
	}
	f.purged[docID] = true
	return nil
}

var (
	_ document.SegmentLister = (*FakeDocumentStore)(nil)
	_ document.HistoryReader = (*FakeDocumentStore)(nil)
	_ document.HistoryPurger = (*FakeDocumentStore)(nil)
)

// --- FakeSpatial (query.SpatialQuerier) -------------------------------------

// geoEntry is one stored point: parsed coordinates, its SRID, and metadata.
// Non-point WKT is stored with NaN coordinates so point queries never match it.
type geoEntry struct {
	x, y, z float64
	srid    int
	meta    map[string]any
	scope   string
}

// FakeSpatial is an exact in-memory geometry store that implements
// query.SpatialQuerier. It is tenant-scoped via ctx and safe for concurrent
// use. Distance computation is haversine for SRID 4326, planar Euclidean
// otherwise.
type FakeSpatial struct {
	mu   sync.RWMutex
	data map[string]map[string]map[string]geoEntry // tenant -> entity -> id
}

var _ query.SpatialQuerier = (*FakeSpatial)(nil)

// Upsert implements query.SpatialQuerier.
func (f *FakeSpatial) Upsert(ctx context.Context, entity, id string, geom query.Geometry, meta map[string]any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	x, y, z, ok := parseWKTPoint(geom.WKT)
	if !ok {
		x, y, z = math.NaN(), math.NaN(), math.NaN()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.data[tid] == nil {
		f.data[tid] = map[string]map[string]geoEntry{}
	}
	if f.data[tid][entity] == nil {
		f.data[tid][entity] = map[string]geoEntry{}
	}
	f.data[tid][entity][id] = geoEntry{x: x, y: y, z: z, srid: geom.SRID, meta: meta, scope: tenant.ScopeOrEmpty(ctx)}
	return nil
}

// Delete implements query.SpatialQuerier.
func (f *FakeSpatial) Delete(ctx context.Context, entity, id string) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if m := f.data[tid][entity]; m != nil {
		delete(m, id)
	}
	return nil
}

// Get implements query.SpatialQuerier. Returns ok=false (nil error) when the
// id is absent, out of scope, or stored as a non-point (NaN) geometry.
func (f *FakeSpatial) Get(ctx context.Context, entity, id string) (geom query.Geometry, meta map[string]any, ok bool, err error) {
	tid, rerr := tenant.Require(ctx)
	if rerr != nil {
		return query.Geometry{}, nil, false, rerr
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	e, found := f.data[tid][entity][id]
	if !found || !scopeVisible(ctx, e.scope) || math.IsNaN(e.x) {
		return query.Geometry{}, nil, false, nil
	}
	return query.Geometry{WKT: fmt.Sprintf("POINT (%v %v)", e.x, e.y), SRID: e.srid}, e.meta, true, nil
}

// Within implements query.SpatialQuerier. Results are scanned into
// *[]query.SpatialMatch, nearest-first; ties break by ID.
func (f *FakeSpatial) Within(ctx context.Context, q query.SpatialQuery, into any) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	dest, ok := into.(*[]query.SpatialMatch)
	if !ok {
		return fmt.Errorf("fabriq: FakeSpatial.Within scans into *[]query.SpatialMatch, got %T", into)
	}
	cx, cy, cz, ok := parseWKTPoint(q.Center.WKT)
	if !ok {
		return fmt.Errorf("fabriq: FakeSpatial center is not a parseable POINT: %q", q.Center.WKT)
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	var matches []query.SpatialMatch
	for id, e := range f.data[tid][q.Entity] {
		if !scopeVisible(ctx, e.scope) {
			continue
		}
		if math.IsNaN(e.x) {
			continue
		}
		if !metaMatchesFilter(e.meta, q.Filter) {
			continue
		}
		var d float64
		if q.Center.SRID == 4326 {
			d = haversineM(cy, cx, e.y, e.x) // lat=y, lon=x
		} else {
			dx, dy, dz := e.x-cx, e.y-cy, e.z-cz
			d = math.Sqrt(dx*dx + dy*dy + dz*dz)
		}
		if d <= q.RadiusM {
			matches = append(matches, query.SpatialMatch{ID: id, DistanceM: d, Meta: e.meta})
		}
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].DistanceM != matches[j].DistanceM {
			return matches[i].DistanceM < matches[j].DistanceM
		}
		return matches[i].ID < matches[j].ID
	})
	k := q.K
	if k > 0 && len(matches) > k {
		matches = matches[:k]
	}
	*dest = append(*dest, matches...)
	return nil
}

// parseWKTPoint parses "POINT (x y)", "POINT Z (x y z)", "POINTZ(x y z)"
// (case-insensitive, flexible spacing). Returns ok=false for non-point WKT.
func parseWKTPoint(wkt string) (x, y, z float64, ok bool) {
	s := strings.ToUpper(strings.TrimSpace(wkt))
	if !strings.HasPrefix(s, "POINT") {
		return 0, 0, 0, false
	}
	open := strings.IndexByte(s, '(')
	closeIdx := strings.IndexByte(s, ')')
	if open < 0 || closeIdx < open {
		return 0, 0, 0, false
	}
	fields := strings.Fields(s[open+1 : closeIdx])
	if len(fields) < 2 {
		return 0, 0, 0, false
	}
	xf, e1 := strconv.ParseFloat(fields[0], 64)
	yf, e2 := strconv.ParseFloat(fields[1], 64)
	if e1 != nil || e2 != nil {
		return 0, 0, 0, false
	}
	zf := 0.0
	if len(fields) >= 3 {
		if zz, e3 := strconv.ParseFloat(fields[2], 64); e3 == nil {
			zf = zz
		}
	}
	return xf, yf, zf, true
}

// metaMatchesFilter reports whether meta satisfies every k=v in filter
// (stringified equality). An empty/nil filter always matches.
func metaMatchesFilter(meta map[string]any, filter map[string]string) bool {
	for k, v := range filter {
		mv, ok := meta[k]
		if !ok || fmt.Sprintf("%v", mv) != v {
			return false
		}
	}
	return true
}

// haversineM returns great-circle distance in metres between two lat/lon points.
func haversineM(lat1, lon1, lat2, lon2 float64) float64 {
	const R = 6371000.0
	rad := math.Pi / 180
	dLat := (lat2 - lat1) * rad
	dLon := (lon2 - lon1) * rad
	a := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(lat1*rad)*math.Cos(lat2*rad)*math.Sin(dLon/2)*math.Sin(dLon/2)
	return R * 2 * math.Atan2(math.Sqrt(a), math.Sqrt(1-a))
}

// --- FakeBlob (blob.Store) --------------------------------------------------

// FakeBlob is an in-memory, tenant-scoped blob.Store for tests. It implements
// only the core Store surface — no capability sub-interfaces — so Caps reports
// all false and capability-gated conformance cases skip.
type FakeBlob struct {
	mu   sync.RWMutex
	data map[string]map[string]fakeBlobObj // tenant -> key -> object
}

type fakeBlobObj struct {
	body        []byte
	contentType string
	modifiedAt  time.Time
}

// NewFakeBlob creates an empty in-memory blob store.
func NewFakeBlob() *FakeBlob {
	return &FakeBlob{data: map[string]map[string]fakeBlobObj{}}
}

var _ blob.Store = (*FakeBlob)(nil)

func (f *FakeBlob) Put(ctx context.Context, key string, r io.Reader, o blob.PutOpts) (blob.ObjectInfo, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return blob.ObjectInfo{}, err
	}
	body, err := io.ReadAll(r)
	if err != nil {
		return blob.ObjectInfo{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.data[tid] == nil {
		f.data[tid] = map[string]fakeBlobObj{}
	}
	obj := fakeBlobObj{body: body, contentType: o.ContentType, modifiedAt: time.Unix(0, 0).UTC()}
	f.data[tid][key] = obj
	return f.info(key, obj), nil
}

func (f *FakeBlob) Get(ctx context.Context, key string) (io.ReadCloser, blob.ObjectInfo, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, blob.ObjectInfo{}, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	obj, ok := f.data[tid][key]
	if !ok {
		return nil, blob.ObjectInfo{}, fabriqerr.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), obj.body...))), f.info(key, obj), nil
}

func (f *FakeBlob) Head(ctx context.Context, key string) (blob.ObjectInfo, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return blob.ObjectInfo{}, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	obj, ok := f.data[tid][key]
	if !ok {
		return blob.ObjectInfo{}, fabriqerr.ErrNotFound
	}
	return f.info(key, obj), nil
}

func (f *FakeBlob) Delete(ctx context.Context, key string) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.data[tid], key)
	return nil
}

func (f *FakeBlob) List(ctx context.Context, prefix string) ([]blob.ObjectInfo, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	var out []blob.ObjectInfo
	for k, obj := range f.data[tid] {
		if strings.HasPrefix(k, prefix) {
			out = append(out, f.info(k, obj))
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (f *FakeBlob) Copy(ctx context.Context, srcKey, dstKey string) (blob.ObjectInfo, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return blob.ObjectInfo{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	obj, ok := f.data[tid][srcKey]
	if !ok {
		return blob.ObjectInfo{}, fabriqerr.ErrNotFound
	}
	cp := fakeBlobObj{body: append([]byte(nil), obj.body...), contentType: obj.contentType, modifiedAt: obj.modifiedAt}
	f.data[tid][dstKey] = cp
	return f.info(dstKey, cp), nil
}

func (f *FakeBlob) Capabilities() blob.Caps { return blob.Caps{} }

func (f *FakeBlob) info(key string, obj fakeBlobObj) blob.ObjectInfo {
	return blob.ObjectInfo{
		Key:         key,
		Size:        int64(len(obj.body)),
		Checksum:    "",
		ContentType: obj.contentType,
		ModifiedAt:  obj.modifiedAt,
	}
}
