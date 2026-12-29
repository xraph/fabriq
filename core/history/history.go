// Package history defines fabriq's opt-in aggregate version history port,
// write-side LifecycleHook recorder, time-travel lookups, and copy-on-write
// tenant branching over RelationalQuerier. It stays pure Go with zero driver
// dependencies.
package history

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// VersionRecord is one immutable snapshot of an aggregate version written when
// an opted-in entity changes.
type VersionRecord struct {
	TenantID   string          `json:"tenant_id"`
	Entity     string          `json:"entity"`
	AggID      string          `json:"agg_id"`
	Version    int64           `json:"version"`
	Op         string          `json:"op"`
	Deleted    bool            `json:"deleted"`
	Payload    json.RawMessage `json:"payload"`
	EventID    string          `json:"event_id,omitempty"`
	RecordedAt time.Time       `json:"recorded_at"`
}

// HistoryStore persists and queries immutable aggregate version snapshots.
// Every method is tenant-scoped via ctx (tenant.Require).
//
//nolint:revive // HistoryStore is the mandated public port name.
type HistoryStore interface {
	// Record persists one aggregate version snapshot.
	Record(ctx context.Context, rec VersionRecord) error

	// GetAsOfVersion returns the latest snapshot for (entity, aggID) whose
	// version is <= version, or *fabriqerr.NotFoundError if absent.
	GetAsOfVersion(ctx context.Context, entity, aggID string, version int64) (VersionRecord, error)

	// GetAsOfTime returns the latest snapshot for (entity, aggID) whose
	// recorded_at is <= at, or *fabriqerr.NotFoundError if absent.
	GetAsOfTime(ctx context.Context, entity, aggID string, at time.Time) (VersionRecord, error)

	// ListVersions returns snapshots for (entity, aggID) ordered by version ASC.
	ListVersions(ctx context.Context, entity, aggID string) ([]VersionRecord, error)
}

// TxHistoryRecorder is optionally implemented by HistoryStore adapters that
// write history rows atomically inside command.Tx via tx.Exec.
type TxHistoryRecorder interface {
	RecordTx(ctx context.Context, tx command.Tx, rec VersionRecord) error
}

// EntityHistoryLister is optionally implemented by HistoryStore adapters to
// list the latest snapshot per aggregate of an entity as of a timestamp.
type EntityHistoryLister interface {
	ListAsOfTime(ctx context.Context, entity string, at time.Time) ([]VersionRecord, error)
}

// HookOption configures the history LifecycleHook.
type HookOption func(*LifecycleHook)

// WithEntities opts the named entities into version history recording.
func WithEntities(entities ...string) HookOption {
	return func(h *LifecycleHook) {
		for _, name := range entities {
			if name != "" {
				h.entities[name] = struct{}{}
			}
		}
	}
}

// WithEntityFilter supplies a custom opt-in predicate over registered entities.
func WithEntityFilter(fn func(*registry.Entity) bool) HookOption {
	return func(h *LifecycleHook) { h.filter = fn }
}

// LifecycleHook records immutable aggregate version snapshots atomically for
// opted-in entities. History is deny-by-default: entities not matched by
// WithEntities or WithEntityFilter are ignored.
type LifecycleHook struct {
	store    HistoryStore
	entities map[string]struct{}
	filter   func(*registry.Entity) bool
}

var _ command.LifecycleHook = (*LifecycleHook)(nil)

// NewLifecycleHook constructs an opt-in history-recording LifecycleHook.
func NewLifecycleHook(store HistoryStore, opts ...HookOption) *LifecycleHook {
	h := &LifecycleHook{
		store:    store,
		entities: make(map[string]struct{}),
	}
	for _, opt := range opts {
		opt(h)
	}
	return h
}

// OnChange implements command.LifecycleHook.
func (h *LifecycleHook) OnChange(ctx context.Context, tx command.Tx, change command.Change) error {
	if h.store == nil || change.Entity == nil || !h.enabled(change.Entity) {
		return nil
	}
	tid := change.Envelope.TenantID
	if tid == "" {
		resolved, err := tenant.Require(ctx)
		if err != nil {
			return err
		}
		tid = resolved
	}
	payload := append(json.RawMessage(nil), change.Envelope.Payload...)
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	rec := VersionRecord{
		TenantID:   tid,
		Entity:     change.Entity.Spec.Name,
		AggID:      change.Envelope.AggID,
		Version:    change.Envelope.Version,
		Op:         change.Op.Verb(),
		Deleted:    change.Op == command.OpDelete,
		Payload:    payload,
		EventID:    change.Envelope.ID,
		RecordedAt: change.Envelope.At.UTC(),
	}
	if tx != nil {
		if txRec, ok := h.store.(TxHistoryRecorder); ok {
			return txRec.RecordTx(ctx, tx, rec)
		}
	}
	return h.store.Record(ctx, rec)
}

func (h *LifecycleHook) enabled(ent *registry.Entity) bool {
	if _, ok := h.entities[ent.Spec.Name]; ok {
		return true
	}
	if h.filter != nil {
		return h.filter(ent)
	}
	return false
}

// MemoryHistoryStore is a thread-safe in-memory HistoryStore and
// EntityHistoryLister for unit tests and local single-process usage.
type MemoryHistoryStore struct {
	mu      sync.RWMutex
	records map[string]map[string]map[string][]VersionRecord // tenant -> entity -> aggID -> sorted versions
}

var (
	_ HistoryStore        = (*MemoryHistoryStore)(nil)
	_ EntityHistoryLister = (*MemoryHistoryStore)(nil)
)

// NewMemoryHistoryStore returns an empty in-memory history store.
func NewMemoryHistoryStore() *MemoryHistoryStore {
	return &MemoryHistoryStore{
		records: make(map[string]map[string]map[string][]VersionRecord),
	}
}

// Record stores one aggregate version snapshot.
func (s *MemoryHistoryStore) Record(ctx context.Context, rec VersionRecord) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	if rec.TenantID != "" && rec.TenantID != tid {
		return fmt.Errorf("fabriq: history tenant mismatch: record %q != context %q", rec.TenantID, tid)
	}
	rec.TenantID = tid
	rec.RecordedAt = rec.RecordedAt.UTC()
	rec.Payload = normalizePayload(rec.Payload)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.records[tid] == nil {
		s.records[tid] = make(map[string]map[string][]VersionRecord)
	}
	if s.records[tid][rec.Entity] == nil {
		s.records[tid][rec.Entity] = make(map[string][]VersionRecord)
	}
	list := s.records[tid][rec.Entity][rec.AggID]
	for _, existing := range list {
		if existing.Version == rec.Version {
			return fmt.Errorf("fabriq: duplicate history version %s/%s@%d", rec.Entity, rec.AggID, rec.Version)
		}
	}
	list = append(list, rec)
	sort.Slice(list, func(i, j int) bool { return list[i].Version < list[j].Version })
	s.records[tid][rec.Entity][rec.AggID] = list
	return nil
}

// GetAsOfVersion returns the latest version <= version for (entity, aggID).
func (s *MemoryHistoryStore) GetAsOfVersion(ctx context.Context, entity, aggID string, version int64) (VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return VersionRecord{}, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.recordsFor(tid, entity, aggID)
	var best VersionRecord
	found := false
	for _, rec := range list {
		if rec.Version <= version {
			best = rec
			found = true
		}
	}
	if !found {
		return VersionRecord{}, &fabriqerr.NotFoundError{Entity: entity, ID: aggID}
	}
	best.Payload = normalizePayload(best.Payload)
	return best, nil
}

// GetAsOfTime returns the latest version recorded at or before at.
func (s *MemoryHistoryStore) GetAsOfTime(ctx context.Context, entity, aggID string, at time.Time) (VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return VersionRecord{}, err
	}
	cutoff := at.UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, found := latestAsOf(s.recordsFor(tid, entity, aggID), cutoff)
	if !found {
		return VersionRecord{}, &fabriqerr.NotFoundError{Entity: entity, ID: aggID}
	}
	rec.Payload = normalizePayload(rec.Payload)
	return rec, nil
}

// ListVersions returns all snapshots for (entity, aggID) ordered by version ASC.
func (s *MemoryHistoryStore) ListVersions(ctx context.Context, entity, aggID string) ([]VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := s.recordsFor(tid, entity, aggID)
	out := make([]VersionRecord, len(list))
	for i, rec := range list {
		rec.Payload = normalizePayload(rec.Payload)
		out[i] = rec
	}
	return out, nil
}

// ListAsOfTime returns the latest snapshot per aggregate of entity as of at.
func (s *MemoryHistoryStore) ListAsOfTime(ctx context.Context, entity string, at time.Time) ([]VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	cutoff := at.UTC()
	s.mu.RLock()
	defer s.mu.RUnlock()
	byAgg := s.records[tid][entity]
	if len(byAgg) == 0 {
		return nil, nil
	}
	ids := make([]string, 0, len(byAgg))
	for id := range byAgg {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	out := make([]VersionRecord, 0, len(ids))
	for _, id := range ids {
		if rec, found := latestAsOf(byAgg[id], cutoff); found {
			rec.Payload = normalizePayload(rec.Payload)
			out = append(out, rec)
		}
	}
	return out, nil
}

func (s *MemoryHistoryStore) recordsFor(tid, entity, aggID string) []VersionRecord {
	if s.records[tid] == nil || s.records[tid][entity] == nil {
		return nil
	}
	return s.records[tid][entity][aggID]
}

func latestAsOf(list []VersionRecord, cutoff time.Time) (VersionRecord, bool) {
	var best VersionRecord
	found := false
	for _, rec := range list {
		if rec.RecordedAt.After(cutoff) {
			continue
		}
		if !found || rec.RecordedAt.After(best.RecordedAt) || (rec.RecordedAt.Equal(best.RecordedAt) && rec.Version > best.Version) {
			best = rec
			found = true
		}
	}
	return best, found
}

func normalizePayload(in json.RawMessage) json.RawMessage {
	if len(in) == 0 {
		return json.RawMessage(`{}`)
	}
	out := make(json.RawMessage, len(in))
	copy(out, in)
	return out
}
