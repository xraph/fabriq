package reactor

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
)

// DLQStatus enumerates the lifecycle states of a parked dead-letter entry.
type DLQStatus string

const (
	// DLQStatusPending marks an entry awaiting operator inspection or replay.
	DLQStatusPending DLQStatus = "pending"

	// DLQStatusReplayed marks an entry successfully replayed through its reactor.
	DLQStatusReplayed DLQStatus = "replayed"

	// DLQStatusResolved marks an entry manually closed without replay.
	DLQStatusResolved DLQStatus = "resolved"
)

// Default and maximum page sizes for DLQ listing.
const (
	DefaultDLQLimit = 50
	MaxDLQLimit     = 200
)

// DLQEntry stores one event parked after exhausting reactor retries or failing
// tenant validation.
type DLQEntry struct {
	ID         string         `json:"id"`
	Reactor    string         `json:"reactor"`
	TenantID   string         `json:"tenantId"`
	EventID    string         `json:"eventId"`
	Aggregate  string         `json:"aggregate"`
	AggID      string         `json:"aggId"`
	Version    int64          `json:"version"`
	EventType  string         `json:"eventType"`
	StreamID   string         `json:"streamId,omitempty"`
	Envelope   event.Envelope `json:"envelope"`
	Error      string         `json:"error"`
	Attempts   int            `json:"attempts"`
	Status     DLQStatus      `json:"status"`
	ParkedAt   time.Time      `json:"parkedAt"`
	ReplayedAt *time.Time     `json:"replayedAt,omitempty"`
}

// DLQFilter narrows DLQStore.List queries. Cursor performs keyset pagination
// over entry IDs in descending ULID order (newest first).
type DLQFilter struct {
	Reactor  string
	TenantID string
	Status   DLQStatus
	Limit    int
	Cursor   string
}

// Normalized clamps Limit into [1, MaxDLQLimit], applying DefaultDLQLimit when zero.
func (f DLQFilter) Normalized() DLQFilter {
	if f.Limit <= 0 {
		f.Limit = DefaultDLQLimit
	}
	if f.Limit > MaxDLQLimit {
		f.Limit = MaxDLQLimit
	}
	return f
}

// DLQStore persists dead-letter entries for durable inspection and replay.
type DLQStore interface {
	// Park durably records a failed event entry.
	Park(ctx context.Context, entry DLQEntry) error

	// Get loads one entry scoped strictly to (reactorName, tenantID, id).
	Get(ctx context.Context, reactorName, tenantID, id string) (DLQEntry, error)

	// List returns entries matching filter ordered by ID descending.
	List(ctx context.Context, filter DLQFilter) ([]DLQEntry, error)

	// Count returns the number of entries matching (reactorName, tenantID, status).
	// An empty status counts entries across all statuses.
	Count(ctx context.Context, reactorName, tenantID string, status DLQStatus) (int64, error)

	// MarkReplayed transitions an entry to DLQStatusReplayed with timestamp at.
	MarkReplayed(ctx context.Context, reactorName, tenantID, id string, at time.Time) error
}

// ValidDLQStatus reports whether s is a recognized DLQStatus value.
func ValidDLQStatus(s DLQStatus) bool {
	return s == DLQStatusPending || s == DLQStatusReplayed || s == DLQStatusResolved
}

// MemoryReceiptStore is an in-memory ReceiptStore for unit tests and local runs.
type MemoryReceiptStore struct {
	mu      sync.RWMutex
	entries map[string]time.Time
}

// NewMemoryReceiptStore returns an empty in-memory ReceiptStore.
func NewMemoryReceiptStore() *MemoryReceiptStore {
	return &MemoryReceiptStore{entries: make(map[string]time.Time)}
}

func receiptKey(reactorName, eventID string) string {
	return reactorName + "\x00" + eventID
}

// HasReceipt implements ReceiptStore.
func (s *MemoryReceiptStore) HasReceipt(_ context.Context, reactorName, eventID string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.entries[receiptKey(reactorName, eventID)]
	return ok, nil
}

// RecordReceipt implements ReceiptStore.
func (s *MemoryReceiptStore) RecordReceipt(_ context.Context, reactorName, eventID, _ string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := receiptKey(reactorName, eventID)
	if _, exists := s.entries[k]; !exists {
		s.entries[k] = at
	}
	return nil
}

// MemoryDLQStore is an in-memory DLQStore for unit tests and local runs.
type MemoryDLQStore struct {
	mu      sync.RWMutex
	entries map[string]DLQEntry
}

// NewMemoryDLQStore returns an empty in-memory DLQStore.
func NewMemoryDLQStore() *MemoryDLQStore {
	return &MemoryDLQStore{entries: make(map[string]DLQEntry)}
}

// Park implements DLQStore.
func (s *MemoryDLQStore) Park(_ context.Context, entry DLQEntry) error {
	if entry.ID == "" {
		entry.ID = event.NewID()
	}
	if entry.Status == "" {
		entry.Status = DLQStatusPending
	}
	if entry.ParkedAt.IsZero() {
		entry.ParkedAt = time.Now().UTC()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[entry.ID] = cloneDLQEntry(entry)
	return nil
}

// Get implements DLQStore.
func (s *MemoryDLQStore) Get(_ context.Context, reactorName, tenantID, id string) (DLQEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	entry, ok := s.entries[id]
	if !ok || entry.Reactor != reactorName || entry.TenantID != tenantID {
		return DLQEntry{}, &fabriqerr.NotFoundError{Entity: "reactor_dlq", ID: id}
	}
	return cloneDLQEntry(entry), nil
}

// List implements DLQStore.
func (s *MemoryDLQStore) List(_ context.Context, filter DLQFilter) ([]DLQEntry, error) {
	norm := filter.Normalized()
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]DLQEntry, 0)
	for _, entry := range s.entries {
		if norm.Reactor != "" && entry.Reactor != norm.Reactor {
			continue
		}
		if norm.TenantID != "" && entry.TenantID != norm.TenantID {
			continue
		}
		if norm.Status != "" && entry.Status != norm.Status {
			continue
		}
		if norm.Cursor != "" && entry.ID >= norm.Cursor {
			continue
		}
		out = append(out, cloneDLQEntry(entry))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	if len(out) > norm.Limit {
		out = out[:norm.Limit]
	}
	return out, nil
}

// Count implements DLQStore.
func (s *MemoryDLQStore) Count(_ context.Context, reactorName, tenantID string, status DLQStatus) (int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var n int64
	for _, entry := range s.entries {
		if reactorName != "" && entry.Reactor != reactorName {
			continue
		}
		if tenantID != "" && entry.TenantID != tenantID {
			continue
		}
		if status != "" && entry.Status != status {
			continue
		}
		n++
	}
	return n, nil
}

// MarkReplayed implements DLQStore.
func (s *MemoryDLQStore) MarkReplayed(_ context.Context, reactorName, tenantID, id string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[id]
	if !ok || entry.Reactor != reactorName || entry.TenantID != tenantID {
		return &fabriqerr.NotFoundError{Entity: "reactor_dlq", ID: id}
	}
	replayedAt := at
	entry.Status = DLQStatusReplayed
	entry.ReplayedAt = &replayedAt
	s.entries[id] = entry
	return nil
}

func cloneDLQEntry(e DLQEntry) DLQEntry {
	if e.ReplayedAt != nil {
		ts := *e.ReplayedAt
		e.ReplayedAt = &ts
	}
	return e
}
