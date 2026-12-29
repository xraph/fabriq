// Package reactor provides durable event reactors, receipt-based
// deduplication, non-blocking dead-letter queue (DLQ) parking, replay, and
// compensating sagas built over projection.Source.
//
// Reactors are pure orchestration over fabriq's core ports and carry zero
// storage-driver dependencies. Durable receipt and DLQ stores live in
// adapters/postgres (with in-memory reference implementations here for tests
// and local runs).
package reactor

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
)

// Default retry parameters applied by RetryPolicy.Normalized.
const (
	DefaultMaxAttempts    = 3
	DefaultInitialBackoff = 50 * time.Millisecond
	DefaultMaxBackoff     = 5 * time.Second
	DefaultMultiplier     = 2.0
)

// HandlerFunc processes a single domain event inside a tenant-scoped context.
type HandlerFunc func(ctx context.Context, env event.Envelope) error

// RetryPolicy configures exponential backoff retries before an event is parked
// in the reactor's dead-letter queue.
type RetryPolicy struct {
	// MaxAttempts is the total number of handler invocations (including the
	// initial try) before parking the event in the DLQ.
	MaxAttempts int

	// InitialBackoff is the delay after the first failed attempt.
	InitialBackoff time.Duration

	// MaxBackoff caps the computed exponential delay.
	MaxBackoff time.Duration

	// Multiplier scales the backoff after each subsequent failure.
	Multiplier float64
}

// Normalized returns a copy of p with zero-valued fields filled from defaults.
func (p RetryPolicy) Normalized() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	if p.InitialBackoff <= 0 {
		p.InitialBackoff = DefaultInitialBackoff
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = DefaultMaxBackoff
	}
	if p.MaxBackoff < p.InitialBackoff {
		p.MaxBackoff = p.InitialBackoff
	}
	if p.Multiplier <= 0 {
		p.Multiplier = DefaultMultiplier
	}
	return p
}

// Validate rejects negative retry parameters.
func (p RetryPolicy) Validate() error {
	if p.MaxAttempts < 0 {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "retry max attempts must not be negative")
	}
	if p.InitialBackoff < 0 || p.MaxBackoff < 0 {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "retry backoff must not be negative")
	}
	if p.Multiplier < 0 {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "retry multiplier must not be negative")
	}
	return nil
}

// Delay returns the wait duration following the given 1-indexed failed attempt.
func (p RetryPolicy) Delay(attempt int) time.Duration {
	norm := p.Normalized()
	if attempt <= 1 {
		return norm.InitialBackoff
	}
	delay := float64(norm.InitialBackoff)
	capDur := float64(norm.MaxBackoff)
	for i := 1; i < attempt; i++ {
		delay *= norm.Multiplier
		if delay >= capDur {
			return norm.MaxBackoff
		}
	}
	return time.Duration(delay)
}

// Spec declares one durable event reactor.
type Spec struct {
	// Name uniquely identifies the reactor (used for receipts, DLQ, and admin routes).
	Name string

	// Group overrides the consumer group name; defaults to "reactor:<Name>".
	Group string

	// EventTypes restricts delivery to matching envelope types when non-empty.
	EventTypes []string

	// Aggregates restricts delivery to matching aggregate names when non-empty.
	Aggregates []string

	// Retry tunes exponential backoff retries before DLQ parking.
	Retry RetryPolicy

	// Handle executes the reactor side effect for matching events.
	Handle HandlerFunc
}

// Validate verifies required fields and retry parameters.
func (s Spec) Validate() error {
	if s.Name == "" {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "reactor name is required")
	}
	if s.Handle == nil {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "reactor handler is required")
	}
	return s.Retry.Validate()
}

// ConsumerGroup returns the configured consumer group or "reactor:<Name>".
func (s Spec) ConsumerGroup() string {
	if s.Group != "" {
		return s.Group
	}
	return "reactor:" + s.Name
}

// Matches reports whether env passes the spec's aggregate and event-type filters.
func (s Spec) Matches(env event.Envelope) bool {
	if len(s.Aggregates) > 0 && !slices.Contains(s.Aggregates, env.Aggregate) {
		return false
	}
	if len(s.EventTypes) > 0 && !slices.Contains(s.EventTypes, env.Type) {
		return false
	}
	return true
}

// Status reports a reactor's configuration and runtime counters.
type Status struct {
	Name         string    `json:"name"`
	Group        string    `json:"group"`
	EventTypes   []string  `json:"eventTypes,omitempty"`
	Aggregates   []string  `json:"aggregates,omitempty"`
	MaxAttempts  int       `json:"maxAttempts"`
	Processed    int64     `json:"processed"`
	Deduplicated int64     `json:"deduplicated"`
	Retried      int64     `json:"retried"`
	Parked       int64     `json:"parked"`
	Replayed     int64     `json:"replayed"`
	LastError    string    `json:"lastError,omitempty"`
	LastErrorAt  time.Time `json:"lastErrorAt,omitempty"`
	LastEventID  string    `json:"lastEventId,omitempty"`
}

// ReceiptStore tracks processed event IDs per reactor so redeliveries are
// deduplicated durably.
type ReceiptStore interface {
	// HasReceipt reports whether reactorName has already completed eventID.
	HasReceipt(ctx context.Context, reactorName, eventID string) (bool, error)

	// RecordReceipt durably records completion of eventID by reactorName.
	// Implementations must be idempotent on (reactorName, eventID).
	RecordReceipt(ctx context.Context, reactorName, eventID, tenantID string, at time.Time) error
}

// Registry stores reactor specs keyed by unique reactor name.
type Registry struct {
	mu    sync.RWMutex
	specs map[string]Spec
}

// NewRegistry returns an empty reactor spec registry.
func NewRegistry() *Registry {
	return &Registry{specs: make(map[string]Spec)}
}

// Register validates and adds spec, rejecting duplicate names.
func (r *Registry) Register(spec Spec) error {
	if err := spec.Validate(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.specs[spec.Name]; exists {
		return fmt.Errorf("fabriq: reactor %q already registered", spec.Name)
	}
	r.specs[spec.Name] = spec
	return nil
}

// Get returns the registered spec for name, if present.
func (r *Registry) Get(name string) (Spec, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	spec, ok := r.specs[name]
	return spec, ok
}

// List returns all registered specs sorted by name.
func (r *Registry) List() []Spec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Spec, 0, len(r.specs))
	for _, spec := range r.specs {
		out = append(out, spec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}
