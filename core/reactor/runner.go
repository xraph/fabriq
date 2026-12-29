package reactor

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/telemetry"
	"github.com/xraph/fabriq/core/tenant"
)

// RunnerOption customizes a Runner.
type RunnerOption func(*Runner)

// WithClock overrides the clock used for receipt and DLQ timestamps.
func WithClock(now func() time.Time) RunnerOption {
	return func(r *Runner) {
		if now != nil {
			r.now = now
		}
	}
}

// WithSleep overrides the backoff sleep function (used in deterministic tests).
func WithSleep(fn func(ctx context.Context, d time.Duration) error) RunnerOption {
	return func(r *Runner) {
		if fn != nil {
			r.sleep = fn
		}
	}
}

// Runner consumes a projection.Source for one reactor spec, applying receipt
// deduplication, exponential backoff retries, non-blocking DLQ parking, and
// manual replay.
type Runner struct {
	spec     Spec
	retry    RetryPolicy
	source   projection.Source
	receipts ReceiptStore
	dlq      DLQStore
	now      func() time.Time
	sleep    func(ctx context.Context, d time.Duration) error

	processed    atomic.Int64
	deduplicated atomic.Int64
	retried      atomic.Int64
	parked       atomic.Int64
	replayed     atomic.Int64

	mu          sync.RWMutex
	lastError   string
	lastErrorAt time.Time
	lastEventID string
}

// NewRunner validates spec and constructs a durable reactor Runner.
func NewRunner(spec Spec, src projection.Source, receipts ReceiptStore, dlq DLQStore, opts ...RunnerOption) (*Runner, error) {
	if err := spec.Validate(); err != nil {
		return nil, err
	}
	if src == nil || receipts == nil || dlq == nil {
		return nil, fabriqerr.New(fabriqerr.CodeInvalidInput, "reactor runner requires source, receipt store, and DLQ store")
	}
	r := &Runner{
		spec:     spec,
		retry:    spec.Retry.Normalized(),
		source:   src,
		receipts: receipts,
		dlq:      dlq,
		now:      time.Now,
		sleep:    sleepContext,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r, nil
}

// Spec returns the reactor specification.
func (r *Runner) Spec() Spec { return r.spec }

// Run ensures the consumer group and processes envelopes until ctx ends.
func (r *Runner) Run(ctx context.Context, consumer string) error {
	ctx = telemetry.Detach(ctx)
	group := r.spec.ConsumerGroup()
	if err := r.source.EnsureGroup(ctx, group); err != nil {
		return err
	}
	return r.source.Consume(ctx, group, consumer, func(streamID string, env event.Envelope) error {
		return r.Handle(ctx, streamID, env)
	})
}

// Handle processes a single envelope with deduplication, retry, and
// non-blocking DLQ parking. Returning nil acknowledges the stream entry; an
// error is returned only for transient infrastructure failures (receipt or DLQ
// store errors) or context cancellation during shutdown.
func (r *Runner) Handle(ctx context.Context, streamID string, env event.Envelope) error {
	if !r.spec.Matches(env) {
		return nil
	}

	tctx, terr := tenant.WithTenant(ctx, env.TenantID)
	if terr != nil {
		// Un-derivable tenant is a permanent poison pill; park it so the stream advances.
		return r.parkEntry(ctx, streamID, env, terr, 1)
	}

	seen, rerr := r.receipts.HasReceipt(tctx, r.spec.Name, env.ID)
	if rerr != nil {
		return rerr
	}
	if seen {
		r.deduplicated.Add(1)
		return nil
	}

	sctx, span := telemetry.StartConsumer(tctx, "run reactor event", env.Traceparent,
		telemetry.AttrConsumerGroup.String(r.spec.ConsumerGroup()),
		telemetry.AttrEntity.String(env.Aggregate),
	)
	defer span.End()

	var lastErr error
	for attempt := 1; attempt <= r.retry.MaxAttempts; attempt++ {
		lastErr = r.spec.Handle(sctx, env)
		if lastErr == nil {
			if cerr := r.receipts.RecordReceipt(tctx, r.spec.Name, env.ID, env.TenantID, r.now().UTC()); cerr != nil {
				telemetry.Fail(span, "record receipt failed", cerr)
				return cerr
			}
			r.processed.Add(1)
			r.mu.Lock()
			r.lastEventID = env.ID
			r.mu.Unlock()
			return nil
		}

		r.recordError(lastErr)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt < r.retry.MaxAttempts {
			r.retried.Add(1)
			if serr := r.sleep(ctx, r.retry.Delay(attempt)); serr != nil {
				return serr
			}
		}
	}

	telemetry.Fail(span, "parked in dlq", lastErr)
	return r.parkEntry(tctx, streamID, env, lastErr, r.retry.MaxAttempts)
}

func (r *Runner) parkEntry(ctx context.Context, streamID string, env event.Envelope, cause error, attempts int) error {
	errMsg := ""
	if cause != nil {
		errMsg = cause.Error()
	}
	entry := DLQEntry{
		ID:        event.NewID(),
		Reactor:   r.spec.Name,
		TenantID:  env.TenantID,
		EventID:   env.ID,
		Aggregate: env.Aggregate,
		AggID:     env.AggID,
		Version:   env.Version,
		EventType: env.Type,
		StreamID:  streamID,
		Envelope:  env,
		Error:     errMsg,
		Attempts:  attempts,
		Status:    DLQStatusPending,
		ParkedAt:  r.now().UTC(),
	}
	if perr := r.dlq.Park(ctx, entry); perr != nil {
		return perr
	}
	r.parked.Add(1)
	return nil
}

// ReplayDLQ re-executes a parked DLQ entry for tenantID. If the handler
// succeeds, the receipt is recorded idempotently and the entry is marked
// replayed. Already-replayed entries return CodeAlreadyExists.
func (r *Runner) ReplayDLQ(ctx context.Context, tenantID, dlqID string) (DLQEntry, error) {
	tctx, terr := tenant.WithTenant(ctx, tenantID)
	if terr != nil {
		return DLQEntry{}, fabriqerr.New(fabriqerr.CodeInvalidInput, "valid tenant id is required")
	}

	entry, gerr := r.dlq.Get(tctx, r.spec.Name, tenantID, dlqID)
	if gerr != nil {
		return DLQEntry{}, gerr
	}
	if entry.Status == DLQStatusReplayed {
		return DLQEntry{}, fabriqerr.New(fabriqerr.CodeAlreadyExists,
			"DLQ entry already replayed.",
			fabriqerr.WithEntity("reactor_dlq", dlqID))
	}

	seen, rerr := r.receipts.HasReceipt(tctx, r.spec.Name, entry.EventID)
	if rerr != nil {
		return DLQEntry{}, rerr
	}
	if !seen {
		if herr := r.spec.Handle(tctx, entry.Envelope); herr != nil {
			r.recordError(herr)
			return DLQEntry{}, herr
		}
		if cerr := r.receipts.RecordReceipt(tctx, r.spec.Name, entry.EventID, tenantID, r.now().UTC()); cerr != nil {
			return DLQEntry{}, cerr
		}
	}

	now := r.now().UTC()
	if merr := r.dlq.MarkReplayed(tctx, r.spec.Name, tenantID, dlqID, now); merr != nil {
		return DLQEntry{}, merr
	}
	r.replayed.Add(1)
	entry.Status = DLQStatusReplayed
	entry.ReplayedAt = &now
	return entry, nil
}

// ListDLQ lists DLQ entries belonging to this reactor.
func (r *Runner) ListDLQ(ctx context.Context, filter DLQFilter) ([]DLQEntry, error) {
	filter.Reactor = r.spec.Name
	return r.dlq.List(ctx, filter)
}

// CountDLQ counts DLQ entries belonging to this reactor and tenant.
func (r *Runner) CountDLQ(ctx context.Context, tenantID string, status DLQStatus) (int64, error) {
	return r.dlq.Count(ctx, r.spec.Name, tenantID, status)
}

// Status returns a snapshot of the reactor's spec metadata and counters.
func (r *Runner) Status() Status {
	r.mu.RLock()
	lastErr := r.lastError
	lastErrAt := r.lastErrorAt
	lastEventID := r.lastEventID
	r.mu.RUnlock()

	return Status{
		Name:         r.spec.Name,
		Group:        r.spec.ConsumerGroup(),
		EventTypes:   slices.Clone(r.spec.EventTypes),
		Aggregates:   slices.Clone(r.spec.Aggregates),
		MaxAttempts:  r.retry.MaxAttempts,
		Processed:    r.processed.Load(),
		Deduplicated: r.deduplicated.Load(),
		Retried:      r.retried.Load(),
		Parked:       r.parked.Load(),
		Replayed:     r.replayed.Load(),
		LastError:    lastErr,
		LastErrorAt:  lastErrAt,
		LastEventID:  lastEventID,
	}
}

func (r *Runner) recordError(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lastError = err.Error()
	r.lastErrorAt = r.now().UTC()
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Manager coordinates multiple reactor runners for worker execution and admin
// inspection/replay endpoints.
type Manager struct {
	mu      sync.RWMutex
	runners map[string]*Runner
}

// NewManager returns an empty reactor Manager.
func NewManager() *Manager {
	return &Manager{runners: make(map[string]*Runner)}
}

// Register adds r to the manager, rejecting nil or duplicate reactor names.
func (m *Manager) Register(r *Runner) error {
	if r == nil {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "reactor runner is nil")
	}
	name := r.Spec().Name
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.runners[name]; exists {
		return fmt.Errorf("fabriq: reactor %q already registered", name)
	}
	m.runners[name] = r
	return nil
}

// Get returns the runner registered under name, if any.
func (m *Manager) Get(name string) (*Runner, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.runners[name]
	return r, ok
}

// List returns status snapshots for all registered reactors sorted by name.
func (m *Manager) List() []Status {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Status, 0, len(m.runners))
	for _, r := range m.runners {
		out = append(out, r.Status())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ListDLQ lists DLQ entries for the named reactor.
func (m *Manager) ListDLQ(ctx context.Context, name string, filter DLQFilter) ([]DLQEntry, error) {
	r, err := m.require(name)
	if err != nil {
		return nil, err
	}
	return r.ListDLQ(ctx, filter)
}

// CountDLQ counts DLQ entries for the named reactor and tenant.
func (m *Manager) CountDLQ(ctx context.Context, name, tenantID string, status DLQStatus) (int64, error) {
	r, err := m.require(name)
	if err != nil {
		return 0, err
	}
	return r.CountDLQ(ctx, tenantID, status)
}

// ReplayDLQ replays a single DLQ entry for the named reactor and tenant.
func (m *Manager) ReplayDLQ(ctx context.Context, name, tenantID, id string) (DLQEntry, error) {
	r, err := m.require(name)
	if err != nil {
		return DLQEntry{}, err
	}
	return r.ReplayDLQ(ctx, tenantID, id)
}

// RunAll launches every registered reactor and blocks until ctx ends or one
// returns a fatal error.
func (m *Manager) RunAll(ctx context.Context, consumerPrefix string) error {
	m.mu.RLock()
	runners := make([]*Runner, 0, len(m.runners))
	for _, r := range m.runners {
		runners = append(runners, r)
	}
	m.mu.RUnlock()
	if len(runners) == 0 {
		<-ctx.Done()
		return ctx.Err()
	}

	rctx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, len(runners))
	var wg sync.WaitGroup
	for _, r := range runners {
		wg.Add(1)
		consumer := consumerPrefix + ":" + r.Spec().Name
		go func(runner *Runner, name string) {
			defer wg.Done()
			if err := runner.Run(rctx, name); err != nil && rctx.Err() == nil {
				errCh <- err
				cancel()
			}
		}(r, consumer)
	}
	wg.Wait()
	select {
	case err := <-errCh:
		return err
	default:
		return ctx.Err()
	}
}

func (m *Manager) require(name string) (*Runner, error) {
	r, ok := m.Get(name)
	if !ok {
		return nil, &fabriqerr.NotFoundError{Entity: "reactor", ID: name}
	}
	return r, nil
}
