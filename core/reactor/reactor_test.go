package reactor_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/reactor"
	"github.com/xraph/fabriq/core/tenant"
)

type fakeSource struct {
	mu      sync.Mutex
	groups  []string
	events  []queuedEvent
	retries int
}

type queuedEvent struct {
	streamID string
	env      event.Envelope
}

func (s *fakeSource) EnsureGroup(_ context.Context, group string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.groups = append(s.groups, group)
	return nil
}

func (s *fakeSource) Consume(ctx context.Context, _, _ string, handle func(streamID string, env event.Envelope) error) error {
	for _, item := range s.events {
		for {
			if err := handle(item.streamID, item.env); err == nil {
				break
			}
			s.mu.Lock()
			s.retries++
			n := s.retries
			s.mu.Unlock()
			if n > 10 {
				return errors.New("fakeSource: exceeded max redeliveries")
			}
		}
	}
	<-ctx.Done()
	return ctx.Err()
}

type fakeCmdExecutor struct {
	mu       sync.Mutex
	attempts int
	cmds     []command.Command
	failAt   int
	failErr  error
}

func (e *fakeCmdExecutor) Exec(_ context.Context, cmd command.Command) (command.Result, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	idx := e.attempts
	e.attempts++
	if e.failErr != nil && idx == e.failAt {
		return command.Result{}, e.failErr
	}
	e.cmds = append(e.cmds, cmd)
	aggID := cmd.AggID
	if aggID == "" {
		aggID = "agg-" + cmd.Entity
	}
	return command.Result{AggID: aggID, Version: 1, EventID: event.NewID()}, nil
}

func makeEnv(tenantID, agg, aggID, evType string) event.Envelope {
	return event.Envelope{
		ID:                   event.NewID(),
		TenantID:             tenantID,
		Aggregate:            agg,
		AggID:                aggID,
		Version:              1,
		Type:                 evType,
		At:                   time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC),
		PayloadSchemaVersion: 1,
		Payload:              json.RawMessage(`{"status":"open"}`),
	}
}

func TestSpecValidationAndMatching(t *testing.T) {
	var nilHandler reactor.Spec
	if err := nilHandler.Validate(); err == nil {
		t.Fatal("expected error for empty spec")
	}

	spec := reactor.Spec{
		Name:       "billing",
		Aggregates: []string{"order"},
		EventTypes: []string{"order.created"},
		Handle:     func(context.Context, event.Envelope) error { return nil },
	}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if got := spec.ConsumerGroup(); got != "reactor:billing" {
		t.Fatalf("ConsumerGroup = %q, want reactor:billing", got)
	}
	if !spec.Matches(makeEnv("acme", "order", "O1", "order.created")) {
		t.Fatal("expected order.created to match")
	}
	if spec.Matches(makeEnv("acme", "invoice", "I1", "order.created")) {
		t.Fatal("unexpected aggregate match")
	}
	if spec.Matches(makeEnv("acme", "order", "O1", "order.updated")) {
		t.Fatal("unexpected event type match")
	}

	policy := reactor.RetryPolicy{
		MaxAttempts:    4,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     35 * time.Millisecond,
		Multiplier:     2,
	}
	if got := policy.Delay(1); got != 10*time.Millisecond {
		t.Fatalf("delay(1) = %v, want 10ms", got)
	}
	if got := policy.Delay(2); got != 20*time.Millisecond {
		t.Fatalf("delay(2) = %v, want 20ms", got)
	}
	if got := policy.Delay(3); got != 35*time.Millisecond {
		t.Fatalf("delay(3) = %v, want capped 35ms", got)
	}
}

func TestRunner_ProcessesAndDeduplicatesByReceipt(t *testing.T) {
	receipts := reactor.NewMemoryReceiptStore()
	dlq := reactor.NewMemoryDLQStore()
	env := makeEnv("acme", "order", "O1", "order.created")
	src := &fakeSource{events: []queuedEvent{
		{streamID: "1-0", env: env},
		{streamID: "2-0", env: env}, // duplicate redelivery
	}}

	var calls atomic.Int64
	var gotTenant string
	r, err := reactor.NewRunner(reactor.Spec{
		Name:       "notify-order",
		EventTypes: []string{"order.created"},
		Handle: func(ctx context.Context, _ event.Envelope) error {
			calls.Add(1)
			tid, terr := tenant.Require(ctx)
			if terr != nil {
				return terr
			}
			gotTenant = tid
			return nil
		},
	}, src, receipts, dlq)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx, "c1") }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := r.Status()
		if st.Processed == 1 && st.Deduplicated == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	if calls.Load() != 1 {
		t.Fatalf("handler calls = %d, want 1", calls.Load())
	}
	if gotTenant != "acme" {
		t.Fatalf("tenant = %q, want acme", gotTenant)
	}
	if len(src.groups) != 1 || src.groups[0] != "reactor:notify-order" {
		t.Fatalf("groups = %v, want [reactor:notify-order]", src.groups)
	}
	st := r.Status()
	if st.Processed != 1 || st.Deduplicated != 1 || st.Parked != 0 {
		t.Fatalf("unexpected status: %+v", st)
	}
}

func TestRunner_RetriesWithExponentialBackoffThenSucceeds(t *testing.T) {
	receipts := reactor.NewMemoryReceiptStore()
	dlq := reactor.NewMemoryDLQStore()
	env := makeEnv("acme", "order", "O2", "order.created")

	var attempts int
	var sleeps []time.Duration
	r, err := reactor.NewRunner(reactor.Spec{
		Name: "retry-ok",
		Retry: reactor.RetryPolicy{
			MaxAttempts:    3,
			InitialBackoff: 10 * time.Millisecond,
			MaxBackoff:     100 * time.Millisecond,
			Multiplier:     2,
		},
		Handle: func(context.Context, event.Envelope) error {
			attempts++
			if attempts < 3 {
				return errors.New("transient failure")
			}
			return nil
		},
	}, &fakeSource{}, receipts, dlq, reactor.WithSleep(func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	if err := r.Handle(context.Background(), "1-0", env); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	wantSleeps := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}
	if !slices.Equal(sleeps, wantSleeps) {
		t.Fatalf("sleeps = %v, want %v", sleeps, wantSleeps)
	}
	st := r.Status()
	if st.Processed != 1 || st.Retried != 2 || st.Parked != 0 {
		t.Fatalf("unexpected status: %+v", st)
	}
	seen, err := receipts.HasReceipt(context.Background(), "retry-ok", env.ID)
	if err != nil || !seen {
		t.Fatalf("receipt missing: seen=%v err=%v", seen, err)
	}
}

func TestRunner_ParksPoisonEventNonBlockingAndReplaysDLQ(t *testing.T) {
	receipts := reactor.NewMemoryReceiptStore()
	dlq := reactor.NewMemoryDLQStore()
	now := time.Date(2026, 12, 29, 13, 0, 0, 0, time.UTC)

	var shouldFail atomic.Bool
	shouldFail.Store(true)

	poison := makeEnv("acme", "order", "O-poison", "order.created")
	good := makeEnv("acme", "order", "O-good", "order.created")
	var handled []string
	var mu sync.Mutex

	r, err := reactor.NewRunner(reactor.Spec{
		Name: "park-and-replay",
		Retry: reactor.RetryPolicy{
			MaxAttempts:    3,
			InitialBackoff: 5 * time.Millisecond,
			MaxBackoff:     50 * time.Millisecond,
			Multiplier:     2,
		},
		Handle: func(_ context.Context, env event.Envelope) error {
			if env.AggID == "O-poison" && shouldFail.Load() {
				return errors.New("downstream rejected payload")
			}
			mu.Lock()
			handled = append(handled, env.AggID)
			mu.Unlock()
			return nil
		},
	}, &fakeSource{}, receipts, dlq,
		reactor.WithClock(func() time.Time { return now }),
		reactor.WithSleep(func(context.Context, time.Duration) error { return nil }),
	)
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	// Poison event returns nil (non-blocking ack) and lands in DLQ.
	if err := r.Handle(context.Background(), "10-0", poison); err != nil {
		t.Fatalf("Handle poison should not block: %v", err)
	}
	// Subsequent event proceeds immediately.
	if err := r.Handle(context.Background(), "11-0", good); err != nil {
		t.Fatalf("Handle good: %v", err)
	}

	entries, err := r.ListDLQ(context.Background(), reactor.DLQFilter{TenantID: "acme", Status: reactor.DLQStatusPending})
	if err != nil {
		t.Fatalf("ListDLQ: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("DLQ len = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry.EventID != poison.ID || entry.Attempts != 3 || entry.StreamID != "10-0" {
		t.Fatalf("unexpected DLQ entry: %+v", entry)
	}
	if entry.Status != reactor.DLQStatusPending || !entry.ParkedAt.Equal(now) {
		t.Fatalf("unexpected DLQ status/time: %+v", entry)
	}

	// Cross-tenant replay must fail closed with ErrNotFound.
	if _, err := r.ReplayDLQ(context.Background(), "other-tenant", entry.ID); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("cross-tenant ReplayDLQ err = %v, want ErrNotFound", err)
	}

	// Fix handler and replay successfully.
	shouldFail.Store(false)
	replayed, err := r.ReplayDLQ(context.Background(), "acme", entry.ID)
	if err != nil {
		t.Fatalf("ReplayDLQ: %v", err)
	}
	if replayed.Status != reactor.DLQStatusReplayed || replayed.ReplayedAt == nil {
		t.Fatalf("unexpected replayed entry: %+v", replayed)
	}

	// Replaying an already replayed entry is rejected.
	if _, err := r.ReplayDLQ(context.Background(), "acme", entry.ID); err == nil {
		t.Fatal("expected error when replaying already replayed DLQ entry")
	}

	mu.Lock()
	defer mu.Unlock()
	wantHandled := []string{"O-good", "O-poison"}
	if !slices.Equal(handled, wantHandled) {
		t.Fatalf("handled = %v, want %v", handled, wantHandled)
	}
}

func TestSaga_CompensatesCompletedStepsInReverseOrder(t *testing.T) {
	var trace []string
	boom := errors.New("charge failed")
	s := reactor.Saga{
		Name: "checkout",
		Steps: []reactor.SagaStep{
			{
				Name:       "reserve",
				Do:         func(context.Context) error { trace = append(trace, "do:reserve"); return nil },
				Compensate: func(context.Context) error { trace = append(trace, "comp:reserve"); return nil },
			},
			{
				Name: "audit",
				Do:   func(context.Context) error { trace = append(trace, "do:audit"); return nil },
			},
			{
				Name:       "charge",
				Do:         func(context.Context) error { trace = append(trace, "do:charge"); return nil },
				Compensate: func(context.Context) error { trace = append(trace, "comp:charge"); return errors.New("refund timeout") },
			},
			{
				Name: "ship",
				Do:   func(context.Context) error { trace = append(trace, "do:ship"); return boom },
			},
		},
	}

	err := s.Execute(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("Execute err = %v, want wrapped %v", err, boom)
	}
	var se *reactor.SagaError
	if !errors.As(err, &se) {
		t.Fatalf("expected *SagaError, got %T", err)
	}
	if se.FailedStep != "ship" || len(se.CompensationErrors) != 1 || se.CompensationErrors[0].Step != "charge" {
		t.Fatalf("unexpected SagaError: %+v", se)
	}
	wantTrace := []string{"do:reserve", "do:audit", "do:charge", "do:ship", "comp:charge", "comp:reserve"}
	if !slices.Equal(trace, wantTrace) {
		t.Fatalf("trace = %v, want %v", trace, wantTrace)
	}
}

func TestSaga_CommandStepCompensatesUsingResult(t *testing.T) {
	exec := &fakeCmdExecutor{failAt: 1, failErr: errors.New("inventory unavailable")}
	s := reactor.Saga{
		Name: "order-saga",
		Steps: []reactor.SagaStep{
			reactor.CommandStep("create-order", exec,
				command.Command{Entity: "order", Op: command.OpCreate},
				func(res command.Result) *command.Command {
					return &command.Command{Entity: "order", Op: command.OpDelete, AggID: res.AggID}
				},
			),
			reactor.CommandStep("reserve-stock", exec,
				command.Command{Entity: "stock", Op: command.OpUpdate, AggID: "S1"},
				nil,
			),
		},
	}

	if err := s.Execute(context.Background()); err == nil {
		t.Fatal("expected saga failure")
	}
	if len(exec.cmds) != 2 {
		t.Fatalf("executed commands = %d, want 2 (create + compensating delete)", len(exec.cmds))
	}
	if exec.cmds[1].Op != command.OpDelete || exec.cmds[1].AggID != "agg-order" {
		t.Fatalf("unexpected compensation command: %+v", exec.cmds[1])
	}
}

func TestManager_RoutesByReactorName(t *testing.T) {
	dlq := reactor.NewMemoryDLQStore()
	receipts := reactor.NewMemoryReceiptStore()
	r, err := reactor.NewRunner(reactor.Spec{
		Name:   "mailer",
		Handle: func(context.Context, event.Envelope) error { return errors.New("smtp down") },
	}, &fakeSource{}, receipts, dlq, reactor.WithSleep(func(context.Context, time.Duration) error { return nil }))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	m := reactor.NewManager()
	if err := m.Register(r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := m.Register(r); err == nil {
		t.Fatal("expected duplicate registration error")
	}
	if err := r.Handle(context.Background(), "9-0", makeEnv("acme", "order", "O9", "order.created")); err != nil {
		t.Fatalf("Handle: %v", err)
	}
	statuses := m.List()
	if len(statuses) != 1 || statuses[0].Name != "mailer" || statuses[0].Parked != 1 {
		t.Fatalf("unexpected statuses: %+v", statuses)
	}
	entries, err := m.ListDLQ(context.Background(), "mailer", reactor.DLQFilter{TenantID: "acme"})
	if err != nil || len(entries) != 1 {
		t.Fatalf("ListDLQ = (%v, %v), want 1 entry", entries, err)
	}
	if _, err := m.ListDLQ(context.Background(), "missing", reactor.DLQFilter{TenantID: "acme"}); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("missing reactor err = %v, want ErrNotFound", err)
	}
}
