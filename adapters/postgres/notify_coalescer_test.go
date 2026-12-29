package postgres

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/registry"
)

func TestNotifyCoalescer_ImmediateLowQPSAndBurstCoalescing(t *testing.T) {
	var mu sync.Mutex
	var sent []string
	cur := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	c := NewNotifyCoalescer("fabriq_outbox", func(_ context.Context, channel, payload string) error {
		if channel != "fabriq_outbox" {
			t.Errorf("channel = %q, want fabriq_outbox", channel)
		}
		mu.Lock()
		sent = append(sent, payload)
		mu.Unlock()
		return nil
	},
		WithCoalescerMinWindow(10*time.Millisecond),
		WithCoalescerMaxWindow(80*time.Millisecond),
		WithCoalescerIdleThreshold(30*time.Millisecond),
		WithCoalescerBurstThreshold(3),
		WithCoalescerClock(func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return cur
		}),
	)
	defer func() { _ = c.Close() }()

	// Low-QPS / idle call fires immediately with zero delay.
	if err := c.Notify(context.Background(), "evt-1"); err != nil {
		t.Fatalf("Notify 1: %v", err)
	}
	mu.Lock()
	if len(sent) != 1 || sent[0] != "evt-1" {
		mu.Unlock()
		t.Fatalf("expected immediate send of evt-1, got %v", sent)
	}
	mu.Unlock()

	// Burst within idle threshold coalesces into a single pending wakeup and grows the window.
	for _, p := range []string{"evt-2", "evt-3", "evt-4", "evt-5", "evt-6"} {
		if err := c.Notify(context.Background(), p); err != nil {
			t.Fatalf("Notify %s: %v", p, err)
		}
	}
	stats := c.Stats()
	if stats.Requested != 6 || stats.Sent != 1 || stats.Coalesced != 5 || !stats.Pending {
		t.Fatalf("unexpected burst stats: %+v", stats)
	}
	if stats.CurrentWindow <= 10*time.Millisecond {
		t.Fatalf("expected adaptive window to grow above 10ms under burst, got %v", stats.CurrentWindow)
	}

	// Explicit Flush emits only the latest coalesced payload.
	if err := c.Flush(context.Background()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	mu.Lock()
	if len(sent) != 2 || sent[1] != "evt-6" {
		mu.Unlock()
		t.Fatalf("expected coalesced flush of evt-6, got %v", sent)
	}
	// Advance past idle threshold: next Notify fires immediately and window resets.
	cur = cur.Add(time.Second)
	mu.Unlock()

	if err := c.Notify(context.Background(), "evt-7"); err != nil {
		t.Fatalf("Notify 7: %v", err)
	}
	stats = c.Stats()
	if stats.Sent != 3 || stats.Pending {
		t.Fatalf("expected immediate post-idle send, stats=%+v", stats)
	}
	if stats.CurrentWindow != 10*time.Millisecond {
		t.Fatalf("expected adaptive window reset to 10ms after idle, got %v", stats.CurrentWindow)
	}
}

type fakeRelayPublisher struct {
	mu        sync.Mutex
	published []string
	failOn    string
}

func (p *fakeRelayPublisher) Publish(_ context.Context, env event.Envelope, _ []string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failOn != "" && env.ID == p.failOn {
		return "", errors.New("redis down")
	}
	p.published = append(p.published, env.ID)
	return "stream-" + env.ID, nil
}

type fakeRelayTx struct {
	rows        []outboxScanRow
	markQueries []string
	markedIDs   []string
	committed   bool
	rolledBack  bool
}

func (t *fakeRelayTx) StampSearchPath(context.Context, string) error { return nil }
func (t *fakeRelayTx) SelectUnpublished(context.Context, int) ([]outboxScanRow, error) {
	return t.rows, nil
}
func (t *fakeRelayTx) MarkPublishedBatch(_ context.Context, ids, _ []string) error {
	t.markQueries = append(t.markQueries, "unnest")
	t.markedIDs = append(t.markedIDs, ids...)
	return nil
}
func (t *fakeRelayTx) Commit() error   { t.committed = true; return nil }
func (t *fakeRelayTx) Rollback() error { t.rolledBack = true; return nil }

func TestRelay_PipelinedBatchMarkAndDrainMetrics(t *testing.T) {
	reg := registry.New()
	pub := &fakeRelayPublisher{}
	tx := &fakeRelayTx{
		rows: []outboxScanRow{
			{ID: "01A", TenantID: "acme", Aggregate: "site", AggID: "S1", Version: 1, Type: "site.created", At: "2026-12-29T12:00:00Z", PayloadSchemaVersion: 1, Payload: `{}`},
			{ID: "01B", TenantID: "acme", Aggregate: "site", AggID: "S2", Version: 1, Type: "site.created", At: "2026-12-29T12:00:01Z", PayloadSchemaVersion: 1, Payload: `{}`},
			{ID: "01C", TenantID: "acme", Aggregate: "site", AggID: "S3", Version: 1, Type: "site.created", At: "2026-12-29T12:00:02Z", PayloadSchemaVersion: 1, Payload: `{}`},
		},
	}

	var drained []DrainMetrics
	relay := &Relay{
		reg:          reg,
		pub:          pub,
		batch:        128,
		pollInterval: time.Second,
		beginTx:      func(context.Context) (relayTx, error) { return tx, nil },
		onDrain:      func(m DrainMetrics) { drained = append(drained, m) },
	}

	n, err := relay.drainOnceWithReason(context.Background(), "notify")
	if err != nil {
		t.Fatalf("drainOnceWithReason: %v", err)
	}
	if n != 3 || !tx.committed {
		t.Fatalf("n=%d committed=%v, want 3, true", n, tx.committed)
	}
	// All three rows must be marked in ONE batched UPDATE.
	if len(tx.markQueries) != 1 || len(tx.markedIDs) != 3 {
		t.Fatalf("expected 1 batched mark query for 3 ids, got queries=%v ids=%v", tx.markQueries, tx.markedIDs)
	}
	if len(drained) != 1 || drained[0].Published != 3 || drained[0].WakeReason != "notify" {
		t.Fatalf("unexpected drain metrics: %+v", drained)
	}
	snap := relay.Metrics()
	if snap.Batches != 1 || snap.Published != 3 || snap.BatchErrors != 0 {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}

	// Partial publish failure marks and commits already-published prefix so they are not replayed.
	tx2 := &fakeRelayTx{
		rows: []outboxScanRow{
			{ID: "02A", TenantID: "acme", Aggregate: "site", AggID: "S4", Version: 1, Type: "site.created", At: "2026-12-29T12:00:03Z", PayloadSchemaVersion: 1, Payload: `{}`},
			{ID: "02B", TenantID: "acme", Aggregate: "site", AggID: "S5", Version: 1, Type: "site.created", At: "2026-12-29T12:00:04Z", PayloadSchemaVersion: 1, Payload: `{}`},
		},
	}
	pub.failOn = "02B"
	relay.beginTx = func(context.Context) (relayTx, error) { return tx2, nil }
	if _, err := relay.drainOnceWithReason(context.Background(), "poll"); err == nil || !strings.Contains(err.Error(), "02B") {
		t.Fatalf("expected error on 02B, got %v", err)
	}
	if len(tx2.markedIDs) != 1 || tx2.markedIDs[0] != "02A" || !tx2.committed {
		t.Fatalf("expected published prefix [02A] committed, got ids=%v committed=%v", tx2.markedIDs, tx2.committed)
	}
	snap = relay.Metrics()
	if snap.BatchErrors != 1 || snap.Published != 4 {
		t.Fatalf("unexpected snapshot after partial failure: %+v", snap)
	}
}

func TestOutboxEnvelopeDecodesMetadataFields(t *testing.T) {
	row := outboxScanRow{
		ID:                   "01M",
		TenantID:             "acme",
		Aggregate:            "site",
		AggID:                "S1",
		Version:              2,
		Type:                 "site.updated",
		At:                   "2026-12-29T12:00:00Z",
		PayloadSchemaVersion: 1,
		Payload:              `{"name":"Alpha"}`,
		Traceparent:          "00-abc-def-01",
		ChangedFields:        `["name","status"]`,
		ActorID:              "user-42",
		CausationID:          "cmd-1",
		CorrelationID:        "req-9",
	}
	env, err := row.envelope()
	if err != nil {
		t.Fatalf("envelope: %v", err)
	}
	wantFields := []string{"name", "status"}
	if len(env.ChangedFields) != 2 || env.ChangedFields[0] != wantFields[0] || env.ChangedFields[1] != wantFields[1] {
		t.Fatalf("ChangedFields = %v, want %v", env.ChangedFields, wantFields)
	}
	if env.ActorID != "user-42" || env.CausationID != "cmd-1" || env.CorrelationID != "req-9" {
		t.Fatalf("metadata mismatch: %+v", env)
	}
}

func TestStoreTx_AppendOutboxUsesCoalescerAndMetadata(t *testing.T) {
	var sent []string
	c := NewNotifyCoalescer("fabriq_outbox", func(_ context.Context, _ string, payload string) error {
		sent = append(sent, payload)
		return nil
	})
	defer func() { _ = c.Close() }()

	var execSQL []string
	runner := fakeRawRunner{
		execFn: func(_ context.Context, sql string, _ []any) error {
			execSQL = append(execSQL, sql)
			return nil
		},
	}

	stx := &storeTx{coalescer: c}
	env := event.Envelope{
		ID:                   "01OUT",
		TenantID:             "acme",
		Aggregate:            "note",
		AggID:                "N1",
		Version:              2,
		Type:                 "note.updated",
		PayloadSchemaVersion: 1,
		Payload:              []byte(`{"title":"hi"}`),
		ChangedFields:        []string{"title"},
		ActorID:              "u1",
		CausationID:          "c1",
		CorrelationID:        "r1",
	}
	if err := stx.appendOutbox(context.Background(), runner, env); err != nil {
		t.Fatalf("appendOutbox: %v", err)
	}
	if len(execSQL) != 1 {
		t.Fatalf("expected 1 SQL statement (no in-tx pg_notify when coalescer active), got %d: %v", len(execSQL), execSQL)
	}
	for _, want := range []string{"changed_fields", "actor_id", "causation_id", "correlation_id"} {
		if !strings.Contains(execSQL[0], want) {
			t.Errorf("INSERT SQL missing %q: %s", want, execSQL[0])
		}
	}
	if stx.lastNotifyID != "01OUT" {
		t.Fatalf("lastNotifyID = %q, want 01OUT", stx.lastNotifyID)
	}
	if len(sent) != 0 {
		t.Fatalf("coalescer notified before commit: %v", sent)
	}
	stx.flushNotify(context.Background())
	if len(sent) != 1 || sent[0] != "01OUT" {
		t.Fatalf("post-commit notify = %v, want [01OUT]", sent)
	}

	// Verify Close closes coalescer even when owned == false (OpenWithGrove).
	a := &Adapter{owned: false, coalescer: c}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := c.Notify(context.Background(), "after-close"); !errors.Is(err, ErrCoalescerClosed) {
		t.Fatalf("expected coalescer closed after Adapter.Close(), got %v", err)
	}
}

func TestNotifyCoalescer_TimerFlushCloseAndErrorHandling(t *testing.T) {
	t.Run("timer flushes coalesced burst automatically", func(t *testing.T) {
		var mu sync.Mutex
		var sent []string
		done := make(chan struct{}, 4)

		c := NewNotifyCoalescer("fabriq_outbox", func(_ context.Context, _, payload string) error {
			mu.Lock()
			sent = append(sent, payload)
			mu.Unlock()
			done <- struct{}{}
			return nil
		},
			WithCoalescerMinWindow(15*time.Millisecond),
			WithCoalescerMaxWindow(30*time.Millisecond),
			WithCoalescerIdleThreshold(200*time.Millisecond),
		)
		defer func() { _ = c.Close() }()

		if err := c.Notify(context.Background(), "e1"); err != nil {
			t.Fatalf("Notify e1: %v", err)
		}
		<-done
		for _, p := range []string{"e2", "e3", "e4"} {
			if err := c.Notify(context.Background(), p); err != nil {
				t.Fatalf("Notify %s: %v", p, err)
			}
		}

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for automatic coalescer timer flush")
		}
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != 2 || sent[0] != "e1" || sent[1] != "e4" {
			t.Fatalf("sent = %v, want [e1 e4]", sent)
		}
	})

	t.Run("close flushes pending and rejects future notifies", func(t *testing.T) {
		var mu sync.Mutex
		var sent []string
		c := NewNotifyCoalescer("fabriq_outbox", func(_ context.Context, _, payload string) error {
			mu.Lock()
			sent = append(sent, payload)
			mu.Unlock()
			return nil
		},
			WithCoalescerMinWindow(5*time.Second),
			WithCoalescerIdleThreshold(5*time.Second),
		)
		if err := c.Notify(context.Background(), "c1"); err != nil {
			t.Fatalf("Notify c1: %v", err)
		}
		if err := c.Notify(context.Background(), "c2"); err != nil {
			t.Fatalf("Notify c2: %v", err)
		}
		if err := c.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := c.Notify(context.Background(), "c3"); !errors.Is(err, ErrCoalescerClosed) {
			t.Fatalf("Notify after Close err = %v, want ErrCoalescerClosed", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != 2 || sent[1] != "c2" {
			t.Fatalf("sent = %v, want [c1 c2]", sent)
		}
	})

	t.Run("immediate error increments errors without advancing lastSent", func(t *testing.T) {
		var mu sync.Mutex
		fail := true
		var sent []string
		cur := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

		c := NewNotifyCoalescer("fabriq_outbox", func(_ context.Context, _, payload string) error {
			mu.Lock()
			defer mu.Unlock()
			if fail {
				return errors.New("pg_notify failed")
			}
			sent = append(sent, payload)
			return nil
		},
			WithCoalescerMinWindow(50*time.Millisecond),
			WithCoalescerIdleThreshold(100*time.Millisecond),
			WithCoalescerClock(func() time.Time {
				mu.Lock()
				defer mu.Unlock()
				return cur
			}),
		)
		defer func() { _ = c.Close() }()

		if err := c.Notify(context.Background(), "fail-1"); err == nil {
			t.Fatal("expected immediate notify error")
		}
		mu.Lock()
		fail = false
		cur = cur.Add(time.Millisecond)
		mu.Unlock()

		// Must fire immediately instead of being throttled by the failed send.
		if err := c.Notify(context.Background(), "ok-2"); err != nil {
			t.Fatalf("Notify ok-2: %v", err)
		}
		stats := c.Stats()
		if stats.Errors != 1 || stats.Sent != 1 || stats.Pending {
			t.Fatalf("unexpected stats after error+retry: %+v", stats)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != 1 || sent[0] != "ok-2" {
			t.Fatalf("sent = %v, want [ok-2]", sent)
		}
	})

	t.Run("PostCommitHook coalesces batch with last envelope ID", func(t *testing.T) {
		var mu sync.Mutex
		var sent []string
		c := NewNotifyCoalescer("fabriq_outbox", func(_ context.Context, _, payload string) error {
			mu.Lock()
			sent = append(sent, payload)
			mu.Unlock()
			return nil
		})
		defer func() { _ = c.Close() }()

		a := &Adapter{coalescer: c}
		hook := a.NotifyPostCommitHook()
		hook.AfterCommit(context.Background(), nil)
		hook.AfterCommit(context.Background(), []command.Change{
			{Envelope: event.Envelope{ID: "01FIRST"}},
			{Envelope: event.Envelope{ID: "01LAST"}},
		})
		mu.Lock()
		defer mu.Unlock()
		if len(sent) != 1 || sent[0] != "01LAST" {
			t.Fatalf("sent = %v, want [01LAST]", sent)
		}
	})
}

func TestRelay_DrainAllPartialFailureAndEmptyPolls(t *testing.T) {
	reg := registry.New()
	pub := &fakeRelayPublisher{failOn: "03B"}
	tx := &fakeRelayTx{
		rows: []outboxScanRow{
			{ID: "03A", TenantID: "acme", Aggregate: "site", AggID: "S1", Version: 1, Type: "site.created", At: "2026-12-29T12:00:00Z", PayloadSchemaVersion: 1, Payload: `{}`},
			{ID: "03B", TenantID: "acme", Aggregate: "site", AggID: "S2", Version: 1, Type: "site.created", At: "2026-12-29T12:00:01Z", PayloadSchemaVersion: 1, Payload: `{}`},
		},
	}
	var onPubTotal int
	relay := &Relay{
		reg:          reg,
		pub:          pub,
		batch:        128,
		pollInterval: time.Second,
		beginTx:      func(context.Context) (relayTx, error) { return tx, nil },
		onPublish:    func(n int) { onPubTotal += n },
	}

	total, err := relay.DrainAll(context.Background())
	if err == nil {
		t.Fatal("expected partial publish error")
	}
	if total != 1 || onPubTotal != 1 {
		t.Fatalf("total=%d onPubTotal=%d, want 1 and 1", total, onPubTotal)
	}

	// Empty poll increments EmptyPolls.
	relay.beginTx = func(context.Context) (relayTx, error) { return &fakeRelayTx{}, nil }
	n, err := relay.DrainAll(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("empty DrainAll = (%d, %v), want (0, nil)", n, err)
	}
	if got := relay.Metrics().EmptyPolls; got != 1 {
		t.Fatalf("EmptyPolls = %d, want 1", got)
	}
}
