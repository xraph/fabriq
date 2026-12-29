package postgres

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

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
