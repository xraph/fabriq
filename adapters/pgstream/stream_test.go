package pgstream

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/subscribe"
)

var (
	_ event.Publisher   = (*Adapter)(nil)
	_ subscribe.Tailer  = (*Adapter)(nil)
	_ projection.Source = (*Adapter)(nil)
)

type fakeStore struct {
	mu          sync.Mutex
	nextSeq     int64
	entries     []streamEntry
	offsets     map[string]int64
	waiters     []waiter
	notifyErr   bool
	pingErr     error
	notifyCount int
}

type waiter struct {
	channel string
	wake    chan<- struct{}
}

func newFakeStore() *fakeStore {
	return &fakeStore{offsets: map[string]int64{}}
}

func offsetKey(group, channel string) string { return group + "\x00" + channel }

func (f *fakeStore) Append(_ context.Context, tenantID, eventID string, raw []byte, channels []string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.nextSeq++
	mainSeq := f.nextSeq
	f.entries = append(f.entries, streamEntry{
		Seq:      mainSeq,
		Channel:  registry.StreamKey(),
		TenantID: tenantID,
		EventID:  eventID,
		Raw:      append([]byte(nil), raw...),
	})
	f.signalLocked(registry.StreamKey())
	for _, ch := range channels {
		f.nextSeq++
		f.entries = append(f.entries, streamEntry{
			Seq:      f.nextSeq,
			Channel:  ch,
			TenantID: tenantID,
			EventID:  eventID,
			Raw:      append([]byte(nil), raw...),
		})
		f.signalLocked(ch)
	}
	return mainSeq, nil
}

func (f *fakeStore) injectRaw(channel string, raw []byte) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextSeq++
	f.entries = append(f.entries, streamEntry{
		Seq:      f.nextSeq,
		Channel:  channel,
		TenantID: "t1",
		EventID:  "bad",
		Raw:      raw,
	})
	f.signalLocked(channel)
	return f.nextSeq
}

func (f *fakeStore) signalLocked(channel string) {
	if f.notifyErr {
		return
	}
	for _, w := range f.waiters {
		if w.channel == "" || w.channel == channel {
			select {
			case w.wake <- struct{}{}:
				f.notifyCount++
			default:
			}
		}
	}
}

func (f *fakeStore) ReadAfter(_ context.Context, channel string, afterSeq int64, limit int) ([]streamEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []streamEntry
	for _, e := range f.entries {
		if e.Channel == channel && e.Seq > afterSeq {
			out = append(out, e)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (f *fakeStore) LatestSeq(_ context.Context, channel string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var maxSeq int64
	for _, e := range f.entries {
		if e.Channel == channel && e.Seq > maxSeq {
			maxSeq = e.Seq
		}
	}
	return maxSeq, nil
}

func (f *fakeStore) EnsureOffset(_ context.Context, group, channel string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := offsetKey(group, channel)
	if _, ok := f.offsets[k]; !ok {
		f.offsets[k] = 0
	}
	return nil
}

func (f *fakeStore) LoadOffset(_ context.Context, group, channel string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.offsets[offsetKey(group, channel)], nil
}

func (f *fakeStore) AdvanceOffset(_ context.Context, group, channel string, seq int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := offsetKey(group, channel)
	if seq > f.offsets[k] {
		f.offsets[k] = seq
	}
	return nil
}

func (f *fakeStore) WaitNotify(ctx context.Context, channel string, wake chan<- struct{}) {
	if f.notifyErr {
		<-ctx.Done()
		return
	}
	f.mu.Lock()
	w := waiter{channel: channel, wake: wake}
	f.waiters = append(f.waiters, w)
	f.mu.Unlock()
	<-ctx.Done()
}

func (f *fakeStore) Ping(_ context.Context) error { return f.pingErr }

func sampleEnv(id, aggID string, version int64) event.Envelope {
	return event.Envelope{
		ID:                   id,
		TenantID:             "acme",
		Aggregate:            "asset",
		AggID:                aggID,
		Version:              version,
		Type:                 "asset.updated",
		At:                   time.Now().UTC().Truncate(time.Millisecond),
		PayloadSchemaVersion: 1,
		Payload:              json.RawMessage(`{"name":"pump"}`),
	}
}

func TestPublishAndReadRange(t *testing.T) {
	fs := newFakeStore()
	a := newWithStore(fs, WithPollInterval(10*time.Millisecond))

	ctx := context.Background()
	ch := "t:acme:tenant:acme"
	id1, err := a.Publish(ctx, sampleEnv("01E1", "A1", 1), []string{ch})
	if err != nil {
		t.Fatalf("Publish 1: %v", err)
	}
	id2, err := a.Publish(ctx, sampleEnv("01E2", "A2", 1), []string{ch})
	if err != nil {
		t.Fatalf("Publish 2: %v", err)
	}
	if id1 == "" || id2 == "" || id1 == id2 {
		t.Fatalf("expected distinct stream IDs, got %q and %q", id1, id2)
	}

	all, err := a.ReadRange(ctx, ch, "0", 10)
	if err != nil {
		t.Fatalf("ReadRange all: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("len(all) = %d, want 2", len(all))
	}
	if all[0].AggID != "A1" || all[1].AggID != "A2" {
		t.Fatalf("unexpected order: %+v", all)
	}

	after, err := a.ReadRange(ctx, ch, all[0].StreamID, 10)
	if err != nil {
		t.Fatalf("ReadRange after: %v", err)
	}
	if len(after) != 1 || after[0].AggID != "A2" {
		t.Fatalf("after = %+v, want [A2]", after)
	}
}

func TestPublishRejectsInvalidEnvelope(t *testing.T) {
	a := newWithStore(newFakeStore())
	if _, err := a.Publish(context.Background(), event.Envelope{}, nil); err == nil {
		t.Fatal("expected error for invalid envelope")
	}
}

func TestTail_NotifyWakeAndPollFallback(t *testing.T) {
	for _, tc := range []struct {
		name      string
		notifyErr bool
	}{
		{"listen_notify", false},
		{"poll_fallback", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFakeStore()
			fs.notifyErr = tc.notifyErr
			a := newWithStore(fs, WithPollInterval(15*time.Millisecond))
			ch := "t:acme:tenant:acme"

			// Pre-existing entry must be skipped when fromID is "".
			if _, err := a.Publish(context.Background(), sampleEnv("01OLD", "OLD", 1), []string{ch}); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			got := make(chan query.Delta, 4)
			done := make(chan error, 1)
			go func() {
				done <- a.Tail(ctx, ch, "", func(d query.Delta) {
					got <- d
				})
			}()

			time.Sleep(25 * time.Millisecond)
			if _, err := a.Publish(context.Background(), sampleEnv("01NEW", "NEW", 2), []string{ch}); err != nil {
				t.Fatal(err)
			}

			select {
			case d := <-got:
				if d.AggID != "NEW" || d.Version != 2 {
					t.Fatalf("got delta %+v, want NEW v2", d)
				}
			case <-time.After(time.Second):
				t.Fatal("timed out waiting for tailed delta")
			}

			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("Tail exit err = %v, want context.Canceled", err)
			}
		})
	}
}

func TestConsume_AtLeastOnceAndSkipPoison(t *testing.T) {
	fs := newFakeStore()
	a := newWithStore(fs, WithPollInterval(15*time.Millisecond), WithBatchSize(16))

	ctx := context.Background()
	if err := a.EnsureGroup(ctx, "proj:graph"); err != nil {
		t.Fatalf("EnsureGroup: %v", err)
	}
	if _, err := a.Publish(ctx, sampleEnv("01E1", "A1", 1), nil); err != nil {
		t.Fatal(err)
	}
	fs.injectRaw(registry.StreamKey(), []byte(`{not valid json`))
	if _, err := a.Publish(ctx, sampleEnv("01E2", "A2", 1), nil); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var seen []string
	var failedOnce bool
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- a.Consume(cctx, "proj:graph", "c1", func(_ string, env event.Envelope) error {
			mu.Lock()
			defer mu.Unlock()
			if env.AggID == "A1" && !failedOnce {
				failedOnce = true
				return errors.New("transient sink error")
			}
			seen = append(seen, env.AggID)
			if len(seen) == 2 {
				cancel()
			}
			return nil
		})
	}()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Consume err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for Consume to process and retry events")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 || seen[0] != "A1" || seen[1] != "A2" {
		t.Fatalf("seen = %v, want [A1 A2]", seen)
	}
	off, _ := fs.LoadOffset(ctx, "proj:graph", registry.StreamKey())
	if off != 3 {
		t.Fatalf("stored offset = %d, want 3 (past poison entry)", off)
	}
}

func TestReadRangeRejectsBadCursor(t *testing.T) {
	a := newWithStore(newFakeStore())
	if _, err := a.ReadRange(context.Background(), "ch", "not-a-seq", 10); err == nil {
		t.Fatal("expected error for invalid cursor")
	}
}

func TestPingAndClose(t *testing.T) {
	fs := newFakeStore()
	a := newWithStore(fs)
	if err := a.Ping(context.Background()); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	fs.pingErr = errors.New("db down")
	if err := a.Ping(context.Background()); err == nil {
		t.Fatal("expected Ping error")
	}
	if err := a.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
