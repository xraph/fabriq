package livequery_test

import (
	"context"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/livequery"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/tenant"
)

func aggChange(id string, ver int64, deleted bool, vals map[string]any, streamID string) livequery.Change {
	return livequery.Change{
		AggID:    id,
		Version:  ver,
		Deleted:  deleted,
		Vals:     vals,
		StreamID: streamID,
		At:       time.Date(2026, 12, 29, 13, 0, int(ver), 0, time.UTC),
	}
}

func assertApprox(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %v, want %v", label, got, want)
	}
}

func findBucket(buckets []livequery.AggregateBucket, region string) (livequery.AggregateBucket, bool) {
	for _, b := range buckets {
		if b.Group["region"] == region {
			return b, true
		}
	}
	return livequery.AggregateBucket{}, false
}

func TestLiveAggregateEngineIncrementalBuckets(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	eng := livequery.NewLiveAggregateEngine()

	q := livequery.AggregateQuery{
		Entity:  "order",
		Where:   query.Where{query.Eq("status", "paid")},
		GroupBy: []string{"region"},
		Measures: []livequery.AggregateMeasure{
			{Op: livequery.AggCount, As: "cnt"},
			{Op: livequery.AggSum, Field: "amount", As: "total"},
			{Op: livequery.AggMin, Field: "amount", As: "min_amt"},
			{Op: livequery.AggMax, Field: "amount", As: "max_amt"},
			{Op: livequery.AggAvg, Field: "amount", As: "avg_amt"},
		},
	}

	seed := []livequery.Change{
		aggChange("o1", 1, false, map[string]any{"region": "us", "status": "paid", "amount": 10.0}, "1-0"),
		aggChange("o2", 1, false, map[string]any{"region": "us", "status": "paid", "amount": 30.0}, "2-0"),
		aggChange("o3", 1, false, map[string]any{"region": "eu", "status": "pending", "amount": 99.0}, "3-0"),
	}

	snap, deltas, unsub, err := eng.Subscribe(ctx, q, seed...)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()

	if len(snap) != 1 {
		t.Fatalf("snapshot bucket count = %d, want 1", len(snap))
	}
	us, ok := findBucket(snap, "us")
	if !ok {
		t.Fatalf("missing us bucket in %+v", snap)
	}
	if us.Count != 2 {
		t.Fatalf("us count = %d, want 2", us.Count)
	}
	assertApprox(t, "cnt", us.Values["cnt"], 2)
	assertApprox(t, "total", us.Values["total"], 40)
	assertApprox(t, "min_amt", us.Values["min_amt"], 10)
	assertApprox(t, "max_amt", us.Values["max_amt"], 30)
	assertApprox(t, "avg_amt", us.Values["avg_amt"], 20)

	// Stale version for o1 must be ignored.
	emitted, err := eng.Apply(ctx, "order", aggChange("o1", 1, false, map[string]any{"region": "us", "status": "paid", "amount": 500.0}, "4-0"))
	if err != nil {
		t.Fatalf("Apply stale: %v", err)
	}
	if len(emitted) != 0 {
		t.Fatalf("stale change emitted %+v, want none", emitted)
	}

	// Update o2 amount down from 30 (current max!) to 20 -> recomputes exact max=20, sum=30, avg=15.
	emitted, err = eng.Apply(ctx, "order", aggChange("o2", 2, false, map[string]any{"region": "us", "status": "paid", "amount": 20.0}, "5-0"))
	if err != nil {
		t.Fatalf("Apply update max: %v", err)
	}
	if len(emitted) != 1 || emitted[0].Op != livequery.AggDeltaUpsert {
		t.Fatalf("emitted = %+v, want 1 upsert", emitted)
	}
	assertApprox(t, "total", emitted[0].Bucket.Values["total"], 30)
	assertApprox(t, "min_amt", emitted[0].Bucket.Values["min_amt"], 10)
	assertApprox(t, "max_amt", emitted[0].Bucket.Values["max_amt"], 20)
	assertApprox(t, "avg_amt", emitted[0].Bucket.Values["avg_amt"], 15)

	select {
	case d := <-deltas:
		if d.StreamID != "5-0" || d.Bucket.Values["max_amt"] != 20 {
			t.Fatalf("channel delta = %+v, want stream 5-0 max 20", d)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for aggregate delta")
	}

	// Move o2 from us -> eu (group transition): us loses o2 (leaving o1=10), eu gains o2 (20).
	emitted, err = eng.Apply(ctx, "order", aggChange("o2", 3, false, map[string]any{"region": "eu", "status": "paid", "amount": 20.0}, "6-0"))
	if err != nil {
		t.Fatalf("Apply move group: %v", err)
	}
	if len(emitted) != 2 {
		t.Fatalf("group move emitted %d deltas, want 2: %+v", len(emitted), emitted)
	}

	// Delete o1 (last row in us) -> us bucket emits AggDeltaDelete!
	emitted, err = eng.Apply(ctx, "order", aggChange("o1", 2, true, nil, "7-0"))
	if err != nil {
		t.Fatalf("Apply delete last: %v", err)
	}
	if len(emitted) != 1 || emitted[0].Op != livequery.AggDeltaDelete || emitted[0].Bucket.Group["region"] != "us" {
		t.Fatalf("delete last emitted %+v, want us delete", emitted)
	}

	// Filter exit: o2 switches from paid -> refunded -> eu bucket emits AggDeltaDelete!
	emitted, err = eng.Apply(ctx, "order", aggChange("o2", 4, false, map[string]any{"region": "eu", "status": "refunded", "amount": 20.0}, "8-0"))
	if err != nil {
		t.Fatalf("Apply filter exit: %v", err)
	}
	if len(emitted) != 1 || emitted[0].Op != livequery.AggDeltaDelete || emitted[0].Bucket.Group["region"] != "eu" {
		t.Fatalf("filter exit emitted %+v, want eu delete", emitted)
	}
}

func TestLiveAggregateEngineTenantIsolationAndGlobalBucket(t *testing.T) {
	ctxA := tenant.MustWithTenant(context.Background(), "tenant-a")
	ctxB := tenant.MustWithTenant(context.Background(), "tenant-b")
	eng := livequery.NewLiveAggregateEngine()

	q := livequery.AggregateQuery{
		Entity: "invoice",
		Measures: []livequery.AggregateMeasure{
			{Op: livequery.AggCount, As: "rows"},
			{Op: livequery.AggCount, Field: "tax", As: "taxed_rows"},
			{Op: livequery.AggSum, Field: "tax", As: "tax_sum"},
		},
	}

	_, _, unsubA, err := eng.Subscribe(ctxA, q)
	if err != nil {
		t.Fatalf("Subscribe A: %v", err)
	}
	defer unsubA()

	// Tenant B write must not affect tenant A.
	emitted, err := eng.Apply(ctxB, "invoice", aggChange("i1", 1, false, map[string]any{"tax": 100}, "1-0"))
	if err != nil {
		t.Fatalf("Apply B: %v", err)
	}
	if len(emitted) != 0 {
		t.Fatalf("tenant B emitted into tenant A: %+v", emitted)
	}

	// Null measure field counts toward rows, not taxed_rows or tax_sum.
	emitted, err = eng.Apply(ctxA, "invoice", aggChange("i1", 1, false, map[string]any{"tax": nil}, "2-0"))
	if err != nil {
		t.Fatalf("Apply A null tax: %v", err)
	}
	if len(emitted) != 1 {
		t.Fatalf("emitted = %+v, want 1", emitted)
	}
	assertApprox(t, "rows", emitted[0].Bucket.Values["rows"], 1)
	assertApprox(t, "taxed_rows", emitted[0].Bucket.Values["taxed_rows"], 0)
	assertApprox(t, "tax_sum", emitted[0].Bucket.Values["tax_sum"], 0)
}

func TestLiveAggregateEngineValidationAndFeed(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	feed := &fakeFeed{ch: make(chan livequery.Change, 4)}
	eng := livequery.NewLiveAggregateEngine(livequery.WithAggregateFeed(feed), livequery.WithAggregateBuffer(8))

	// Invalid queries rejected.
	if err := (livequery.AggregateQuery{}).Validate(func(string) bool { return true }); err == nil {
		t.Fatal("expected error for empty entity")
	}
	if err := (livequery.AggregateQuery{Entity: "order"}).Validate(func(string) bool { return true }); err == nil {
		t.Fatal("expected error for empty measures")
	}
	if err := (livequery.AggregateQuery{
		Entity:   "order",
		Measures: []livequery.AggregateMeasure{{Op: livequery.AggSum}},
	}).Validate(func(string) bool { return true }); err == nil {
		t.Fatal("expected error for sum without field")
	}

	q := livequery.AggregateQuery{
		Entity:   "order",
		Measures: []livequery.AggregateMeasure{{Op: livequery.AggCount, As: "c"}},
	}
	_, deltas, unsub, err := eng.Subscribe(ctx, q)
	if err != nil {
		t.Fatalf("Subscribe with feed: %v", err)
	}
	defer unsub()

	feed.ch <- aggChange("o1", 1, false, map[string]any{"amount": 5}, "9-0")
	select {
	case d := <-deltas:
		if d.Op != livequery.AggDeltaUpsert || d.Bucket.Values["c"] != 1 {
			t.Fatalf("feed delta = %+v, want upsert c=1", d)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for feed aggregate delta")
	}

	// Double unsubscribe must be safe.
	unsub()
	unsub()
}

func TestLiveAggregateEngineNumericToNilTransitions(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	eng := livequery.NewLiveAggregateEngine()

	q := livequery.AggregateQuery{
		Entity: "metric",
		Measures: []livequery.AggregateMeasure{
			{Op: livequery.AggCount, As: "rows"},
			{Op: livequery.AggCount, Field: "val", As: "num_rows"},
			{Op: livequery.AggSum, Field: "val", As: "sum_val"},
			{Op: livequery.AggMin, Field: "val", As: "min_val"},
			{Op: livequery.AggMax, Field: "val", As: "max_val"},
			{Op: livequery.AggAvg, Field: "val", As: "avg_val"},
		},
	}

	_, _, unsub, err := eng.Subscribe(ctx, q)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer unsub()

	// Insert numeric value.
	emitted, err := eng.Apply(ctx, "metric", aggChange("m1", 1, false, map[string]any{"val": 42.0}, "1-0"))
	if err != nil || len(emitted) != 1 {
		t.Fatalf("insert numeric = (%+v, %v)", emitted, err)
	}
	assertApprox(t, "min_val", emitted[0].Bucket.Values["min_val"], 42)
	assertApprox(t, "max_val", emitted[0].Bucket.Values["max_val"], 42)
	assertApprox(t, "avg_val", emitted[0].Bucket.Values["avg_val"], 42)

	// Transition m1.val from 42 -> nil: bucket remains (Count==1), MIN/MAX absent, AVG/SUM/num_rows == 0.
	emitted, err = eng.Apply(ctx, "metric", aggChange("m1", 2, false, map[string]any{"val": nil}, "2-0"))
	if err != nil || len(emitted) != 1 {
		t.Fatalf("transition to nil = (%+v, %v)", emitted, err)
	}
	b := emitted[0].Bucket
	if b.Count != 1 {
		t.Fatalf("bucket count = %d, want 1", b.Count)
	}
	assertApprox(t, "rows", b.Values["rows"], 1)
	assertApprox(t, "num_rows", b.Values["num_rows"], 0)
	assertApprox(t, "sum_val", b.Values["sum_val"], 0)
	assertApprox(t, "avg_val", b.Values["avg_val"], 0)
	if _, hasMin := b.Values["min_val"]; hasMin {
		t.Fatalf("min_val should be absent when no numeric values remain, got %v", b.Values)
	}
	if _, hasMax := b.Values["max_val"]; hasMax {
		t.Fatalf("max_val should be absent when no numeric values remain, got %v", b.Values)
	}

	// Transition m1.val back from nil -> 10.
	emitted, err = eng.Apply(ctx, "metric", aggChange("m1", 3, false, map[string]any{"val": 10.0}, "3-0"))
	if err != nil || len(emitted) != 1 {
		t.Fatalf("transition back to numeric = (%+v, %v)", emitted, err)
	}
	assertApprox(t, "min_val", emitted[0].Bucket.Values["min_val"], 10)
	assertApprox(t, "max_val", emitted[0].Bucket.Values["max_val"], 10)
	assertApprox(t, "avg_val", emitted[0].Bucket.Values["avg_val"], 10)
	assertApprox(t, "num_rows", emitted[0].Bucket.Values["num_rows"], 1)
}

func TestLiveAggregateEngineConcurrentAccess(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	eng := livequery.NewLiveAggregateEngine(livequery.WithAggregateBuffer(16))

	q := livequery.AggregateQuery{
		Entity:   "event",
		GroupBy:  []string{"grp"},
		Measures: []livequery.AggregateMeasure{{Op: livequery.AggCount, As: "c"}, {Op: livequery.AggSum, Field: "v", As: "s"}},
	}

	var wg sync.WaitGroup
	for i := range 4 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			_, _, unsub, err := eng.Subscribe(ctx, q)
			if err != nil {
				t.Errorf("Subscribe %d: %v", id, err)
				return
			}
			for v := int64(1); v <= 20; v++ {
				if _, err := eng.Apply(ctx, "event", aggChange(fmt.Sprintf("e-%d", id), v, false, map[string]any{"grp": id % 2, "v": float64(v)}, "")); err != nil {
					t.Errorf("Apply %d/%d: %v", id, v, err)
				}
			}
			unsub()
		}(i)
	}
	wg.Wait()
}
