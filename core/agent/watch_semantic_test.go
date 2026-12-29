package agent

import (
	"context"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/query"
)

type controllableWatchFabric struct {
	query.Fabric
	ch chan query.Delta
}

func (f *controllableWatchFabric) Subscribe(context.Context, query.SubscribeScope) (<-chan query.Delta, error) {
	return f.ch, nil
}

func TestWatchSemantic_FiltersByHammingThresholdAndEmitsDeletes(t *testing.T) {
	r := distillRegistry(t)
	w := fabriqtest.NewWorld(r)
	subCh := make(chan query.Delta, 8)
	fab := &controllableWatchFabric{Fabric: fabriqtest.NewFabric(w), ch: subCh}
	cas := fabriqtest.NewFakeCAS()
	emb := stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}

	d, err := NewDistiller(fab, r, emb, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	tk, err := NewToolkit(fab, r, emb, Config{VectorDims: 3, CAS: cas})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(testCtx(t))
	defer cancel()

	// Reject out-of-range MinHammingBits.
	if _, err = tk.WatchSemantic(ctx, SemanticWatchOptions{MinHammingBits: 65}); err == nil {
		t.Fatal("expected error for MinHammingBits > 64")
	}

	// Seed baseline n1.
	if _, err = d.DistillL0(ctx, "note", "n1", map[string]any{"id": "n1", "title": "A", "body": "initial"}); err != nil {
		t.Fatal(err)
	}
	events, err := tk.WatchSemantic(ctx, SemanticWatchOptions{MinHammingBits: 4, IncludeSummary: true})
	if err != nil {
		t.Fatalf("WatchSemantic: %v", err)
	}

	// Update n1 with SAME SemHash (0 bits shift < 4) -> must be filtered out!
	if _, err = d.DistillL0(ctx, "note", "n1", map[string]any{"id": "n1", "title": "A", "body": "minor edit"}); err != nil {
		t.Fatal(err)
	}
	subCh <- query.Delta{Aggregate: DigestEntity, AggID: L0ID("note", "n1"), Type: DigestEntity + ".updated"}

	select {
	case ev := <-events:
		t.Fatalf("expected 0-bit drift to be filtered out, got %+v", ev)
	case <-time.After(40 * time.Millisecond):
	}

	// Brand-new node n2 -> fires with HammingBits == 64 and summary populated!
	if _, err = d.DistillL0(ctx, "note", "n2", map[string]any{"id": "n2", "title": "B", "body": "brand new incident"}); err != nil {
		t.Fatal(err)
	}
	subCh <- query.Delta{Aggregate: DigestEntity, AggID: L0ID("note", "n2"), Type: DigestEntity + ".created"}

	select {
	case ev := <-events:
		if ev.NodeID != L0ID("note", "n2") || ev.HammingBits != 64 || ev.Summary == "" {
			t.Fatalf("unexpected drift event for new node: %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for new node drift event")
	}

	// Delete n2 -> emits Deleted=true.
	if _, err = d.DeleteL0(ctx, "note", "n2"); err != nil {
		t.Fatal(err)
	}
	subCh <- query.Delta{Aggregate: DigestEntity, AggID: L0ID("note", "n2"), Type: DigestEntity + ".deleted"}

	select {
	case ev := <-events:
		if !ev.Deleted || ev.NodeID != L0ID("note", "n2") {
			t.Fatalf("expected deleted drift event, got %+v", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for delete drift event")
	}
}
