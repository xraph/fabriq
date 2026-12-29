package agent

import (
	"testing"

	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/tenant"
)

func TestDistiller_NearDupCollapsesSameTenantAndIsolatesCrossTenant(t *testing.T) {
	r := distillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	sum := &fakeSummarizer{}
	emb := stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}

	d, err := NewDistiller(fab, r, emb, sum, nil, cas, DistillConfig{
		VectorDims:         3,
		NearDupHammingBits: 4,
	})
	if err != nil {
		t.Fatalf("NewDistiller: %v", err)
	}

	ctxA, _ := tenant.WithTenant(t.Context(), "tenant-a")
	ctxB, _ := tenant.WithTenant(t.Context(), "tenant-b")

	if _, err = d.DistillL0(ctxA, "note", "n1", map[string]any{"id": "n1", "title": "Pump 7", "body": "bearing hot 92C"}); err != nil {
		t.Fatalf("tenant-a n1: %v", err)
	}
	// Different raw text (misses exact ContentHash dedup) but same semantic vector (Hamming distance 0 <= 4).
	if _, err = d.DistillL0(ctxA, "note", "n2", map[string]any{"id": "n2", "title": "Pump 7", "body": "bearing hot 92.1C"}); err != nil {
		t.Fatalf("tenant-a n2: %v", err)
	}
	if sum.calls != 1 {
		t.Fatalf("expected near-dup to reuse tenant-a summary (1 summarize call), got %d", sum.calls)
	}

	// Same text & vector in a DIFFERENT tenant must NOT reuse tenant-a's summary!
	if _, err = d.DistillL0(ctxB, "note", "n1", map[string]any{"id": "n1", "title": "Pump 7", "body": "bearing hot 92C"}); err != nil {
		t.Fatalf("tenant-b n1: %v", err)
	}
	if sum.calls != 2 {
		t.Fatalf("expected cross-tenant isolation (2 summarize calls total), got %d", sum.calls)
	}
}
