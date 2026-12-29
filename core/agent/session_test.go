package agent

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/fabriqtest"
)

func TestSession_RegroundTransfersOnlyChangesAndRejectsBadCursors(t *testing.T) {
	r := distillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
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
	ctx := testCtx(t)

	if _, err = d.DistillL0(ctx, "note", "n1", map[string]any{"id": "n1", "title": "A", "body": "initial"}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatal(err)
	}

	sess := tk.NewSession()
	delta1, err := sess.Reground(ctx, RegroundRequest{Budget: 4000})
	if err != nil {
		t.Fatalf("Reground 1: %v", err)
	}
	if len(delta1.Changed) == 0 || delta1.NextCursor == "" || !strings.Contains(delta1.Markdown, "Changed") {
		t.Fatalf("expected non-empty initial delta, got %+v", delta1)
	}

	// Resume from serialized cursor with no changes -> 0 changed, all unchanged.
	resumed, err := tk.ResumeSession(delta1.NextCursor)
	if err != nil {
		t.Fatalf("ResumeSession: %v", err)
	}
	delta2, err := resumed.Reground(ctx, RegroundRequest{Budget: 4000})
	if err != nil {
		t.Fatalf("Reground 2: %v", err)
	}
	if len(delta2.Changed) != 0 || delta2.Unchanged != len(delta1.Changed) {
		t.Fatalf("expected full short-circuit delta, got %+v", delta2)
	}

	// Delete n1 -> Reported in Deleted!
	if _, err = d.DeleteL0(ctx, "note", "n1"); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatal(err)
	}
	delta3, err := resumed.Reground(ctx, RegroundRequest{Budget: 4000})
	if err != nil {
		t.Fatalf("Reground 3: %v", err)
	}
	if len(delta3.Deleted) == 0 {
		t.Fatalf("expected deleted nodes reported, got %+v", delta3)
	}

	// Hostile cursor rejections.
	if _, err = tk.ResumeSession("!!!not-base64!!!"); err == nil {
		t.Fatal("expected error for corrupt base64 cursor")
	}
	oversized := base64.RawURLEncoding.EncodeToString(make([]byte, maxSessionCursorBytes+10))
	if _, err = tk.ResumeSession(oversized); err == nil {
		t.Fatal("expected error for oversized cursor")
	}
}
