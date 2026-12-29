package agent

import (
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/registry"
)

func TestEnsureDigestEntity_AutoRegisteredByNewDistiller(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "note",
		Kind:      registry.KindAggregate,
		Model:     (*tDoc)(nil),
		Subscribe: []registry.Scope{registry.ByID, registry.ByTenant},
		AI:        registry.AIFields("title", "body"),
	})
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if _, ok := reg.Get(DigestEntity); ok {
		t.Fatal("digest_node should not be registered before NewDistiller")
	}

	w := fabriqtest.NewWorld(reg)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	emb := stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}

	d, err := NewDistiller(fab, reg, emb, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatalf("NewDistiller without manual digest_node failed: %v", err)
	}
	if _, ok := reg.Get(DigestEntity); !ok {
		t.Fatal("expected NewDistiller to auto-register digest_node")
	}

	ctx := testCtx(t)
	res, err := fab.Exec(ctx, command.Command{
		Entity: "note", Op: command.OpCreate, AggID: "n1",
		Payload: &tDoc{Title: "Pump 7", Body: "Bearing vibration elevated"},
	})
	if err != nil {
		t.Fatalf("exec note: %v", err)
	}
	if _, err = d.DistillL0(ctx, "note", res.AggID, map[string]any{
		"id": res.AggID, "title": "Pump 7", "body": "Bearing vibration elevated",
	}); err != nil {
		t.Fatalf("DistillL0: %v", err)
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatalf("Rollup: %v", err)
	}

	tk, err := NewToolkit(fab, reg, emb, Config{VectorDims: 3, CAS: cas})
	if err != nil {
		t.Fatalf("NewToolkit: %v", err)
	}
	lines, err := tk.Map(ctx, MapRequest{})
	if err != nil {
		t.Fatalf("Map: %v", err)
	}
	if len(lines) < 2 {
		t.Fatalf("expected L0 + L2 digest lines, got %+v", lines)
	}
	view, err := tk.Digest(ctx, TenantRootID())
	if err != nil {
		t.Fatalf("Digest root: %v", err)
	}
	if view.Summary == "" {
		t.Fatal("expected non-empty root summary")
	}
}

func TestEnsureDigestEntity_CoexistsWithExistingRegistration(t *testing.T) {
	reg := distillRegistry(t) // already registers digest_node
	if err := EnsureDigestEntity(reg); err != nil {
		t.Fatalf("EnsureDigestEntity should be idempotent when already registered: %v", err)
	}
}
