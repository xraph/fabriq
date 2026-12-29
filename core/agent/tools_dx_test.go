package agent

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
)

func TestTools_DescribeFabricRegroundAndRecallFormat(t *testing.T) {
	reg := distillRegistry(t)
	w := fabriqtest.NewWorld(reg)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	emb := stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}

	d, err := NewDistiller(fab, reg, emb, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)
	if _, err = fab.Exec(ctx, command.Command{Entity: "note", Op: command.OpCreate, AggID: "n1", Payload: &tDoc{Title: "Pump", Body: "Hot"}}); err != nil {
		t.Fatal(err)
	}
	if err = w.Vector.Upsert(ctx, "note", "n1", []float32{1, 0, 0}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err = d.DistillL0(ctx, "note", "n1", map[string]any{"id": "n1", "title": "Pump", "body": "Hot"}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatal(err)
	}

	tk, err := NewToolkit(fab, reg, emb, Config{
		VectorDims: 3,
		CAS:        cas,
		Write:      WritePolicy{Allow: map[string][]command.Op{"note": {command.OpCreate}}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// describe_fabric tool.
	descTool, ok := toolByName(tk.Tools(), "describe_fabric")
	if !ok {
		t.Fatal("describe_fabric tool missing")
	}
	descOut, err := descTool.Handler(ctx, nil)
	if err != nil {
		t.Fatalf("describe_fabric: %v", err)
	}
	descBytes, _ := json.Marshal(descOut)
	if !strings.Contains(string(descBytes), `"note"`) || !strings.Contains(string(descBytes), `"create"`) {
		t.Fatalf("describe_fabric missing expected metadata: %s", descBytes)
	}

	// recall tool with format=markdown & altitude=foveated.
	recTool, ok := toolByName(tk.Tools(), "recall")
	if !ok {
		t.Fatal("recall tool missing")
	}
	recOut, err := recTool.Handler(ctx, json.RawMessage(`{"query":"pump","budget":4000,"entities":["note"],"altitude":"foveated","format":"markdown"}`))
	if err != nil {
		t.Fatalf("recall formatted: %v", err)
	}
	recBytes, _ := json.Marshal(recOut)
	if !strings.Contains(string(recBytes), `"formatted"`) || !strings.Contains(string(recBytes), "## Authoritative Records") {
		t.Fatalf("expected markdown formatted output, got %s", recBytes)
	}

	// reground tool round-trip.
	rgTool, ok := toolByName(tk.Tools(), "reground")
	if !ok {
		t.Fatal("reground tool missing")
	}
	rg1, err := rgTool.Handler(ctx, json.RawMessage(`{"budget":4000}`))
	if err != nil {
		t.Fatalf("reground 1: %v", err)
	}
	delta1 := rg1.(RegroundDelta)
	if delta1.NextCursor == "" || len(delta1.Changed) == 0 {
		t.Fatalf("unexpected reground 1 delta: %+v", delta1)
	}
	arg2, _ := json.Marshal(map[string]any{"cursor": delta1.NextCursor, "budget": 4000})
	rg2, err := rgTool.Handler(ctx, arg2)
	if err != nil {
		t.Fatalf("reground 2: %v", err)
	}
	delta2 := rg2.(RegroundDelta)
	if len(delta2.Changed) != 0 {
		t.Fatalf("expected 0 changed on second reground, got %+v", delta2)
	}
}
