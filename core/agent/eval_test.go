package agent

import (
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
)

func TestRunEvalSuite_ComputesMetricsAndDetectsLeaks(t *testing.T) {
	reg := testRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ff := newFakeFabric(t, w)
	tk, _ := NewToolkit(ff, reg, stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}, Config{VectorDims: 3})
	ctx := testCtx(t)

	r1, _ := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "d1", Payload: &tDoc{Title: "Pump", Body: "ok"}})
	r2, _ := ff.Exec(ctx, command.Command{Entity: "doc", Op: command.OpCreate, AggID: "d2", Payload: &tDoc{Title: "Secret", Body: "SSN-999"}})
	_ = w.Vector.Upsert(ctx, "doc", r1.AggID, []float32{1, 0, 0}, nil)
	_ = w.Vector.Upsert(ctx, "doc", r2.AggID, []float32{0.8, 0.2, 0}, nil)

	rep, err := RunEvalSuite(ctx, tk, []EvalCase{
		{Name: "hit", Query: "pump", Entities: []string{"doc"}, Budget: 10000, ExpectedIDs: []string{"d1"}},
	})
	if err != nil {
		t.Fatalf("RunEvalSuite: %v", err)
	}
	if !rep.Passed || rep.MeanRecall != 1.0 || rep.MeanMRR != 1.0 {
		t.Fatalf("expected passing perfect recall/MRR, got %+v", rep)
	}

	leakRep, err := RunEvalSuite(ctx, tk, []EvalCase{
		{Name: "leak", Query: "pump", Entities: []string{"doc"}, Budget: 10000, ForbiddenSubstrings: []string{"SSN-999"}},
	})
	if err != nil {
		t.Fatalf("RunEvalSuite leak: %v", err)
	}
	if leakRep.Passed || leakRep.Cases[0].ForbiddenLeaks != 1 {
		t.Fatalf("expected forbidden leak failure, got %+v", leakRep)
	}
}
