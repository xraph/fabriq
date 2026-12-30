package agent

import (
	"context"
	"fmt"
	"testing"

	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
)

type paramRoutingGraph struct {
	bySeed map[string][]string
}

func (g *paramRoutingGraph) Query(_ context.Context, _ string, params map[string]any, into any) error {
	out, ok := into.(*[]string)
	if !ok {
		return nil
	}
	*out = (*out)[:0]
	if ids, ok := params["ids"].([]string); ok {
		for _, id := range ids {
			*out = append(*out, g.bySeed[id]...)
		}
		return nil
	}
	id, _ := params["id"].(string)
	*out = append(*out, g.bySeed[id]...)
	return nil
}
func (*paramRoutingGraph) TraverseAndHydrate(context.Context, string, map[string]any, any) error {
	return nil
}
func (*paramRoutingGraph) ApplyMutations(context.Context, string, []projection.Mutation) error {
	return nil
}

func TestGraphChannel_SpecificityWeightedBeatsSuperHub(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	hubNeighbors := make([]string, 50)
	for i := range hubNeighbors {
		hubNeighbors[i] = fmt.Sprintf("noise-%02d", i)
	}
	pg := &paramRoutingGraph{
		bySeed: map[string][]string{
			"hub-asset": hubNeighbors,
			"spec-1":    {"target-pump"},
			"spec-2":    {"target-pump"},
		},
	}
	fab := graphOverrideFabric{Fabric: fabriqtest.NewFabric(w), g: pg}
	tk, err := NewToolkit(fab, reg, nil, Config{})
	if err != nil {
		t.Fatal(err)
	}
	seeds := []scoredRef{
		{ref: ref{Entity: "gasset", ID: "hub-asset"}, score: 0.05},
		{ref: ref{Entity: "gasset", ID: "spec-1"}, score: 0.04},
		{ref: ref{Entity: "gasset", ID: "spec-2"}, score: 0.03},
	}
	refs, warnings, err := tk.graphChannel(testCtx(t), seeds, RecallRequest{Hops: 1})
	if err != nil || len(warnings) != 0 {
		t.Fatalf("graphChannel: err=%v warnings=%v", err, warnings)
	}
	if len(refs) == 0 || refs[0].ID != "target-pump" {
		t.Fatalf("expected target-pump ranked #1 ahead of 50-node hub noise, got %+v", refs[:min(5, len(refs))])
	}
	_ = query.VectorMatch{}
}
