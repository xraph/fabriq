package agent

import (
	"context"
	"testing"

	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
)

func TestGraphClusterer_GroupsConnectedOrthogonalNodesAndHandlesCycles(t *testing.T) {
	reg := graphRegistry(t) // gasset -LOCATED_AT-> gsite
	w := fabriqtest.NewWorld(reg)
	ctx := testCtx(t)

	// Connect gasset:a1 <-> gsite:s1 via param-aware openCypher graph; leave orphan disconnected.
	pg := &paramRoutingGraph{
		bySeed: map[string][]string{
			"a1": {"s1"},
			"s1": {"a1"},
		},
	}
	fab := graphOverrideFabric{Fabric: fabriqtest.NewFabric(w), g: pg}

	// Orthogonal SemHashes (all bits flipped!) that SimHash alone would NEVER group.
	inputs := []ClusterInput{
		{ID: L0ID("gasset", "a1"), SemHash: 0x0000000000000000},
		{ID: L0ID("gsite", "s1"), SemHash: 0xFFFFFFFFFFFFFFFF},
		{ID: L0ID("gasset", "orphan"), SemHash: 0x1234000000000000},
	}

	gc := NewGraphClusterer(fab, reg, NewSimHashClusterer(12, 0))
	clusters, err := gc.Cluster(ctx, inputs, 2)
	if err != nil {
		t.Fatalf("Cluster: %v", err)
	}
	if len(clusters) != 1 {
		t.Fatalf("expected 1 graph-connected cluster, got %+v", clusters)
	}
	if len(clusters[0].Members) != 2 || clusters[0].Members[0] != L0ID("gasset", "a1") || clusters[0].Members[1] != L0ID("gsite", "s1") {
		t.Fatalf("unexpected cluster members: %+v", clusters[0].Members)
	}
}

type unconfiguredGraph struct{}

func (unconfiguredGraph) Query(context.Context, string, map[string]any, any) error {
	return fabriqerr.ErrStoreNotConfigured
}
func (unconfiguredGraph) TraverseAndHydrate(context.Context, string, map[string]any, any) error {
	return fabriqerr.ErrStoreNotConfigured
}
func (unconfiguredGraph) ApplyMutations(context.Context, string, []projection.Mutation) error {
	return fabriqerr.ErrStoreNotConfigured
}

type graphOverrideFabric struct {
	query.Fabric
	g query.GraphQuerier
}

func (f graphOverrideFabric) Graph() query.GraphQuerier { return f.g }

func TestGraphClusterer_FallsBackWhenGraphUnconfigured(t *testing.T) {
	reg := graphRegistry(t)
	w := fabriqtest.NewWorld(reg)
	fab := graphOverrideFabric{Fabric: fabriqtest.NewFabric(w), g: unconfiguredGraph{}}
	ctx := testCtx(t)

	// Same SemHash prefix -> SimHash fallback must group them cleanly.
	inputs := []ClusterInput{
		{ID: L0ID("gasset", "a1"), SemHash: 0xABCD000000000001},
		{ID: L0ID("gasset", "a2"), SemHash: 0xABCD000000000002},
	}

	gc := NewGraphClusterer(fab, reg, NewSimHashClusterer(12, 0))
	clusters, err := gc.Cluster(ctx, inputs, 2)
	if err != nil {
		t.Fatalf("expected graceful fallback, got err: %v", err)
	}
	if len(clusters) != 1 || len(clusters[0].Members) != 2 {
		t.Fatalf("expected SimHash fallback cluster with 2 members, got %+v", clusters)
	}
}
