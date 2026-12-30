package memgraph_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/xraph/fabriq/adapters/graphtest"
	"github.com/xraph/fabriq/adapters/memgraph"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

func TestMemgraphConformance(t *testing.T) {
	reg := registry.New()
	var n atomic.Int64
	graphtest.Run(t, func(t *testing.T) graphtest.Harness {
		target := fmt.Sprintf("mem_conf_%d", n.Add(1))
		ctx, err := tenant.WithTenant(context.Background(), "conf")
		if err != nil {
			t.Fatal(err)
		}
		a := memgraph.New(reg, nil, memgraph.WithLiveTargetResolver(func(context.Context, string) (string, error) {
			return target, nil
		}))
		t.Cleanup(func() { _ = a.Close() })
		return graphtest.Harness{Graph: a, Target: target, Ctx: ctx}
	})
}
