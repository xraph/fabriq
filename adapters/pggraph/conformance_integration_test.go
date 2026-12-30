//go:build integration

package pggraph_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/adapters/graphtest"
	"github.com/xraph/fabriq/adapters/pggraph"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/fabriqtest"
)

func TestPGGraphConformance(t *testing.T) {
	dsn := fabriqtest.StartPostgres(t)
	reg := registry.New()
	var n atomic.Int64
	graphtest.Run(t, func(t *testing.T) graphtest.Harness {
		target := fmt.Sprintf("pg_conf_%d", n.Add(1))
		ctx, err := tenant.WithTenant(context.Background(), "conf")
		if err != nil {
			t.Fatal(err)
		}
		a, err := pggraph.Open(ctx, pggraph.Config{DSN: dsn}, reg, nil,
			pggraph.WithLiveTargetResolver(func(context.Context, string) (string, error) {
				return target, nil
			}))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = a.Close() })
		return graphtest.Harness{Graph: a, Target: target, Ctx: ctx}
	})
}

func TestPGGraph_RLSTenantIsolation(t *testing.T) {
	dsn := fabriqtest.StartPostgres(t)
	reg := registry.New()
	ctxA, err := tenant.WithTenant(context.Background(), "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	ctxB, err := tenant.WithTenant(context.Background(), "tenant_b")
	if err != nil {
		t.Fatal(err)
	}
	a, err := pggraph.Open(ctxA, pggraph.Config{DSN: dsn}, reg, nil,
		pggraph.WithLiveTargetResolver(func(context.Context, string) (string, error) {
			return "shared_rls_target", nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })

	if err := a.ApplyMutations(ctxA, "shared_rls_target", []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Alpha"}, Version: 1},
	}); err != nil {
		t.Fatal(err)
	}
	var ids []string
	if err := a.Query(ctxB, `MATCH (a:Asset) RETURN a.id`, nil, &ids); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 0 {
		t.Fatalf("RLS leak across tenants: %v", ids)
	}

	db := pgdriver.New()
	if err := db.Open(context.Background(), dsn); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, tbl := range []string{"fabriq_graph_nodes", "fabriq_graph_edges", "fabriq_graph_tombstones"} {
		var rls, forced bool
		if err := db.QueryRow(context.Background(),
			`SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = $1`, tbl).Scan(&rls, &forced); err != nil {
			t.Fatalf("pg_class check %s: %v", tbl, err)
		}
		if !rls || !forced {
			t.Fatalf("table %s: relrowsecurity=%v relforcerowsecurity=%v, want true/true", tbl, rls, forced)
		}
		var policies int
		if err := db.QueryRow(context.Background(),
			`SELECT count(*) FROM pg_policies WHERE schemaname = current_schema() AND tablename = $1 AND policyname = 'tenant_isolation'`, tbl).Scan(&policies); err != nil {
			t.Fatalf("pg_policies check %s: %v", tbl, err)
		}
		if policies != 1 {
			t.Fatalf("table %s: tenant_isolation policy count = %d, want 1", tbl, policies)
		}
	}
}
