package pggraph_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xraph/fabriq/adapters/graphtest"
	"github.com/xraph/fabriq/adapters/pggraph"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

func TestPGGraphConformance_MemoryStore(t *testing.T) {
	reg := registry.New()
	var n atomic.Int64
	graphtest.Run(t, func(t *testing.T) graphtest.Harness {
		target := fmt.Sprintf("pg_conf_%d", n.Add(1))
		ctx, err := tenant.WithTenant(context.Background(), "conf")
		if err != nil {
			t.Fatal(err)
		}
		a := pggraph.NewWithMemoryStore(reg, nil, pggraph.WithLiveTargetResolver(func(context.Context, string) (string, error) {
			return target, nil
		}))
		t.Cleanup(func() { _ = a.Close() })
		return graphtest.Harness{Graph: a, Target: target, Ctx: ctx}
	})
}

func TestPGGraph_TenantIsolationOnSharedTargetAndMissingTenant(t *testing.T) {
	reg := registry.New()
	a := pggraph.NewWithMemoryStore(reg, nil, pggraph.WithLiveTargetResolver(func(context.Context, string) (string, error) {
		return "shared_target", nil
	}))
	t.Cleanup(func() { _ = a.Close() })

	// Missing tenant must fail with ErrNoTenant on ApplyMutations, Query, DropTarget.
	var ids []string
	if err := a.ApplyMutations(context.Background(), "shared_target", []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Version: 1},
	}); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("ApplyMutations without tenant: got %v, want ErrNoTenant", err)
	}
	if err := a.Query(context.Background(), `MATCH (a:Asset) RETURN a.id`, nil, &ids); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("Query without tenant: got %v, want ErrNoTenant", err)
	}
	if err := a.DropTarget(context.Background(), "shared_target"); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("DropTarget without tenant: got %v, want ErrNoTenant", err)
	}

	ctxA, err := tenant.WithTenant(context.Background(), "tenant_a")
	if err != nil {
		t.Fatal(err)
	}
	ctxB, err := tenant.WithTenant(context.Background(), "tenant_b")
	if err != nil {
		t.Fatal(err)
	}

	if err := a.ApplyMutations(ctxA, "shared_target", []projection.Mutation{
		projection.NodeUpsert{Label: "Asset", ID: "A1", Props: map[string]any{"name": "Alpha"}, Version: 1},
	}); err != nil {
		t.Fatal(err)
	}

	// Tenant B must not see Tenant A's node even on the same explicit target name.
	ids = nil
	if err := a.Query(ctxB, `MATCH (a:Asset) RETURN a.id`, nil, &ids); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 0 {
		t.Fatalf("cross-tenant leak on shared_target: %v", ids)
	}

	// Dropping shared_target as Tenant B must not wipe Tenant A's data.
	if err := a.DropTarget(ctxB, "shared_target"); err != nil {
		t.Fatal(err)
	}
	ids = nil
	if err := a.Query(ctxA, `MATCH (a:Asset) RETURN a.id`, nil, &ids); err != nil {
		t.Fatal(err)
	}
	if len(ids) != 1 || ids[0] != "A1" {
		t.Fatalf("Tenant B DropTarget wiped Tenant A: %v", ids)
	}

	// AggregateVersions must succeed with bare context by stamping tenantID.
	ent := &registry.Entity{Spec: registry.EntitySpec{Name: "asset", GraphNode: "Asset"}}
	versA, err := a.AggregateVersions(context.Background(), "tenant_a", ent)
	if err != nil {
		t.Fatalf("AggregateVersions tenant_a: %v", err)
	}
	if versA["A1"] != 1 {
		t.Fatalf("versA = %v, want A1:1", versA)
	}
	versB, err := a.AggregateVersions(context.Background(), "tenant_b", ent)
	if err != nil {
		t.Fatalf("AggregateVersions tenant_b: %v", err)
	}
	if len(versB) != 0 {
		t.Fatalf("versB leaked tenant_a: %v", versB)
	}
}

func TestPGGraph_SchemaDDLHasRLSPoliciesAndTombstones(t *testing.T) {
	tables := pggraph.SchemaDDL()
	all := strings.Join(tables, "\n")
	for _, tbl := range []string{"fabriq_graph_nodes", "fabriq_graph_edges", "fabriq_graph_tombstones"} {
		if !strings.Contains(all, "CREATE TABLE IF NOT EXISTS "+tbl) {
			t.Fatalf("missing CREATE TABLE for %s:\n%s", tbl, all)
		}
		if !strings.Contains(all, "tenant_id") {
			t.Fatalf("missing tenant_id column:\n%s", all)
		}
	}
	rls := pggraph.RLSPolicyDDL()
	for _, tbl := range []string{"fabriq_graph_nodes", "fabriq_graph_edges", "fabriq_graph_tombstones"} {
		stmts, ok := rls[tbl]
		if !ok {
			t.Fatalf("missing RLS policy DDL for %s", tbl)
		}
		joined := strings.Join(stmts, "\n")
		for _, want := range []string{
			"ALTER TABLE " + tbl + " ENABLE ROW LEVEL SECURITY",
			"ALTER TABLE " + tbl + " FORCE ROW LEVEL SECURITY",
			"CREATE POLICY tenant_isolation ON " + tbl,
			"USING (tenant_id = current_setting('app.tenant_id', true))",
			"WITH CHECK (tenant_id = current_setting('app.tenant_id', true))",
		} {
			if !strings.Contains(joined, want) {
				t.Fatalf("RLS DDL for %s missing %q:\n%s", tbl, want, joined)
			}
		}
		if strings.Contains(joined, "DROP POLICY") {
			t.Fatalf("RLS DDL for %s must not emit DROP POLICY:\n%s", tbl, joined)
		}
	}
}
