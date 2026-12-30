package query_test

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type cwSite struct {
	grove.BaseModel `grove:"table:sites"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Name            string `grove:"name,notnull"`
}

type cwAsset struct {
	grove.BaseModel `grove:"table:assets"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Name            string `grove:"name,notnull"`
	SiteID          string `grove:"site_id"`
}

type cwRelStub struct {
	sites  map[string]cwSite
	assets map[string]cwAsset
}

func (r *cwRelStub) Get(context.Context, string, string, any) error { return nil }
func (r *cwRelStub) GetMany(_ context.Context, entity string, ids []string, into any) error {
	switch entity {
	case "site":
		out := make([]*cwSite, 0, len(ids))
		for _, id := range ids {
			if s, ok := r.sites[id]; ok {
				cp := s
				out = append(out, &cp)
			}
		}
		*(into.(*[]*cwSite)) = out
	case "asset":
		out := make([]*cwAsset, 0, len(ids))
		for _, id := range ids {
			if a, ok := r.assets[id]; ok {
				cp := a
				out = append(out, &cp)
			}
		}
		*(into.(*[]*cwAsset)) = out
	}
	return nil
}
func (r *cwRelStub) List(context.Context, string, query.ListQuery, any) error { return nil }
func (r *cwRelStub) Query(context.Context, any, string, ...any) error         { return nil }

type cwGraphStub struct {
	lastCypher string
	lastParams map[string]any
	ids        []string
}

func (g *cwGraphStub) Query(_ context.Context, cypher string, params map[string]any, into any) error {
	g.lastCypher = cypher
	g.lastParams = params
	*(into.(*[]string)) = append([]string(nil), g.ids...)
	return nil
}
func (g *cwGraphStub) TraverseAndHydrate(context.Context, string, map[string]any, any) error {
	return nil
}
func (g *cwGraphStub) ApplyMutations(context.Context, string, []projection.Mutation) error {
	return nil
}

func TestWalkOutAndWalkIn(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "site", Kind: registry.KindAggregate, Model: (*cwSite)(nil), GraphNode: "Site"})
	reg.MustRegister(registry.EntitySpec{
		Name: "asset", Kind: registry.KindAggregate, Model: (*cwAsset)(nil), GraphNode: "Asset",
		Edges: []registry.EdgeSpec{{Field: "site_id", Rel: "LOCATED_AT", Target: "site"}},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	rel := &cwRelStub{
		sites:  map[string]cwSite{"S1": {ID: "S1", Name: "Plant"}},
		assets: map[string]cwAsset{"A1": {ID: "A1", Name: "Pump"}, "A2": {ID: "A2", Name: "Valve"}},
	}
	g := &cwGraphStub{}
	assets, err := query.For[cwAsset](reg, rel)
	if err != nil {
		t.Fatal(err)
	}
	sites, err := query.For[cwSite](reg, rel)
	if err != nil {
		t.Fatal(err)
	}
	assets.WithGraph(g)
	sites.WithGraph(g)

	ctx, _ := tenant.WithTenant(context.Background(), "acme")

	// WalkOut: asset -> site
	g.ids = []string{"S1"}
	gotSites, err := query.WalkOut(ctx, assets, sites, "A1", "LOCATED_AT")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotSites) != 1 || gotSites[0].ID != "S1" {
		t.Fatalf("WalkOut = %+v", gotSites)
	}
	if got := g.lastCypher; got != "MATCH (n:Asset {id: $id})-[:LOCATED_AT]->(m:Site) RETURN m.id ORDER BY m.id" {
		t.Fatalf("WalkOut cypher = %q", got)
	}

	// WalkIn: site <- asset with scope
	sctx, _ := tenant.WithScope(ctx, "proj_1")
	g.ids = []string{"A1", "A2"}
	gotAssets, err := query.WalkIn(sctx, sites, assets, "S1", "LOCATED_AT")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotAssets) != 2 || gotAssets[0].ID != "A1" || gotAssets[1].ID != "A2" {
		t.Fatalf("WalkIn = %+v", gotAssets)
	}
	if !strings.Contains(g.lastCypher, "m.scope_id IS NULL OR m.scope_id = $scope") {
		t.Fatalf("WalkIn scoped cypher missing predicate: %q", g.lastCypher)
	}
	if !strings.Contains(g.lastCypher, "<-[:LOCATED_AT]-") {
		t.Fatalf("WalkIn cypher missing reverse arrow: %q", g.lastCypher)
	}

	// Undeclared edge rejected
	if _, err := query.WalkOut(ctx, assets, sites, "A1", "WRONG_REL"); err == nil {
		t.Fatal("expected error for undeclared cross-entity edge")
	}
}
