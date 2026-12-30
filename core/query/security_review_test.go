package query_test

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

func TestValidateReadOnlyCypher_SecurityRegressions(t *testing.T) {
	rejected := []string{
		"MATCH (n) // c\rDETACH DELETE n",
		"MATCH (n) // c\u2028CREATE (m)",
		"MATCH (n) // c\u2029DROP INDEX",
		"USE other_db MATCH (n) RETURN n",
		"COPY Asset FROM 'file.csv'",
		"EXPORT DATABASE '/tmp/out'",
		"ALTER USER admin",
		"GRANT ALL ON GRAPH",
		"REVOKE ALL ON GRAPH",
		"ATTACH '/tmp/x' AS db",
		"INSTALL httpfs",
	}
	for _, cy := range rejected {
		if err := query.ValidateReadOnlyCypher(cy); err == nil {
			t.Errorf("ValidateReadOnlyCypher(%q) = nil, want error", cy)
		}
	}
}

func TestScanGraphRows_SecurityRegressions(t *testing.T) {
	// Typed nil pointers must return error, not panic.
	var nilIDs *[]string
	if err := query.ScanGraphRows([]string{"id"}, [][]any{{"a1"}}, nilIDs); err == nil {
		t.Fatal("expected error for typed-nil *[]string")
	}
	var nilMaps *[]map[string]any
	if err := query.ScanGraphRows([]string{"id"}, [][]any{{"a1"}}, nilMaps); err == nil {
		t.Fatal("expected error for typed-nil *[]map[string]any")
	}

	// uint(MaxUint64) into int64 must error instead of wrapping to -1.
	type intRow struct {
		V int64 `json:"v"`
	}
	var ir []intRow
	if err := query.ScanGraphRows([]string{"v"}, [][]any{{uint(math.MaxUint64)}}, &ir); err == nil {
		t.Fatal("expected overflow error for uint(MaxUint64) -> int64")
	}

	// NaN / Inf / huge float into int64 / uint64 must error.
	var ir2 []intRow
	if err := query.ScanGraphRows([]string{"v"}, [][]any{{math.NaN()}}, &ir2); err == nil {
		t.Fatal("expected error for NaN -> int64")
	}
	type uintRow struct {
		V uint64 `json:"v"`
	}
	var ur []uintRow
	if err := query.ScanGraphRows([]string{"v"}, [][]any{{math.Inf(1)}}, &ur); err == nil {
		t.Fatal("expected error for +Inf -> uint64")
	}
	if err := query.ScanGraphRows([]string{"v"}, [][]any{{1e30}}, &ur); err == nil {
		t.Fatal("expected error for 1e30 -> uint64")
	}

	// Non-empty interface mismatch must return error, not panic.
	type ifaceRow struct {
		S fmt.Stringer `json:"s"`
	}
	var sr []ifaceRow
	if err := query.ScanGraphRows([]string{"s"}, [][]any{{"not-a-stringer"}}, &sr); err == nil {
		t.Fatal("expected error assigning string to fmt.Stringer")
	}

	// float32 overflow must error.
	type f32Row struct {
		F float32 `json:"f"`
	}
	var fr []f32Row
	if err := query.ScanGraphRows([]string{"f"}, [][]any{{math.MaxFloat64}}, &fr); err == nil {
		t.Fatal("expected overflow error for math.MaxFloat64 -> float32")
	}
}

func TestWalkOutAndWalkIn_ScopeFiltersSourceNode(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{Name: "site", Kind: registry.KindAggregate, Model: (*cwSite)(nil), GraphNode: "Site"})
	reg.MustRegister(registry.EntitySpec{
		Name: "asset", Kind: registry.KindAggregate, Model: (*cwAsset)(nil), GraphNode: "Asset",
		Edges: []registry.EdgeSpec{{Field: "site_id", Rel: "LOCATED_AT", Target: "site"}},
	})
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	g := &cwGraphStub{}
	assets, _ := query.For[cwAsset](reg, &cwRelStub{})
	sites, _ := query.For[cwSite](reg, &cwRelStub{})
	assets.WithGraph(g)
	sites.WithGraph(g)

	ctx, _ := tenant.WithTenant(context.Background(), "acme")
	sctx, _ := tenant.WithScope(ctx, "s1")
	if _, err := query.WalkOut(sctx, assets, sites, "A1", "LOCATED_AT"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(g.lastCypher, "n.scope_id IS NULL OR n.scope_id = $scope") {
		t.Fatalf("WalkOut must filter source node scope_id: %q", g.lastCypher)
	}
	if !strings.Contains(g.lastCypher, "m.scope_id IS NULL OR m.scope_id = $scope") {
		t.Fatalf("WalkOut must filter target node scope_id: %q", g.lastCypher)
	}
}
