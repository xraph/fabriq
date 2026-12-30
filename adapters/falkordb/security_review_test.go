package falkordb

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/tenant"
)

func TestCypherFor_SecurityAndConsistencyRegressions(t *testing.T) {
	// NodeUpsert must always set n.version = $version and skip payload "version".
	cy, params, err := cypherFor(projection.NodeUpsert{
		Label: "Asset", ID: "A1", Props: map[string]any{"name": "P", "version": int64(999)}, Version: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(cy, "n.version = $version") {
		t.Fatalf("NodeUpsert must always set n.version = $version:\n%s", cy)
	}
	if _, leaked := params["p_version"]; leaked {
		t.Fatalf("payload version must not produce p_version param: %v", params)
	}

	// RelUpsert with Entity must include _entity in MERGE pattern to prevent hijacking.
	rcy, _, err := cypherFor(projection.RelUpsert{
		ID: "E1", Entity: "bar", Type: "SIMILAR", FromLabel: "A", FromID: "1", ToLabel: "B", ToID: "2", Version: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rcy, "MERGE (from)-[r:SIMILAR {id: $rel_id, _entity: $entity}]->(to)") {
		t.Fatalf("RelUpsert MERGE must scope by _entity:\n%s", rcy)
	}

	// EdgeUpsert stale deletion must check stale.version <= $version.
	ecy, _, err := cypherFor(projection.EdgeUpsert{
		Rel: "LOC", FromLabel: "A", FromID: "1", ToLabel: "S", ToID: "2", Version: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ecy, "coalesce(stale.version, 0) <= $version") {
		t.Fatalf("EdgeUpsert must version-gate stale deletion:\n%s", ecy)
	}

	// 64-char property key must serialize cleanly with p_ prefix (66 chars).
	longKey := strings.Repeat("a", 64)
	_, lparams, err := cypherFor(projection.NodeUpsert{
		Label: "Asset", ID: "A1", Props: map[string]any{longKey: "ok"}, Version: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cypherParams(lparams); err != nil {
		t.Fatalf("64-char property key failed cypherParams: %v", err)
	}

	// NaN / Inf must be rejected; tiny floats must preserve precision.
	if _, err := cypherParams(map[string]any{"x": math.NaN()}); err == nil {
		t.Fatal("NaN must be rejected")
	}
	if _, err := cypherParams(map[string]any{"x": math.Inf(1)}); err == nil {
		t.Fatal("+Inf must be rejected")
	}
	small, err := cypherParams(map[string]any{"x": 1e-7})
	if err != nil || strings.Contains(small, "x=0 ") {
		t.Fatalf("1e-7 lost precision: %q err=%v", small, err)
	}
}

func TestValidateTarget_RejectsCrossTenant(t *testing.T) {
	ctx, _ := tenant.WithTenant(context.Background(), "acme")
	if err := validateTargetTenant(ctx, "tenant_victim_v2"); err == nil {
		t.Fatal("expected error when acme targets tenant_victim_v2")
	}
	if err := validateTargetTenant(ctx, "tenant_acme_valpha"); err == nil {
		t.Fatal("expected error when acme targets non-numeric suffix tenant_acme_valpha")
	}
	if err := validateTargetTenant(ctx, "tenant_acme_v"); err == nil {
		t.Fatal("expected error when acme targets empty version suffix tenant_acme_v")
	}
	if err := validateTargetTenant(ctx, "tenant_acme_v2"); err != nil {
		t.Fatalf("acme targeting tenant_acme_v2 rejected: %v", err)
	}
}
