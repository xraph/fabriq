package agent

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/registry"
)

type scopedNote struct {
	grove.BaseModel `grove:"table:scoped_notes"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenantId"`
	Version         int64  `grove:"version,notnull" json:"version"`
	SiteID          string `grove:"site_id" json:"siteId"`
	Title           string `grove:"title" json:"title"`
	Body            string `grove:"body" json:"body"`
}

func scopedDistillRegistry(t *testing.T) *registry.Registry {
	t.Helper()
	r := registry.New()
	r.MustRegister(registry.EntitySpec{
		Name:      "snote",
		Kind:      registry.KindAggregate,
		Model:     (*scopedNote)(nil),
		Subscribe: []registry.Scope{registry.ByID, registry.ByField("site", "site_id"), registry.ByTenant},
		Distill: &registry.DistillSpec{
			SourceFields: []string{"title", "body"},
			Scopes:       []string{"site"},
		},
	})
	if err := EnsureDigestEntity(r); err != nil {
		t.Fatal(err)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRollupDirty_MatchesFullRollupAndSkipsUntouchedScopes(t *testing.T) {
	// Empty dirty set must be an instant no-op.
	r := scopedDistillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	sum := &fakeSummarizer{}
	emb := stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}
	d, err := NewDistiller(fab, r, emb, sum, nil, cas, DistillConfig{VectorDims: 3, NoiseFloor: 999})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	if rep, rerr := d.RollupDirty(ctx, nil); rerr != nil || rep.TenantRolled || rep.ScopeNodes != 0 {
		t.Fatalf("empty RollupDirty should be no-op: rep=%+v err=%v", rep, rerr)
	}

	// Seed 20 notes across 10 sites.
	for site := 0; site < 10; site++ {
		for j := 0; j < 2; j++ {
			id := fmt.Sprintf("s%d-n%d", site, j)
			siteID := fmt.Sprintf("site-%d", site)
			if _, derr := d.DistillL0(ctx, "snote", id, map[string]any{
				"id": id, "site_id": siteID, "title": "T " + id, "body": "B " + id,
			}); derr != nil {
				t.Fatalf("distill %s: %v", id, derr)
			}
		}
	}
	if _, err = d.Rollup(ctx); err != nil {
		t.Fatalf("initial rollup: %v", err)
	}

	// Mutate 1 note in site-1 and run RollupDirty.
	beforeCalls := sum.calls
	if _, err = d.DistillL0(ctx, "snote", "s1-n0", map[string]any{
		"id": "s1-n0", "site_id": "site-1", "title": "Updated", "body": "Brand new fault",
	}); err != nil {
		t.Fatalf("re-distill s1-n0: %v", err)
	}
	callsAfterL0 := sum.calls
	if callsAfterL0 != beforeCalls+1 {
		t.Fatalf("expected 1 L0 summarize call, got %d", callsAfterL0-beforeCalls)
	}

	rep, err := d.RollupDirty(ctx, []string{L0ID("snote", "s1-n0")})
	if err != nil {
		t.Fatalf("RollupDirty: %v", err)
	}
	if rep.ScopeNodes != 1 || !rep.TenantRolled {
		t.Fatalf("expected exactly 1 scope + tenant root rolled, got %+v", rep)
	}
	if sum.calls-callsAfterL0 != 2 {
		t.Fatalf("expected only 2 internal summarize calls (site-1 + tenant root), got %d", sum.calls-callsAfterL0)
	}

	// Root ContentHash from RollupDirty must match full Rollup exactly!
	dirtyRoot, ok, err := d.getNode(ctx, TenantRootID())
	if err != nil || !ok {
		t.Fatalf("get dirty root: ok=%v err=%v", ok, err)
	}
	fullRep, err := d.Rollup(ctx)
	if err != nil {
		t.Fatalf("full Rollup after RollupDirty: %v", err)
	}
	if fullRep.ScopeNodes != 0 || fullRep.TenantRolled {
		t.Fatalf("full Rollup should short-circuit everything after RollupDirty: %+v", fullRep)
	}
	fullRoot, _, _ := d.getNode(ctx, TenantRootID())
	if fullRoot.ContentHash != dirtyRoot.ContentHash {
		t.Fatalf("root hash mismatch: dirty=%s full=%s", dirtyRoot.ContentHash, fullRoot.ContentHash)
	}

	// Delete last members of site-9 -> RollupDirty must GC site-9!
	for j := 0; j < 2; j++ {
		id := fmt.Sprintf("s9-n%d", j)
		if _, derr := d.DeleteL0(ctx, "snote", id); derr != nil {
			t.Fatalf("delete %s: %v", id, derr)
		}
	}
	if _, err = d.RollupDirty(ctx, []string{L0ID("snote", "s9-n0"), L0ID("snote", "s9-n1")}); err != nil {
		t.Fatalf("RollupDirty after delete: %v", err)
	}
	if _, exists, _ := d.getNode(ctx, ScopeID("site", "site-9")); exists {
		t.Fatal("expected emptied scope site-9 to be garbage-collected by RollupDirty")
	}
}

func TestRollupDirty_FormsNewClusterWhenCrossingNoiseFloor(t *testing.T) {
	r := scopedDistillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	emb := stubEmbedder{dims: 3, vec: []float32{1, 0, 0}}
	d, err := NewDistiller(fab, r, emb, &fakeSummarizer{}, nil, cas, DistillConfig{VectorDims: 3, NoiseFloor: 2})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	if _, err = d.DistillL0(ctx, "snote", "n1", map[string]any{"id": "n1", "site_id": "s1", "title": "A", "body": "one"}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.RollupDirty(ctx, []string{L0ID("snote", "n1")}); err != nil {
		t.Fatal(err)
	}
	l1Before, _ := d.listNodes(ctx, LevelScope)
	for _, n := range l1Before {
		if isClusterID(n.ID) {
			t.Fatalf("expected no cluster with 1 member, got %s", n.ID)
		}
	}

	if _, err = d.DistillL0(ctx, "snote", "n2", map[string]any{"id": "n2", "site_id": "s2", "title": "B", "body": "two"}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.RollupDirty(ctx, []string{L0ID("snote", "n2")}); err != nil {
		t.Fatal(err)
	}
	l1After, _ := d.listNodes(ctx, LevelScope)
	foundCluster := false
	for _, n := range l1After {
		if isClusterID(n.ID) {
			foundCluster = true
		}
	}
	if !foundCluster {
		t.Fatal("expected cluster node to materialize when crossing NoiseFloor=2")
	}

	dirtyRoot, _, _ := d.getNode(ctx, TenantRootID())
	fullRep, err := d.Rollup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fullRoot, _, _ := d.getNode(ctx, TenantRootID())
	if dirtyRoot.ContentHash != fullRoot.ContentHash || fullRep.TenantRolled {
		t.Fatalf("cluster birth mismatch: dirty=%s full=%s fullRep=%+v", dirtyRoot.ContentHash, fullRoot.ContentHash, fullRep)
	}
}

type multiVecEmbedder struct {
	dims   int
	byText map[string][]float32
}

func (m multiVecEmbedder) Dims() int { return m.dims }
func (m multiVecEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, len(texts))
	for i, txt := range texts {
		for key, vec := range m.byText {
			if len(key) > 0 && strings.Contains(txt, key) {
				out[i] = vec
				break
			}
		}
		if out[i] == nil {
			out[i] = []float32{1, 0, 0}
		}
	}
	return out, nil
}

func TestRollupDirty_AdaptiveDepthSplitMatchesFullRollup(t *testing.T) {
	r := scopedDistillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	emb := multiVecEmbedder{
		dims: 3,
		byText: map[string][]float32{
			"alpha": {1, 0, 0},
			"beta":  {0, 1, 0},
			"gamma": {0, 0, 1},
			"delta": {-1, 0, 0},
			"eps":   {0, -1, 0},
		},
	}
	d, err := NewDistiller(fab, r, emb, &fakeSummarizer{}, nil, cas, DistillConfig{
		VectorDims: 3,
		MaxFanIn:   2,
		NoiseFloor: 999,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)
	names := []string{"alpha", "beta", "gamma", "delta", "eps"}
	dirty := make([]string, 0, len(names))
	for _, nm := range names {
		if _, derr := d.DistillL0(ctx, "snote", nm, map[string]any{"id": nm, "site_id": "big", "title": nm, "body": "data " + nm}); derr != nil {
			t.Fatal(derr)
		}
		dirty = append(dirty, L0ID("snote", nm))
	}
	if _, err = d.RollupDirty(ctx, dirty); err != nil {
		t.Fatal(err)
	}
	dirtyRoot, _, _ := d.getNode(ctx, TenantRootID())
	fullRep, err := d.Rollup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fullRoot, _, _ := d.getNode(ctx, TenantRootID())
	if dirtyRoot.ContentHash != fullRoot.ContentHash || fullRep.TenantRolled {
		t.Fatalf("adaptive-depth split mismatch: dirty=%s full=%s fullRep=%+v", dirtyRoot.ContentHash, fullRoot.ContentHash, fullRep)
	}
}
