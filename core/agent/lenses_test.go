package agent

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/registry"
)

type lensNote struct {
	grove.BaseModel `grove:"table:lens_notes"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	Title           string `grove:"title,notnull"`
	Body            string `grove:"body"`
	SiteID          string `grove:"site_id"`
}

type atomicCountingEmbedder struct {
	dims  int
	vec   []float32
	calls atomic.Int64
}

func (e *atomicCountingEmbedder) Dims() int { return e.dims }
func (e *atomicCountingEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	e.calls.Add(1)
	out := make([][]float32, len(texts))
	for i := range texts {
		out[i] = e.vec
	}
	return out, nil
}

type taggedSummarizer struct {
	tag   string
	calls atomic.Int64
}

func (s *taggedSummarizer) Summarize(_ context.Context, in SummaryInput) (string, error) {
	s.calls.Add(1)
	if len(in.Children) > 0 {
		parts := make([]string, 0, len(in.Children))
		for _, c := range in.Children {
			parts = append(parts, c.Summary)
		}
		return s.tag + ":rollup(" + strings.Join(parts, ",") + ")", nil
	}
	return s.tag + ":" + string(in.Raw), nil
}

func TestLensNameValidationAndIDRoundTrip(t *testing.T) {
	for _, bad := range []string{"", "../evil", "UPPER", "a:b", "has space", strings.Repeat("a", 33)} {
		if err := ValidateLensName(bad); err == nil {
			t.Fatalf("expected invalid lens name %q to fail", bad)
		}
	}
	for _, good := range []string{"security", "ops-v2", "lens_1", "a"} {
		if err := ValidateLensName(good); err != nil {
			t.Fatalf("expected valid lens name %q, got %v", good, err)
		}
	}
	shadow := LensNodeID("security", L0ID("note", "n1"))
	name, base, ok := StripLensNodeID(shadow)
	if !ok || name != "security" || base != L0ID("note", "n1") {
		t.Fatalf("StripLensNodeID(%q) = (%q, %q, %v)", shadow, name, base, ok)
	}
	if _, _, ok := StripLensNodeID(L0ID("note", "n1")); ok {
		t.Fatal("expected live node ID not to strip as lens ID")
	}
}

func TestBuildLensIsolationAndZeroCostPromote(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name: "note", Kind: registry.KindAggregate, Model: (*lensNote)(nil),
		Distill: &registry.DistillSpec{SourceFields: []string{"title", "body"}, Scopes: []string{"site"}},
	})
	_ = EnsureDigestEntity(reg)
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	w := fabriqtest.NewWorld(reg)
	fab := newFakeFabric(t, w)
	cas := fabriqtest.NewFakeCAS()
	emb := &atomicCountingEmbedder{dims: 3, vec: []float32{1, 0, 0}}
	liveSum := &taggedSummarizer{tag: "live"}
	lensSum := &taggedSummarizer{tag: "sec"}

	d, err := NewDistiller(fab, reg, emb, liveSum, nil, cas, DistillConfig{VectorDims: 3})
	if err != nil {
		t.Fatal(err)
	}
	tk, err := NewToolkit(fab, reg, emb, Config{VectorDims: 3, CAS: cas})
	if err != nil {
		t.Fatal(err)
	}
	ctx := testCtx(t)

	// Seed two scoped live distillable rows and build live tree.
	r1, err := fab.Exec(ctx, command.Command{
		Entity: "note", Op: command.OpCreate, AggID: "n1",
		Payload: &lensNote{Title: "Firewall", Body: "open port 22", SiteID: "s1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fab.Exec(ctx, command.Command{
		Entity: "note", Op: command.OpCreate, AggID: "n2",
		Payload: &lensNote{Title: "Gateway", Body: "weak cipher", SiteID: "s1"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err = d.Distill(ctx); err != nil {
		t.Fatal(err)
	}
	liveBefore, err := tk.Map(ctx, MapRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(liveBefore) == 0 {
		t.Fatal("expected live digest nodes")
	}

	// Build shadow lens "security" with its own summarizer & focus prompt.
	rep, err := d.BuildLens(ctx, DistillLens{
		Name:          "security",
		RecipeVersion: "sec-v1",
		FocusPrompt:   "Highlight security exposures.",
		Budget:        200,
		Summarizer:    lensSum,
	})
	if err != nil {
		t.Fatalf("BuildLens: %v", err)
	}
	if rep.BuiltL0 != 2 || rep.ScopeNodes != 1 || rep.ClusterNodes != 1 || !rep.TenantRolled {
		t.Fatalf("unexpected lens report: %+v", rep)
	}

	// Isolation: live Map, Resolve, and Recall MUST NOT contain any lens:* nodes.
	liveAfterBuild, err := tk.Map(ctx, MapRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(liveAfterBuild) != len(liveBefore) {
		t.Fatalf("shadow lens leaked into live Map: before=%d after=%d", len(liveBefore), len(liveAfterBuild))
	}
	for _, ln := range liveAfterBuild {
		if strings.HasPrefix(ln.ID, "lens:") {
			t.Fatalf("shadow lens node leaked into live Map: %+v", ln)
		}
	}
	pack, err := tk.Recall(ctx, RecallRequest{Query: "firewall", Entities: []string{"note"}, Budget: 2000, Altitude: AltScope})
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range pack.Items {
		if strings.HasPrefix(it.ID, "lens:") {
			t.Fatalf("shadow lens node leaked into live Recall: %+v", it)
		}
	}

	// MapLens & DigestLens inspect the shadow tree with canonical stripped IDs.
	lensLines, err := tk.MapLens(ctx, "security", MapRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(lensLines) == 0 {
		t.Fatal("expected non-empty MapLens")
	}
	for _, ln := range lensLines {
		if strings.HasPrefix(ln.ID, "lens:") {
			t.Fatalf("MapLens must return canonical stripped IDs, got %q", ln.ID)
		}
	}
	view, err := tk.DigestLens(ctx, "security", L0ID("note", r1.AggID))
	if err != nil {
		t.Fatalf("DigestLens: %v", err)
	}
	if !strings.Contains(view.Summary, "sec:") {
		t.Fatalf("expected lens summary tagged with 'sec:', got %q", view.Summary)
	}

	// PromoteLens MUST make ZERO new Summarizer or Embedder calls!
	sumCallsBefore := liveSum.calls.Load() + lensSum.calls.Load()
	embCallsBefore := emb.calls.Load()

	promRep, err := d.PromoteLens(ctx, "security")
	if err != nil {
		t.Fatalf("PromoteLens: %v", err)
	}
	if promRep.Promoted == 0 || promRep.CleanedShadow == 0 {
		t.Fatalf("unexpected promote report: %+v", promRep)
	}
	if got := liveSum.calls.Load() + lensSum.calls.Load(); got != sumCallsBefore {
		t.Fatalf("PromoteLens invoked Summarizer (%d -> %d)", sumCallsBefore, got)
	}
	if got := emb.calls.Load(); got != embCallsBefore {
		t.Fatalf("PromoteLens invoked Embedder (%d -> %d)", embCallsBefore, got)
	}

	// After promotion, MapLens is empty and live Digest carries the promoted summary.
	afterLens, err := tk.MapLens(ctx, "security", MapRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if len(afterLens) != 0 {
		t.Fatalf("expected shadow nodes cleaned after PromoteLens, got %+v", afterLens)
	}
	liveView, err := tk.Digest(ctx, L0ID("note", r1.AggID))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(liveView.Summary, "sec:") {
		t.Fatalf("expected promoted live summary to carry 'sec:', got %q", liveView.Summary)
	}
}
