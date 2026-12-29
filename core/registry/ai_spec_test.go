package registry

import (
	"strings"
	"testing"

	"github.com/xraph/grove"
)

type aiTestModel struct {
	grove.BaseModel `grove:"table:ai_test_items"`
	ID              string `grove:"id,pk"`
	TenantID        string `grove:"tenant_id,notnull"`
	Version         int64  `grove:"version,notnull"`
	SiteID          string `grove:"site_id"`
	Title           string `grove:"title"`
	Summary         string `grove:"summary"`
	InternalNote    string `grove:"internal_note"`
}

func TestAISpec_ExpandsSearchEmbedDistillAndInfersScopes(t *testing.T) {
	reg := New()
	err := reg.Register(EntitySpec{
		Name:      "incident",
		Kind:      KindAggregate,
		Model:     (*aiTestModel)(nil),
		Subscribe: []Scope{ByID, ByField("site", "site_id"), ByTenant},
		AI:        AIFields("title", "summary").WithBudget(512).WithPromptFields("title", "summary"),
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	if err = reg.Validate(); err != nil {
		t.Fatalf("Validate failed: %v", err)
	}
	ent, ok := reg.Get("incident")
	if !ok {
		t.Fatal("incident missing from registry")
	}
	if ent.Spec.Search.Index != "incident" {
		t.Fatalf("expected search index 'incident', got %q", ent.Spec.Search.Index)
	}
	if strings.Join(ent.Spec.Search.Fields, ",") != "title,summary" {
		t.Fatalf("unexpected search fields: %v", ent.Spec.Search.Fields)
	}
	if ent.Spec.Embed == nil || strings.Join(ent.Spec.Embed.Fields, ",") != "title,summary" {
		t.Fatalf("unexpected embed spec: %+v", ent.Spec.Embed)
	}
	if ent.Spec.Distill == nil {
		t.Fatal("expected distill spec to be populated")
	}
	if strings.Join(ent.Spec.Distill.SourceFields, ",") != "title,summary" {
		t.Fatalf("unexpected distill fields: %v", ent.Spec.Distill.SourceFields)
	}
	if strings.Join(ent.Spec.Distill.Scopes, ",") != "site" {
		t.Fatalf("expected inferred scope [site], got %v", ent.Spec.Distill.Scopes)
	}
	if ent.Spec.Distill.Budget != 512 {
		t.Fatalf("expected distill budget 512, got %d", ent.Spec.Distill.Budget)
	}
}

func TestAISpec_ExplicitSpecsTakePrecedenceAndDisableFlagsWork(t *testing.T) {
	reg := New()
	err := reg.Register(EntitySpec{
		Name:   "incident",
		Kind:   KindAggregate,
		Model:  (*aiTestModel)(nil),
		Search: SearchSpec{Index: "custom_incidents", Fields: []string{"title"}},
		Embed:  &EmbedSpec{Fields: []string{"summary"}},
		AI:     AIFields("title", "summary").WithoutDistill(),
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	ent, _ := reg.Get("incident")
	if ent.Spec.Search.Index != "custom_incidents" {
		t.Fatalf("explicit search overwritten: %+v", ent.Spec.Search)
	}
	if strings.Join(ent.Spec.Embed.Fields, ",") != "summary" {
		t.Fatalf("explicit embed overwritten: %+v", ent.Spec.Embed)
	}
	if ent.Spec.Distill != nil {
		t.Fatalf("WithoutDistill should leave Distill nil, got %+v", ent.Spec.Distill)
	}

	reg2 := New()
	err = reg2.Register(EntitySpec{
		Name:  "incident",
		Kind:  KindAggregate,
		Model: (*aiTestModel)(nil),
		AI:    AIFields("title").WithoutSearch().WithoutEmbed().WithScopes("site"),
	})
	if err != nil {
		t.Fatalf("Register reg2 failed: %v", err)
	}
	ent2, _ := reg2.Get("incident")
	if ent2.Spec.Search.Index != "" || ent2.Spec.Embed != nil || ent2.Spec.Distill == nil {
		t.Fatalf("unexpected disable behavior: search=%+v embed=%+v distill=%+v", ent2.Spec.Search, ent2.Spec.Embed, ent2.Spec.Distill)
	}
	if strings.Join(ent2.Spec.Distill.Scopes, ",") != "site" {
		t.Fatalf("expected explicit scope [site], got %v", ent2.Spec.Distill.Scopes)
	}
}

func TestAISpec_WithTextWorksWithoutFields(t *testing.T) {
	reg := New()
	err := reg.Register(EntitySpec{
		Name:  "incident",
		Kind:  KindAggregate,
		Model: (*aiTestModel)(nil),
		AI: AIFields().WithText(func(vals map[string]any) string {
			return vals["title"].(string)
		}),
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}
	ent, _ := reg.Get("incident")
	if ent.Spec.Search.Index != "" {
		t.Fatalf("search should not auto-wire with Text-only AI spec, got %+v", ent.Spec.Search)
	}
	if ent.Spec.Embed == nil || ent.Spec.Embed.Text == nil {
		t.Fatal("expected Embed.Text to be wired")
	}
	if ent.Spec.Distill == nil || ent.Spec.Distill.Text == nil {
		t.Fatal("expected Distill.Text to be wired")
	}
}

func TestAISpec_RejectsInvalidConfigs(t *testing.T) {
	cases := []struct {
		name string
		ai   *AISpec
	}{
		{name: "empty", ai: &AISpec{}},
		{name: "unknown field", ai: AIFields("no_such_col")},
		{name: "unknown prompt field", ai: AIFields("title").WithPromptFields("ghost_col")},
		{name: "unknown scope", ai: AIFields("title").WithScopes("nonexistent_scope")},
		{name: "negative budget", ai: AIFields("title").WithBudget(-1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reg := New()
			err := reg.Register(EntitySpec{
				Name:  "incident",
				Kind:  KindAggregate,
				Model: (*aiTestModel)(nil),
				AI:    tc.ai,
			})
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}
