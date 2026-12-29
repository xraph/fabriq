package registry

import "fmt"

// AISpec is a DRY declarative shorthand that opts an entity into full-text
// search, vector auto-embedding, and context distillation in one declaration.
// Explicit Search, Embed, or Distill specs on EntitySpec always take precedence.
type AISpec struct {
	Fields         []string
	Text           func(vals map[string]any) string
	Scopes         []string
	Budget         int
	PromptFields   []string
	DisableSearch  bool
	DisableEmbed   bool
	DisableDistill bool
}

// AIFields returns an AISpec configured for the given domain columns. Chain
// helper methods (WithScopes, WithBudget, WithPromptFields, Without*) to tune it.
func AIFields(fields ...string) *AISpec {
	return &AISpec{Fields: append([]string(nil), fields...)}
}

// WithText overrides Fields for embedding and distillation text generation.
func (a *AISpec) WithText(fn func(vals map[string]any) string) *AISpec {
	a.Text = fn
	return a
}

// WithScopes sets explicit L1 distillation scope names instead of inferring
// them from Subscribe ByField scopes.
func (a *AISpec) WithScopes(scopes ...string) *AISpec {
	a.Scopes = append([]string(nil), scopes...)
	return a
}

// WithBudget sets the default L0 summary token budget hint.
func (a *AISpec) WithBudget(budget int) *AISpec {
	a.Budget = budget
	return a
}

// WithPromptFields restricts which columns prompt renderers (Markdown/XML)
// emit for this entity, keeping internal IDs and noise out of LLM prompts.
func (a *AISpec) WithPromptFields(fields ...string) *AISpec {
	a.PromptFields = append([]string(nil), fields...)
	return a
}

// WithoutSearch prevents AISpec from auto-populating SearchSpec.
func (a *AISpec) WithoutSearch() *AISpec {
	a.DisableSearch = true
	return a
}

// WithoutEmbed prevents AISpec from auto-populating EmbedSpec.
func (a *AISpec) WithoutEmbed() *AISpec {
	a.DisableEmbed = true
	return a
}

// WithoutDistill prevents AISpec from auto-populating DistillSpec.
func (a *AISpec) WithoutDistill() *AISpec {
	a.DisableDistill = true
	return a
}

// expandAISpec validates spec.AI and fills Search, Embed, and Distill when not
// explicitly declared or disabled. Mutates spec in place so Register/Replace
// persist the expanded declaration.
func expandAISpec(spec *EntitySpec, binding *Binding) error {
	ai := spec.AI
	if ai == nil {
		return nil
	}
	if len(ai.Fields) == 0 && ai.Text == nil {
		return fmt.Errorf("fabriq: entity %q: AI spec requires Fields or Text", spec.Name)
	}
	if ai.Budget < 0 {
		return fmt.Errorf("fabriq: entity %q: AI spec budget must be >= 0", spec.Name)
	}
	for _, f := range ai.Fields {
		if !binding.HasColumn(f) {
			return fmt.Errorf("fabriq: entity %q: AI field %q is not a column of %s", spec.Name, f, binding.Table)
		}
	}
	for _, f := range ai.PromptFields {
		if !binding.HasColumn(f) {
			return fmt.Errorf("fabriq: entity %q: AI prompt field %q is not a column of %s", spec.Name, f, binding.Table)
		}
	}

	if !ai.DisableSearch && spec.Search.Index == "" && len(ai.Fields) > 0 {
		spec.Search = SearchSpec{
			Index:  spec.Name,
			Fields: append([]string(nil), ai.Fields...),
		}
	}
	if !ai.DisableEmbed && spec.Embed == nil {
		spec.Embed = &EmbedSpec{
			Fields: append([]string(nil), ai.Fields...),
			Text:   ai.Text,
		}
	}
	if !ai.DisableDistill && spec.Distill == nil {
		scopes, serr := resolveAIScopes(spec, binding, ai.Scopes)
		if serr != nil {
			return serr
		}
		spec.Distill = &DistillSpec{
			SourceFields: append([]string(nil), ai.Fields...),
			Text:         ai.Text,
			Scopes:       scopes,
			Budget:       ai.Budget,
		}
	}
	return nil
}

// resolveAIScopes validates explicit scopes or infers them from Subscribe
// ByField scopes.
func resolveAIScopes(spec *EntitySpec, binding *Binding, explicit []string) ([]string, error) {
	if len(explicit) == 0 {
		var inferred []string
		for _, s := range spec.Subscribe {
			if s.Field != "" {
				inferred = append(inferred, s.Name)
			}
		}
		return inferred, nil
	}
	subNames := make(map[string]bool, len(spec.Subscribe))
	for _, s := range spec.Subscribe {
		if s.Field != "" {
			subNames[s.Name] = true
		}
	}
	out := make([]string, 0, len(explicit))
	for _, name := range explicit {
		if name == "" {
			return nil, fmt.Errorf("fabriq: entity %q: AI scope name is empty", spec.Name)
		}
		if !subNames[name] && !binding.HasColumn(name+"_id") && !binding.HasColumn(name) {
			return nil, fmt.Errorf("fabriq: entity %q: AI scope %q matches no column (%s_id/%s) or subscription scope", spec.Name, name, name, name)
		}
		out = append(out, name)
	}
	return out, nil
}
