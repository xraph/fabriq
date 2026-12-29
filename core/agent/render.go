package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/xraph/fabriq/core/registry"
)

// internalPromptKeys are structural fields hidden from LLM prompt renderings.
var internalPromptKeys = map[string]bool{
	"tenantId":     true,
	"tenant_id":    true,
	"TenantID":     true,
	"summaryHash":  true,
	"summary_hash": true,
	"SummaryHash":  true,
	"childIds":     true,
	"child_ids":    true,
	"ChildIDs":     true,
	"parentIds":    true,
	"parent_ids":   true,
	"ParentIDs":    true,
}

type renderOptions struct {
	reg           *registry.Registry
	includeScores bool
}

// RenderOption configures FormatMarkdown and FormatXML output.
type RenderOption func(*renderOptions)

// WithRegistry lets prompt renderers honor EntitySpec.AI.PromptFields.
func WithRegistry(reg *registry.Registry) RenderOption {
	return func(o *renderOptions) { o.reg = reg }
}

// WithIncludeScores appends RRF scores alongside rendered context items.
func WithIncludeScores(include bool) RenderOption {
	return func(o *renderOptions) { o.includeScores = include }
}

func buildRenderOpts(opts []RenderOption) renderOptions {
	var o renderOptions
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	return o
}

// FormatMarkdown renders the ContextPack into clean, token-minimal Markdown
// ready to inject into an LLM system or user prompt.
func (p ContextPack) FormatMarkdown(opts ...RenderOption) string {
	o := buildRenderOpts(opts)
	digests, records := splitPackItems(p.Items)

	var b strings.Builder
	if len(digests) > 0 {
		b.WriteString("## Distilled Context\n")
		for _, it := range digests {
			summary := extractSummary(it.Row)
			if o.includeScores {
				fmt.Fprintf(&b, "### [%s] (score: %.4f)\n", it.ID, it.Score)
			} else {
				fmt.Fprintf(&b, "### [%s]\n", it.ID)
			}
			if ep, ok := ParseEpistemicDigest(summary); ok {
				b.WriteString(ep.Narrative)
				b.WriteByte('\n')
				for _, an := range ep.Anomalies {
					fmt.Fprintf(&b, "- ANOMALY: %s\n", an)
				}
				for _, ct := range ep.Contradictions {
					fmt.Fprintf(&b, "- CONTRADICTION: %s\n", ct)
				}
				for _, cl := range ep.Claims {
					cits := formatCitations(cl.Citations)
					if cits != "" {
						fmt.Fprintf(&b, "- %s (%s)\n", cl.Statement, cits)
					} else {
						fmt.Fprintf(&b, "- %s\n", cl.Statement)
					}
				}
			} else if summary != "" {
				b.WriteString(summary)
				b.WriteByte('\n')
			}
		}
	}
	if len(records) > 0 {
		if b.Len() > 0 {
			b.WriteByte('\n')
		}
		b.WriteString("## Authoritative Records\n")
		for _, it := range records {
			fields := filterPromptFields(it.Entity, it.Row, o.reg)
			if o.includeScores {
				fmt.Fprintf(&b, "- [%s:%s] (score: %.4f) %s\n", it.Entity, it.ID, it.Score, formatFlatFields(fields))
			} else {
				fmt.Fprintf(&b, "- [%s:%s] %s\n", it.Entity, it.ID, formatFlatFields(fields))
			}
		}
	}
	return strings.TrimSpace(b.String())
}

// FormatXML renders the ContextPack as strictly XML-escaped <context> markup,
// preventing hostile row strings from breaking out of record tags.
func (p ContextPack) FormatXML(opts ...RenderOption) string {
	o := buildRenderOpts(opts)
	digests, records := splitPackItems(p.Items)

	var b strings.Builder
	fmt.Fprintf(&b, "<context tokens=\"%d\" omitted=\"%d\">\n", p.Tokens, p.Omitted)
	for _, it := range digests {
		summary := extractSummary(it.Row)
		fmt.Fprintf(&b, "  <digest id=\"%s\">", xmlEscape(it.ID))
		if ep, ok := ParseEpistemicDigest(summary); ok {
			b.WriteString(xmlEscape(ep.Narrative))
			for _, an := range ep.Anomalies {
				fmt.Fprintf(&b, "<anomaly>%s</anomaly>", xmlEscape(an))
			}
			for _, ct := range ep.Contradictions {
				fmt.Fprintf(&b, "<contradiction>%s</contradiction>", xmlEscape(ct))
			}
		} else {
			b.WriteString(xmlEscape(summary))
		}
		b.WriteString("</digest>\n")
	}
	for _, it := range records {
		fields := filterPromptFields(it.Entity, it.Row, o.reg)
		fmt.Fprintf(&b, "  <record entity=\"%s\" id=\"%s\">", xmlEscape(it.Entity), xmlEscape(it.ID))
		keys := sortedAnyKeys(fields)
		for _, k := range keys {
			fmt.Fprintf(&b, "<field name=\"%s\">%s</field>", xmlEscape(k), xmlEscape(fmt.Sprintf("%v", fields[k])))
		}
		b.WriteString("</record>\n")
	}
	b.WriteString("</context>")
	return b.String()
}

// RecallAs runs tk.Recall and decodes all non-digest ContextItem rows into T.
func RecallAs[T any](ctx context.Context, tk *Toolkit, req RecallRequest) ([]T, ContextPack, error) {
	pack, err := tk.Recall(ctx, req)
	if err != nil {
		return nil, pack, err
	}
	out := make([]T, 0, len(pack.Items))
	for _, it := range pack.Items {
		if isDigest(it.Entity) {
			continue
		}
		var v T
		if uerr := json.Unmarshal(it.Row, &v); uerr != nil {
			return nil, pack, fmt.Errorf("agent: decode recall item %s/%s into %T: %w", it.Entity, it.ID, v, uerr)
		}
		out = append(out, v)
	}
	return out, pack, nil
}

func splitPackItems(items []ContextItem) (digests, records []ContextItem) {
	for _, it := range items {
		if isDigest(it.Entity) {
			digests = append(digests, it)
		} else {
			records = append(records, it)
		}
	}
	return digests, records
}

func extractSummary(raw json.RawMessage) string {
	var m struct {
		Summary string `json:"summary"`
	}
	if len(raw) == 0 {
		return ""
	}
	_ = json.Unmarshal(raw, &m)
	return m.Summary
}

func filterPromptFields(entity string, raw json.RawMessage, reg *registry.Registry) map[string]any {
	var m map[string]any
	if len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, &m); err != nil {
		return map[string]any{"raw": string(raw)}
	}
	var allow map[string]bool
	if reg != nil {
		if ent, ok := reg.Get(entity); ok && ent.Spec.AI != nil && len(ent.Spec.AI.PromptFields) > 0 {
			allow = make(map[string]bool, len(ent.Spec.AI.PromptFields))
			for _, f := range ent.Spec.AI.PromptFields {
				allow[strings.ToLower(f)] = true
			}
		}
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if internalPromptKeys[k] {
			continue
		}
		if allow != nil && !allow[strings.ToLower(k)] {
			continue
		}
		out[k] = v
	}
	return out
}

func formatFlatFields(fields map[string]any) string {
	keys := sortedAnyKeys(fields)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%v", k, fields[k]))
	}
	return strings.Join(parts, " | ")
}

func formatCitations(cits []Citation) string {
	if len(cits) == 0 {
		return ""
	}
	parts := make([]string, len(cits))
	for i, c := range cits {
		parts[i] = c.String()
	}
	return strings.Join(parts, ", ")
}

func sortedAnyKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

var xmlReplacer = strings.NewReplacer(
	"&", "&amp;",
	"<", "&lt;",
	">", "&gt;",
	`"`, "&quot;",
	"'", "&#39;",
)

func xmlEscape(s string) string { return xmlReplacer.Replace(s) }
