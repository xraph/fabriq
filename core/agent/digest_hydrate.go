package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
)

// enrichDigestItems hydrates CAS summary text inline into digest_node items
// during Recall so agents receive readable summaries in one turn without an
// extra digest(nodeId) round-trip. When t.cas is non-nil, each digest item's
// Token estimate is updated to match the actual summary text length.
func (t *Toolkit) enrichDigestItems(ctx context.Context, items []ContextItem) ([]string, error) {
	if t.cas == nil {
		return nil, nil
	}
	var warnings []string
	for i := range items {
		if !isDigest(items[i].Entity) || len(items[i].Row) == 0 {
			continue
		}
		var meta struct {
			SummaryHash      string `json:"summaryHash"`
			SummaryHashSnake string `json:"summary_hash"`
		}
		if uerr := json.Unmarshal(items[i].Row, &meta); uerr != nil {
			continue
		}
		hash := firstNonEmptyString(meta.SummaryHash, meta.SummaryHashSnake)
		if hash == "" {
			continue
		}
		var m map[string]any
		if uerr := json.Unmarshal(items[i].Row, &m); uerr != nil {
			continue
		}
		summaryText, rerr := t.retrieveSummary(ctx, hash)
		if rerr != nil {
			if t.cfg.Strict {
				return nil, fmt.Errorf("agent: hydrate digest summary %s: %w", items[i].ID, rerr)
			}
			warnings = append(warnings, fmt.Sprintf("digest summary hydration failed for %q: %v", items[i].ID, rerr))
			continue
		}
		if summaryText == "" {
			continue
		}
		m["summary"] = summaryText
		if raw, merr := json.Marshal(m); merr == nil {
			items[i].Row = raw
		}
		items[i].Tokens = t.cfg.Tokenizer([]byte(summaryText))
	}
	return warnings, nil
}

func firstNonEmptyString(vals ...any) string {
	for _, v := range vals {
		if s, ok := v.(string); ok && strings.TrimSpace(s) != "" {
			return s
		}
	}
	return ""
}
