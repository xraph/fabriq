package agent

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// EpisodicTrace records one agent execution attempt for playbook consolidation.
type EpisodicTrace struct {
	ID        string
	Goal      string
	Tools     []string
	Outcome   string
	Succeeded bool
	Summary   string
}

// ProceduralPlaybook is a reusable procedure distilled from recurring traces.
type ProceduralPlaybook struct {
	Signature    string          `json:"signature"`
	Title        string          `json:"title"`
	Guidance     string          `json:"guidance"`
	SupportCount int             `json:"supportCount"`
	FailureCount int             `json:"failureCount"`
	TraceIDs     []string        `json:"traceIds"`
	Digest       EpistemicDigest `json:"digest"`
}

// ConsolidatePlaybooks groups episodic traces by normalized goal and tool
// sequence, skips groups smaller than minOccurrences, applies guard fail-closed
// when supplied, and synthesizes citation-grounded ProceduralPlaybooks.
func ConsolidatePlaybooks(ctx context.Context, sum Summarizer, guard Guard, traces []EpisodicTrace, minOccurrences int) ([]ProceduralPlaybook, error) {
	if minOccurrences <= 0 {
		minOccurrences = 2
	}
	groups := make(map[string][]EpisodicTrace)
	for _, tr := range traces {
		sig := playbookSignature(tr.Goal, tr.Tools)
		groups[sig] = append(groups[sig], tr)
	}

	sigs := make([]string, 0, len(groups))
	for s := range groups {
		sigs = append(sigs, s)
	}
	sort.Strings(sigs)

	var out []ProceduralPlaybook
	for _, sig := range sigs {
		group := groups[sig]
		if len(group) < minOccurrences {
			continue
		}
		var rawParts []string
		traceIDs := make([]string, 0, len(group))
		citations := make([]Citation, 0, len(group))
		support, failures := 0, 0
		for _, tr := range group {
			status := "FAIL"
			if tr.Succeeded {
				status = "OK"
				support++
			} else {
				failures++
			}
			traceIDs = append(traceIDs, tr.ID)
			citations = append(citations, Citation{Entity: "trace", ID: tr.ID})
			rawParts = append(rawParts, fmt.Sprintf("[%s:%s] outcome=%s summary=%s", tr.ID, status, tr.Outcome, tr.Summary))
		}
		rawText := strings.Join(rawParts, "\n")

		gi := applyGuard(ctx, guard, GuardInput{
			Stage: GuardIngest, TenantID: tenantOf(ctx), Level: LevelScope, Text: rawText,
		}, false)
		if gi.Blocked {
			continue
		}

		guidance := gi.Text
		if sum != nil {
			s, err := summarizeText(ctx, sum, SummaryInput{
				Level:  LevelScope,
				Kind:   "playbook",
				Raw:    []byte(gi.Text),
				Budget: 256,
			})
			if err != nil {
				return nil, fmt.Errorf("agent: consolidate playbook %q: %w", sig, err)
			}
			guidance = s
		}

		ge := applyGuard(ctx, guard, GuardInput{
			Stage: GuardEmit, TenantID: tenantOf(ctx), Level: LevelScope, Text: guidance,
		}, false)
		if ge.Blocked {
			continue
		}

		title := strings.TrimSpace(group[0].Goal)
		if title == "" {
			title = sig
		}
		digest := EpistemicDigest{
			Narrative: ge.Text,
			Claims: []EpistemicClaim{{
				Statement:  fmt.Sprintf("Procedure %q observed %d times (%d succeeded, %d failed)", title, len(group), support, failures),
				Citations:  citations,
				Confidence: float64(support) / float64(len(group)),
			}},
		}
		out = append(out, ProceduralPlaybook{
			Signature:    sig,
			Title:        title,
			Guidance:     ge.Text,
			SupportCount: support,
			FailureCount: failures,
			TraceIDs:     traceIDs,
			Digest:       digest,
		})
	}
	return out, nil
}

func playbookSignature(goal string, tools []string) string {
	normGoal := strings.ToLower(strings.Join(strings.Fields(goal), " "))
	normTools := make([]string, 0, len(tools))
	for _, tl := range tools {
		if t := strings.ToLower(strings.TrimSpace(tl)); t != "" {
			normTools = append(normTools, t)
		}
	}
	return normGoal + "|" + strings.Join(normTools, "->")
}
