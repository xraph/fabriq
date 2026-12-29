package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
)

// epistemicHeader marks a CAS summary string as carrying a structured
// EpistemicDigest JSON payload so plain-text summaries never false-parse.
const epistemicHeader = "fabriq:epistemic:v1\n"

// Citation pins a claim to a concrete authoritative entity row and version.
type Citation struct {
	Entity  string `json:"entity"`
	ID      string `json:"id"`
	Version int64  `json:"version,omitempty"`
}

// String formats a citation as "entity:id@vN" (or "entity:id" without version).
func (c Citation) String() string {
	if c.Version > 0 {
		return fmt.Sprintf("%s:%s@v%d", c.Entity, c.ID, c.Version)
	}
	return fmt.Sprintf("%s:%s", c.Entity, c.ID)
}

// EpistemicClaim is an atomic, citation-grounded fact with optional bi-temporal
// validity metadata.
type EpistemicClaim struct {
	Statement    string     `json:"statement"`
	Citations    []Citation `json:"citations,omitempty"`
	ValidFrom    string     `json:"validFrom,omitempty"`
	SupersededBy string     `json:"supersededBy,omitempty"`
	Confidence   float64    `json:"confidence,omitempty"`
}

// EpistemicDigest wraps narrative prose with structured claims, anomalies, and
// contradictions. It serializes cleanly into the existing CAS string store.
type EpistemicDigest struct {
	Narrative      string           `json:"narrative"`
	Claims         []EpistemicClaim `json:"claims,omitempty"`
	Anomalies      []string         `json:"anomalies,omitempty"`
	Contradictions []string         `json:"contradictions,omitempty"`
}

// FormatEpistemicDigest encodes d with the versioned epistemic header for CAS storage.
func FormatEpistemicDigest(d EpistemicDigest) string {
	b, err := json.Marshal(d)
	if err != nil {
		return d.Narrative
	}
	return epistemicHeader + string(b)
}

// ParseEpistemicDigest decodes a CAS summary produced by FormatEpistemicDigest.
// Returns (zero, false) for plain-text summaries or malformed payloads.
func ParseEpistemicDigest(raw string) (EpistemicDigest, bool) {
	if !strings.HasPrefix(raw, epistemicHeader) {
		return EpistemicDigest{}, false
	}
	var d EpistemicDigest
	if err := json.Unmarshal([]byte(raw[len(epistemicHeader):]), &d); err != nil {
		return EpistemicDigest{}, false
	}
	return d, true
}

// BuildEpistemicPrompt returns a structured prompt instructing a host LLM to
// preserve concrete entity IDs, numeric measurements, anomalies, contradictions,
// and bi-temporal transitions within the node's token budget.
func BuildEpistemicPrompt(in SummaryInput) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Distill this level-%d (%s) node within %d tokens.\n", in.Level, in.Kind, in.Budget)
	if in.Scope.Name != "" {
		fmt.Fprintf(&b, "Scope: %s=%s\n", in.Scope.Name, in.Scope.ID)
	}
	b.WriteString("Preserve:\n")
	b.WriteString("1. Concrete claims grounded in [entity:id@vN] citations.\n")
	b.WriteString("2. Any anomalies, SLA breaches, or rare outliers (do not average them away).\n")
	b.WriteString("3. Any contradictions between records or child summaries.\n")
	b.WriteString("4. Temporal state transitions (what was superseded vs. what is current).\n")
	if in.Level == LevelEntity {
		b.WriteString("\nSource:\n")
		b.Write(in.Raw)
		return b.String()
	}
	b.WriteString("\nChildren:\n")
	for _, ch := range in.Children {
		fmt.Fprintf(&b, "- [%s | %s] %s\n", ch.ID, ch.Kind, ch.Summary)
	}
	return b.String()
}

// CitationState classifies whether a cited row still matches the authoritative DB.
type CitationState string

const (
	// CitationValid means the row exists in the caller's tenant and matches the cited version (or citation omitted version).
	CitationValid CitationState = "valid"
	// CitationStale means the row exists in the caller's tenant at a newer version than cited.
	CitationStale CitationState = "stale"
	// CitationMissing means the row was deleted or is invisible to the caller's tenant.
	CitationMissing CitationState = "missing"
)

// CitationVerification holds the verification outcome for one Citation.
type CitationVerification struct {
	Citation       Citation      `json:"citation"`
	State          CitationState `json:"state"`
	CurrentVersion int64         `json:"currentVersion,omitempty"`
}

// VerifyCitations checks each citation against the authoritative relational
// store under the tenant context in ctx, batched per entity via GetMany.
func VerifyCitations(ctx context.Context, fab query.Fabric, reg *registry.Registry, citations []Citation) ([]CitationVerification, error) {
	if len(citations) == 0 {
		return nil, nil
	}
	byEntity := make(map[string][]string)
	seen := make(map[ref]bool)
	for _, c := range citations {
		if c.Entity == "" || c.ID == "" {
			continue
		}
		k := ref{Entity: c.Entity, ID: c.ID}
		if !seen[k] {
			seen[k] = true
			byEntity[c.Entity] = append(byEntity[c.Entity], c.ID)
		}
	}

	versions := make(map[ref]int64, len(seen))
	for entity, ids := range byEntity {
		ent, ok := reg.Get(entity)
		if !ok {
			continue
		}
		if ent.Binding.IsDynamic() {
			var rows []map[string]any
			if err := fab.Relational().GetMany(ctx, entity, ids, &rows); err != nil {
				return nil, fmt.Errorf("agent: verify citations %q: %w", entity, err)
			}
			for _, m := range rows {
				id, _ := m["id"].(string)
				if id != "" {
					versions[ref{Entity: entity, ID: id}] = asInt64(m["version"])
				}
			}
			continue
		}
		mt := ent.Binding.ModelType()
		slicePtr := reflect.New(reflect.SliceOf(mt))
		if err := fab.Relational().GetMany(ctx, entity, ids, slicePtr.Interface()); err != nil {
			return nil, fmt.Errorf("agent: verify citations %q: %w", entity, err)
		}
		slice := slicePtr.Elem()
		for i := 0; i < slice.Len(); i++ {
			vals, verr := ent.Binding.ValuesByColumn(slice.Index(i).Interface())
			if verr != nil {
				return nil, verr
			}
			id := asString(vals["id"])
			if id != "" {
				versions[ref{Entity: entity, ID: id}] = asInt64(vals["version"])
			}
		}
	}

	out := make([]CitationVerification, len(citations))
	for i, c := range citations {
		ver, exists := versions[ref{Entity: c.Entity, ID: c.ID}]
		if !exists {
			out[i] = CitationVerification{Citation: c, State: CitationMissing}
			continue
		}
		state := CitationValid
		if c.Version > 0 && ver != c.Version {
			state = CitationStale
		}
		out[i] = CitationVerification{Citation: c, State: state, CurrentVersion: ver}
	}
	return out, nil
}
