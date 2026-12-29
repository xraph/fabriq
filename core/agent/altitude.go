// core/agent/altitude.go
package agent

import (
	"encoding/json"
	"fmt"
)

// Altitude controls which layer of the distillation tree is surfaced during
// recall. Higher altitudes surface coarser (more-summarised) nodes.
type Altitude int

const (
	// AltAuto lets the budget decide: descend to entities when affordable,
	// climb to the tenant digest when the budget is tight.
	AltAuto Altitude = iota
	// AltEntity surfaces raw source entities only (no digest nodes).
	AltEntity
	// AltScope surfaces scope/cluster digest nodes.
	AltScope
	// AltTenant surfaces the single tenant-root digest node.
	AltTenant
)

// resolveAltitude returns the effective Altitude. For AltAuto the budget drives
// descent: entities when they fit, else the backbone (scope/cluster) tier when it
// fits, else the single tenant digest. Non-auto altitudes pass through unchanged.
func resolveAltitude(req Altitude, entityTokens, backboneTokens, budget int) Altitude {
	if req != AltAuto {
		return req
	}
	if entityTokens <= budget {
		return AltEntity
	}
	if backboneTokens <= budget {
		return AltScope
	}
	return AltTenant
}

// isDigest reports whether the given entity name is the digest_node entity.
func isDigest(entity string) bool {
	return entity == DigestEntity
}

// digestLevel parses the "level" field from a digest node's row JSON.
// Returns 0 if the field is absent or the JSON is unparseable.
func digestLevel(row json.RawMessage) int {
	if len(row) == 0 {
		return 0
	}
	var v struct {
		Level int `json:"level"`
	}
	if err := json.Unmarshal(row, &v); err != nil {
		return 0
	}
	return v.Level
}

// digestKind parses the "kind" field from a digest node's row JSON.
// Returns "" if the field is absent or the JSON is unparseable — mirrors
// digestLevel exactly.
func digestKind(row json.RawMessage) string {
	if len(row) == 0 {
		return ""
	}
	var v struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(row, &v); err != nil {
		return ""
	}
	return v.Kind
}

// digestCovers reports whether the digest node (its row JSON) covers the entity
// item — i.e. whether surfacing the digest makes that entity row redundant.
// Coverage is computed purely from the rows:
//
//   - tenant digest (level 2): covers every entity.
//   - L0 entity digest (level 0): covers exactly its source row
//     (sourceKind == ent.Entity && sourceId == ent.ID).
//   - scope digest (level 1, kind "scope"): covers an entity whose row carries
//     the scope's non-empty scopeId as one of its field values. This is a
//     heuristic — scope ids are specific enough that a value match is a reliable
//     proxy for "this entity belongs to that scope" without a join.
//   - cluster digest (level 1, kind "cluster"): covers an entity when the entity's
//     Bucket (its L0-digest SemHash) falls within the cluster's prefix, parsed
//     from the digest's id via ParseClusterID. Intermediate ids (containing '#')
//     and unparseable ids never prune. Bucket=0 (unset) may match a zero-prefix
//     cluster but not others.
//
// An unparseable digest row covers nothing. The function is total: it never
// panics on nil/empty rows.
func digestCovers(digestRow json.RawMessage, ent ContextItem) bool {
	var d struct {
		ID         string `json:"id"`
		Level      int    `json:"level"`
		Kind       string `json:"kind"`
		ScopeID    string `json:"scopeId"`
		SourceID   string `json:"sourceId"`
		SourceKind string `json:"sourceKind"`
	}
	if len(digestRow) == 0 {
		return false
	}
	if err := json.Unmarshal(digestRow, &d); err != nil {
		return false
	}

	switch d.Level {
	case LevelTenant:
		return true
	case LevelEntity:
		return ent.Entity == d.SourceKind && ent.ID == d.SourceID
	case LevelScope:
		if d.Kind == KindScopeNode && d.ScopeID != "" {
			return rowHasValue(ent.Row, d.ScopeID)
		}
		if d.Kind == KindClusterNode && ent.BucketSet {
			if prefix, bits, ok := ParseClusterID(d.ID); ok {
				return ClusterPrefix(ent.Bucket, bits) == prefix
			}
		}
		return false // intermediate / unknown L1 nodes do not prune
	default:
		return false
	}
}

// rowHasValue reports whether the entity row JSON (an object) carries target as
// one of its top-level field values, compared as a formatted string. An
// unparseable or non-object row carries nothing.
func rowHasValue(row json.RawMessage, target string) bool {
	if len(row) == 0 {
		return false
	}
	var m map[string]any
	if err := json.Unmarshal(row, &m); err != nil {
		return false
	}
	for _, v := range m {
		if fmt.Sprintf("%v", v) == target {
			return true
		}
	}
	return false
}

// dedupeByAltitude filters items so that only the layer matching alt is kept.
//
//   - AltEntity: drop all digest_node items; keep only real entity rows.
//   - AltScope / AltTenant: keep every digest item, and drop an entity item only
//     if some present digest actually covers it (see digestCovers); entities no
//     digest covers are kept. If no digest item is present at all, items are left
//     as-is so the caller still gets something useful.
//   - AltAuto: pass through unchanged (callers must resolve AltAuto first).
//
// Coverage-aware pruning (AltScope/AltTenant) is exact for tenant and L0 digests,
// heuristic for scope digests (scopeId value-match), and prefix-based for cluster
// digests (entity Bucket vs cluster prefix via ParseClusterID). Cluster pruning
// requires that entity items carry a non-zero Bucket; recall.go populates Bucket
// via a gated batched L0-digest lookup when cluster digests are present.
//
// The function is total: it never panics on nil/empty input or rows.
func dedupeByAltitude(items []ContextItem, alt Altitude) []ContextItem {
	kept, _ := dedupeByAltitudeWithPruning(items, alt, false)
	return kept
}

func dedupeByAltitudeWithPruning(items []ContextItem, alt Altitude, explain bool) ([]ContextItem, []PrunedItem) {
	if len(items) == 0 {
		return items, nil
	}

	switch alt {
	case AltEntity:
		out := items[:0:0] // shared-backing-array-safe empty slice
		var pruned []PrunedItem
		for _, it := range items {
			if !isDigest(it.Entity) {
				out = append(out, it)
			} else if explain {
				pruned = append(pruned, PrunedItem{
					Entity: it.Entity,
					ID:     it.ID,
					Reason: "altitude_entity",
					Tokens: it.Tokens,
				})
			}
		}
		return out, pruned

	case AltScope, AltTenant:
		// Collect the present digest items.
		var digests []ContextItem
		for _, it := range items {
			if isDigest(it.Entity) {
				digests = append(digests, it)
			}
		}
		if len(digests) == 0 {
			// No digest available — leave items as-is so the caller still gets
			// something useful.
			return items, nil
		}
		// Keep all digests; drop an entity only if a present digest covers it.
		out := items[:0:0]
		var pruned []PrunedItem
		for _, it := range items {
			if isDigest(it.Entity) {
				out = append(out, it)
				continue
			}
			if cov, ok := coveringDigest(digests, it); ok {
				if explain {
					pruned = append(pruned, PrunedItem{
						Entity:     it.Entity,
						ID:         it.ID,
						Reason:     "digest_cover",
						CoveredBy:  cov.ID,
						CoverLevel: digestLevel(cov.Row),
						CoverKind:  digestKind(cov.Row),
						Tokens:     it.Tokens,
					})
				}
				continue
			}
			out = append(out, it)
		}
		return out, pruned

	default: // AltAuto or unknown — no-op pass-through
		return items, nil
	}
}

// coveringDigest returns the first digest item that covers ent.
func coveringDigest(digests []ContextItem, ent ContextItem) (ContextItem, bool) {
	for _, d := range digests {
		if digestCovers(d.Row, ent) {
			return d, true
		}
	}
	return ContextItem{}, false
}
