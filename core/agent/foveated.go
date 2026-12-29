package agent

import "encoding/json"

// defaultFocalEntities is the default number of top-ranked raw entities kept
// verbatim when Altitude is AltFoveated.
const defaultFocalEntities = 3

// dedupeFoveated implements mixed-altitude "foveated context" packing:
//
//   - The top focalTopN non-digest entities (in fused-rank order) stay verbatim
//     so the agent gets full precision on its highest-signal matches.
//   - An L0 entity digest is dropped if its exact source entity is already in
//     the focal set.
//   - An L1 scope/cluster digest is dropped only when all of its listed child
//     L0 nodes are already represented in the focal set.
//   - Non-focal entities covered by any kept L1 digest are compressed away;
//     uncovered non-focal outliers survive.
//   - Output is ordered: [focal raw entities] -> [kept L1 digests] ->
//     [uncovered non-focal entities] -> [L2 tenant root].
func dedupeFoveated(items []ContextItem, focalTopN int) []ContextItem {
	kept, _ := dedupeFoveatedWithPruning(items, focalTopN, false)
	return kept
}

func dedupeFoveatedWithPruning(items []ContextItem, focalTopN int, explain bool) ([]ContextItem, []PrunedItem) {
	if len(items) == 0 {
		return items, nil
	}
	if focalTopN <= 0 {
		focalTopN = defaultFocalEntities
	}

	focal := make([]ContextItem, 0, focalTopN)
	focalKeys := make(map[ref]bool, focalTopN)
	focalL0IDs := make(map[string]bool, focalTopN)
	var nonFocalEntities []ContextItem
	var rawDigests []ContextItem

	for _, it := range items {
		if isDigest(it.Entity) {
			rawDigests = append(rawDigests, it)
			continue
		}
		if len(focal) < focalTopN {
			focal = append(focal, it)
			focalKeys[ref{Entity: it.Entity, ID: it.ID}] = true
			focalL0IDs[L0ID(it.Entity, it.ID)] = true
			continue
		}
		nonFocalEntities = append(nonFocalEntities, it)
	}

	var l1Digests []ContextItem
	var l0Digests []ContextItem
	var tenantDigests []ContextItem
	var pruned []PrunedItem
	for _, d := range rawDigests {
		meta := parseDigestMeta(d.Row)
		switch meta.Level {
		case LevelTenant:
			tenantDigests = append(tenantDigests, d)
		case LevelScope:
			if allChildrenFocal(meta.ChildIDs, focalL0IDs) {
				if explain {
					pruned = append(pruned, PrunedItem{
						Entity: d.Entity,
						ID:     d.ID,
						Reason: "foveated_all_focal",
						Tokens: d.Tokens,
					})
				}
				continue
			}
			l1Digests = append(l1Digests, d)
		case LevelEntity:
			if focalKeys[ref{Entity: meta.SourceKind, ID: meta.SourceID}] {
				if explain {
					pruned = append(pruned, PrunedItem{
						Entity: d.Entity,
						ID:     d.ID,
						Reason: "foveated_l0_dup",
						Tokens: d.Tokens,
					})
				}
				continue
			}
			l0Digests = append(l0Digests, d)
		}
	}

	// Keep uncovered non-focal entities so outliers are never silently dropped.
	var uncovered []ContextItem
	for _, ent := range nonFocalEntities {
		if cov, ok := coveringDigest(l1Digests, ent); ok {
			if explain {
				pruned = append(pruned, PrunedItem{
					Entity:     ent.Entity,
					ID:         ent.ID,
					Reason:     "digest_cover",
					CoveredBy:  cov.ID,
					CoverLevel: digestLevel(cov.Row),
					CoverKind:  digestKind(cov.Row),
					Tokens:     ent.Tokens,
				})
			}
			continue
		}
		if cov, ok := coveringDigest(l0Digests, ent); ok {
			if explain {
				pruned = append(pruned, PrunedItem{
					Entity:     ent.Entity,
					ID:         ent.ID,
					Reason:     "digest_cover",
					CoveredBy:  cov.ID,
					CoverLevel: digestLevel(cov.Row),
					CoverKind:  digestKind(cov.Row),
					Tokens:     ent.Tokens,
				})
			}
			continue
		}
		uncovered = append(uncovered, ent)
	}

	// If no L1 or L0 digests survived, include L2 tenant digest as framing.
	out := make([]ContextItem, 0, len(focal)+len(l1Digests)+len(l0Digests)+len(uncovered)+len(tenantDigests))
	out = append(out, focal...)
	out = append(out, l1Digests...)
	out = append(out, l0Digests...)
	out = append(out, uncovered...)
	out = append(out, tenantDigests...)
	return out, pruned
}

type digestMeta struct {
	Level      int      `json:"level"`
	Kind       string   `json:"kind"`
	SourceKind string   `json:"sourceKind"`
	SourceID   string   `json:"sourceId"`
	ChildIDs   []string `json:"childIds"`
}

func parseDigestMeta(raw json.RawMessage) digestMeta {
	var m digestMeta
	if len(raw) == 0 {
		return m
	}
	_ = json.Unmarshal(raw, &m)
	return m
}

func allChildrenFocal(childIDs []string, focalL0IDs map[string]bool) bool {
	if len(childIDs) == 0 {
		return false
	}
	for _, cid := range childIDs {
		if !focalL0IDs[cid] {
			return false
		}
	}
	return true
}

// packSkipFit greedily includes every item that fits within the remaining
// budget, skipping oversized items so smaller high-signal items still pack.
func packSkipFit(items []ContextItem, budget int) (kept []ContextItem, omitted, used int) {
	var dropped []ContextItem
	kept, dropped, used = packSkipFitWithDrops(items, budget)
	return kept, len(dropped), used
}

// packSkipFitWithDrops behaves like packSkipFit and returns the exact slice of
// dropped items (including skipped middle items) for explain accounting.
func packSkipFitWithDrops(items []ContextItem, budget int) (kept, dropped []ContextItem, used int) {
	if budget <= 0 {
		return nil, items, 0
	}
	for _, it := range items {
		if used+it.Tokens > budget {
			dropped = append(dropped, it)
			continue
		}
		kept = append(kept, it)
		used += it.Tokens
	}
	return kept, dropped, used
}
