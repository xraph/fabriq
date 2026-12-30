// core/agent/graphexpand.go
package agent

import (
	"context"
	"fmt"
	"regexp"
	"sort"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

const maxRecallHops = 8

var graphIdentPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

func validGraphIdent(s string) bool { return graphIdentPattern.MatchString(s) }

// expansionCypher builds a one-or-multi-hop edge-expansion query in the
// confirmed openCypher common subset. hops<=1 → single hop; hops>1 →
// variable-length [:Rel*1..hops]. reverse → incoming edge (<-). Implementation
// AND tests build cypher through this helper so FakeGraph exact-string canning
// matches.
func expansionCypher(seedLabel, rel, targetLabel string, hops int, reverse bool) string {
	relPart := "[:" + rel + "]"
	if hops > 1 {
		relPart = fmt.Sprintf("[:%s*1..%d]", rel, hops)
	}
	if reverse {
		return fmt.Sprintf("MATCH (n:%s {id: $id})<-%s-(m:%s) RETURN m.id", seedLabel, relPart, targetLabel)
	}
	return fmt.Sprintf("MATCH (n:%s {id: $id})-%s->(m:%s) RETURN m.id", seedLabel, relPart, targetLabel)
}

func scopedBatchExpansionCypher(seedLabel, rel, targetLabel string, hops int, reverse, batched, scoped bool) string {
	if !batched && !scoped {
		return expansionCypher(seedLabel, rel, targetLabel, hops, reverse)
	}
	relPart := "[:" + rel + "]"
	if hops > 1 {
		relPart = fmt.Sprintf("[:%s*1..%d]", rel, hops)
	}
	arrow := fmt.Sprintf("-%s->", relPart)
	if reverse {
		arrow = fmt.Sprintf("<-%s-", relPart)
	}
	nodeMatch := fmt.Sprintf("(n:%s {id: $id})", seedLabel)
	var preds []string
	if batched {
		nodeMatch = fmt.Sprintf("(n:%s)", seedLabel)
		preds = append(preds, "n.id IN $ids")
	}
	if scoped {
		preds = append(preds, "(n.scope_id IS NULL OR n.scope_id = $scope)", "(m.scope_id IS NULL OR m.scope_id = $scope)")
	}
	where := ""
	if len(preds) > 0 {
		where = " WHERE " + joinAnd(preds)
	}
	return fmt.Sprintf("MATCH %s%s(m:%s)%s RETURN m.id", nodeMatch, arrow, targetLabel, where)
}

func reifiedExpansionCypher(seedLabel, targetLabel string, hops int, reverse, batched, scoped bool) string {
	relPart := "[r]"
	pathBind := ""
	if hops > 1 {
		relPart = fmt.Sprintf("[rs*1..%d]", hops)
		pathBind = "p = "
	}
	arrow := fmt.Sprintf("-%s->", relPart)
	if reverse {
		arrow = fmt.Sprintf("<-%s-", relPart)
	}
	nodeMatch := fmt.Sprintf("(n:%s {id: $id})", seedLabel)
	var preds []string
	if batched {
		nodeMatch = fmt.Sprintf("(n:%s)", seedLabel)
		preds = append(preds, "n.id IN $ids")
	}
	if hops <= 1 {
		preds = append(preds, "r.id IS NOT NULL", "(r._entity = $edge_entity OR r._entity IS NULL)")
		if scoped {
			preds = append(preds, "(n.scope_id IS NULL OR n.scope_id = $scope)", "(r.scope_id IS NULL OR r.scope_id = $scope)", "(m.scope_id IS NULL OR m.scope_id = $scope)")
		}
	} else {
		preds = append(preds, "ALL(r IN rs WHERE r.id IS NOT NULL AND (r._entity = $edge_entity OR r._entity IS NULL))")
		if scoped {
			preds = append(preds, "(n.scope_id IS NULL OR n.scope_id = $scope)", "ALL(x IN nodes(p) WHERE x.scope_id IS NULL OR x.scope_id = $scope)", "ALL(r IN rs WHERE r.scope_id IS NULL OR r.scope_id = $scope)")
		}
	}
	where := ""
	if len(preds) > 0 {
		where = " WHERE " + joinAnd(preds)
	}
	return fmt.Sprintf("MATCH %s%s%s(m:%s)%s RETURN m.id", pathBind, nodeMatch, arrow, targetLabel, where)
}

func joinAnd(parts []string) string {
	out := parts[0]
	for i := 1; i < len(parts); i++ {
		out += " AND " + parts[i]
	}
	return out
}

// reverseEdge is an incoming edge: a Source entity points at the indexed target
// via Rel.
type reverseEdge struct {
	Source string
	Rel    string
}

// reverseEdgeIndex maps a target entity name → the edges other entities declare
// toward it.
func reverseEdgeIndex(reg *registry.Registry) map[string][]reverseEdge {
	idx := map[string][]reverseEdge{}
	for _, e := range reg.All() {
		for _, edge := range e.Spec.Edges {
			idx[edge.Target] = append(idx[edge.Target], reverseEdge{Source: e.Spec.Name, Rel: edge.Rel})
		}
	}
	return idx
}

func reifiedEdgeIndexes(reg *registry.Registry) (labelEntities map[string][]string, fwd, rev map[string][]*registry.Entity) {
	labelEntities = map[string][]string{}
	fwd = map[string][]*registry.Entity{}
	rev = map[string][]*registry.Entity{}
	for _, e := range reg.All() {
		if e.Spec.GraphNode != "" {
			labelEntities[e.Spec.GraphNode] = append(labelEntities[e.Spec.GraphNode], e.Spec.Name)
		}
		if e.Spec.GraphEdge != nil {
			fwd[e.Spec.GraphEdge.SourceLabel] = append(fwd[e.Spec.GraphEdge.SourceLabel], e)
			rev[e.Spec.GraphEdge.TargetLabel] = append(rev[e.Spec.GraphEdge.TargetLabel], e)
		}
	}
	return labelEntities, fwd, rev
}

// topSeeds returns the first n refs of an already-score-sorted fused slice
// (n<=0 → all).
func topSeeds(fused []scoredRef, n int) []ref {
	limit := len(fused)
	if n > 0 && n < limit {
		limit = n
	}
	out := make([]ref, 0, limit)
	for i := 0; i < limit; i++ {
		out = append(out, fused[i].ref)
	}
	return out
}

type seedGroup struct {
	entity string
	ids    []string
	weight float64
}

// graphChannel expands the given seeds one hop (or Hops hops) along each seed
// entity's declared FK edges and registered reified GraphEdge entities
// (forward, and reverse when cfg.GraphReverse is set). Seeds of the same
// entity are batched into a single `WHERE n.id IN $ids` query. Returned refs
// are deduplicated and ranked by accumulated seed-weight / path consensus.
func (t *Toolkit) graphChannel(ctx context.Context, seeds []ref, req RecallRequest) ([]ref, []string, error) {
	if len(seeds) == 0 {
		return nil, nil, nil
	}
	hops := req.Hops
	if hops <= 0 {
		hops = t.cfg.Hops
	}
	if hops > maxRecallHops {
		hops = maxRecallHops
	}
	scopeVal, scoped := tenant.ScopeFromContext(ctx)

	var revIdx map[string][]reverseEdge
	if t.cfg.GraphReverse {
		revIdx = t.revEdges
	}

	// Group seeds by entity preserving first-seen entity order.
	groupIdx := map[string]int{}
	groups := make([]seedGroup, 0, len(seeds))
	weightSums := map[string]float64{}
	for rank, seed := range seeds {
		w := 1.0 / float64(1+rank)
		gi, ok := groupIdx[seed.Entity]
		if !ok {
			gi = len(groups)
			groupIdx[seed.Entity] = gi
			groups = append(groups, seedGroup{entity: seed.Entity})
		}
		groups[gi].ids = append(groups[gi].ids, seed.ID)
		weightSums[seed.Entity] += w
	}
	for i := range groups {
		groups[i].weight = weightSums[groups[i].entity] / float64(len(groups[i].ids))
	}

	type neighborScore struct {
		r     ref
		score float64
		order int
	}
	scores := map[ref]*neighborScore{}
	nextOrder := 0
	var warnings []string

	record := func(entity string, ids []string, w float64) {
		for _, id := range ids {
			nr := ref{Entity: entity, ID: id}
			if ns, ok := scores[nr]; ok {
				ns.score += w
				continue
			}
			scores[nr] = &neighborScore{r: nr, score: w, order: nextOrder}
			nextOrder++
		}
	}

	runExpand := func(g seedGroup, cypher string, extraParams map[string]any, targetEntities []string, label string) error {
		params := make(map[string]any, 3+len(extraParams))
		for k, v := range extraParams {
			params[k] = v
		}
		if len(g.ids) > 1 {
			params["ids"] = g.ids
		} else {
			params["id"] = g.ids[0]
		}
		if scoped {
			params["scope"] = scopeVal
		}
		var ids []string
		if err := t.fab.Graph().Query(ctx, cypher, params, &ids); err != nil {
			if t.cfg.Strict {
				return fmt.Errorf("agent: graph expand %s: %w", label, err)
			}
			warnings = append(warnings, fmt.Sprintf("graph channel failed for %s: %v", label, err))
			return nil
		}
		for _, targetEnt := range targetEntities {
			record(targetEnt, ids, g.weight)
		}
		return nil
	}

	checkIdents := func(desc string, idents ...string) error {
		for _, id := range idents {
			if !validGraphIdent(id) {
				err := fmt.Errorf("agent: invalid graph identifier %q in %s", id, desc)
				if t.cfg.Strict {
					return err
				}
				warnings = append(warnings, err.Error())
				return err
			}
		}
		return nil
	}

	for _, g := range groups {
		ent, ok := t.reg.Get(g.entity)
		if !ok || ent.Spec.GraphNode == "" {
			continue
		}
		batched := len(g.ids) > 1
		// Forward FK edges.
		for _, edge := range ent.Spec.Edges {
			target, tok := t.reg.Get(edge.Target)
			if !tok || target.Spec.GraphNode == "" {
				continue
			}
			desc := fmt.Sprintf("%s-[:%s]->%s", ent.Spec.GraphNode, edge.Rel, target.Spec.GraphNode)
			if err := checkIdents(desc, ent.Spec.GraphNode, edge.Rel, target.Spec.GraphNode); err != nil {
				if t.cfg.Strict {
					return nil, nil, err
				}
				continue
			}
			cypher := scopedBatchExpansionCypher(ent.Spec.GraphNode, edge.Rel, target.Spec.GraphNode, hops, false, batched, scoped)
			if err := runExpand(g, cypher, nil, []string{edge.Target}, desc); err != nil {
				return nil, nil, err
			}
		}
		// Reverse FK edges (opt-in).
		for _, re := range revIdx[g.entity] {
			src, sok := t.reg.Get(re.Source)
			if !sok || src.Spec.GraphNode == "" {
				continue
			}
			desc := fmt.Sprintf("%s<-[:%s]-%s", ent.Spec.GraphNode, re.Rel, src.Spec.GraphNode)
			if err := checkIdents(desc, ent.Spec.GraphNode, re.Rel, src.Spec.GraphNode); err != nil {
				if t.cfg.Strict {
					return nil, nil, err
				}
				continue
			}
			cypher := scopedBatchExpansionCypher(ent.Spec.GraphNode, re.Rel, src.Spec.GraphNode, hops, true, batched, scoped)
			if err := runExpand(g, cypher, nil, []string{re.Source}, desc); err != nil {
				return nil, nil, err
			}
		}
		// Forward reified GraphEdge entities.
		for _, reEnt := range t.reifiedFwd[ent.Spec.GraphNode] {
			targets := t.labelEntities[reEnt.Spec.GraphEdge.TargetLabel]
			if len(targets) == 0 {
				continue
			}
			desc := fmt.Sprintf("%s-[%s]->%s", ent.Spec.GraphNode, reEnt.Spec.Name, reEnt.Spec.GraphEdge.TargetLabel)
			if err := checkIdents(desc, ent.Spec.GraphNode, reEnt.Spec.GraphEdge.TargetLabel); err != nil {
				if t.cfg.Strict {
					return nil, nil, err
				}
				continue
			}
			cypher := reifiedExpansionCypher(ent.Spec.GraphNode, reEnt.Spec.GraphEdge.TargetLabel, hops, false, batched, scoped)
			if err := runExpand(g, cypher, map[string]any{"edge_entity": reEnt.Spec.Name}, targets, desc); err != nil {
				return nil, nil, err
			}
		}
		// Reverse reified GraphEdge entities (opt-in).
		if t.cfg.GraphReverse {
			for _, reEnt := range t.reifiedRev[ent.Spec.GraphNode] {
				targets := t.labelEntities[reEnt.Spec.GraphEdge.SourceLabel]
				if len(targets) == 0 {
					continue
				}
				desc := fmt.Sprintf("%s<-[%s]-%s", ent.Spec.GraphNode, reEnt.Spec.Name, reEnt.Spec.GraphEdge.SourceLabel)
				if err := checkIdents(desc, ent.Spec.GraphNode, reEnt.Spec.GraphEdge.SourceLabel); err != nil {
					if t.cfg.Strict {
						return nil, nil, err
					}
					continue
				}
				cypher := reifiedExpansionCypher(ent.Spec.GraphNode, reEnt.Spec.GraphEdge.SourceLabel, hops, true, batched, scoped)
				if err := runExpand(g, cypher, map[string]any{"edge_entity": reEnt.Spec.Name}, targets, desc); err != nil {
					return nil, nil, err
				}
			}
		}
	}

	if len(scores) == 0 {
		return nil, warnings, nil
	}
	ranked := make([]*neighborScore, 0, len(scores))
	for _, ns := range scores {
		ranked = append(ranked, ns)
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		return ranked[i].order < ranked[j].order
	})
	refs := make([]ref, len(ranked))
	for i, ns := range ranked {
		refs[i] = ns.r
	}
	return refs, warnings, nil
}
