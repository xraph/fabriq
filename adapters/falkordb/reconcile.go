package falkordb

import (
	"context"
	"fmt"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// AggregateVersions reads id -> version for one entity's nodes or reified
// edges from the tenant's live graph — the reconciler's projection side
// (projection.ProjectedVersions).
func (a *Adapter) AggregateVersions(ctx context.Context, tenantID string, ent *registry.Entity) (map[string]int64, error) {
	if ent.Spec.GraphEdge != nil {
		return a.reifiedEdgeVersions(ctx, tenantID, ent)
	}
	if ent.Spec.GraphNode == "" {
		return nil, nil
	}
	if !validIdent(ent.Spec.GraphNode) {
		return nil, fmt.Errorf("fabriq: invalid graph label %q", ent.Spec.GraphNode)
	}
	tctx, err := tenant.WithTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	var rows []map[string]any
	cypher := fmt.Sprintf(`MATCH (n:%s) WHERE coalesce(n.version, 0) > 0 RETURN n.id AS id, n.version AS version`, ent.Spec.GraphNode)
	if err := a.Query(tctx, cypher, nil, &rows); err != nil {
		return nil, err
	}
	return rowsToVersions(rows), nil
}

func (a *Adapter) reifiedEdgeVersions(ctx context.Context, tenantID string, ent *registry.Entity) (map[string]int64, error) {
	ge := ent.Spec.GraphEdge
	if !validIdent(ge.SourceLabel) || !validIdent(ge.TargetLabel) {
		return nil, fmt.Errorf("fabriq: invalid GraphEdge labels %q/%q", ge.SourceLabel, ge.TargetLabel)
	}
	tctx, err := tenant.WithTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	shared := a.sharedEdgeLabels(ent.Spec.Name, ge.SourceLabel, ge.TargetLabel)
	var cypher string
	if shared {
		cypher = fmt.Sprintf(`MATCH (:%s)-[r]->(:%s) WHERE r.id IS NOT NULL AND r._entity = $entity RETURN r.id AS id, r.version AS version`, ge.SourceLabel, ge.TargetLabel)
	} else {
		cypher = fmt.Sprintf(`MATCH (:%s)-[r]->(:%s) WHERE r.id IS NOT NULL AND (r._entity = $entity OR r._entity IS NULL) RETURN r.id AS id, r.version AS version`, ge.SourceLabel, ge.TargetLabel)
	}
	var rows []map[string]any
	if err := a.Query(tctx, cypher, map[string]any{"entity": ent.Spec.Name}, &rows); err != nil {
		return nil, err
	}
	return rowsToVersions(rows), nil
}

func (a *Adapter) sharedEdgeLabels(entityName, srcLabel, dstLabel string) bool {
	if a.reg == nil {
		return false
	}
	for _, other := range a.reg.All() {
		if other.Spec.Name == entityName || other.Spec.GraphEdge == nil {
			continue
		}
		if other.Spec.GraphEdge.SourceLabel == srcLabel && other.Spec.GraphEdge.TargetLabel == dstLabel {
			return true
		}
	}
	return false
}

func rowsToVersions(rows []map[string]any) map[string]int64 {
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		id, _ := r["id"].(string)
		if id == "" {
			continue
		}
		var ver int64
		switch v := r["version"].(type) {
		case int64:
			ver = v
		case float64:
			ver = int64(v)
		case string:
			var parsed int64
			if _, err := fmt.Sscanf(v, "%d", &parsed); err == nil {
				ver = parsed
			} else {
				continue
			}
		default:
			continue
		}
		if ver <= 0 {
			continue
		}
		if cur, exists := out[id]; !exists || ver > cur {
			out[id] = ver
		}
	}
	return out
}
