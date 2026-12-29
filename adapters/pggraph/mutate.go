package pggraph

import (
	"encoding/json"
	"fmt"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
)

// statementsFor translates one engine-neutral graph mutation into version-gated
// SQL statements over fabriq_pg_graph_nodes and fabriq_pg_graph_edges.
func statementsFor(tenantID, graph string, m projection.Mutation) ([]statement, error) {
	switch mut := m.(type) {
	case projection.NodeUpsert:
		if !validIdent(mut.Label) {
			return nil, fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
		}
		for _, l := range mut.ExtraLabels {
			if !validIdent(l) {
				return nil, fmt.Errorf("fabriq: invalid extra label %q", l)
			}
		}
		props := make(map[string]any, len(mut.Props)+2)
		for k, v := range mut.Props {
			if validIdent(k) {
				props[k] = v
			}
		}
		props[registry.ColumnID] = mut.ID
		props[registry.ColumnVersion] = mut.Version
		var scopeID *string
		if s, ok := props[registry.ColumnScope].(string); ok && s != "" {
			scopeCopy := s
			scopeID = &scopeCopy
		}
		raw, err := json.Marshal(props)
		if err != nil {
			return nil, fmt.Errorf("fabriq: pggraph marshal node %s: %w", mut.ID, err)
		}
		extras := mut.ExtraLabels
		if extras == nil {
			extras = []string{}
		}
		return []statement{{
			sql: `INSERT INTO fabriq_pg_graph_nodes (tenant_id, graph, node_id, label, extra_labels, version, scope_id, props, updated_at)
				  VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, now())
				  ON CONFLICT (tenant_id, graph, node_id)
				  DO UPDATE SET
				      label = EXCLUDED.label,
				      extra_labels = EXCLUDED.extra_labels,
				      version = EXCLUDED.version,
				      scope_id = EXCLUDED.scope_id,
				      props = EXCLUDED.props,
				      updated_at = now()
				  WHERE fabriq_pg_graph_nodes.version <= EXCLUDED.version`,
			args: []any{tenantID, graph, mut.ID, mut.Label, extras, mut.Version, scopeID, string(raw)},
		}}, nil

	case projection.EdgeUpsert:
		if !validIdent(mut.Rel) || !validIdent(mut.FromLabel) || !validIdent(mut.ToLabel) {
			return nil, fmt.Errorf("fabriq: invalid edge identifiers %q/%q/%q", mut.Rel, mut.FromLabel, mut.ToLabel)
		}
		edgeID := fmt.Sprintf("fk:%s:%s:%s:%s:%s", mut.FromLabel, mut.FromID, mut.Rel, mut.ToLabel, mut.ToID)
		stubProps, _ := json.Marshal(map[string]any{registry.ColumnID: mut.ToID, registry.ColumnVersion: int64(0)})
		return []statement{
			{
				sql: `INSERT INTO fabriq_pg_graph_nodes (tenant_id, graph, node_id, label, extra_labels, version, props, updated_at)
					  VALUES ($1, $2, $3, $4, '{}', 0, $5::jsonb, now())
					  ON CONFLICT (tenant_id, graph, node_id) DO NOTHING`,
				args: []any{tenantID, graph, mut.ToID, mut.ToLabel, string(stubProps)},
			},
			{
				sql: `DELETE FROM fabriq_pg_graph_edges
					  WHERE tenant_id = $1 AND graph = $2 AND from_id = $3 AND rel_type = $4
					    AND edge_id LIKE 'fk:%' AND to_id <> $5
					    AND EXISTS (
					        SELECT 1 FROM fabriq_pg_graph_nodes n
					        WHERE n.tenant_id = $1 AND n.graph = $2 AND n.node_id = $3 AND n.version <= $6
					    )`,
				args: []any{tenantID, graph, mut.FromID, mut.Rel, mut.ToID, mut.Version},
			},
			{
				sql: `INSERT INTO fabriq_pg_graph_edges (tenant_id, graph, edge_id, rel_type, from_label, from_id, to_label, to_id, version, props, updated_at)
					  SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, '{}'::jsonb, now()
					  WHERE EXISTS (
					      SELECT 1 FROM fabriq_pg_graph_nodes n
					      WHERE n.tenant_id = $1 AND n.graph = $2 AND n.node_id = $6 AND n.version <= $9
					  )
					  ON CONFLICT (tenant_id, graph, edge_id)
					  DO UPDATE SET version = EXCLUDED.version, updated_at = now()
					  WHERE fabriq_pg_graph_edges.version <= EXCLUDED.version`,
				args: []any{tenantID, graph, edgeID, mut.Rel, mut.FromLabel, mut.FromID, mut.ToLabel, mut.ToID, mut.Version},
			},
		}, nil

	case projection.NodeDelete:
		if !validIdent(mut.Label) {
			return nil, fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
		}
		return []statement{
			{
				sql: `DELETE FROM fabriq_pg_graph_edges
					  WHERE tenant_id = $1 AND graph = $2 AND (from_id = $3 OR to_id = $3)
					    AND EXISTS (
					        SELECT 1 FROM fabriq_pg_graph_nodes n
					        WHERE n.tenant_id = $1 AND n.graph = $2 AND n.node_id = $3 AND n.label = $4
					    )`,
				args: []any{tenantID, graph, mut.ID, mut.Label},
			},
			{
				sql:  `DELETE FROM fabriq_pg_graph_nodes WHERE tenant_id = $1 AND graph = $2 AND node_id = $3 AND label = $4`,
				args: []any{tenantID, graph, mut.ID, mut.Label},
			},
		}, nil

	case projection.EdgeDelete:
		if !validIdent(mut.Rel) || !validIdent(mut.FromLabel) {
			return nil, fmt.Errorf("fabriq: invalid edge identifiers %q/%q", mut.Rel, mut.FromLabel)
		}
		return []statement{{
			sql: `DELETE FROM fabriq_pg_graph_edges
				  WHERE tenant_id = $1 AND graph = $2 AND from_id = $3 AND rel_type = $4
				    AND EXISTS (
				        SELECT 1 FROM fabriq_pg_graph_nodes n
				        WHERE n.tenant_id = $1 AND n.graph = $2 AND n.node_id = $3 AND n.label = $5 AND n.version <= $6
				    )`,
			args: []any{tenantID, graph, mut.FromID, mut.Rel, mut.FromLabel, mut.Version},
		}}, nil

	case projection.RelUpsert:
		if !validIdent(mut.Type) || !validIdent(mut.FromLabel) || !validIdent(mut.ToLabel) {
			return nil, fmt.Errorf("fabriq: invalid rel identifiers %q/%q/%q", mut.Type, mut.FromLabel, mut.ToLabel)
		}
		props := make(map[string]any, len(mut.Props))
		for k, v := range mut.Props {
			if validIdent(k) && k != registry.ColumnID && k != registry.ColumnVersion {
				props[k] = v
			}
		}
		raw, err := json.Marshal(props)
		if err != nil {
			return nil, fmt.Errorf("fabriq: pggraph marshal rel %s: %w", mut.ID, err)
		}
		fromStub, _ := json.Marshal(map[string]any{registry.ColumnID: mut.FromID, registry.ColumnVersion: int64(0)})
		toStub, _ := json.Marshal(map[string]any{registry.ColumnID: mut.ToID, registry.ColumnVersion: int64(0)})
		return []statement{
			{
				sql: `INSERT INTO fabriq_pg_graph_nodes (tenant_id, graph, node_id, label, extra_labels, version, props, updated_at)
					  VALUES ($1, $2, $3, $4, '{}', 0, $5::jsonb, now())
					  ON CONFLICT (tenant_id, graph, node_id) DO NOTHING`,
				args: []any{tenantID, graph, mut.FromID, mut.FromLabel, string(fromStub)},
			},
			{
				sql: `INSERT INTO fabriq_pg_graph_nodes (tenant_id, graph, node_id, label, extra_labels, version, props, updated_at)
					  VALUES ($1, $2, $3, $4, '{}', 0, $5::jsonb, now())
					  ON CONFLICT (tenant_id, graph, node_id) DO NOTHING`,
				args: []any{tenantID, graph, mut.ToID, mut.ToLabel, string(toStub)},
			},
			{
				sql: `INSERT INTO fabriq_pg_graph_edges (tenant_id, graph, edge_id, rel_type, from_label, from_id, to_label, to_id, version, props, updated_at)
					  VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, now())
					  ON CONFLICT (tenant_id, graph, edge_id)
					  DO UPDATE SET
					      rel_type = EXCLUDED.rel_type,
					      from_label = EXCLUDED.from_label,
					      from_id = EXCLUDED.from_id,
					      to_label = EXCLUDED.to_label,
					      to_id = EXCLUDED.to_id,
					      version = EXCLUDED.version,
					      props = EXCLUDED.props,
					      updated_at = now()
					  WHERE fabriq_pg_graph_edges.version <= EXCLUDED.version`,
				args: []any{tenantID, graph, mut.ID, mut.Type, mut.FromLabel, mut.FromID, mut.ToLabel, mut.ToID, mut.Version, string(raw)},
			},
		}, nil

	case projection.RelDelete:
		return []statement{{
			sql:  `DELETE FROM fabriq_pg_graph_edges WHERE tenant_id = $1 AND graph = $2 AND edge_id = $3 AND version <= $4`,
			args: []any{tenantID, graph, mut.ID, mut.Version},
		}}, nil

	default:
		return nil, fmt.Errorf("fabriq: mutation %T is not a graph mutation", m)
	}
}
