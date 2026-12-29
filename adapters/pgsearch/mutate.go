package pgsearch

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// ApplyMutations implements projection.Sink for DocIndex and DocDeindex with
// version-gated idempotency (matching Elasticsearch external_gte semantics).
func (a *Adapter) ApplyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	if len(muts) == 0 {
		return nil
	}
	tenantID, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	version, err := parseTargetVersion(target)
	if err != nil {
		return err
	}
	if version == 0 {
		if version, err = a.modelVersion(ctx, tenantID); err != nil {
			return err
		}
		if version < 1 {
			version = 1
		}
	}

	stmts := make([]statement, 0, len(muts))
	for _, m := range muts {
		switch mut := m.(type) {
		case projection.DocIndex:
			targetIndex := registry.SearchIndexVersioned(tenantID, mut.Index, version)
			doc := mut.Doc
			if doc == nil {
				doc = map[string]any{}
			}
			raw, merr := json.Marshal(doc)
			if merr != nil {
				return fmt.Errorf("fabriq: pgsearch marshal doc %s: %w", mut.ID, merr)
			}
			var scopeID *string
			if s, ok := doc[registry.ColumnScope].(string); ok && s != "" {
				scopeCopy := s
				scopeID = &scopeCopy
			}
			text := extractSearchText(a.reg, mut.Index, doc)
			stmts = append(stmts, statement{
				sql: `INSERT INTO fabriq_pg_search_docs (tenant_id, target_index, doc_id, version, scope_id, doc, search_vec, updated_at)
					  VALUES ($1, $2, $3, $4, $5, $6::jsonb, to_tsvector($7::regconfig, $8), now())
					  ON CONFLICT (tenant_id, target_index, doc_id)
					  DO UPDATE SET
					      version = EXCLUDED.version,
					      scope_id = EXCLUDED.scope_id,
					      doc = EXCLUDED.doc,
					      search_vec = EXCLUDED.search_vec,
					      updated_at = now()
					  WHERE fabriq_pg_search_docs.version <= EXCLUDED.version`,
				args: []any{tenantID, targetIndex, mut.ID, mut.Version, scopeID, string(raw), a.regConfig, text},
			})

		case projection.DocDeindex:
			targetIndex := registry.SearchIndexVersioned(tenantID, mut.Index, version)
			stmts = append(stmts, statement{
				sql: `DELETE FROM fabriq_pg_search_docs
					  WHERE tenant_id = $1 AND target_index = $2 AND doc_id = $3 AND version <= $4`,
				args: []any{tenantID, targetIndex, mut.ID, mut.Version},
			})

		default:
			return fmt.Errorf("fabriq: non-search mutation %T sent to the search port", m)
		}
	}

	return a.db.ExecInTenant(ctx, tenantID, "", stmts)
}

func parseTargetVersion(target string) (int, error) {
	if target == "" {
		return 0, nil
	}
	if strings.HasPrefix(target, "v") {
		n, err := strconv.Atoi(strings.TrimPrefix(target, "v"))
		if err != nil || n < 1 {
			return 0, fmt.Errorf("fabriq: invalid pgsearch target %q", target)
		}
		return n, nil
	}
	if idx := strings.LastIndex(target, "_v"); idx >= 0 {
		n, err := strconv.Atoi(target[idx+2:])
		if err == nil && n >= 1 {
			return n, nil
		}
	}
	return 0, fmt.Errorf("fabriq: invalid pgsearch target %q", target)
}

func extractSearchText(reg *registry.Registry, logicalIndex string, doc map[string]any) string {
	var fields []string
	if reg != nil {
		for _, ent := range reg.All() {
			if ent.Spec.Search.Index == logicalIndex {
				fields = ent.Spec.Search.Fields
				break
			}
		}
	}
	if len(fields) == 0 {
		fields = make([]string, 0, len(doc))
		for k := range doc {
			if k == registry.ColumnTenant || k == registry.ColumnVersion {
				continue
			}
			fields = append(fields, k)
		}
		sort.Strings(fields)
	}
	parts := make([]string, 0, len(fields))
	for _, f := range fields {
		v, ok := doc[f]
		if !ok || v == nil {
			continue
		}
		parts = append(parts, fmt.Sprint(v))
	}
	return strings.Join(parts, " ")
}
