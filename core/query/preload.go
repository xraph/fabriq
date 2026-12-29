package query

import (
	"context"
	"fmt"
	"reflect"
	"sort"

	"github.com/xraph/fabriq/core/registry"
)

// Preloaded holds related entity rows hydrated in batched GetMany calls.
type Preloaded struct {
	byEntity map[string]map[string]any
	byRel    map[string]string
}

// Get returns the hydrated target row for edge relation rel and target id.
func (p *Preloaded) Get(rel, id string) (any, bool) {
	if p == nil || id == "" {
		return nil, false
	}
	entity, ok := p.byRel[rel]
	if !ok {
		return nil, false
	}
	return p.GetForEntity(entity, id)
}

// GetForEntity returns the hydrated target row for target entity and id.
func (p *Preloaded) GetForEntity(entity, id string) (any, bool) {
	if p == nil || id == "" {
		return nil, false
	}
	rows := p.byEntity[entity]
	if rows == nil {
		return nil, false
	}
	row, ok := rows[id]
	return row, ok
}

// ByRel returns a shallow copy of all hydrated rows for edge relation rel,
// keyed by target aggregate id. Returns nil if rel was not preloaded.
func (p *Preloaded) ByRel(rel string) map[string]any {
	if p == nil {
		return nil
	}
	entity, ok := p.byRel[rel]
	if !ok {
		return nil
	}
	src := p.byEntity[entity]
	out := make(map[string]any, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

// Count returns the number of hydrated rows stored for target entity.
func (p *Preloaded) Count(entity string) int {
	if p == nil {
		return 0
	}
	return len(p.byEntity[entity])
}

// PreloadAs retrieves a typed hydrated target row from p for edge relation rel
// and foreign-key id. It returns (nil, false) when absent or of another type.
func PreloadAs[Target any](p *Preloaded, rel, id string) (*Target, bool) {
	raw, ok := p.Get(rel, id)
	if !ok {
		return nil, false
	}
	typed, ok := raw.(*Target)
	return typed, ok
}

// Preload hydrates declared EntitySpec.Edges for rows using one batched
// RelationalQuerier.GetMany call per distinct target entity, preventing N+1
// queries. rows may be []*T, []T, or []map[string]any (or a pointer thereto).
// Passing no rels preloads every edge declared on entity.
func Preload(ctx context.Context, reg *registry.Registry, rel RelationalQuerier, entity string, rows any, rels ...string) (*Preloaded, error) {
	if reg == nil || rel == nil {
		return nil, fmt.Errorf("fabriq: Preload needs a registry and a relational querier")
	}
	ent, ok := reg.Get(entity)
	if !ok {
		return nil, fmt.Errorf("fabriq: Preload: unknown entity %q", entity)
	}

	edges, err := selectEdges(ent, rels)
	if err != nil {
		return nil, err
	}

	out := &Preloaded{
		byEntity: make(map[string]map[string]any),
		byRel:    make(map[string]string, len(edges)),
	}
	for _, edge := range edges {
		out.byRel[edge.Rel] = edge.Target
	}

	sliceVal, err := unwrapSlice(rows)
	if err != nil {
		return nil, fmt.Errorf("fabriq: Preload %q: %w", entity, err)
	}
	if sliceVal.Len() == 0 || len(edges) == 0 {
		return out, nil
	}

	// Collect all FK ids grouped by target entity so multiple edges pointing
	// to the same entity share a single GetMany round-trip.
	idsByTarget := make(map[string][]string)
	for i := 0; i < sliceVal.Len(); i++ {
		vals, verr := ent.Binding.ValuesByColumn(sliceVal.Index(i).Interface())
		if verr != nil {
			return nil, fmt.Errorf("fabriq: Preload %q row %d: %w", entity, i, verr)
		}
		for _, edge := range edges {
			id, ferr := extractFKString(vals[edge.Field])
			if ferr != nil {
				return nil, fmt.Errorf("fabriq: Preload %q edge %q field %q: %w", entity, edge.Rel, edge.Field, ferr)
			}
			if id != "" {
				idsByTarget[edge.Target] = append(idsByTarget[edge.Target], id)
			}
		}
	}

	targets := make([]string, 0, len(idsByTarget))
	for target := range idsByTarget {
		targets = append(targets, target)
	}
	sort.Strings(targets)

	for _, target := range targets {
		targetEnt, tok := reg.Get(target)
		if !tok {
			return nil, fmt.Errorf("fabriq: Preload %q: edge target entity %q is not registered", entity, target)
		}
		ids := dedupeStrings(idsByTarget[target])
		if len(ids) == 0 {
			continue
		}
		loaded, lerr := fetchTargetRows(ctx, rel, targetEnt, ids)
		if lerr != nil {
			return nil, fmt.Errorf("fabriq: Preload %q -> %q: %w", entity, target, lerr)
		}
		out.byEntity[target] = loaded
	}

	return out, nil
}

// Preload hydrates declared EdgeSpec relations for rows in one batched
// GetMany call per distinct target entity. Passing no rels preloads all edges
// declared on T's EntitySpec.
func (r *Repo[T]) Preload(ctx context.Context, reg *registry.Registry, rows []*T, rels ...string) (*Preloaded, error) {
	return Preload(ctx, reg, r.rel, r.entity, rows, rels...)
}

// PreloadRows hydrates declared EdgeSpec relations for rows using the registry
// bound when this Repo was constructed via For[T].
func (r *Repo[T]) PreloadRows(ctx context.Context, rows []*T, rels ...string) (*Preloaded, error) {
	return Preload(ctx, r.reg, r.rel, r.entity, rows, rels...)
}

func selectEdges(ent *registry.Entity, rels []string) ([]registry.EdgeSpec, error) {
	if len(rels) == 0 {
		out := make([]registry.EdgeSpec, len(ent.Spec.Edges))
		copy(out, ent.Spec.Edges)
		return out, nil
	}
	byRel := make(map[string]registry.EdgeSpec, len(ent.Spec.Edges))
	for _, edge := range ent.Spec.Edges {
		byRel[edge.Rel] = edge
	}
	out := make([]registry.EdgeSpec, 0, len(rels))
	seen := make(map[string]struct{}, len(rels))
	for _, name := range rels {
		edge, ok := byRel[name]
		if !ok {
			return nil, fmt.Errorf("fabriq: Preload: entity %q has no declared edge %q", ent.Spec.Name, name)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, edge)
	}
	return out, nil
}

func unwrapSlice(rows any) (reflect.Value, error) {
	if rows == nil {
		return reflect.Value{}, fmt.Errorf("rows cannot be nil")
	}
	rv := reflect.ValueOf(rows)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return reflect.Value{}, fmt.Errorf("rows pointer is nil")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return reflect.Value{}, fmt.Errorf("expected slice of rows, got %T", rows)
	}
	return rv, nil
}

func extractFKString(raw any) (string, error) {
	switch v := raw.(type) {
	case nil:
		return "", nil
	case string:
		return v, nil
	case *string:
		if v == nil {
			return "", nil
		}
		return *v, nil
	default:
		return "", fmt.Errorf("expected string or *string foreign key, got %T", raw)
	}
}

func fetchTargetRows(ctx context.Context, rel RelationalQuerier, targetEnt *registry.Entity, ids []string) (map[string]any, error) {
	if targetEnt.Binding.IsDynamic() {
		var rows []map[string]any
		if err := rel.GetMany(ctx, targetEnt.Spec.Name, ids, &rows); err != nil {
			return nil, err
		}
		indexed := make(map[string]any, len(rows))
		for _, row := range rows {
			if id, ok := row[registry.ColumnID].(string); ok && id != "" {
				indexed[id] = row
			}
		}
		return indexed, nil
	}

	slicePtr := reflect.New(reflect.SliceOf(reflect.PointerTo(targetEnt.Binding.ModelType())))
	if err := rel.GetMany(ctx, targetEnt.Spec.Name, ids, slicePtr.Interface()); err != nil {
		return nil, err
	}
	slice := slicePtr.Elem()
	indexed := make(map[string]any, slice.Len())
	for i := 0; i < slice.Len(); i++ {
		elem := slice.Index(i).Interface()
		vals, err := targetEnt.Binding.ValuesByColumn(elem)
		if err != nil {
			return nil, err
		}
		if id, ok := vals[registry.ColumnID].(string); ok && id != "" {
			indexed[id] = elem
		}
	}
	return indexed, nil
}
