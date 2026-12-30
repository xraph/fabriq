package projection

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/registry"
)

// Applier is a pure event-to-mutations function. Implementations must be
// deterministic and side-effect free; all idempotency and dialect concerns
// live in adapters.
type Applier interface {
	Apply(env event.Envelope) ([]Mutation, error)
}

// ApplierFunc adapts a function to the Applier interface.
type ApplierFunc func(env event.Envelope) ([]Mutation, error)

// Apply implements Applier.
func (f ApplierFunc) Apply(env event.Envelope) ([]Mutation, error) { return f(env) }

// GraphApplier derives the graph projection from the registry:
// created/updated -> NodeUpsert + edge maintenance from EdgeSpecs
// (non-empty FK -> EdgeUpsert, empty FK -> EdgeDelete); deleted ->
// NodeDelete. Unknown or non-graph entities produce no mutations.
func GraphApplier(reg *registry.Registry) Applier {
	return ApplierFunc(func(env event.Envelope) ([]Mutation, error) {
		ent, ok := reg.Get(env.Aggregate)
		if !ok {
			return nil, nil
		}
		if ent.Spec.GraphEdge != nil {
			return reifiedEdgeMutations(ent, env)
		}
		if ent.Spec.GraphNode == "" {
			return nil, nil
		}
		verb := eventVerb(env.Type)

		if verb == registry.VerbDeleted {
			return []Mutation{NodeDelete{Label: ent.Spec.GraphNode, ID: env.AggID, Version: env.Version}}, nil
		}
		if verb != registry.VerbCreated && verb != registry.VerbUpdated {
			return nil, nil
		}

		props, err := decodePayload(env)
		if err != nil {
			return nil, err
		}
		var nodeProps map[string]any
		if len(ent.Spec.GraphProps) > 0 {
			nodeProps = make(map[string]any, len(ent.Spec.GraphProps)+2)
			for _, f := range ent.Spec.GraphProps {
				if v, present := props[f]; present {
					nodeProps[f] = v
				}
			}
			nodeProps[registry.ColumnVersion] = env.Version
		} else {
			nodeProps = make(map[string]any, len(props)+2)
			for k, v := range props {
				nodeProps[k] = v
			}
			if _, present := nodeProps[registry.ColumnVersion]; !present {
				nodeProps[registry.ColumnVersion] = env.Version
			}
		}
		if scope := resolvedScope(env, props); scope != "" {
			nodeProps[registry.ColumnScope] = scope
		} else {
			delete(nodeProps, registry.ColumnScope)
		}
		nodeProps = sanitizeGraphProps(nodeProps)

		muts := make([]Mutation, 0, 1+len(ent.Spec.Edges))
		muts = append(muts, NodeUpsert{
			Label:   ent.Spec.GraphNode,
			ID:      env.AggID,
			Props:   nodeProps,
			Version: env.Version,
		})
		for _, edge := range ent.Spec.Edges {
			target, ok := reg.Get(edge.Target)
			if !ok || target.Spec.GraphNode == "" {
				return nil, fmt.Errorf("fabriq: entity %q edge %s: target %q not registered with a GraphNode",
					env.Aggregate, edge.Rel, edge.Target)
			}
			fk := stringProp(props, edge.Field)
			if fk == "" {
				muts = append(muts, EdgeDelete{Rel: edge.Rel, FromLabel: ent.Spec.GraphNode, FromID: env.AggID, Version: env.Version})
				continue
			}
			muts = append(muts, EdgeUpsert{
				Rel:       edge.Rel,
				FromLabel: ent.Spec.GraphNode,
				FromID:    env.AggID,
				ToLabel:   target.Spec.GraphNode,
				ToID:      fk,
				Version:   env.Version,
			})
		}
		return muts, nil
	})
}

func reifiedEdgeMutations(ent *registry.Entity, env event.Envelope) ([]Mutation, error) {
	verb := eventVerb(env.Type)
	spec := ent.Spec.GraphEdge
	if verb == registry.VerbDeleted {
		return []Mutation{RelDelete{
			ID:        env.AggID,
			Entity:    env.Aggregate,
			FromLabel: spec.SourceLabel,
			ToLabel:   spec.TargetLabel,
			Version:   env.Version,
		}}, nil
	}
	if verb != registry.VerbCreated && verb != registry.VerbUpdated {
		return nil, nil
	}
	props, err := decodePayload(env)
	if err != nil {
		return nil, err
	}
	relType := stringProp(props, spec.TypeField)
	from := stringProp(props, spec.SourceField)
	to := stringProp(props, spec.TargetField)
	if relType == "" || from == "" || to == "" {
		return nil, fmt.Errorf("fabriq: entity %q reified edge missing type/source/target", env.Aggregate)
	}
	relProps := make(map[string]any, len(spec.PropFields)+1)
	for _, f := range spec.PropFields {
		if v, ok := props[f]; ok {
			relProps[f] = v
		}
	}
	if scope := resolvedScope(env, props); scope != "" {
		relProps[registry.ColumnScope] = scope
	}
	relProps = sanitizeGraphProps(relProps)
	return []Mutation{RelUpsert{
		ID: env.AggID, Entity: env.Aggregate, Type: relType, FromLabel: spec.SourceLabel, FromID: from,
		ToLabel: spec.TargetLabel, ToID: to, Props: relProps, Version: env.Version,
	}}, nil
}

// sanitizeGraphProps converts property values that openCypher engines cannot
// store natively (maps, structs, nested slices, timestamps) into portable
// scalars or JSON strings.
func sanitizeGraphProps(m map[string]any) map[string]any {
	if len(m) == 0 {
		return m
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = sanitizeGraphProp(v)
	}
	return out
}

func isScalarGraphValue(v any) bool {
	switch v.(type) {
	case bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	default:
		return false
	}
}

func sanitizeGraphProp(v any) any {
	if v == nil || isScalarGraphValue(v) {
		return v
	}
	switch val := v.(type) {
	case []string, []int, []int64, []float64, []bool:
		return val
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i
		}
		if f, err := val.Float64(); err == nil {
			return f
		}
		return val.String()
	case []any:
		allScalar := true
		for _, item := range val {
			if item == nil || !isScalarGraphValue(item) {
				allScalar = false
				break
			}
		}
		if allScalar {
			return val
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}

// SearchApplier derives the search projection: created/updated -> DocIndex
// restricted to the declared search fields (plus the structural id,
// tenant_id and version); deleted -> DocDeindex.
func SearchApplier(reg *registry.Registry) Applier {
	return ApplierFunc(func(env event.Envelope) ([]Mutation, error) {
		ent, ok := reg.Get(env.Aggregate)
		if !ok || ent.Spec.Search.Index == "" {
			return nil, nil
		}
		verb := eventVerb(env.Type)

		if verb == registry.VerbDeleted {
			return []Mutation{DocDeindex{Index: ent.Spec.Search.Index, ID: env.AggID, Version: env.Version}}, nil
		}
		if verb != registry.VerbCreated && verb != registry.VerbUpdated {
			return nil, nil
		}

		props, err := decodePayload(env)
		if err != nil {
			return nil, err
		}
		doc := make(map[string]any, len(ent.Spec.Search.Fields)+3)
		for _, f := range ent.Spec.Search.Fields {
			if v, ok := props[f]; ok {
				doc[f] = v
			}
		}
		doc[registry.ColumnID] = env.AggID
		doc[registry.ColumnTenant] = env.TenantID
		if scope := resolvedScope(env, props); scope != "" {
			doc[registry.ColumnScope] = scope
		}
		doc[registry.ColumnVersion] = env.Version

		return []Mutation{DocIndex{
			Index:   ent.Spec.Search.Index,
			ID:      env.AggID,
			Doc:     doc,
			Version: env.Version,
		}}, nil
	})
}

func decodePayload(env event.Envelope) (map[string]any, error) {
	props := make(map[string]any)
	if len(env.Payload) == 0 {
		return props, nil
	}
	if err := json.Unmarshal(env.Payload, &props); err != nil {
		return nil, fmt.Errorf("fabriq: event %s payload is not an object: %w", env.ID, err)
	}
	return props, nil
}

func resolvedScope(env event.Envelope, props map[string]any) string {
	if env.ScopeID != "" {
		return env.ScopeID
	}
	return stringProp(props, registry.ColumnScope)
}

func stringProp(props map[string]any, key string) string {
	v, ok := props[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return s
}

func eventVerb(eventType string) string {
	if i := strings.LastIndexByte(eventType, '.'); i >= 0 {
		return eventType[i+1:]
	}
	return eventType
}
