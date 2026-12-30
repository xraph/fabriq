package cypher

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"sort"
	"time"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
)

var identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

// ValidIdent reports whether s is a safe openCypher identifier.
func ValidIdent(s string) bool { return identPattern.MatchString(s) }

// NormalizePropValue converts non-scalar property values into portable scalars
// or JSON strings matching adapters/falkordb's serialization rules.
func NormalizePropValue(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch val := v.(type) {
	case float32:
		if math.IsNaN(float64(val)) || math.IsInf(float64(val), 0) {
			return nil, fmt.Errorf("non-finite float %v is not a valid cypher value", val)
		}
		return val, nil
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return nil, fmt.Errorf("non-finite float %v is not a valid cypher value", val)
		}
		return val, nil
	case bool, string,
		int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		[]string, []int, []int64, []float64, []bool:
		return val, nil
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano), nil
	case json.Number:
		if i, err := val.Int64(); err == nil {
			return i, nil
		}
		if f, err := val.Float64(); err == nil {
			return f, nil
		}
		return val.String(), nil
	case []any:
		allScalar := true
		for _, item := range val {
			if item == nil {
				allScalar = false
				break
			}
			switch item.(type) {
			case bool, string, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
			default:
				allScalar = false
			}
			if !allScalar {
				break
			}
		}
		if allScalar {
			return val, nil
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// ApplyMutations mutates g in place using the same version-gating, label,
// tombstone, and orphan-cleanup semantics as the FalkorDB dialect.
func ApplyMutations(g *Graph, muts []projection.Mutation) error {
	if g.Tombstones == nil {
		g.Tombstones = map[string]int64{}
	}
	findNode := func(label, id string) (int, *Node) {
		for i, n := range g.Nodes {
			if n.PrimaryLabel == label && n.ID == id {
				return i, n
			}
		}
		return -1, nil
	}
	ensureNode := func(label, id string) *Node {
		if _, n := findNode(label, id); n != nil {
			return n
		}
		n := &Node{
			ID:           id,
			PrimaryLabel: label,
			Props:        map[string]any{"id": id},
		}
		g.Nodes = append(g.Nodes, n)
		return n
	}
	setTombstone := func(key string, version int64) {
		if version > g.Tombstones[key] {
			g.Tombstones[key] = version
		}
	}

	for _, m := range muts {
		switch mut := m.(type) {
		case projection.NodeUpsert:
			if !ValidIdent(mut.Label) {
				return fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
			}
			extraSet := make(map[string]struct{}, len(mut.ExtraLabels))
			for _, l := range mut.ExtraLabels {
				if !ValidIdent(l) {
					return fmt.Errorf("fabriq: invalid extra label %q", l)
				}
				if l != mut.Label {
					extraSet[l] = struct{}{}
				}
			}
			for _, l := range mut.RemoveLabels {
				if !ValidIdent(l) {
					return fmt.Errorf("fabriq: invalid remove label %q", l)
				}
				if l == mut.Label {
					return fmt.Errorf("fabriq: cannot remove primary identity label %q", l)
				}
			}
			if g.Tombstones[NodeTombstoneKey(mut.Label, mut.ID)] >= mut.Version {
				continue
			}
			n := ensureNode(mut.Label, mut.ID)
			if n.Version > mut.Version {
				continue
			}
			if n.Props == nil {
				n.Props = map[string]any{}
			}
			for k, v := range mut.Props {
				if k == "id" || k == "version" || !ValidIdent(k) {
					continue
				}
				if v == nil {
					delete(n.Props, k)
					continue
				}
				nv, nerr := NormalizePropValue(v)
				if nerr != nil {
					return fmt.Errorf("fabriq: property %q: %w", k, nerr)
				}
				n.Props[k] = nv
			}
			n.Props["id"] = mut.ID
			n.Version = mut.Version
			n.Props["version"] = mut.Version

			labelSet := map[string]struct{}{}
			if !mut.ReplaceExtraLabels {
				for _, l := range n.ExtraLabels {
					labelSet[l] = struct{}{}
				}
			}
			for _, l := range mut.RemoveLabels {
				delete(labelSet, l)
			}
			for l := range extraSet {
				labelSet[l] = struct{}{}
			}
			if len(labelSet) == 0 {
				n.ExtraLabels = nil
			} else {
				extras := make([]string, 0, len(labelSet))
				for l := range labelSet {
					extras = append(extras, l)
				}
				sort.Strings(extras)
				n.ExtraLabels = extras
			}

		case projection.EdgeUpsert:
			if !ValidIdent(mut.Rel) || !ValidIdent(mut.FromLabel) || !ValidIdent(mut.ToLabel) {
				return fmt.Errorf("fabriq: invalid edge identifiers %q/%q/%q", mut.Rel, mut.FromLabel, mut.ToLabel)
			}
			_, from := findNode(mut.FromLabel, mut.FromID)
			if from == nil || from.Version > mut.Version {
				continue
			}
			key := FKEdgeKey(mut.FromLabel, mut.FromID, mut.Rel, mut.ToLabel, mut.ToID)
			found := false
			skip := false
			for _, e := range g.Edges {
				if e.RelID == "" && e.Type == mut.Rel && e.FromLabel == mut.FromLabel && e.FromID == mut.FromID {
					if e.ToLabel != mut.ToLabel || e.ToID != mut.ToID {
						if e.Version > mut.Version {
							skip = true
							break
						}
					}
				}
			}
			if skip {
				continue
			}
			_, existingTo := findNode(mut.ToLabel, mut.ToID)
			toTombstoned := existingTo == nil && g.Tombstones[NodeTombstoneKey(mut.ToLabel, mut.ToID)] > 0

			kept := g.Edges[:0]
			for _, e := range g.Edges {
				if e.RelID == "" && e.Type == mut.Rel && e.FromLabel == mut.FromLabel && e.FromID == mut.FromID {
					if !toTombstoned && e.ToLabel == mut.ToLabel && e.ToID == mut.ToID {
						if mut.Version >= e.Version {
							e.Version = mut.Version
						}
						found = true
						kept = append(kept, e)
						continue
					}
					if e.Version <= mut.Version {
						continue
					}
				}
				kept = append(kept, e)
			}
			g.Edges = kept
			if toTombstoned {
				continue
			}
			ensureNode(mut.ToLabel, mut.ToID)
			if !found {
				g.Edges = append(g.Edges, &Edge{
					Key:       key,
					Type:      mut.Rel,
					FromLabel: mut.FromLabel,
					FromID:    mut.FromID,
					ToLabel:   mut.ToLabel,
					ToID:      mut.ToID,
					Version:   mut.Version,
				})
			}

		case projection.NodeDelete:
			if !ValidIdent(mut.Label) {
				return fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
			}
			if mut.Version > 0 {
				setTombstone(NodeTombstoneKey(mut.Label, mut.ID), mut.Version)
			}
			idx, n := findNode(mut.Label, mut.ID)
			if idx < 0 {
				continue
			}
			if mut.Version > 0 && n.Version > mut.Version {
				continue
			}
			g.Nodes = append(g.Nodes[:idx], g.Nodes[idx+1:]...)
			kept := g.Edges[:0]
			for _, e := range g.Edges {
				if (e.FromLabel == mut.Label && e.FromID == mut.ID) || (e.ToLabel == mut.Label && e.ToID == mut.ID) {
					continue
				}
				kept = append(kept, e)
			}
			g.Edges = kept

		case projection.EdgeDelete:
			if !ValidIdent(mut.Rel) || !ValidIdent(mut.FromLabel) {
				return fmt.Errorf("fabriq: invalid edge identifiers %q/%q", mut.Rel, mut.FromLabel)
			}
			_, from := findNode(mut.FromLabel, mut.FromID)
			if from == nil || from.Version > mut.Version {
				continue
			}
			kept := g.Edges[:0]
			for _, e := range g.Edges {
				if e.RelID == "" && e.Type == mut.Rel && e.FromLabel == mut.FromLabel && e.FromID == mut.FromID {
					continue
				}
				kept = append(kept, e)
			}
			g.Edges = kept

		case projection.RelUpsert:
			if mut.ID == "" {
				return fmt.Errorf("fabriq: rel upsert requires non-empty id")
			}
			if !ValidIdent(mut.Type) || !ValidIdent(mut.FromLabel) || !ValidIdent(mut.ToLabel) {
				return fmt.Errorf("fabriq: invalid rel identifiers %q/%q/%q", mut.Type, mut.FromLabel, mut.ToLabel)
			}
			tombV := g.Tombstones[RelTombstoneKey(mut.Entity, mut.ID)]
			if mut.Entity != "" {
				if anyV := g.Tombstones[RelTombstoneKey("", mut.ID)]; anyV > tombV {
					tombV = anyV
				}
			}
			if tombV >= mut.Version {
				continue
			}
			var maxV int64
			var prevSameProps map[string]any
			for _, e := range g.Edges {
				if e.RelID == mut.ID && (mut.Entity == "" || e.Entity == "" || e.Entity == mut.Entity) {
					if e.Version > maxV {
						maxV = e.Version
					}
					if e.Entity == mut.Entity && e.Type == mut.Type &&
						e.FromLabel == mut.FromLabel && e.FromID == mut.FromID &&
						e.ToLabel == mut.ToLabel && e.ToID == mut.ToID {
						prevSameProps = e.Props
					}
				}
			}
			if maxV > mut.Version {
				continue
			}
			// Remove any existing edge(s) with this RelID (+ entity scope) so
			// type/endpoint changes never leave orphans.
			kept := g.Edges[:0]
			for _, e := range g.Edges {
				if e.RelID == mut.ID && (mut.Entity == "" || e.Entity == "" || e.Entity == mut.Entity) {
					continue
				}
				kept = append(kept, e)
			}
			g.Edges = kept

			// Do not resurrect tombstoned endpoints as v0 placeholder stubs.
			_, existingFrom := findNode(mut.FromLabel, mut.FromID)
			_, existingTo := findNode(mut.ToLabel, mut.ToID)
			if (existingFrom == nil && g.Tombstones[NodeTombstoneKey(mut.FromLabel, mut.FromID)] > 0) ||
				(existingTo == nil && g.Tombstones[NodeTombstoneKey(mut.ToLabel, mut.ToID)] > 0) {
				continue
			}
			ensureNode(mut.FromLabel, mut.FromID)
			ensureNode(mut.ToLabel, mut.ToID)

			rprops := make(map[string]any, len(prevSameProps)+len(mut.Props))
			for k, v := range prevSameProps {
				rprops[k] = v
			}
			for k, v := range mut.Props {
				if !ValidIdent(k) || k == "id" || k == "version" || k == "_entity" {
					continue
				}
				if v == nil {
					delete(rprops, k)
					continue
				}
				nv, nerr := NormalizePropValue(v)
				if nerr != nil {
					return fmt.Errorf("fabriq: rel property %q: %w", k, nerr)
				}
				rprops[k] = nv
			}
			g.Edges = append(g.Edges, &Edge{
				Key:       RelEdgeKey(mut.Entity, mut.ID),
				RelID:     mut.ID,
				Entity:    mut.Entity,
				Type:      mut.Type,
				FromLabel: mut.FromLabel,
				FromID:    mut.FromID,
				ToLabel:   mut.ToLabel,
				ToID:      mut.ToID,
				Version:   mut.Version,
				Props:     rprops,
			})

		case projection.RelDelete:
			if mut.ID == "" {
				return fmt.Errorf("fabriq: rel delete requires non-empty id")
			}
			if mut.FromLabel != "" && !ValidIdent(mut.FromLabel) {
				return fmt.Errorf("fabriq: invalid rel delete from label %q", mut.FromLabel)
			}
			if mut.ToLabel != "" && !ValidIdent(mut.ToLabel) {
				return fmt.Errorf("fabriq: invalid rel delete to label %q", mut.ToLabel)
			}
			if mut.Version > 0 && (mut.Entity != "" || (mut.FromLabel == "" && mut.ToLabel == "")) {
				setTombstone(RelTombstoneKey(mut.Entity, mut.ID), mut.Version)
			}
			kept := g.Edges[:0]
			for _, e := range g.Edges {
				if e.RelID != mut.ID {
					kept = append(kept, e)
					continue
				}
				if mut.FromLabel != "" && e.FromLabel != mut.FromLabel {
					kept = append(kept, e)
					continue
				}
				if mut.ToLabel != "" && e.ToLabel != mut.ToLabel {
					kept = append(kept, e)
					continue
				}
				if mut.Entity != "" && e.Entity != "" && e.Entity != mut.Entity {
					kept = append(kept, e)
					continue
				}
				if e.Version > mut.Version {
					kept = append(kept, e)
					continue
				}
				if mut.Version > 0 && mut.Entity == "" && e.Entity != "" {
					setTombstone(RelTombstoneKey(e.Entity, mut.ID), mut.Version)
				}
				// Delete matched relationship.
			}
			g.Edges = kept

		default:
			return fmt.Errorf("fabriq: mutation %T is not a graph mutation", m)
		}
	}
	return nil
}

// AggregateVersions returns id -> version for an entity's nodes or reified
// edges inside g.
func AggregateVersions(g *Graph, reg *registry.Registry, ent *registry.Entity) map[string]int64 {
	if g == nil || ent == nil {
		return nil
	}
	if ent.Spec.GraphEdge != nil {
		ge := ent.Spec.GraphEdge
		shared := false
		if reg != nil {
			for _, other := range reg.All() {
				if other.Spec.Name == ent.Spec.Name || other.Spec.GraphEdge == nil {
					continue
				}
				if other.Spec.GraphEdge.SourceLabel == ge.SourceLabel && other.Spec.GraphEdge.TargetLabel == ge.TargetLabel {
					shared = true
					break
				}
			}
		}
		out := map[string]int64{}
		for _, e := range g.Edges {
			if e.RelID == "" || e.FromLabel != ge.SourceLabel || e.ToLabel != ge.TargetLabel {
				continue
			}
			if shared && e.Entity != ent.Spec.Name {
				continue
			}
			if !shared && e.Entity != "" && e.Entity != ent.Spec.Name {
				continue
			}
			if cur, exists := out[e.RelID]; !exists || e.Version > cur {
				out[e.RelID] = e.Version
			}
		}
		return out
	}
	if ent.Spec.GraphNode == "" {
		return nil
	}
	out := map[string]int64{}
	for _, n := range g.Nodes {
		if n.PrimaryLabel == ent.Spec.GraphNode && n.Version > 0 {
			out[n.ID] = n.Version
		}
	}
	return out
}

// FKEdgeKey encodes an FK edge identity using length-prefixed segments so
// colons or special characters in IDs can never collide.
func FKEdgeKey(fromLabel, fromID, rel, toLabel, toID string) string {
	return fmt.Sprintf("fk:%d:%s:%d:%s:%d:%s:%d:%s:%d:%s",
		len(fromLabel), fromLabel,
		len(fromID), fromID,
		len(rel), rel,
		len(toLabel), toLabel,
		len(toID), toID)
}

// RelEdgeKey encodes a reified edge identity using length-prefixed segments so
// colons or special characters in entity names or IDs can never collide.
func RelEdgeKey(entity, id string) string {
	return fmt.Sprintf("rel:%d:%s:%d:%s", len(entity), entity, len(id), id)
}

// NodeTombstoneKey encodes a node tombstone identity using length-prefixed
// segments so colons or special characters in labels or IDs can never collide.
func NodeTombstoneKey(label, id string) string {
	return fmt.Sprintf("node:%d:%s:%d:%s", len(label), label, len(id), id)
}

// RelTombstoneKey encodes a reified edge tombstone identity using
// length-prefixed segments so colons or special characters in entity names or
// IDs can never collide.
func RelTombstoneKey(entity, id string) string {
	return fmt.Sprintf("rel:%d:%s:%d:%s", len(entity), entity, len(id), id)
}
