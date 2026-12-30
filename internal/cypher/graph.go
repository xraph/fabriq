// Package cypher evaluates read-only queries in Fabriq's openCypher common
// subset over an in-memory property graph snapshot. It is shared by the
// embedded memory adapter (adapters/memgraph) and the Postgres-backed graph
// adapter (adapters/pggraph).
package cypher

// Node is one labeled property-graph node.
type Node struct {
	ID           string
	PrimaryLabel string
	ExtraLabels  []string
	Version      int64
	Props        map[string]any
}

// HasLabel reports whether n carries label (primary or extra).
func (n *Node) HasLabel(label string) bool {
	if label == "" || n.PrimaryLabel == label {
		return true
	}
	for _, l := range n.ExtraLabels {
		if l == label {
			return true
		}
	}
	return false
}

// AllLabels returns n's primary label followed by its extra labels.
func (n *Node) AllLabels() []string {
	out := make([]string, 0, 1+len(n.ExtraLabels))
	out = append(out, n.PrimaryLabel)
	out = append(out, n.ExtraLabels...)
	return out
}

// Prop looks up a property value on n (synthesizing id and version when absent
// from Props).
func (n *Node) Prop(key string) any {
	switch key {
	case "id":
		if n.Props != nil {
			if v, ok := n.Props["id"]; ok && v != nil {
				return v
			}
		}
		return n.ID
	case "version":
		if n.Props != nil {
			if v, ok := n.Props["version"]; ok && v != nil {
				return v
			}
		}
		return n.Version
	default:
		if n.Props == nil {
			return nil
		}
		return n.Props[key]
	}
}

// Edge is one directed property-graph relationship.
type Edge struct {
	Key       string // unique internal edge identifier for cycle tracking
	RelID     string // optional reified relationship id (r.id)
	Entity    string // optional originating aggregate name (r._entity)
	Type      string
	FromLabel string
	FromID    string
	ToLabel   string
	ToID      string
	Version   int64
	Props     map[string]any
}

// Prop looks up a property value on e (synthesizing id, version, and _entity
// when set).
func (e *Edge) Prop(key string) any {
	switch key {
	case "id":
		if e.RelID != "" {
			return e.RelID
		}
		return nil
	case "version":
		return e.Version
	case "_entity":
		if e.Entity != "" {
			return e.Entity
		}
		return nil
	default:
		if e.Props == nil {
			return nil
		}
		return e.Props[key]
	}
}

// Path binds a matched sequence of nodes and relationships for p = (...).
type Path struct {
	Nodes []*Node
	Edges []*Edge
}

// Graph is an engine-neutral snapshot of one tenant/target graph.
type Graph struct {
	Nodes      []*Node
	Edges      []*Edge
	Tombstones map[string]int64
}

// NewGraph allocates an empty Graph.
func NewGraph() *Graph {
	return &Graph{Tombstones: map[string]int64{}}
}

// Clone returns a deep copy of g safe for mutation or concurrent reads.
func (g *Graph) Clone() *Graph {
	cp := &Graph{
		Nodes: make([]*Node, len(g.Nodes)),
		Edges: make([]*Edge, len(g.Edges)),
	}
	if len(g.Tombstones) > 0 {
		cp.Tombstones = make(map[string]int64, len(g.Tombstones))
		for k, v := range g.Tombstones {
			cp.Tombstones[k] = v
		}
	}
	for i, n := range g.Nodes {
		nc := &Node{
			ID:           n.ID,
			PrimaryLabel: n.PrimaryLabel,
			ExtraLabels:  append([]string(nil), n.ExtraLabels...),
			Version:      n.Version,
			Props:        cloneMap(n.Props),
		}
		cp.Nodes[i] = nc
	}
	for i, e := range g.Edges {
		ec := &Edge{
			Key:       e.Key,
			RelID:     e.RelID,
			Entity:    e.Entity,
			Type:      e.Type,
			FromLabel: e.FromLabel,
			FromID:    e.FromID,
			ToLabel:   e.ToLabel,
			ToID:      e.ToID,
			Version:   e.Version,
			Props:     cloneMap(e.Props),
		}
		cp.Edges[i] = ec
	}
	return cp
}

func cloneMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = cloneValue(v)
	}
	return out
}

func cloneValue(v any) any {
	switch val := v.(type) {
	case []string:
		if val == nil {
			return nil
		}
		return append([]string(nil), val...)
	case []int:
		if val == nil {
			return nil
		}
		return append([]int(nil), val...)
	case []int64:
		if val == nil {
			return nil
		}
		return append([]int64(nil), val...)
	case []float64:
		if val == nil {
			return nil
		}
		return append([]float64(nil), val...)
	case []bool:
		if val == nil {
			return nil
		}
		return append([]bool(nil), val...)
	case []any:
		if val == nil {
			return nil
		}
		cp := make([]any, len(val))
		for i, item := range val {
			cp[i] = cloneValue(item)
		}
		return cp
	case map[string]any:
		return cloneMap(val)
	default:
		return v
	}
}

type nodeKey struct {
	label, id string
}

type graphIndex struct {
	byKey map[nodeKey]*Node
	out   map[nodeKey][]*Edge
	in    map[nodeKey][]*Edge
}

func buildIndex(g *Graph) *graphIndex {
	idx := &graphIndex{
		byKey: make(map[nodeKey]*Node, len(g.Nodes)),
		out:   make(map[nodeKey][]*Edge, len(g.Nodes)),
		in:    make(map[nodeKey][]*Edge, len(g.Nodes)),
	}
	for _, n := range g.Nodes {
		idx.byKey[nodeKey{n.PrimaryLabel, n.ID}] = n
	}
	for _, e := range g.Edges {
		fk := nodeKey{e.FromLabel, e.FromID}
		tk := nodeKey{e.ToLabel, e.ToID}
		idx.out[fk] = append(idx.out[fk], e)
		idx.in[tk] = append(idx.in[tk], e)
	}
	return idx
}
