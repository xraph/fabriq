package agent

import (
	"context"
	"hash/fnv"
	"sort"
	"strings"

	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
)

const (
	defaultGraphClusterBits     = 12
	defaultGraphMaxComponentLen = 32
)

// GraphClusterOption configures a GraphClusterer.
type GraphClusterOption func(*GraphClusterer)

// WithClusterBits sets the prefix bit width used for deterministic cluster IDs.
func WithClusterBits(bits int) GraphClusterOption {
	return func(gc *GraphClusterer) {
		if bits > 0 && bits <= 64 {
			gc.bits = bits
		}
	}
}

// WithMaxComponentSize caps connected-component size before splitting oversized
// hubs by SimHash prefix.
func WithMaxComponentSize(maxSize int) GraphClusterOption {
	return func(gc *GraphClusterer) {
		if maxSize > 1 {
			gc.maxComponent = maxSize
		}
	}
}

// GraphClusterer groups L0 digest nodes using engine-neutral openCypher edge
// traversals via query.GraphQuerier (works identically over FalkorDB, Postgres
// pggraph, or FakeGraph). Nodes that are graph-connected form causal clusters
// even when their text embeddings are orthogonal; unlinked nodes and any
// unconfigured/unavailable graph backend fall back seamlessly to fallback.
type GraphClusterer struct {
	fab          query.Fabric
	reg          *registry.Registry
	fallback     Clusterer
	revEdges     map[string][]reverseEdge
	bits         int
	maxComponent int
}

// NewGraphClusterer creates a FalkorDB-optional topology-aware Clusterer.
// When fallback is nil, NewSimHashClusterer(12, 1) is used.
func NewGraphClusterer(fab query.Fabric, reg *registry.Registry, fallback Clusterer, opts ...GraphClusterOption) *GraphClusterer {
	if fallback == nil {
		fallback = NewSimHashClusterer(defaultGraphClusterBits, 1)
	}
	gc := &GraphClusterer{
		fab:          fab,
		reg:          reg,
		fallback:     fallback,
		revEdges:     reverseEdgeIndex(reg),
		bits:         defaultGraphClusterBits,
		maxComponent: defaultGraphMaxComponentLen,
	}
	for _, opt := range opts {
		opt(gc)
	}
	return gc
}

// NeedsVectors returns false: graph clustering uses topology and SemHash fallback only.
func (*GraphClusterer) NeedsVectors() bool { return false }

// Cluster groups inputs by connected graph components (via openCypher
// expansionCypher) and delegates singletons or graph-unavailable runs to fallback.
func (gc *GraphClusterer) Cluster(ctx context.Context, inputs []ClusterInput, noiseFloor int) ([]Cluster, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	if gc.fab == nil || gc.reg == nil {
		return gc.fallback.Cluster(ctx, inputs, noiseFloor)
	}

	present := make(map[string]ClusterInput, len(inputs))
	uf := newUnionFind()
	for _, in := range inputs {
		present[in.ID] = in
		uf.add(in.ID)
	}

	graphWorked := false
	graphFailed := false

	for _, in := range inputs {
		entity, srcID, ok := parseL0ID(in.ID)
		if !ok {
			continue
		}
		ent, exists := gc.reg.Get(entity)
		if !exists || ent.Spec.GraphNode == "" {
			continue
		}
		// Forward declared edges.
		for _, edge := range ent.Spec.Edges {
			target, tok := gc.reg.Get(edge.Target)
			if !tok || target.Spec.GraphNode == "" {
				continue
			}
			cypher := expansionCypher(ent.Spec.GraphNode, edge.Rel, target.Spec.GraphNode, 1, false)
			var ids []string
			if err := gc.fab.Graph().Query(ctx, cypher, map[string]any{"id": srcID}, &ids); err != nil {
				graphFailed = true
				break
			}
			graphWorked = true
			for _, nid := range ids {
				targetL0 := L0ID(edge.Target, nid)
				if _, member := present[targetL0]; member {
					uf.union(in.ID, targetL0)
				}
			}
		}
		if graphFailed {
			break
		}
		// Reverse declared edges.
		for _, re := range gc.revEdges[entity] {
			src, sok := gc.reg.Get(re.Source)
			if !sok || src.Spec.GraphNode == "" {
				continue
			}
			cypher := expansionCypher(ent.Spec.GraphNode, re.Rel, src.Spec.GraphNode, 1, true)
			var ids []string
			if err := gc.fab.Graph().Query(ctx, cypher, map[string]any{"id": srcID}, &ids); err != nil {
				graphFailed = true
				break
			}
			graphWorked = true
			for _, nid := range ids {
				srcL0 := L0ID(re.Source, nid)
				if _, member := present[srcL0]; member {
					uf.union(in.ID, srcL0)
				}
			}
		}
		if graphFailed {
			break
		}
	}

	if graphFailed && !graphWorked {
		return gc.fallback.Cluster(ctx, inputs, noiseFloor)
	}

	components := uf.groups()
	var clusters []Cluster
	var singletons []ClusterInput

	for _, members := range components {
		if !NoiseFloorMet(len(members), noiseFloor) {
			for _, mid := range members {
				singletons = append(singletons, present[mid])
			}
			continue
		}
		if len(members) > gc.maxComponent {
			clusters = append(clusters, gc.splitOversized(members, present, noiseFloor)...)
			continue
		}
		sort.Strings(members)
		clusters = append(clusters, Cluster{
			ID:      gc.componentClusterID(members[0]),
			Members: members,
		})
	}

	if len(singletons) > 0 && gc.fallback != nil {
		fb, ferr := gc.fallback.Cluster(ctx, singletons, noiseFloor)
		if ferr != nil {
			return nil, ferr
		}
		clusters = append(clusters, fb...)
	}

	sort.Slice(clusters, func(i, j int) bool { return clusters[i].ID < clusters[j].ID })
	return clusters, nil
}

func (gc *GraphClusterer) splitOversized(members []string, present map[string]ClusterInput, noiseFloor int) []Cluster {
	buckets := make(map[uint64][]string)
	for _, mid := range members {
		prefix := ClusterPrefix(present[mid].SemHash, gc.bits)
		buckets[prefix] = append(buckets[prefix], mid)
	}
	var out []Cluster
	for prefix, group := range buckets {
		if !NoiseFloorMet(len(group), noiseFloor) {
			continue
		}
		sort.Strings(group)
		out = append(out, Cluster{
			ID:      gc.componentClusterID(group[0] + ":" + FormatSemHash(prefix)),
			Members: group,
		})
	}
	return out
}

func (gc *GraphClusterer) componentClusterID(anchor string) string {
	h := fnv.New64a()
	_, _ = h.Write([]byte(anchor))
	return ClusterID(ClusterPrefix(h.Sum64(), gc.bits), gc.bits)
}

func parseL0ID(id string) (entity, sourceID string, ok bool) {
	const prefix = "digest:0:"
	if !strings.HasPrefix(id, prefix) {
		return "", "", false
	}
	rest := id[len(prefix):]
	i := strings.Index(rest, ":")
	if i <= 0 || i+1 >= len(rest) {
		return "", "", false
	}
	return rest[:i], rest[i+1:], true
}

type unionFind struct {
	parent map[string]string
}

func newUnionFind() *unionFind { return &unionFind{parent: make(map[string]string)} }

func (u *unionFind) add(x string) {
	if _, ok := u.parent[x]; !ok {
		u.parent[x] = x
	}
}

func (u *unionFind) find(x string) string {
	root := x
	for u.parent[root] != root {
		root = u.parent[root]
	}
	for u.parent[x] != root {
		next := u.parent[x]
		u.parent[x] = root
		x = next
	}
	return root
}

func (u *unionFind) union(a, b string) {
	ra, rb := u.find(a), u.find(b)
	if ra == rb {
		return
	}
	if ra < rb {
		u.parent[rb] = ra
	} else {
		u.parent[ra] = rb
	}
}

func (u *unionFind) groups() [][]string {
	byRoot := make(map[string][]string)
	for x := range u.parent {
		r := u.find(x)
		byRoot[r] = append(byRoot[r], x)
	}
	out := make([][]string, 0, len(byRoot))
	for _, members := range byRoot {
		sort.Strings(members)
		out = append(out, members)
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}

var _ Clusterer = (*GraphClusterer)(nil)
