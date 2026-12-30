package adminapi

import (
	"encoding/json"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/xraph/forge"

	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// defaultNeighborLimit caps 1-hop neighbour expansion when the caller passes no
// limit.
const defaultNeighborLimit = 50

// maxGraphNodes caps how many nodes a traverse subgraph returns so a deep or
// fan-out traversal cannot return an unbounded payload to the SPA.
const maxGraphNodes = 200

// maxTraverseDepth caps the variable-length traversal depth. openCypher
// variable-length patterns are expensive, so the admin playground hard-limits
// the hop count regardless of what the caller requests.
const maxTraverseDepth = 3

var graphIdentPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

func validGraphIdent(s string) bool { return graphIdentPattern.MatchString(s) }

// graphNode is one node in a graph subgraph response. Type is the node's
// registered entity name (or primary label when unregistered), Label is a
// human-readable display string, and Props carries scalar node properties.
type graphNode struct {
	ID    string         `json:"id"`
	Type  string         `json:"type,omitempty"`
	Label string         `json:"label,omitempty"`
	Props map[string]any `json:"props,omitempty"`
}

// graphEdge is one relationship in a graph subgraph response.
type graphEdge struct {
	From  string         `json:"from"`
	To    string         `json:"to"`
	Rel   string         `json:"rel"`
	Props map[string]any `json:"props,omitempty"`
}

// graphSubgraphResponse is the shared {nodes, edges} payload for the neighbors
// and traverse endpoints. Nodes and edges are deduped by identity.
type graphSubgraphResponse struct {
	Nodes []graphNode `json:"nodes"`
	Edges []graphEdge `json:"edges"`
}

// traverseRequest is the body for POST {BasePath}/graph/traverse.
type traverseRequest struct {
	// Type is the node's entity type or primary label (e.g. "product").
	Type string `json:"type"`
	// ID is the id of the root node to traverse from.
	ID string `json:"id"`
	// Depth is the BFS hop count (1-3); values outside the range are clamped.
	Depth int `json:"depth"`
	// Limit caps the number of nodes returned (default/maximum maxGraphNodes).
	Limit int `json:"limit"`
}

// graphQueryRequest is the body for POST {BasePath}/graph/query — the read-only
// Cypher playground.
type graphQueryRequest struct {
	// Cypher is the read-only openCypher query to run.
	Cypher string `json:"cypher"`
	// Params are optional named parameters referenced as $name in the query.
	Params map[string]any `json:"params"`
}

// graphQueryResponse is the generic columns/rows payload for the Cypher
// playground. Rows mirror Columns positionally.
type graphQueryResponse struct {
	Columns []string `json:"columns"`
	Rows    [][]any  `json:"rows"`
}

// graphSchemaInfo captures registry-derived label and property metadata used to
// build index-friendly, domain-accurate admin graph queries.
type graphSchemaInfo struct {
	nodeProps     []string
	edgeProps     []string
	labelToEntity map[string]string
	reg           *registry.Registry
}

func buildGraphSchemaInfo(reg *registry.Registry) graphSchemaInfo {
	nodeSet := map[string]struct{}{
		"name": {}, "title": {}, "sku": {}, "status": {},
	}
	edgeSet := map[string]struct{}{
		"status": {}, "confidence": {}, "weight": {},
	}
	labelToEntity := map[string]string{}
	if reg != nil {
		for _, ent := range reg.All() {
			if ent.Spec.GraphNode != "" {
				labelToEntity[ent.Spec.GraphNode] = ent.Spec.Name
				if len(ent.Spec.GraphProps) > 0 {
					for _, p := range ent.Spec.GraphProps {
						if validGraphIdent(p) && p != "id" && p != "tenant_id" && p != "version" {
							nodeSet[p] = struct{}{}
						}
					}
				}
			}
			if ent.Spec.GraphEdge != nil {
				for _, p := range ent.Spec.GraphEdge.PropFields {
					if validGraphIdent(p) && p != "id" && p != "version" && p != "_entity" {
						edgeSet[p] = struct{}{}
					}
				}
			}
		}
	}
	return graphSchemaInfo{
		nodeProps:     sortedKeys(nodeSet),
		edgeProps:     sortedKeys(edgeSet),
		labelToEntity: labelToEntity,
		reg:           reg,
	}
}

func (s graphSchemaInfo) resolveLabel(entityType string) string {
	if s.reg == nil {
		return ""
	}
	if ent, ok := s.reg.Get(entityType); ok && validGraphIdent(ent.Spec.GraphNode) {
		return ent.Spec.GraphNode
	}
	for label := range s.labelToEntity {
		if strings.EqualFold(label, entityType) && validGraphIdent(label) {
			return label
		}
	}
	return ""
}

func (s graphSchemaInfo) entityForLabel(graphLabel, fallback string) string {
	if entName, ok := s.labelToEntity[graphLabel]; ok {
		return entName
	}
	if graphLabel != "" {
		return graphLabel
	}
	return fallback
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func projectProps(variable, aliasPrefix string, keys []string) string {
	if len(keys) == 0 {
		return ""
	}
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = variable + "." + k + " AS " + aliasPrefix + k
	}
	return ", " + strings.Join(parts, ", ")
}

// registerGraphRoutes wires the knowledge-graph exploration routes onto the
// given router. They share the same route options (auth/tenant middleware) as
// the rest of the admin surface so the host controls the security boundary
// uniformly, and every read is tenant-scoped: the graph adapter resolves the
// caller's per-tenant graph from the tenant on the request context.
func (c *adminController) registerGraphRoutes(r forge.Router) error {
	base := c.ext.cfg.BasePath
	routeOpts := c.ext.cfg.RouteOptions

	neighborsOpts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.graph.neighbors"),
		forge.WithSummary("1-hop neighbours of a graph node (requires ?type=&id=)"),
		forge.WithTags("Fabriq", "Admin"),
	}, routeOpts...)
	if err := r.GET(base+"/graph/neighbors", c.handleGraphNeighbors, neighborsOpts...); err != nil {
		return err
	}

	traverseOpts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.graph.traverse"),
		forge.WithSummary("BFS subgraph from a node to a bounded depth (body: {type, id, depth, limit})"),
		forge.WithTags("Fabriq", "Admin"),
	}, routeOpts...)
	if err := r.POST(base+"/graph/traverse", c.handleGraphTraverse, traverseOpts...); err != nil {
		return err
	}

	queryOpts := append([]forge.RouteOption{
		forge.WithName("fabriq.admin.graph.query"),
		forge.WithSummary("Read-only openCypher playground (body: {cypher, params})"),
		forge.WithTags("Fabriq", "Admin"),
	}, routeOpts...)
	return r.POST(base+"/graph/query", c.handleGraphQuery, queryOpts...)
}

// handleGraphNeighbors serves GET {BasePath}/graph/neighbors.
func (c *adminController) handleGraphNeighbors(ctx forge.Context) error {
	fab, err := c.ext.resolveFabric()
	if err != nil {
		return forge.InternalError(err)
	}

	entityType := ctx.Query("type")
	if entityType == "" {
		return forge.BadRequest("query param 'type' is required")
	}
	id := ctx.Query("id")
	if id == "" {
		return forge.BadRequest("query param 'id' is required")
	}

	limit := defaultNeighborLimit
	if lStr := ctx.Query("limit"); lStr != "" {
		l, parseErr := strconv.Atoi(lStr)
		if parseErr != nil || l < 1 {
			return forge.BadRequest("query param 'limit' must be a positive integer")
		}
		if l > maxGraphNodes {
			l = maxGraphNodes
		}
		limit = l
	}

	reqCtx := ctx.Request().Context()
	if _, scoped := tenant.ScopeFromContext(reqCtx); rawCypherBlockedForScope(scoped) {
		return forge.Forbidden("raw Cypher playground is not permitted for scoped callers")
	}
	g := fab.Graph()
	if !graphConfigured(reqCtx, g) {
		return c.graphNotConfigured(ctx)
	}

	reg, _ := c.ext.resolveRegistry()
	info := buildGraphSchemaInfo(reg)
	resolvedLabel := info.resolveLabel(entityType)
	nodeMatch := "(n {id: $id})"
	if resolvedLabel != "" {
		nodeMatch = "(n:" + resolvedLabel + " {id: $id})"
	}

	_, scoped := tenant.ScopeFromContext(reqCtx)
	sub := newSubgraph()

	// Hydrate the source node's scalar props.
	var srcPreds []string
	if resolvedLabel == "" {
		srcPreds = append(srcPreds, "NOT ('_FabriqTombstone' IN labels(n))")
	}
	if scoped {
		srcPreds = append(srcPreds, "(n.scope_id IS NULL OR n.scope_id = $scope)")
	}
	srcWhere := joinWhere(srcPreds)
	var srcRows []map[string]any
	srcCypher := "MATCH " + nodeMatch + srcWhere + " RETURN n.id AS id, labels(n) AS labels" +
		projectProps("n", "", info.nodeProps) + " LIMIT 1"
	if qErr := g.Query(reqCtx, srcCypher, map[string]any{"id": id}, &srcRows); qErr != nil {
		return renderError(ctx, qErr)
	}
	for _, row := range srcRows {
		props := scalarProps(row, info.nodeProps...)
		lbl := firstLabel(row["labels"])
		sub.mergeNodeRow(row["id"], info.entityForLabel(lbl, entityType), displayLabel(props, lbl, entityType), hasNameOrTitle(props), props)
	}

	// Expand 1-hop neighbours and the connecting edges (including edge properties).
	var nbrPreds []string
	if resolvedLabel == "" {
		nbrPreds = append(nbrPreds, "NOT ('_FabriqTombstone' IN labels(n))")
	}
	nbrPreds = append(nbrPreds, "NOT ('_FabriqTombstone' IN labels(m))")
	if scoped {
		nbrPreds = append(nbrPreds,
			"(n.scope_id IS NULL OR n.scope_id = $scope)",
			"(m.scope_id IS NULL OR m.scope_id = $scope)",
			"(r.scope_id IS NULL OR r.scope_id = $scope)")
	}
	nbrWhere := joinWhere(nbrPreds)
	var rows []map[string]any
	cypher := "MATCH " + nodeMatch + "-[r]-(m)" + nbrWhere + " RETURN m.id AS nbr_id, labels(m) AS nbr_labels" +
		projectProps("m", "nbr_", info.nodeProps) +
		", r.id AS rel_id, type(r) AS rel, startNode(r).id AS from_id, endNode(r).id AS to_id" +
		projectProps("r", "rel_", info.edgeProps) +
		" LIMIT $limit"
	params := map[string]any{"id": id, "limit": limit}
	if qErr := g.Query(reqCtx, cypher, params, &rows); qErr != nil {
		return renderError(ctx, qErr)
	}

	for _, row := range rows {
		nbrID := asGraphString(row["nbr_id"])
		if nbrID != "" {
			props := scalarPropsPrefixed(row, "nbr_", info.nodeProps...)
			lbl := firstLabel(row["nbr_labels"])
			sub.mergeNodeRow(row["nbr_id"], info.entityForLabel(lbl, ""), displayLabel(props, lbl, ""), hasNameOrTitle(props), props)
		}
		edgeProps := scalarPropsPrefixed(row, "rel_", info.edgeProps...)
		sub.addEdgeWithID(asGraphString(row["from_id"]), asGraphString(row["to_id"]), asGraphString(row["rel"]), asGraphString(row["rel_id"]), edgeProps)
	}

	return ctx.JSON(http.StatusOK, sub.response())
}

// handleGraphTraverse serves POST {BasePath}/graph/traverse.
func (c *adminController) handleGraphTraverse(ctx forge.Context) error {
	fab, err := c.ext.resolveFabric()
	if err != nil {
		return forge.InternalError(err)
	}

	var req traverseRequest
	if decErr := json.NewDecoder(ctx.Request().Body).Decode(&req); decErr != nil {
		return forge.BadRequest("invalid request body: " + decErr.Error())
	}
	if req.Type == "" {
		return forge.BadRequest("field 'type' is required")
	}
	if req.ID == "" {
		return forge.BadRequest("field 'id' is required")
	}

	depth := req.Depth
	if depth < 1 {
		depth = 1
	}
	if depth > maxTraverseDepth {
		depth = maxTraverseDepth
	}

	nodeLimit := maxGraphNodes
	if req.Limit > 0 && req.Limit < maxGraphNodes {
		nodeLimit = req.Limit
	}

	reqCtx := ctx.Request().Context()
	if _, scoped := tenant.ScopeFromContext(reqCtx); rawCypherBlockedForScope(scoped) {
		return forge.Forbidden("raw Cypher playground is not permitted for scoped callers")
	}
	g := fab.Graph()
	if !graphConfigured(reqCtx, g) {
		return c.graphNotConfigured(ctx)
	}

	reg, _ := c.ext.resolveRegistry()
	info := buildGraphSchemaInfo(reg)
	nodeMatch := "(n {id: $id})"
	if label := info.resolveLabel(req.Type); label != "" {
		nodeMatch = "(n:" + label + " {id: $id})"
	}

	_, scoped := tenant.ScopeFromContext(reqCtx)
	sub := newSubgraph()

	// Depth bound is server-clamped to [1, maxTraverseDepth].
	// Keep ALL(x IN nodes(p) ...) exclusively for scoped queries (blocked
	// above); filter tombstones on startNode(r)/endNode(r) after UNWIND so
	// the query stays inside internal/cypher's supported subset as well.
	travWhere := ""
	if scoped {
		travWhere = " WHERE ALL(x IN nodes(p) WHERE NOT ('_FabriqTombstone' IN labels(x)))" +
			" AND ALL(x IN nodes(p) WHERE x.scope_id IS NULL OR x.scope_id = $scope)" +
			" AND ALL(rel IN relationships(p) WHERE rel.scope_id IS NULL OR rel.scope_id = $scope)"
	}
	cypher := "MATCH p = " + nodeMatch + "-[*1.." + strconv.Itoa(depth) + "]-(m)" + travWhere +
		" WITH relationships(p) AS rels UNWIND rels AS r" +
		" WITH r WHERE NOT ('_FabriqTombstone' IN labels(startNode(r))) AND NOT ('_FabriqTombstone' IN labels(endNode(r)))" +
		" RETURN DISTINCT startNode(r).id AS from_id, labels(startNode(r)) AS from_labels" +
		projectProps("startNode(r)", "from_", info.nodeProps) +
		", endNode(r).id AS to_id, labels(endNode(r)) AS to_labels" +
		projectProps("endNode(r)", "to_", info.nodeProps) +
		", r.id AS rel_id, type(r) AS rel" +
		projectProps("r", "rel_", info.edgeProps) +
		" LIMIT $limit"
	params := map[string]any{"id": req.ID, "limit": nodeLimit * maxTraverseDepth}

	var rows []map[string]any
	if qErr := g.Query(reqCtx, cypher, params, &rows); qErr != nil {
		return renderError(ctx, qErr)
	}

	for _, row := range rows {
		fromID := asGraphString(row["from_id"])
		fromLbl := firstLabel(row["from_labels"])
		fromType := info.entityForLabel(fromLbl, "")
		toID := asGraphString(row["to_id"])
		toLbl := firstLabel(row["to_labels"])
		toType := info.entityForLabel(toLbl, "")
		fromOK := fromID != "" && (sub.hasNodeFor(fromType, fromID) || len(sub.nodes) < nodeLimit)
		if fromOK {
			props := scalarPropsPrefixed(row, "from_", info.nodeProps...)
			sub.mergeNodeRow(row["from_id"], fromType, displayLabel(props, fromLbl, ""), hasNameOrTitle(props), props)
		}
		toOK := toID != "" && (sub.hasNodeFor(toType, toID) || len(sub.nodes) < nodeLimit)
		if toOK {
			props := scalarPropsPrefixed(row, "to_", info.nodeProps...)
			sub.mergeNodeRow(row["to_id"], toType, displayLabel(props, toLbl, ""), hasNameOrTitle(props), props)
		}
		if fromOK && toOK {
			edgeProps := scalarPropsPrefixed(row, "rel_", info.edgeProps...)
			sub.addEdgeWithID(fromID, toID, asGraphString(row["rel"]), asGraphString(row["rel_id"]), edgeProps)
		}
	}

	return ctx.JSON(http.StatusOK, sub.response())
}

// handleGraphQuery serves POST {BasePath}/graph/query — the read-only Cypher
// playground.
func (c *adminController) handleGraphQuery(ctx forge.Context) error {
	fab, err := c.ext.resolveFabric()
	if err != nil {
		return forge.InternalError(err)
	}

	var req graphQueryRequest
	if decErr := json.NewDecoder(ctx.Request().Body).Decode(&req); decErr != nil {
		return forge.BadRequest("invalid request body: " + decErr.Error())
	}
	cypher := strings.TrimSpace(req.Cypher)
	if cypher == "" {
		return forge.BadRequest("field 'cypher' is required")
	}
	if verr := query.ValidateReadOnlyCypher(cypher); verr != nil {
		return forge.BadRequest(verr.Error())
	}

	reqCtx := ctx.Request().Context()
	if _, scoped := tenant.ScopeFromContext(reqCtx); rawCypherBlockedForScope(scoped) {
		return forge.Forbidden("raw Cypher playground is not permitted for scoped callers")
	}
	g := fab.Graph()
	if !graphConfigured(reqCtx, g) {
		return c.graphNotConfigured(ctx)
	}

	var rows []map[string]any
	if qErr := g.Query(reqCtx, cypher, req.Params, &rows); qErr != nil {
		return renderError(ctx, qErr)
	}

	columns := columnOrder(rows)
	out := make([][]any, 0, len(rows))
	for _, row := range rows {
		cells := make([]any, len(columns))
		for i, col := range columns {
			cells[i] = row[col]
		}
		out = append(out, cells)
	}

	return ctx.JSON(http.StatusOK, graphQueryResponse{Columns: columns, Rows: out})
}

func (c *adminController) graphNotConfigured(ctx forge.Context) error {
	return ctx.JSON(http.StatusNotImplemented, map[string]string{"error": "graph not configured"})
}

// containsMutatingClause delegates to the shared query.ValidateReadOnlyCypher
// guard so the admin playground and agent tool enforce identical rules.
func containsMutatingClause(cypher string) bool {
	return query.ValidateReadOnlyCypher(cypher) != nil
}

func columnOrder(rows []map[string]any) []string {
	seen := map[string]struct{}{}
	for _, row := range rows {
		for k := range row {
			seen[k] = struct{}{}
		}
	}
	cols := make([]string, 0, len(seen))
	for k := range seen {
		cols = append(cols, k)
	}
	sort.Strings(cols)
	return cols
}

func displayLabel(props map[string]any, graphLabel, fallback string) string {
	for _, k := range []string{"name", "title"} {
		if s, ok := props[k].(string); ok && s != "" {
			return s
		}
	}
	if graphLabel != "" {
		return graphLabel
	}
	return fallback
}

func rawCypherBlockedForScope(scoped bool) bool { return scoped }

func hasNameOrTitle(props map[string]any) bool {
	for _, k := range []string{"name", "title"} {
		if s, ok := props[k].(string); ok && s != "" {
			return true
		}
	}
	return false
}

func joinWhere(preds []string) string {
	if len(preds) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(preds, " AND ")
}

// --- subgraph accumulator ----------------------------------------------------

type graphNodeKey struct {
	typ string
	id  string
}

type subgraph struct {
	nodes           []graphNode
	nodeIndex       map[graphNodeKey]int // (type, node id) -> index in nodes
	hasDisplayLabel map[graphNodeKey]bool
	edges           []graphEdge
	edgeSeen        map[string]struct{}
}

func newSubgraph() *subgraph {
	return &subgraph{
		nodeIndex:       map[graphNodeKey]int{},
		hasDisplayLabel: map[graphNodeKey]bool{},
		edgeSeen:        map[string]struct{}{},
	}
}

func (s *subgraph) hasNodeFor(typ, id string) bool {
	if _, ok := s.nodeIndex[graphNodeKey{typ: typ, id: id}]; ok {
		return true
	}
	if typ != "" {
		_, ok := s.nodeIndex[graphNodeKey{typ: "", id: id}]
		return ok
	}
	return false
}

func (s *subgraph) addNode(id, typ, label string, props map[string]any) {
	s.addNodeWithDisplay(id, typ, label, hasNameOrTitle(props), props)
}

func (s *subgraph) addNodeWithDisplay(id, typ, label string, display bool, props map[string]any) {
	if id == "" {
		return
	}
	if label == "" {
		label = typ
	}
	key := graphNodeKey{typ: typ, id: id}
	idx, ok := s.nodeIndex[key]
	if !ok && typ != "" {
		untyped := graphNodeKey{typ: "", id: id}
		if uidx, uok := s.nodeIndex[untyped]; uok {
			delete(s.nodeIndex, untyped)
			s.nodeIndex[key] = uidx
			if s.hasDisplayLabel[untyped] {
				s.hasDisplayLabel[key] = true
				delete(s.hasDisplayLabel, untyped)
			}
			idx, ok = uidx, true
		}
	}
	if ok {
		if typ != "" && s.nodes[idx].Type == "" {
			s.nodes[idx].Type = typ
		}
		if label != "" && (display || !s.hasDisplayLabel[key]) {
			if display || s.nodes[idx].Label == "" || s.nodes[idx].Label == s.nodes[idx].Type {
				s.nodes[idx].Label = label
				if display {
					s.hasDisplayLabel[key] = true
				}
			}
		}
		if len(props) > 0 {
			s.mergeProps(idx, props)
		}
		return
	}
	s.nodeIndex[key] = len(s.nodes)
	if display {
		s.hasDisplayLabel[key] = true
	}
	s.nodes = append(s.nodes, graphNode{ID: id, Type: typ, Label: label, Props: props})
}

func (s *subgraph) mergeNodeRow(rawID any, typ, label string, display bool, props map[string]any) {
	id := asGraphString(rawID)
	if id == "" {
		return
	}
	s.addNodeWithDisplay(id, typ, label, display, props)
}

func (s *subgraph) mergeProps(idx int, props map[string]any) {
	if s.nodes[idx].Props == nil {
		s.nodes[idx].Props = map[string]any{}
	}
	for k, v := range props {
		if v == nil {
			continue
		}
		s.nodes[idx].Props[k] = v
	}
}

func (s *subgraph) addEdgeWithID(from, to, rel, relID string, props map[string]any) {
	if from == "" || to == "" || rel == "" {
		return
	}
	key := from + "\x00" + rel + "\x00" + to
	if relID != "" {
		key += "\x00id:" + relID
	}
	if _, ok := s.edgeSeen[key]; ok {
		return
	}
	s.edgeSeen[key] = struct{}{}
	var outProps map[string]any
	if len(props) > 0 || relID != "" {
		outProps = make(map[string]any, len(props)+1)
		for k, v := range props {
			outProps[k] = v
		}
		if relID != "" {
			outProps["id"] = relID
		}
	}
	s.edges = append(s.edges, graphEdge{From: from, To: to, Rel: rel, Props: outProps})
}

func (s *subgraph) response() graphSubgraphResponse {
	if s.nodes == nil {
		s.nodes = []graphNode{}
	}
	if s.edges == nil {
		s.edges = []graphEdge{}
	}
	return graphSubgraphResponse{Nodes: s.nodes, Edges: s.edges}
}

// --- row scalar helpers ------------------------------------------------------

func asGraphString(v any) string {
	switch val := v.(type) {
	case nil:
		return ""
	case string:
		return val
	case []byte:
		return string(val)
	default:
		return strconv.FormatInt(toInt64Graph(val), 10)
	}
}

func toInt64Graph(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	default:
		return 0
	}
}

func firstLabel(v any) string {
	switch labels := v.(type) {
	case []any:
		for _, item := range labels {
			if s := asGraphString(item); s != "" && s != "_FabriqTombstone" {
				return s
			}
		}
	case []string:
		for _, s := range labels {
			if s != "" && s != "_FabriqTombstone" {
				return s
			}
		}
	case string:
		s := strings.TrimSpace(labels)
		s = strings.TrimPrefix(s, "[")
		s = strings.TrimSuffix(s, "]")
		for _, part := range strings.Fields(s) {
			if part != "_FabriqTombstone" {
				return part
			}
		}
	}
	return ""
}

func scalarProps(row map[string]any, keys ...string) map[string]any {
	props := map[string]any{}
	for _, k := range keys {
		if v, ok := row[k]; ok && v != nil {
			props[k] = v
		}
	}
	if len(props) == 0 {
		return nil
	}
	return props
}

func scalarPropsPrefixed(row map[string]any, prefix string, keys ...string) map[string]any {
	props := map[string]any{}
	for _, k := range keys {
		if v, ok := row[prefix+k]; ok && v != nil {
			props[k] = v
		}
	}
	if len(props) == 0 {
		return nil
	}
	return props
}
