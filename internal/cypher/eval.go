package cypher

import (
	"fmt"
	"math"
	"reflect"
	"sort"
	"strings"

	"github.com/xraph/fabriq/core/query"
)

const maxPathExpansions = 100000

type binding map[string]any

func cloneBinding(b binding) binding {
	cp := make(binding, len(b)+4)
	for k, v := range b {
		cp[k] = v
	}
	return cp
}

// Eval validates and evaluates a read-only openCypher query over g, returning
// the output column names and rows.
func Eval(g *Graph, src string, params map[string]any) (cols []string, rows [][]any, err error) {
	if verr := query.ValidateReadOnlyCypher(src); verr != nil {
		return nil, nil, verr
	}
	if g == nil {
		g = NewGraph()
	}
	ast, perr := parseQuery(src)
	if perr != nil {
		return nil, nil, perr
	}
	if len(ast.clauses) == 0 {
		return nil, nil, fmt.Errorf("cypher: empty query")
	}
	ev := &evaluator{
		graph:  g,
		idx:    buildIndex(g),
		params: params,
	}
	outRows := []binding{{}}
	for _, cl := range ast.clauses {
		switch c := cl.(type) {
		case matchClause:
			next, merr := ev.evalMatch(outRows, c)
			if merr != nil {
				return nil, nil, merr
			}
			outRows = next
		case withClause:
			next, werr := ev.evalWith(outRows, c)
			if werr != nil {
				return nil, nil, werr
			}
			outRows = next
		case unwindClause:
			next, uerr := ev.evalUnwind(outRows, c)
			if uerr != nil {
				return nil, nil, uerr
			}
			outRows = next
		case returnClause:
			return ev.evalReturn(outRows, c)
		}
	}
	return nil, nil, nil
}

type evaluator struct {
	graph      *Graph
	idx        *graphIndex
	params     map[string]any
	expansions int
}

func (e *evaluator) bump() error {
	e.expansions++
	if e.expansions > maxPathExpansions {
		return fmt.Errorf("cypher: traversal exceeded max expansion limit (%d)", maxPathExpansions)
	}
	return nil
}

func (e *evaluator) evalMatch(in []binding, mc matchClause) ([]binding, error) {
	out := make([]binding, 0, len(in))
	for _, base := range in {
		cur := []binding{cloneBinding(base)}
		for _, pat := range mc.patterns {
			next, err := e.matchPatternSet(cur, pat)
			if err != nil {
				return nil, err
			}
			cur = next
			if len(cur) == 0 {
				break
			}
		}
		var kept []binding
		for _, b := range cur {
			if mc.where != nil {
				v, err := e.evalExpr(b, mc.where)
				if err != nil {
					return nil, err
				}
				if !truthy(v) {
					continue
				}
			}
			kept = append(kept, b)
		}
		if len(kept) == 0 && mc.optional {
			out = append(out, cloneBinding(base))
		} else {
			out = append(out, kept...)
		}
	}
	return out, nil
}

func (e *evaluator) matchPatternSet(in []binding, pat pattern) ([]binding, error) {
	out := make([]binding, 0, len(in))
	for _, base := range in {
		matched, err := e.matchPattern(base, pat)
		if err != nil {
			return nil, err
		}
		out = append(out, matched...)
	}
	return out, nil
}

func (e *evaluator) matchPattern(base binding, pat pattern) ([]binding, error) {
	starts, err := e.candidateNodes(base, pat.start)
	if err != nil {
		return nil, err
	}
	type partial struct {
		b     binding
		cur   *Node
		path  *Path
		usedE map[string]struct{}
	}
	states := make([]partial, 0, len(starts))
	for _, n := range starts {
		if err := e.bump(); err != nil {
			return nil, err
		}
		nb := cloneBinding(base)
		if pat.start.variable != "" {
			nb[pat.start.variable] = n
		}
		var path *Path
		if pat.pathVar != "" {
			path = &Path{Nodes: []*Node{n}}
		}
		states = append(states, partial{b: nb, cur: n, path: path, usedE: map[string]struct{}{}})
	}

	for _, hop := range pat.hops {
		nextStates := make([]partial, 0, len(states))
		for _, st := range states {
			if hop.rel.varLen {
				var results []partial
				var dfs func(cur *Node, depth int, used map[string]struct{}, edges []*Edge, nodes []*Node) error
				dfs = func(cur *Node, depth int, used map[string]struct{}, edges []*Edge, nodes []*Node) error {
					if depth >= hop.rel.minHops {
						ok, merr := e.nodeMatches(st.b, hop.node, cur)
						if merr != nil {
							return merr
						}
						if ok {
							nb := cloneBinding(st.b)
							if hop.node.variable != "" {
								nb[hop.node.variable] = cur
							}
							if hop.rel.variable != "" {
								ec := append([]*Edge(nil), edges...)
								nb[hop.rel.variable] = ec
							}
							var np *Path
							if st.path != nil {
								np = &Path{
									Nodes: append(append([]*Node(nil), st.path.Nodes...), nodes...),
									Edges: append(append([]*Edge(nil), st.path.Edges...), edges...),
								}
							}
							results = append(results, partial{b: nb, cur: cur, path: np, usedE: cloneSet(used)})
						}
					}
					if depth >= hop.rel.maxHops {
						return nil
					}
					for _, step := range e.adjSteps(cur, hop.rel) {
						if _, seen := used[step.edge.Key]; seen {
							continue
						}
						if err := e.bump(); err != nil {
							return err
						}
						rm, rerr := e.edgePropsMatch(st.b, hop.rel, step.edge)
						if rerr != nil {
							return rerr
						}
						if !rm {
							continue
						}
						used[step.edge.Key] = struct{}{}
						if err := dfs(step.next, depth+1, used, append(edges, step.edge), append(nodes, step.next)); err != nil {
							return err
						}
						delete(used, step.edge.Key)
					}
					return nil
				}
				if err := dfs(st.cur, 0, cloneSet(st.usedE), nil, nil); err != nil {
					return nil, err
				}
				nextStates = append(nextStates, results...)
				continue
			}

			// Single hop
			for _, step := range e.adjSteps(st.cur, hop.rel) {
				if _, seen := st.usedE[step.edge.Key]; seen {
					continue
				}
				if err := e.bump(); err != nil {
					return nil, err
				}
				rm, rerr := e.edgePropsMatch(st.b, hop.rel, step.edge)
				if rerr != nil {
					return nil, rerr
				}
				if !rm {
					continue
				}
				nm, nerr := e.nodeMatches(st.b, hop.node, step.next)
				if nerr != nil {
					return nil, nerr
				}
				if !nm {
					continue
				}
				nb := cloneBinding(st.b)
				if hop.rel.variable != "" {
					nb[hop.rel.variable] = step.edge
				}
				if hop.node.variable != "" {
					nb[hop.node.variable] = step.next
				}
				var np *Path
				if st.path != nil {
					np = &Path{
						Nodes: append(append([]*Node(nil), st.path.Nodes...), step.next),
						Edges: append(append([]*Edge(nil), st.path.Edges...), step.edge),
					}
				}
				nu := cloneSet(st.usedE)
				nu[step.edge.Key] = struct{}{}
				nextStates = append(nextStates, partial{b: nb, cur: step.next, path: np, usedE: nu})
			}
		}
		states = nextStates
		if len(states) == 0 {
			break
		}
	}

	out := make([]binding, len(states))
	for i, st := range states {
		if pat.pathVar != "" {
			st.b[pat.pathVar] = st.path
		}
		out[i] = st.b
	}
	return out, nil
}

type adjStep struct {
	edge *Edge
	next *Node
}

func (e *evaluator) adjSteps(cur *Node, rp relPat) []adjStep {
	ck := nodeKey{cur.PrimaryLabel, cur.ID}
	var out []adjStep
	if rp.dir == dirOut || rp.dir == dirAny {
		for _, ed := range e.idx.out[ck] {
			if !edgeTypeMatch(ed.Type, rp.types) {
				continue
			}
			if dst, ok := e.idx.byKey[nodeKey{ed.ToLabel, ed.ToID}]; ok {
				out = append(out, adjStep{edge: ed, next: dst})
			}
		}
	}
	if rp.dir == dirIn || rp.dir == dirAny {
		for _, ed := range e.idx.in[ck] {
			if rp.dir == dirAny && ed.FromLabel == ed.ToLabel && ed.FromID == ed.ToID {
				continue // self-loop already emitted from out
			}
			if !edgeTypeMatch(ed.Type, rp.types) {
				continue
			}
			if src, ok := e.idx.byKey[nodeKey{ed.FromLabel, ed.FromID}]; ok {
				out = append(out, adjStep{edge: ed, next: src})
			}
		}
	}
	return out
}

func edgeTypeMatch(typ string, want []string) bool {
	if len(want) == 0 {
		return true
	}
	for _, w := range want {
		if typ == w {
			return true
		}
	}
	return false
}

func (e *evaluator) candidateNodes(b binding, np nodePat) ([]*Node, error) {
	if np.variable != "" {
		if existing, bound := b[np.variable]; bound {
			n, ok := existing.(*Node)
			if !ok {
				return nil, nil
			}
			okMatch, err := e.nodeMatches(b, np, n)
			if err != nil || !okMatch {
				return nil, err
			}
			return []*Node{n}, nil
		}
	}
	var out []*Node
	for _, n := range e.graph.Nodes {
		ok, err := e.nodeMatches(b, np, n)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, n)
		}
	}
	return out, nil
}

func (e *evaluator) nodeMatches(b binding, np nodePat, n *Node) (bool, error) {
	if np.variable != "" {
		if bound, exists := b[np.variable]; exists {
			if bn, ok := bound.(*Node); !ok || bn != n {
				return false, nil
			}
		}
	}
	for _, lbl := range np.labels {
		if !n.HasLabel(lbl) {
			return false, nil
		}
	}
	for k, ve := range np.props {
		want, err := e.evalExpr(b, ve)
		if err != nil {
			return false, err
		}
		if !valuesEqual(n.Prop(k), want) {
			return false, nil
		}
	}
	return true, nil
}

func (e *evaluator) edgePropsMatch(b binding, rp relPat, ed *Edge) (bool, error) {
	for k, ve := range rp.props {
		want, err := e.evalExpr(b, ve)
		if err != nil {
			return false, err
		}
		if !valuesEqual(ed.Prop(k), want) {
			return false, nil
		}
	}
	return true, nil
}

func (e *evaluator) evalWith(in []binding, wc withClause) ([]binding, error) {
	if hasAggregate(wc.items) {
		return e.evalWithAgg(in, wc)
	}
	projected := make([]binding, 0, len(in))
	for _, b := range in {
		if err := e.bump(); err != nil {
			return nil, err
		}
		nb := make(binding, len(wc.items))
		for _, it := range wc.items {
			v, err := e.evalExpr(b, it.expr)
			if err != nil {
				return nil, err
			}
			nb[it.alias] = v
		}
		projected = append(projected, nb)
	}
	if wc.distinct {
		projected = dedupeBindings(projected, wc.items)
	}
	var err error
	projected, err = e.applyOrderSkipLimit(projected, wc.orderBy, wc.skip, wc.limit)
	if err != nil {
		return nil, err
	}
	if wc.where != nil {
		var filtered []binding
		for _, b := range projected {
			v, werr := e.evalExpr(b, wc.where)
			if werr != nil {
				return nil, werr
			}
			if truthy(v) {
				filtered = append(filtered, b)
			}
		}
		projected = filtered
	}
	return projected, nil
}

func (e *evaluator) evalWithAgg(in []binding, wc withClause) ([]binding, error) {
	projected, err := e.evalAggItems(in, wc.items)
	if err != nil {
		return nil, err
	}
	if wc.distinct {
		projected = dedupeBindings(projected, wc.items)
	}
	projected, err = e.applyOrderSkipLimit(projected, wc.orderBy, wc.skip, wc.limit)
	if err != nil {
		return nil, err
	}
	if wc.where != nil {
		var filtered []binding
		for _, b := range projected {
			v, werr := e.evalExpr(b, wc.where)
			if werr != nil {
				return nil, werr
			}
			if truthy(v) {
				filtered = append(filtered, b)
			}
		}
		projected = filtered
	}
	return projected, nil
}

func (e *evaluator) evalAggItems(in []binding, items []projItem) ([]binding, error) {
	var keyIndices []int
	for i, it := range items {
		if !containsAggregate(it.expr) {
			keyIndices = append(keyIndices, i)
		}
	}
	if len(keyIndices) == 0 {
		// Pure global aggregation: yields 1 row even over empty input.
		nb := make(binding, len(items))
		for _, it := range items {
			v, err := e.evalAggExpr(in, it.expr)
			if err != nil {
				return nil, err
			}
			nb[it.alias] = v
		}
		return []binding{nb}, nil
	}
	if len(in) == 0 {
		// Grouped aggregation over empty input yields 0 rows in openCypher.
		return nil, nil
	}
	type aggGroup struct {
		keyVals []any
		rows    []binding
	}
	groupMap := map[string]int{}
	var groups []*aggGroup
	for _, r := range in {
		kvals := make([]any, len(keyIndices))
		for j, idx := range keyIndices {
			v, err := e.evalExpr(r, items[idx].expr)
			if err != nil {
				return nil, err
			}
			kvals[j] = v
		}
		k := rowKey(kvals)
		gi, ok := groupMap[k]
		if !ok {
			gi = len(groups)
			groupMap[k] = gi
			groups = append(groups, &aggGroup{keyVals: kvals})
		}
		groups[gi].rows = append(groups[gi].rows, r)
	}
	out := make([]binding, len(groups))
	for i, g := range groups {
		nb := make(binding, len(items))
		keyPos := 0
		for j, it := range items {
			if !containsAggregate(it.expr) {
				nb[it.alias] = g.keyVals[keyPos]
				keyPos++
				_ = j
				continue
			}
			v, err := e.evalAggExpr(g.rows, it.expr)
			if err != nil {
				return nil, err
			}
			nb[it.alias] = v
		}
		out[i] = nb
	}
	return out, nil
}

func (e *evaluator) evalAggExpr(rows []binding, ex expr) (any, error) {
	if !containsAggregate(ex) {
		var b binding
		if len(rows) > 0 {
			b = rows[0]
		}
		return e.evalExpr(b, ex)
	}
	switch x := ex.(type) {
	case funcExpr:
		switch x.name {
		case "COUNT":
			if x.star {
				return int64(len(rows)), nil
			}
			var n int64
			for _, r := range rows {
				if len(x.args) == 0 {
					continue
				}
				v, err := e.evalExpr(r, x.args[0])
				if err != nil {
					return nil, err
				}
				if v != nil {
					n++
				}
			}
			return n, nil
		case "MAX":
			var best any
			for _, r := range rows {
				if len(x.args) == 0 {
					continue
				}
				v, err := e.evalExpr(r, x.args[0])
				if err != nil {
					return nil, err
				}
				if v == nil {
					continue
				}
				if best == nil || compareValues(v, best) > 0 {
					best = v
				}
			}
			return best, nil
		case "COALESCE":
			for _, arg := range x.args {
				v, err := e.evalAggExpr(rows, arg)
				if err != nil {
					return nil, err
				}
				if v != nil {
					return v, nil
				}
			}
			return nil, nil
		default:
			args := make([]any, len(x.args))
			for i, arg := range x.args {
				v, err := e.evalAggExpr(rows, arg)
				if err != nil {
					return nil, err
				}
				args[i] = v
			}
			return e.evalFuncWithValues(x.name, args)
		}
	case isNullExpr:
		tv, err := e.evalAggExpr(rows, x.target)
		if err != nil {
			return nil, err
		}
		if x.negate {
			return tv != nil, nil
		}
		return tv == nil, nil
	case unaryExpr:
		v, err := e.evalAggExpr(rows, x.expr)
		if err != nil {
			return nil, err
		}
		if x.op == "NOT" {
			return !truthy(v), nil
		}
		return nil, fmt.Errorf("cypher: unsupported unary operator %q", x.op)
	case binaryExpr:
		l, err := e.evalAggExpr(rows, x.left)
		if err != nil {
			return nil, err
		}
		if x.op == "AND" && !truthy(l) {
			return false, nil
		}
		if x.op == "OR" && truthy(l) {
			return true, nil
		}
		r, err := e.evalAggExpr(rows, x.right)
		if err != nil {
			return nil, err
		}
		return evalBinaryValues(x.op, l, r)
	case listExpr:
		out := make([]any, len(x.items))
		for i, it := range x.items {
			v, err := e.evalAggExpr(rows, it)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case propExpr:
		tv, err := e.evalAggExpr(rows, x.target)
		if err != nil {
			return nil, err
		}
		return evalPropValue(tv, x.key), nil
	default:
		if len(rows) == 0 {
			return nil, nil
		}
		return e.evalExpr(rows[0], ex)
	}
}

func containsAggregate(ex expr) bool {
	switch x := ex.(type) {
	case funcExpr:
		if x.name == "COUNT" || x.name == "MAX" {
			return true
		}
		for _, a := range x.args {
			if containsAggregate(a) {
				return true
			}
		}
		return false
	case unaryExpr:
		return containsAggregate(x.expr)
	case binaryExpr:
		return containsAggregate(x.left) || containsAggregate(x.right)
	case isNullExpr:
		return containsAggregate(x.target)
	case propExpr:
		return containsAggregate(x.target)
	case listExpr:
		for _, it := range x.items {
			if containsAggregate(it) {
				return true
			}
		}
		return false
	default:
		return false
	}
}

func hasAggregate(items []projItem) bool {
	for _, it := range items {
		if containsAggregate(it.expr) {
			return true
		}
	}
	return false
}

func (e *evaluator) evalUnwind(in []binding, uc unwindClause) ([]binding, error) {
	out := make([]binding, 0, len(in))
	for _, b := range in {
		v, err := e.evalExpr(b, uc.list)
		if err != nil {
			return nil, err
		}
		if v == nil {
			continue
		}
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Slice {
			nb := cloneBinding(b)
			nb[uc.alias] = v
			out = append(out, nb)
			continue
		}
		for i := 0; i < rv.Len(); i++ {
			if err := e.bump(); err != nil {
				return nil, err
			}
			nb := cloneBinding(b)
			nb[uc.alias] = rv.Index(i).Interface()
			out = append(out, nb)
		}
	}
	return out, nil
}

func (e *evaluator) evalReturn(in []binding, rc returnClause) (cols []string, out [][]any, err error) {
	cols = make([]string, len(rc.items))
	for i, it := range rc.items {
		cols[i] = it.alias
	}
	type evalRow struct {
		b      binding
		values []any
		order  []any
	}
	var rows []evalRow
	if hasAggregate(rc.items) {
		grouped, gerr := e.evalAggItems(in, rc.items)
		if gerr != nil {
			return nil, nil, gerr
		}
		rows = make([]evalRow, len(grouped))
		for i, b := range grouped {
			vals := make([]any, len(rc.items))
			for j, it := range rc.items {
				vals[j] = b[it.alias]
			}
			rows[i] = evalRow{b: b, values: vals}
		}
	} else {
		rows = make([]evalRow, len(in))
		for i, b := range in {
			vals := make([]any, len(rc.items))
			for j, it := range rc.items {
				v, verr := e.evalExpr(b, it.expr)
				if verr != nil {
					return nil, nil, verr
				}
				vals[j] = v
			}
			rows[i] = evalRow{b: b, values: vals}
		}
	}
	if rc.distinct {
		seen := map[string]struct{}{}
		deduped := rows[:0]
		for _, r := range rows {
			key := rowKey(r.values)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			deduped = append(deduped, r)
		}
		rows = deduped
	}
	if len(rc.orderBy) > 0 {
		for i := range rows {
			keys := make([]any, len(rc.orderBy))
			for k, oi := range rc.orderBy {
				kv, kerr := e.evalOrderExpr(rows[i].b, rows[i].values, cols, oi.expr)
				if kerr != nil {
					return nil, nil, kerr
				}
				keys[k] = kv
			}
			rows[i].order = keys
		}
		sort.SliceStable(rows, func(i, j int) bool {
			for k, oi := range rc.orderBy {
				cmp := compareValues(rows[i].order[k], rows[j].order[k])
				if cmp != 0 {
					if oi.desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
	}
	if rc.skip != nil {
		n, serr := e.evalNonNegInt(rc.skip, "SKIP")
		if serr != nil {
			return nil, nil, serr
		}
		if n >= int64(len(rows)) {
			rows = nil
		} else {
			rows = rows[int(n):]
		}
	}
	if rc.limit != nil {
		n, lerr := e.evalNonNegInt(rc.limit, "LIMIT")
		if lerr != nil {
			return nil, nil, lerr
		}
		if n < int64(len(rows)) {
			rows = rows[:int(n)]
		}
	}
	out = make([][]any, len(rows))
	for i, r := range rows {
		out[i] = r.values
	}
	return cols, out, nil
}

func (e *evaluator) evalOrderExpr(b binding, vals []any, cols []string, ex expr) (any, error) {
	if ve, ok := ex.(varExpr); ok {
		for i, c := range cols {
			if c == ve.name {
				return vals[i], nil
			}
		}
	}
	return e.evalExpr(b, ex)
}

func (e *evaluator) applyOrderSkipLimit(rows []binding, orderBy []orderItem, skip, limit expr) ([]binding, error) {
	if len(orderBy) > 0 {
		type keyedRow struct {
			b     binding
			order []any
		}
		keyed := make([]keyedRow, len(rows))
		for i, r := range rows {
			keys := make([]any, len(orderBy))
			for k, oi := range orderBy {
				kv, kerr := e.evalExpr(r, oi.expr)
				if kerr != nil {
					return nil, kerr
				}
				keys[k] = kv
			}
			keyed[i] = keyedRow{b: r, order: keys}
		}
		sort.SliceStable(keyed, func(i, j int) bool {
			for k, oi := range orderBy {
				cmp := compareValues(keyed[i].order[k], keyed[j].order[k])
				if cmp != 0 {
					if oi.desc {
						return cmp > 0
					}
					return cmp < 0
				}
			}
			return false
		})
		out := make([]binding, len(keyed))
		for i, kr := range keyed {
			out[i] = kr.b
		}
		rows = out
	}
	if skip != nil {
		n, err := e.evalNonNegInt(skip, "SKIP")
		if err != nil {
			return nil, err
		}
		if n >= int64(len(rows)) {
			rows = nil
		} else {
			rows = rows[int(n):]
		}
	}
	if limit != nil {
		n, err := e.evalNonNegInt(limit, "LIMIT")
		if err != nil {
			return nil, err
		}
		if n < int64(len(rows)) {
			rows = rows[:int(n)]
		}
	}
	return rows, nil
}

func (e *evaluator) evalNonNegInt(ex expr, clauseName string) (int64, error) {
	v, err := e.evalExpr(binding{}, ex)
	if err != nil {
		return 0, err
	}
	n, ok := asExactInt64(v)
	if !ok {
		return 0, fmt.Errorf("cypher: %s must be an integer", clauseName)
	}
	if n < 0 {
		return 0, fmt.Errorf("cypher: %s must be non-negative", clauseName)
	}
	return n, nil
}

func (e *evaluator) evalExpr(b binding, ex expr) (any, error) {
	switch x := ex.(type) {
	case literalExpr:
		return x.val, nil
	case paramExpr:
		if e.params == nil {
			return nil, nil
		}
		return e.params[x.name], nil
	case varExpr:
		return b[x.name], nil
	case listExpr:
		out := make([]any, len(x.items))
		for i, it := range x.items {
			v, err := e.evalExpr(b, it)
			if err != nil {
				return nil, err
			}
			out[i] = v
		}
		return out, nil
	case propExpr:
		tv, err := e.evalExpr(b, x.target)
		if err != nil {
			return nil, err
		}
		return evalPropValue(tv, x.key), nil
	case isNullExpr:
		tv, err := e.evalExpr(b, x.target)
		if err != nil {
			return nil, err
		}
		if x.negate {
			return tv != nil, nil
		}
		return tv == nil, nil
	case unaryExpr:
		v, err := e.evalExpr(b, x.expr)
		if err != nil {
			return nil, err
		}
		if x.op == "NOT" {
			return !truthy(v), nil
		}
		return nil, fmt.Errorf("cypher: unsupported unary operator %q", x.op)
	case binaryExpr:
		l, err := e.evalExpr(b, x.left)
		if err != nil {
			return nil, err
		}
		if x.op == "AND" && !truthy(l) {
			return false, nil
		}
		if x.op == "OR" && truthy(l) {
			return true, nil
		}
		r, err := e.evalExpr(b, x.right)
		if err != nil {
			return nil, err
		}
		return evalBinaryValues(x.op, l, r)
	case funcExpr:
		return e.evalFunc(b, x)
	default:
		return nil, fmt.Errorf("cypher: unsupported expression %T", ex)
	}
}

func evalPropValue(tv any, key string) any {
	switch obj := tv.(type) {
	case nil:
		return nil
	case *Node:
		return obj.Prop(key)
	case *Edge:
		return obj.Prop(key)
	case map[string]any:
		return obj[key]
	default:
		return nil
	}
}

func evalBinaryValues(op string, l, r any) (any, error) {
	switch op {
	case "AND", "OR":
		return truthy(r), nil
	case "IN":
		return inList(l, r), nil
	}
	if l == nil || r == nil {
		return false, nil
	}
	cmp := compareValues(l, r)
	switch op {
	case "=":
		return valuesEqual(l, r), nil
	case "<>":
		return !valuesEqual(l, r), nil
	case "<":
		return cmp < 0, nil
	case "<=":
		return cmp <= 0, nil
	case ">":
		return cmp > 0, nil
	case ">=":
		return cmp >= 0, nil
	default:
		return nil, fmt.Errorf("cypher: unsupported binary operator %q", op)
	}
}

func (e *evaluator) evalFunc(b binding, fe funcExpr) (any, error) {
	if fe.name == "COALESCE" {
		for _, arg := range fe.args {
			v, err := e.evalExpr(b, arg)
			if err != nil {
				return nil, err
			}
			if v != nil {
				return v, nil
			}
		}
		return nil, nil
	}
	args := make([]any, len(fe.args))
	for i, arg := range fe.args {
		v, err := e.evalExpr(b, arg)
		if err != nil {
			return nil, err
		}
		args[i] = v
	}
	return e.evalFuncWithValues(fe.name, args)
}

func (e *evaluator) evalFuncWithValues(name string, args []any) (any, error) {
	switch name {
	case "LABELS":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher: labels() requires 1 argument")
		}
		n, ok := args[0].(*Node)
		if !ok || n == nil {
			return nil, nil
		}
		return n.AllLabels(), nil
	case "TYPE":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher: type() requires 1 argument")
		}
		ed, ok := args[0].(*Edge)
		if !ok || ed == nil {
			return nil, nil
		}
		return ed.Type, nil
	case "STARTNODE":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher: startNode() requires 1 argument")
		}
		ed, ok := args[0].(*Edge)
		if !ok || ed == nil {
			return nil, nil
		}
		return e.idx.byKey[nodeKey{ed.FromLabel, ed.FromID}], nil
	case "ENDNODE":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher: endNode() requires 1 argument")
		}
		ed, ok := args[0].(*Edge)
		if !ok || ed == nil {
			return nil, nil
		}
		return e.idx.byKey[nodeKey{ed.ToLabel, ed.ToID}], nil
	case "RELATIONSHIPS":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher: relationships() requires 1 argument")
		}
		p, ok := args[0].(*Path)
		if !ok || p == nil {
			return nil, nil
		}
		return p.Edges, nil
	case "ID":
		if len(args) != 1 {
			return nil, fmt.Errorf("cypher: id() requires 1 argument")
		}
		switch obj := args[0].(type) {
		case *Node:
			return obj.ID, nil
		case *Edge:
			return obj.RelID, nil
		default:
			return nil, nil
		}
	default:
		return nil, fmt.Errorf("cypher: unsupported function %s()", name)
	}
}

func truthy(v any) bool {
	if v == nil {
		return false
	}
	b, ok := v.(bool)
	if ok {
		return b
	}
	return true
}

func valuesEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	if ia, oka := asExactInt64(a); oka {
		if ib, okb := asExactInt64(b); okb {
			return ia == ib
		}
	}
	if fa, oka := asFloat64(a); oka {
		if fb, okb := asFloat64(b); okb {
			if math.IsNaN(fa) || math.IsNaN(fb) {
				return false
			}
			return fa == fb
		}
	}
	return fmt.Sprintf("%T:%v", a, a) == fmt.Sprintf("%T:%v", b, b)
}

func compareValues(a, b any) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		return -1
	}
	if b == nil {
		return 1
	}
	if ia, oka := asExactInt64(a); oka {
		if ib, okb := asExactInt64(b); okb {
			switch {
			case ia < ib:
				return -1
			case ia > ib:
				return 1
			default:
				return 0
			}
		}
	}
	if fa, oka := asFloat64(a); oka {
		if fb, okb := asFloat64(b); okb {
			switch {
			case math.IsNaN(fa) && math.IsNaN(fb):
				return 0
			case math.IsNaN(fa):
				return 1
			case math.IsNaN(fb):
				return -1
			case fa < fb:
				return -1
			case fa > fb:
				return 1
			default:
				return 0
			}
		}
	}
	sa := fmt.Sprintf("%v", a)
	sb := fmt.Sprintf("%v", b)
	return strings.Compare(sa, sb)
}

func asExactInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case uint:
		if uint64(n) <= math.MaxInt64 {
			return int64(n), true
		}
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	case uint64:
		if n <= math.MaxInt64 {
			return int64(n), true
		}
	}
	return 0, false
}

func asFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, true
	default:
		return 0, false
	}
}

func inList(val, list any) bool {
	if list == nil {
		return false
	}
	rv := reflect.ValueOf(list)
	if rv.Kind() != reflect.Slice {
		return false
	}
	for i := 0; i < rv.Len(); i++ {
		if valuesEqual(val, rv.Index(i).Interface()) {
			return true
		}
	}
	return false
}

func dedupeBindings(rows []binding, items []projItem) []binding {
	seen := map[string]struct{}{}
	out := make([]binding, 0, len(rows))
	for _, r := range rows {
		vals := make([]any, len(items))
		for i, it := range items {
			vals[i] = r[it.alias]
		}
		k := rowKey(vals)
		if _, ok := seen[k]; ok {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, r)
	}
	return out
}

func rowKey(vals []any) string {
	var sb strings.Builder
	for i, v := range vals {
		if i > 0 {
			sb.WriteByte(0)
		}
		switch obj := v.(type) {
		case *Node:
			sb.WriteString("N:")
			sb.WriteString(obj.PrimaryLabel)
			sb.WriteByte(':')
			sb.WriteString(obj.ID)
		case *Edge:
			sb.WriteString("E:")
			sb.WriteString(obj.Key)
		default:
			if n, ok := asExactInt64(v); ok {
				fmt.Fprintf(&sb, "num:%d", n)
				continue
			}
			if f, ok := asFloat64(v); ok {
				if !math.IsNaN(f) && !math.IsInf(f, 0) && math.Trunc(f) == f && f >= math.MinInt64 && f < float64(math.MaxInt64) {
					fmt.Fprintf(&sb, "num:%d", int64(f))
					continue
				}
				fmt.Fprintf(&sb, "flt:%g", f)
				continue
			}
			fmt.Fprintf(&sb, "%T:%v", v, v)
		}
	}
	return sb.String()
}

func cloneSet(s map[string]struct{}) map[string]struct{} {
	cp := make(map[string]struct{}, len(s)+1)
	for k := range s {
		cp[k] = struct{}{}
	}
	return cp
}
