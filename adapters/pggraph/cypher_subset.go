package pggraph

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

const defaultMaxHops = 16

var (
	identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

	// Matches clauses in the openCypher common subset:
	//   MATCH <pattern> [WHERE <expr>] RETURN [DISTINCT] <items> [ORDER BY <items>] [LIMIT <n>]
	clausePattern = regexp.MustCompile(`(?is)^\s*MATCH\s+(.+?)(?:\s+WHERE\s+(.+?))?\s+RETURN\s+(DISTINCT\s+)?(.+?)(?:\s+ORDER\s+BY\s+(.+?))?(?:\s+LIMIT\s+(\d+))?\s*$`)

	// Node pattern: ([alias][:Label] [{k: $p, ...}])
	nodePattern = regexp.MustCompile(`^\(\s*([A-Za-z_][A-Za-z0-9_]*)?\s*(?::([A-Za-z_][A-Za-z0-9_]*))?\s*(?:\{([^}]*)\})?\s*\)$`)

	// Edge pattern with optional direction, optional edge alias, optional rel type, and optional variable length:
	//   -[:REL*1..3]->   or   <-[:REL]-   or   -[:REL]-   or   -[r]-   or   -[*1..2]-
	edgePattern = regexp.MustCompile(`(?s)^(.+?)\s*(<-|-)\s*\[\s*([A-Za-z_][A-Za-z0-9_]*)?\s*(?::([A-Za-z_][A-Za-z0-9_]*))?(\*(\d+)?(?:\.\.(\d+)?)?)?\s*\]\s*(->|-)\s*(.+)$`)

	whereAtomPattern = regexp.MustCompile(`(?i)^\s*([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)\s*(IS\s+NOT\s+NULL|IS\s+NULL|<>|!=|>=|<=|=|>|<)\s*(.*)?\s*$`)
)

func validIdent(s string) bool { return identPattern.MatchString(s) }

type nodeSpec struct {
	alias string
	label string
	props []propPred
}

type propPred struct {
	key   string
	value any
}

type returnItem struct {
	alias string
	prop  string
	as    string
}

type sqlBuilder struct {
	args []any
}

func (b *sqlBuilder) bind(v any) string {
	b.args = append(b.args, v)
	return fmt.Sprintf("$%d", len(b.args))
}

// translateCypher compiles a read-only query in the openCypher common subset
// into parameterized Postgres SQL over fabriq_pg_graph_nodes and
// fabriq_pg_graph_edges (using WITH RECURSIVE for variable-length paths).
func translateCypher(tenantID, graph, cypher string, params map[string]any) (sqlText string, args []any, err error) {
	if strings.Contains(cypher, ";") {
		return "", nil, fmt.Errorf("fabriq: pggraph rejects multi-statement cypher")
	}
	m := clausePattern.FindStringSubmatch(cypher)
	if m == nil {
		return "", nil, fmt.Errorf("fabriq: pggraph unsupported cypher shape: %q", cypher)
	}
	patternStr, whereStr, distinctStr, returnStr, orderStr, limitStr := m[1], m[2], m[3], m[4], m[5], m[6]
	distinct := strings.TrimSpace(distinctStr) != ""

	retItems, rerr := parseReturnItems(returnStr)
	if rerr != nil {
		return "", nil, rerr
	}

	b := &sqlBuilder{}
	tidP := b.bind(tenantID)
	graphP := b.bind(graph)

	var sb strings.Builder
	var conds []string
	aliasTable := map[string]string{}

	if em := edgePattern.FindStringSubmatch(patternStr); em != nil {
		left, lerr := parseNode(strings.TrimSpace(em[1]), "n1", params)
		if lerr != nil {
			return "", nil, lerr
		}
		right, rerr := parseNode(strings.TrimSpace(em[9]), "n2", params)
		if rerr != nil {
			return "", nil, rerr
		}
		leftArrow, edgeAlias, relType, varLenTok, minRaw, maxRaw, rightArrow := em[2], em[3], em[4], em[5], em[6], em[7], em[8]
		if edgeAlias != "" && !validIdent(edgeAlias) {
			return "", nil, fmt.Errorf("fabriq: invalid edge alias %q", edgeAlias)
		}
		if relType != "" && !validIdent(relType) {
			return "", nil, fmt.Errorf("fabriq: invalid relationship type %q", relType)
		}
		reverse := leftArrow == "<-" && rightArrow == "-"
		undirected := leftArrow == "-" && rightArrow == "-"
		varLen := varLenTok != ""
		minHops, maxHops, herr := parseHops(varLenTok, minRaw, maxRaw)
		if herr != nil {
			return "", nil, herr
		}

		aliasTable[left.alias] = left.alias
		aliasTable[right.alias] = right.alias
		if !varLen && edgeAlias != "" {
			aliasTable[edgeAlias] = "e"
		}

		relFilter := ""
		if relType != "" {
			relFilter = fmt.Sprintf(" AND e.rel_type = %s", b.bind(relType))
		}
		if !varLen {
			var joinCond string
			switch {
			case undirected:
				joinCond = fmt.Sprintf("((e.from_id = %s.node_id AND e.to_id = %s.node_id) OR (e.to_id = %s.node_id AND e.from_id = %s.node_id))",
					left.alias, right.alias, left.alias, right.alias)
			case reverse:
				joinCond = fmt.Sprintf("e.to_id = %s.node_id AND e.from_id = %s.node_id", left.alias, right.alias)
			default:
				joinCond = fmt.Sprintf("e.from_id = %s.node_id AND e.to_id = %s.node_id", left.alias, right.alias)
			}
			fmt.Fprintf(&sb,
				"FROM fabriq_pg_graph_nodes %s JOIN fabriq_pg_graph_edges e ON e.tenant_id = %s AND e.graph = %s%s JOIN fabriq_pg_graph_nodes %s ON %s.tenant_id = %s AND %s.graph = %s AND %s",
				left.alias, tidP, graphP, relFilter, right.alias, right.alias, tidP, right.alias, graphP, joinCond,
			)
		} else {
			var cte string
			if undirected {
				cte = fmt.Sprintf(
					"WITH RECURSIVE bi_edges(from_id, to_id) AS (SELECT e.from_id, e.to_id FROM fabriq_pg_graph_edges e WHERE e.tenant_id = %s AND e.graph = %s%s UNION ALL SELECT e.to_id, e.from_id FROM fabriq_pg_graph_edges e WHERE e.tenant_id = %s AND e.graph = %s%s), walk(start_id, end_id, depth, path) AS (SELECT e.from_id, e.to_id, 1, ARRAY[e.from_id, e.to_id] FROM bi_edges e UNION ALL SELECT walk.start_id, e.to_id, walk.depth + 1, walk.path || e.to_id FROM walk JOIN bi_edges e ON e.from_id = walk.end_id WHERE walk.depth < %s AND NOT (e.to_id = ANY(walk.path))) ",
					tidP, graphP, relFilter, tidP, graphP, relFilter, b.bind(maxHops),
				)
			} else {
				fromCol, toCol := "e.from_id", "e.to_id"
				if reverse {
					fromCol, toCol = "e.to_id", "e.from_id"
				}
				cte = fmt.Sprintf(
					"WITH RECURSIVE walk(start_id, end_id, depth, path) AS (SELECT %s, %s, 1, ARRAY[%s, %s] FROM fabriq_pg_graph_edges e WHERE e.tenant_id = %s AND e.graph = %s%s UNION ALL SELECT walk.start_id, %s, walk.depth + 1, walk.path || %s FROM walk JOIN fabriq_pg_graph_edges e ON e.tenant_id = %s AND e.graph = %s%s AND %s = walk.end_id WHERE walk.depth < %s AND NOT (%s = ANY(walk.path))) ",
					fromCol, toCol, fromCol, toCol, tidP, graphP, relFilter,
					toCol, toCol, tidP, graphP, relFilter, fromCol, b.bind(maxHops), toCol,
				)
			}
			fromClause := fmt.Sprintf(
				"FROM walk JOIN fabriq_pg_graph_nodes %s ON %s.tenant_id = %s AND %s.graph = %s AND %s.node_id = walk.start_id JOIN fabriq_pg_graph_nodes %s ON %s.tenant_id = %s AND %s.graph = %s AND %s.node_id = walk.end_id",
				left.alias, left.alias, tidP, left.alias, graphP, left.alias,
				right.alias, right.alias, tidP, right.alias, graphP, right.alias,
			)
			conds = append(conds, fmt.Sprintf("walk.depth >= %s", b.bind(minHops)))
			appendNodeConds(b, &conds, left, tidP, graphP)
			appendNodeConds(b, &conds, right, tidP, graphP)
			return assembleQuery(b, cte, fromClause, conds, aliasTable, whereStr, distinct, retItems, orderStr, limitStr, params)
		}
		appendNodeConds(b, &conds, left, tidP, graphP)
		appendNodeConds(b, &conds, right, tidP, graphP)
		return assembleQuery(b, "", sb.String(), conds, aliasTable, whereStr, distinct, retItems, orderStr, limitStr, params)
	}

	single, serr := parseNode(strings.TrimSpace(patternStr), "n1", params)
	if serr != nil {
		return "", nil, serr
	}
	aliasTable[single.alias] = single.alias
	fromClause := fmt.Sprintf("FROM fabriq_pg_graph_nodes %s", single.alias)
	appendNodeConds(b, &conds, single, tidP, graphP)
	return assembleQuery(b, "", fromClause, conds, aliasTable, whereStr, distinct, retItems, orderStr, limitStr, params)
}

func assembleQuery(b *sqlBuilder, cte, fromClause string, conds []string, aliasTable map[string]string, whereStr string, distinct bool, retItems []returnItem, orderStr, limitStr string, params map[string]any) (sqlText string, args []any, err error) {
	if strings.TrimSpace(whereStr) != "" {
		wsql, werr := parseWhere(b, whereStr, aliasTable, params)
		if werr != nil {
			return "", nil, werr
		}
		conds = append(conds, "("+wsql+")")
	}

	selectParts := make([]string, 0, len(retItems))
	for _, ri := range retItems {
		if _, ok := aliasTable[ri.alias]; !ok {
			return "", nil, fmt.Errorf("fabriq: pggraph RETURN references unknown alias %q", ri.alias)
		}
		expr := propExpr(b, ri.alias, ri.prop)
		outName := ri.as
		if outName == "" {
			outName = ri.alias + "." + ri.prop
		}
		selectParts = append(selectParts, fmt.Sprintf(`%s AS %q`, expr, outName))
	}

	var sb strings.Builder
	sb.WriteString(cte)
	if distinct {
		sb.WriteString("SELECT DISTINCT ")
	} else {
		sb.WriteString("SELECT ")
	}
	sb.WriteString(strings.Join(selectParts, ", "))
	sb.WriteByte(' ')
	sb.WriteString(fromClause)
	if len(conds) > 0 {
		sb.WriteString(" WHERE ")
		sb.WriteString(strings.Join(conds, " AND "))
	}
	if strings.TrimSpace(orderStr) != "" {
		orderSQL, oerr := parseOrderBy(b, orderStr, aliasTable)
		if oerr != nil {
			return "", nil, oerr
		}
		sb.WriteString(" ORDER BY ")
		sb.WriteString(orderSQL)
	}
	if limitStr != "" {
		lim, lerr := strconv.Atoi(limitStr)
		if lerr != nil || lim < 0 {
			return "", nil, fmt.Errorf("fabriq: pggraph invalid LIMIT %q", limitStr)
		}
		sb.WriteString(" LIMIT ")
		sb.WriteString(b.bind(lim))
	}
	return sb.String(), b.args, nil
}

func appendNodeConds(b *sqlBuilder, conds *[]string, n nodeSpec, tidP, graphP string) {
	*conds = append(*conds,
		fmt.Sprintf("%s.tenant_id = %s", n.alias, tidP),
		fmt.Sprintf("%s.graph = %s", n.alias, graphP),
	)
	if n.label != "" {
		lp := b.bind(n.label)
		*conds = append(*conds, fmt.Sprintf("(%s.label = %s OR %s = ANY(%s.extra_labels))", n.alias, lp, lp, n.alias))
	}
	for _, p := range n.props {
		expr := propExpr(b, n.alias, p.key)
		if p.key == "id" || p.key == "version" || p.key == "scope_id" {
			*conds = append(*conds, fmt.Sprintf("%s = %s", expr, b.bind(p.value)))
		} else {
			*conds = append(*conds, fmt.Sprintf("%s = %s", expr, b.bind(fmt.Sprint(p.value))))
		}
	}
}

func propExpr(b *sqlBuilder, alias, prop string) string {
	switch prop {
	case "id":
		if alias == "e" {
			return "e.edge_id"
		}
		return alias + ".node_id"
	case "version":
		return alias + ".version"
	case "scope_id":
		if alias == "e" {
			return fmt.Sprintf("e.props->>%s", b.bind(prop))
		}
		return alias + ".scope_id"
	default:
		return fmt.Sprintf("%s.props->>%s", alias, b.bind(prop))
	}
}

func parseNode(raw, defaultAlias string, params map[string]any) (nodeSpec, error) {
	nm := nodePattern.FindStringSubmatch(raw)
	if nm == nil {
		return nodeSpec{}, fmt.Errorf("fabriq: pggraph unsupported node pattern %q", raw)
	}
	alias := nm[1]
	if alias == "" {
		alias = defaultAlias
	}
	if !validIdent(alias) {
		return nodeSpec{}, fmt.Errorf("fabriq: invalid node alias %q", alias)
	}
	label := nm[2]
	if label != "" && !validIdent(label) {
		return nodeSpec{}, fmt.Errorf("fabriq: invalid node label %q", label)
	}
	var props []propPred
	if strings.TrimSpace(nm[3]) != "" {
		for _, pair := range strings.Split(nm[3], ",") {
			k, v, ok := strings.Cut(pair, ":")
			if !ok {
				return nodeSpec{}, fmt.Errorf("fabriq: invalid inline property %q", pair)
			}
			key := strings.TrimSpace(k)
			if !validIdent(key) {
				return nodeSpec{}, fmt.Errorf("fabriq: invalid property key %q", key)
			}
			val, err := resolveValue(strings.TrimSpace(v), params)
			if err != nil {
				return nodeSpec{}, err
			}
			props = append(props, propPred{key: key, value: val})
		}
	}
	return nodeSpec{alias: alias, label: label, props: props}, nil
}

func parseHops(varLenTok, minRaw, maxRaw string) (minHops, maxHops int, err error) {
	if varLenTok == "" {
		return 1, 1, nil
	}
	minHops = 1
	maxHops = defaultMaxHops
	if minRaw != "" {
		n, aerr := strconv.Atoi(minRaw)
		if aerr != nil || n < 1 {
			return 0, 0, fmt.Errorf("fabriq: invalid min hops %q", minRaw)
		}
		minHops = n
		if !strings.Contains(varLenTok, "..") {
			return minHops, minHops, nil
		}
	}
	if maxRaw != "" {
		n, aerr := strconv.Atoi(maxRaw)
		if aerr != nil || n < minHops || n > defaultMaxHops {
			return 0, 0, fmt.Errorf("fabriq: invalid max hops %q (range %d..%d)", maxRaw, minHops, defaultMaxHops)
		}
		maxHops = n
	}
	return minHops, maxHops, nil
}

func parseReturnItems(raw string) ([]returnItem, error) {
	parts := strings.Split(raw, ",")
	items := make([]returnItem, 0, len(parts))
	for _, p := range parts {
		tokens := strings.Fields(strings.TrimSpace(p))
		if len(tokens) == 0 {
			continue
		}
		alias, prop, ok := strings.Cut(tokens[0], ".")
		if !ok || !validIdent(alias) || !validIdent(prop) {
			return nil, fmt.Errorf("fabriq: pggraph unsupported RETURN expression %q", p)
		}
		var as string
		if len(tokens) == 3 && strings.EqualFold(tokens[1], "AS") {
			if !validIdent(tokens[2]) {
				return nil, fmt.Errorf("fabriq: invalid RETURN alias %q", tokens[2])
			}
			as = tokens[2]
		} else if len(tokens) != 1 {
			return nil, fmt.Errorf("fabriq: pggraph unsupported RETURN expression %q", p)
		}
		items = append(items, returnItem{alias: alias, prop: prop, as: as})
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("fabriq: pggraph empty RETURN clause")
	}
	return items, nil
}

func parseOrderBy(b *sqlBuilder, raw string, aliasTable map[string]string) (string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		tokens := strings.Fields(strings.TrimSpace(p))
		if len(tokens) == 0 || len(tokens) > 2 {
			return "", fmt.Errorf("fabriq: invalid ORDER BY term %q", p)
		}
		alias, prop, ok := strings.Cut(tokens[0], ".")
		if !ok || !validIdent(alias) || !validIdent(prop) {
			return "", fmt.Errorf("fabriq: invalid ORDER BY expression %q", tokens[0])
		}
		if _, exists := aliasTable[alias]; !exists {
			return "", fmt.Errorf("fabriq: ORDER BY references unknown alias %q", alias)
		}
		dir := "ASC"
		if len(tokens) == 2 {
			if strings.EqualFold(tokens[1], "DESC") {
				dir = "DESC"
			} else if !strings.EqualFold(tokens[1], "ASC") {
				return "", fmt.Errorf("fabriq: invalid ORDER BY direction %q", tokens[1])
			}
		}
		out = append(out, propExpr(b, alias, prop)+" "+dir)
	}
	return strings.Join(out, ", "), nil
}

func parseWhere(b *sqlBuilder, raw string, aliasTable map[string]string, params map[string]any) (string, error) {
	s := strings.TrimSpace(raw)
	for strings.HasPrefix(s, "(") && strings.HasSuffix(s, ")") && balancedOuter(s) {
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	if parts := splitTopLevel(s, "OR"); len(parts) > 1 {
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			sub, err := parseWhere(b, p, aliasTable, params)
			if err != nil {
				return "", err
			}
			out = append(out, sub)
		}
		return "(" + strings.Join(out, " OR ") + ")", nil
	}
	if parts := splitTopLevel(s, "AND"); len(parts) > 1 {
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			sub, err := parseWhere(b, p, aliasTable, params)
			if err != nil {
				return "", err
			}
			out = append(out, sub)
		}
		return "(" + strings.Join(out, " AND ") + ")", nil
	}

	am := whereAtomPattern.FindStringSubmatch(s)
	if am == nil {
		return "", fmt.Errorf("fabriq: pggraph unsupported WHERE predicate %q", s)
	}
	alias, prop, opRaw, rhs := am[1], am[2], strings.ToUpper(strings.Join(strings.Fields(am[3]), " ")), strings.TrimSpace(am[4])
	targetAlias, ok := aliasTable[alias]
	if !ok {
		return "", fmt.Errorf("fabriq: WHERE references unknown alias %q", alias)
	}
	if !validIdent(prop) {
		return "", fmt.Errorf("fabriq: invalid WHERE property %q", prop)
	}
	expr := propExpr(b, targetAlias, prop)
	switch opRaw {
	case "IS NULL":
		return expr + " IS NULL", nil
	case "IS NOT NULL":
		return expr + " IS NOT NULL", nil
	}
	val, err := resolveValue(rhs, params)
	if err != nil {
		return "", err
	}
	if opRaw == "<>" {
		opRaw = "!="
	}
	if prop == "id" || prop == "version" || prop == "scope_id" {
		return fmt.Sprintf("%s %s %s", expr, opRaw, b.bind(val)), nil
	}
	if isNumeric(val) {
		return fmt.Sprintf("(%s)::double precision %s %s", expr, opRaw, b.bind(val)), nil
	}
	return fmt.Sprintf("%s %s %s", expr, opRaw, b.bind(fmt.Sprint(val))), nil
}

func resolveValue(tok string, params map[string]any) (any, error) {
	if strings.HasPrefix(tok, "$") {
		name := tok[1:]
		if !validIdent(name) {
			return nil, fmt.Errorf("fabriq: invalid parameter name %q", tok)
		}
		v, ok := params[name]
		if !ok {
			return nil, fmt.Errorf("fabriq: missing cypher parameter %q", name)
		}
		return v, nil
	}
	if len(tok) >= 2 && ((tok[0] == '\'' && tok[len(tok)-1] == '\'') || (tok[0] == '"' && tok[len(tok)-1] == '"')) {
		return tok[1 : len(tok)-1], nil
	}
	if strings.EqualFold(tok, "true") {
		return true, nil
	}
	if strings.EqualFold(tok, "false") {
		return false, nil
	}
	if n, err := strconv.ParseInt(tok, 10, 64); err == nil {
		return n, nil
	}
	if f, err := strconv.ParseFloat(tok, 64); err == nil {
		return f, nil
	}
	return nil, fmt.Errorf("fabriq: unsupported cypher literal %q", tok)
}

func balancedOuter(s string) bool {
	depth := 0
	for i, r := range s {
		switch r {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 && i < len(s)-1 {
				return false
			}
		}
	}
	return depth == 0
}

func splitTopLevel(s, kw string) []string {
	var parts []string
	depth := 0
	upper := strings.ToUpper(s)
	last := 0
	kwLen := len(kw)
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
		}
		if depth == 0 && i+kwLen <= len(s) && upper[i:i+kwLen] == kw {
			beforeOK := i == 0 || s[i-1] == ' ' || s[i-1] == '\t' || s[i-1] == ')'
			afterOK := i+kwLen == len(s) || s[i+kwLen] == ' ' || s[i+kwLen] == '\t' || s[i+kwLen] == '('
			if beforeOK && afterOK {
				parts = append(parts, strings.TrimSpace(s[last:i]))
				last = i + kwLen
				i += kwLen - 1
			}
		}
	}
	if len(parts) == 0 {
		return []string{s}
	}
	parts = append(parts, strings.TrimSpace(s[last:]))
	return parts
}

func isNumeric(v any) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64,
		uint, uint8, uint16, uint32, uint64,
		float32, float64:
		return true
	default:
		return false
	}
}
