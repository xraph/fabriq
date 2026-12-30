package cypher

import (
	"fmt"
	"strconv"
	"strings"
)

const (
	maxVarHops    = 16
	maxParseDepth = 64
)

type queryAST struct {
	clauses []clause
}

type clause interface{ isClause() }

type matchClause struct {
	optional bool
	patterns []pattern
	where    expr
}

type withClause struct {
	distinct bool
	items    []projItem
	where    expr
	orderBy  []orderItem
	skip     expr
	limit    expr
}

type unwindClause struct {
	list  expr
	alias string
}

type returnClause struct {
	distinct bool
	items    []projItem
	orderBy  []orderItem
	skip     expr
	limit    expr
}

func (matchClause) isClause()  {}
func (withClause) isClause()   {}
func (unwindClause) isClause() {}
func (returnClause) isClause() {}

type pattern struct {
	pathVar string
	start   nodePat
	hops    []hopPat
}

type nodePat struct {
	variable string
	labels   []string
	props    map[string]expr
}

type relDir int

const (
	dirAny relDir = iota
	dirOut
	dirIn
)

type hopPat struct {
	rel  relPat
	node nodePat
}

type relPat struct {
	variable string
	types    []string
	varLen   bool
	minHops  int
	maxHops  int
	dir      relDir
	props    map[string]expr
}

type projItem struct {
	expr  expr
	alias string
	raw   string
}

type orderItem struct {
	expr expr
	desc bool
}

type expr interface{ isExpr() }

type literalExpr struct{ val any }
type paramExpr struct{ name string }
type varExpr struct{ name string }
type listExpr struct{ items []expr }
type propExpr struct {
	target expr
	key    string
}
type funcExpr struct {
	name string
	star bool
	args []expr
}
type unaryExpr struct {
	op   string
	expr expr
}
type binaryExpr struct {
	op    string
	left  expr
	right expr
}
type isNullExpr struct {
	target expr
	negate bool
}

func (literalExpr) isExpr() {}
func (paramExpr) isExpr()   {}
func (varExpr) isExpr()     {}
func (listExpr) isExpr()    {}
func (propExpr) isExpr()    {}
func (funcExpr) isExpr()    {}
func (unaryExpr) isExpr()   {}
func (binaryExpr) isExpr()  {}
func (isNullExpr) isExpr()  {}

type parser struct {
	toks  []token
	pos   int
	depth int
}

func (p *parser) enter() error {
	p.depth++
	if p.depth > maxParseDepth {
		return fmt.Errorf("cypher: expression nesting exceeded max depth (%d)", maxParseDepth)
	}
	return nil
}

func (p *parser) leave() { p.depth-- }

func parseQuery(src string) (*queryAST, error) {
	toks, err := tokenize(src)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	ast := &queryAST{}
	for p.peek().kind != tokEOF {
		if p.matchKW("OPTIONAL") {
			if !p.matchKW("MATCH") {
				return nil, fmt.Errorf("cypher: expected MATCH after OPTIONAL")
			}
			mc, merr := p.parseMatch(true)
			if merr != nil {
				return nil, merr
			}
			ast.clauses = append(ast.clauses, mc)
			continue
		}
		if p.matchKW("MATCH") {
			mc, merr := p.parseMatch(false)
			if merr != nil {
				return nil, merr
			}
			ast.clauses = append(ast.clauses, mc)
			continue
		}
		if p.matchKW("WITH") {
			wc, werr := p.parseWith()
			if werr != nil {
				return nil, werr
			}
			ast.clauses = append(ast.clauses, wc)
			continue
		}
		if p.matchKW("UNWIND") {
			uc, uerr := p.parseUnwind()
			if uerr != nil {
				return nil, uerr
			}
			ast.clauses = append(ast.clauses, uc)
			continue
		}
		if p.matchKW("RETURN") {
			rc, rerr := p.parseReturn()
			if rerr != nil {
				return nil, rerr
			}
			ast.clauses = append(ast.clauses, rc)
			break
		}
		return nil, fmt.Errorf("cypher: unexpected token %q", p.peek().val)
	}
	if p.peek().kind != tokEOF {
		return nil, fmt.Errorf("cypher: unexpected trailing token %q", p.peek().val)
	}
	return ast, nil
}

func (p *parser) peek() token {
	if p.pos >= len(p.toks) {
		return token{tokEOF, ""}
	}
	return p.toks[p.pos]
}

func (p *parser) next() token {
	t := p.peek()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) isKW(kw string) bool {
	t := p.peek()
	return t.kind == tokIdent && strings.EqualFold(t.val, kw)
}

func (p *parser) matchKW(kw string) bool {
	if p.isKW(kw) {
		p.pos++
		return true
	}
	return false
}

func (p *parser) expect(k tokKind) (token, error) {
	t := p.peek()
	if t.kind != k {
		return token{}, fmt.Errorf("cypher: unexpected token %q", t.val)
	}
	p.pos++
	return t, nil
}

func (p *parser) parseMatch(optional bool) (matchClause, error) {
	mc := matchClause{optional: optional}
	for {
		pat, err := p.parsePattern()
		if err != nil {
			return mc, err
		}
		mc.patterns = append(mc.patterns, pat)
		if p.peek().kind == tokComma {
			p.pos++
			continue
		}
		break
	}
	if p.matchKW("WHERE") {
		w, err := p.parseExpr()
		if err != nil {
			return mc, err
		}
		mc.where = w
	}
	return mc, nil
}

func (p *parser) parsePattern() (pattern, error) {
	var pat pattern
	if p.peek().kind == tokIdent && p.pos+1 < len(p.toks) && p.toks[p.pos+1].kind == tokEq {
		pat.pathVar = p.next().val
		p.next() // '='
	}
	start, err := p.parseNodePat()
	if err != nil {
		return pat, err
	}
	pat.start = start
	for p.peek().kind == tokDash || p.peek().kind == tokArrowL {
		rp, rerr := p.parseRelPat()
		if rerr != nil {
			return pat, rerr
		}
		np, nerr := p.parseNodePat()
		if nerr != nil {
			return pat, nerr
		}
		pat.hops = append(pat.hops, hopPat{rel: rp, node: np})
	}
	return pat, nil
}

func (p *parser) parseNodePat() (nodePat, error) {
	var np nodePat
	if _, err := p.expect(tokLParen); err != nil {
		return np, err
	}
	if p.peek().kind == tokIdent {
		np.variable = p.next().val
	}
	for p.peek().kind == tokColon {
		p.pos++
		lbl, err := p.expect(tokIdent)
		if err != nil {
			return np, err
		}
		np.labels = append(np.labels, lbl.val)
	}
	if p.peek().kind == tokLBrace {
		props, err := p.parsePropMap()
		if err != nil {
			return np, err
		}
		np.props = props
	}
	if _, err := p.expect(tokRParen); err != nil {
		return np, err
	}
	return np, nil
}

func (p *parser) parseRelPat() (relPat, error) {
	rp := relPat{minHops: 1, maxHops: 1}
	leftArrow := false
	if p.peek().kind == tokArrowL {
		leftArrow = true
		p.pos++
	} else if _, err := p.expect(tokDash); err != nil {
		return rp, err
	}
	if p.peek().kind == tokLBracket {
		p.pos++
		if p.peek().kind == tokIdent {
			rp.variable = p.next().val
		}
		if p.peek().kind == tokColon {
			p.pos++
			t, err := p.expect(tokIdent)
			if err != nil {
				return rp, err
			}
			rp.types = append(rp.types, t.val)
		}
		if p.peek().kind == tokStar {
			p.pos++
			rp.varLen = true
			rp.minHops = 1
			rp.maxHops = maxVarHops
			if p.peek().kind == tokInt {
				n, _ := strconv.Atoi(p.next().val)
				rp.minHops = n
				if p.peek().kind == tokDotDot {
					p.pos++
					if p.peek().kind == tokInt {
						m, _ := strconv.Atoi(p.next().val)
						rp.maxHops = m
					}
				} else {
					rp.maxHops = n
				}
			} else if p.peek().kind == tokDotDot {
				p.pos++
				if p.peek().kind == tokInt {
					m, _ := strconv.Atoi(p.next().val)
					rp.maxHops = m
				}
			}
			if rp.minHops < 0 {
				rp.minHops = 0
			}
			if rp.maxHops > maxVarHops {
				rp.maxHops = maxVarHops
			}
			if rp.maxHops < rp.minHops {
				rp.maxHops = rp.minHops
			}
		}
		if p.peek().kind == tokLBrace {
			props, err := p.parsePropMap()
			if err != nil {
				return rp, err
			}
			rp.props = props
		}
		if _, err := p.expect(tokRBracket); err != nil {
			return rp, err
		}
	}
	rightArrow := false
	if p.peek().kind == tokArrowR {
		rightArrow = true
		p.pos++
	} else if _, err := p.expect(tokDash); err != nil {
		return rp, err
	}
	switch {
	case rightArrow && !leftArrow:
		rp.dir = dirOut
	case leftArrow && !rightArrow:
		rp.dir = dirIn
	default:
		rp.dir = dirAny
	}
	return rp, nil
}

func (p *parser) parsePropMap() (map[string]expr, error) {
	if _, err := p.expect(tokLBrace); err != nil {
		return nil, err
	}
	props := map[string]expr{}
	for p.peek().kind != tokRBrace {
		k, err := p.expect(tokIdent)
		if err != nil {
			return nil, err
		}
		if _, cerr := p.expect(tokColon); cerr != nil {
			return nil, cerr
		}
		v, verr := p.parseExpr()
		if verr != nil {
			return nil, verr
		}
		props[k.val] = v
		if p.peek().kind == tokComma {
			p.pos++
			continue
		}
		break
	}
	if _, err := p.expect(tokRBrace); err != nil {
		return nil, err
	}
	return props, nil
}

func (p *parser) parseWith() (withClause, error) {
	wc := withClause{}
	if p.matchKW("DISTINCT") {
		wc.distinct = true
	}
	items, err := p.parseProjItems()
	if err != nil {
		return wc, err
	}
	wc.items = items
	if p.isKW("ORDER") {
		ob, oerr := p.parseOrderBy()
		if oerr != nil {
			return wc, oerr
		}
		wc.orderBy = ob
	}
	if p.matchKW("SKIP") || p.matchKW("OFFSET") {
		sk, serr := p.parseExpr()
		if serr != nil {
			return wc, serr
		}
		wc.skip = sk
	}
	if p.matchKW("LIMIT") {
		lm, lerr := p.parseExpr()
		if lerr != nil {
			return wc, lerr
		}
		wc.limit = lm
	}
	if p.matchKW("WHERE") {
		w, werr := p.parseExpr()
		if werr != nil {
			return wc, werr
		}
		wc.where = w
	}
	return wc, nil
}

func (p *parser) parseUnwind() (unwindClause, error) {
	uc := unwindClause{}
	e, err := p.parseExpr()
	if err != nil {
		return uc, err
	}
	uc.list = e
	if !p.matchKW("AS") {
		return uc, fmt.Errorf("cypher: expected AS in UNWIND")
	}
	a, err := p.expect(tokIdent)
	if err != nil {
		return uc, err
	}
	uc.alias = a.val
	return uc, nil
}

func (p *parser) parseReturn() (returnClause, error) {
	rc := returnClause{}
	if p.matchKW("DISTINCT") {
		rc.distinct = true
	}
	items, err := p.parseProjItems()
	if err != nil {
		return rc, err
	}
	rc.items = items
	if p.isKW("ORDER") {
		ob, oerr := p.parseOrderBy()
		if oerr != nil {
			return rc, oerr
		}
		rc.orderBy = ob
	}
	if p.matchKW("SKIP") || p.matchKW("OFFSET") {
		sk, serr := p.parseExpr()
		if serr != nil {
			return rc, serr
		}
		rc.skip = sk
	}
	if p.matchKW("LIMIT") {
		lm, lerr := p.parseExpr()
		if lerr != nil {
			return rc, lerr
		}
		rc.limit = lm
	}
	return rc, nil
}

func (p *parser) parseProjItems() ([]projItem, error) {
	var items []projItem
	for {
		start := p.pos
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		raw := tokensText(p.toks[start:p.pos])
		alias := raw
		if p.matchKW("AS") {
			a, aerr := p.expect(tokIdent)
			if aerr != nil {
				return nil, aerr
			}
			alias = a.val
		}
		items = append(items, projItem{expr: e, alias: alias, raw: raw})
		if p.peek().kind == tokComma {
			p.pos++
			continue
		}
		break
	}
	return items, nil
}

func tokensText(ts []token) string {
	var sb strings.Builder
	for i, t := range ts {
		if i > 0 && t.kind != tokDot && ts[i-1].kind != tokDot && t.kind != tokLParen && t.kind != tokRParen && ts[i-1].kind != tokLParen {
			sb.WriteByte(' ')
		}
		sb.WriteString(t.val)
	}
	return sb.String()
}

func (p *parser) parseOrderBy() ([]orderItem, error) {
	if !p.matchKW("ORDER") || !p.matchKW("BY") {
		return nil, fmt.Errorf("cypher: expected ORDER BY")
	}
	var items []orderItem
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		desc := false
		if p.matchKW("DESC") || p.matchKW("DESCENDING") {
			desc = true
		} else {
			p.matchKW("ASC")
			p.matchKW("ASCENDING")
		}
		items = append(items, orderItem{expr: e, desc: desc})
		if p.peek().kind == tokComma {
			p.pos++
			continue
		}
		break
	}
	return items, nil
}

func (p *parser) parseExpr() (expr, error) { return p.parseOr() }

func (p *parser) parseOr() (expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKW("OR") {
		right, rerr := p.parseAnd()
		if rerr != nil {
			return nil, rerr
		}
		left = binaryExpr{op: "OR", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKW("AND") {
		right, rerr := p.parseNot()
		if rerr != nil {
			return nil, rerr
		}
		left = binaryExpr{op: "AND", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (expr, error) {
	if p.matchKW("NOT") {
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		e, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return unaryExpr{op: "NOT", expr: e}, nil
	}
	return p.parseCompare()
}

func (p *parser) parseCompare() (expr, error) {
	left, err := p.parsePostfix()
	if err != nil {
		return nil, err
	}
	if p.matchKW("IS") {
		neg := p.matchKW("NOT")
		if !p.matchKW("NULL") {
			return nil, fmt.Errorf("cypher: expected NULL after IS")
		}
		return isNullExpr{target: left, negate: neg}, nil
	}
	if p.matchKW("IN") {
		right, rerr := p.parsePostfix()
		if rerr != nil {
			return nil, rerr
		}
		return binaryExpr{op: "IN", left: left, right: right}, nil
	}
	var op string
	switch p.peek().kind {
	case tokEq:
		op = "="
	case tokNeq:
		op = "<>"
	case tokLt:
		op = "<"
	case tokLte:
		op = "<="
	case tokGt:
		op = ">"
	case tokGte:
		op = ">="
	}
	if op != "" {
		p.pos++
		right, rerr := p.parsePostfix()
		if rerr != nil {
			return nil, rerr
		}
		return binaryExpr{op: op, left: left, right: right}, nil
	}
	return left, nil
}

func (p *parser) parsePostfix() (expr, error) {
	e, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokDot {
		p.pos++
		k, kerr := p.expect(tokIdent)
		if kerr != nil {
			return nil, kerr
		}
		e = propExpr{target: e, key: k.val}
	}
	return e, nil
}

func (p *parser) parsePrimary() (expr, error) {
	t := p.peek()
	switch t.kind {
	case tokLParen:
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		p.pos++
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expect(tokRParen); err != nil {
			return nil, err
		}
		return e, nil
	case tokLBracket:
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		p.pos++
		var items []expr
		for p.peek().kind != tokRBracket {
			it, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			items = append(items, it)
			if p.peek().kind == tokComma {
				p.pos++
				continue
			}
			break
		}
		if _, err := p.expect(tokRBracket); err != nil {
			return nil, err
		}
		return listExpr{items: items}, nil
	case tokString:
		p.pos++
		return literalExpr{val: t.val}, nil
	case tokInt:
		p.pos++
		n, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			return nil, err
		}
		return literalExpr{val: n}, nil
	case tokFloat:
		p.pos++
		f, err := strconv.ParseFloat(t.val, 64)
		if err != nil {
			return nil, err
		}
		return literalExpr{val: f}, nil
	case tokParam:
		p.pos++
		return paramExpr{name: t.val}, nil
	case tokIdent:
		p.pos++
		upper := strings.ToUpper(t.val)
		if p.peek().kind != tokLParen {
			switch upper {
			case "TRUE":
				return literalExpr{val: true}, nil
			case "FALSE":
				return literalExpr{val: false}, nil
			case "NULL":
				return literalExpr{val: nil}, nil
			default:
				return varExpr{name: t.val}, nil
			}
		}
		// Function call
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		p.pos++ // '('
		fe := funcExpr{name: upper}
		if p.peek().kind == tokStar {
			p.pos++
			fe.star = true
		} else {
			for p.peek().kind != tokRParen {
				arg, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				fe.args = append(fe.args, arg)
				if p.peek().kind == tokComma {
					p.pos++
					continue
				}
				break
			}
		}
		if _, err := p.expect(tokRParen); err != nil {
			return nil, err
		}
		return fe, nil
	default:
		return nil, fmt.Errorf("cypher: unexpected token %q in expression", t.val)
	}
}
