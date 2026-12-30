package cypher

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

type tokKind int

const (
	tokEOF tokKind = iota
	tokIdent
	tokString
	tokInt
	tokFloat
	tokParam
	tokLParen
	tokRParen
	tokLBracket
	tokRBracket
	tokLBrace
	tokRBrace
	tokComma
	tokColon
	tokDot
	tokDotDot
	tokStar
	tokEq
	tokNeq
	tokLt
	tokLte
	tokGt
	tokGte
	tokDash
	tokArrowR
	tokArrowL
)

type token struct {
	kind tokKind
	val  string
}

func tokenize(src string) ([]token, error) {
	var toks []token
	n := len(src)
	i := 0
	for i < n {
		c := src[i]
		if unicode.IsSpace(rune(c)) {
			i++
			continue
		}
		// Comments
		if c == '/' && i+1 < n && src[i+1] == '/' {
			i += 2
			for i < n && src[i] != '\n' && src[i] != '\r' {
				if src[i] == 0xE2 && i+2 < n && src[i+1] == 0x80 && (src[i+2] == 0xA8 || src[i+2] == 0xA9) {
					i += 3
					break
				}
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && src[i+1] == '*' {
			end := strings.Index(src[i+2:], "*/")
			if end < 0 {
				return nil, fmt.Errorf("cypher: unclosed block comment")
			}
			i += 2 + end + 2
			continue
		}
		// Two-char punctuation
		if i+1 < n {
			two := src[i : i+2]
			switch two {
			case "..":
				toks = append(toks, token{tokDotDot, two})
				i += 2
				continue
			case "<>", "!=":
				toks = append(toks, token{tokNeq, two})
				i += 2
				continue
			case "<=":
				toks = append(toks, token{tokLte, two})
				i += 2
				continue
			case ">=":
				toks = append(toks, token{tokGte, two})
				i += 2
				continue
			case "->":
				toks = append(toks, token{tokArrowR, two})
				i += 2
				continue
			case "<-":
				toks = append(toks, token{tokArrowL, two})
				i += 2
				continue
			}
		}
		// Single-char punctuation
		switch c {
		case '(':
			toks = append(toks, token{tokLParen, "("})
			i++
			continue
		case ')':
			toks = append(toks, token{tokRParen, ")"})
			i++
			continue
		case '[':
			toks = append(toks, token{tokLBracket, "["})
			i++
			continue
		case ']':
			toks = append(toks, token{tokRBracket, "]"})
			i++
			continue
		case '{':
			toks = append(toks, token{tokLBrace, "{"})
			i++
			continue
		case '}':
			toks = append(toks, token{tokRBrace, "}"})
			i++
			continue
		case ',':
			toks = append(toks, token{tokComma, ","})
			i++
			continue
		case ':':
			toks = append(toks, token{tokColon, ":"})
			i++
			continue
		case '.':
			toks = append(toks, token{tokDot, "."})
			i++
			continue
		case '*':
			toks = append(toks, token{tokStar, "*"})
			i++
			continue
		case '=':
			toks = append(toks, token{tokEq, "="})
			i++
			continue
		case '<':
			toks = append(toks, token{tokLt, "<"})
			i++
			continue
		case '>':
			toks = append(toks, token{tokGt, ">"})
			i++
			continue
		case '-':
			// Check negative number literal if preceded by operator/delim
			if i+1 < n && isDigit(src[i+1]) && canStartNegNumber(toks) {
				num, next := scanNumber(src, i)
				toks = append(toks, num)
				i = next
				continue
			}
			toks = append(toks, token{tokDash, "-"})
			i++
			continue
		}
		// Parameter $name
		if c == '$' {
			i++
			start := i
			for i < n && isIdentPart(src[i]) {
				i++
			}
			if i == start {
				return nil, fmt.Errorf("cypher: empty parameter name")
			}
			toks = append(toks, token{tokParam, src[start:i]})
			continue
		}
		// String literal
		if c == '\'' || c == '"' {
			s, next, err := scanString(src, i)
			if err != nil {
				return nil, err
			}
			toks = append(toks, token{tokString, s})
			i = next
			continue
		}
		// Backtick identifier
		if c == '`' {
			i++
			var sb strings.Builder
			closed := false
			for i < n {
				if src[i] == '`' {
					if i+1 < n && src[i+1] == '`' {
						sb.WriteByte('`')
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				sb.WriteByte(src[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("cypher: unclosed backtick identifier")
			}
			toks = append(toks, token{tokIdent, sb.String()})
			continue
		}
		// Number literal
		if isDigit(c) {
			num, next := scanNumber(src, i)
			toks = append(toks, num)
			i = next
			continue
		}
		// Identifier / keyword
		if isIdentStart(c) {
			start := i
			i++
			for i < n && isIdentPart(src[i]) {
				i++
			}
			toks = append(toks, token{tokIdent, src[start:i]})
			continue
		}
		return nil, fmt.Errorf("cypher: unexpected character %q at offset %d", c, i)
	}
	toks = append(toks, token{tokEOF, ""})
	return toks, nil
}

func isDigit(c byte) bool      { return c >= '0' && c <= '9' }
func isIdentStart(c byte) bool { return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_' }
func isIdentPart(c byte) bool  { return isIdentStart(c) || isDigit(c) }

func canStartNegNumber(toks []token) bool {
	if len(toks) == 0 {
		return true
	}
	switch toks[len(toks)-1].kind {
	case tokLParen, tokLBracket, tokLBrace, tokComma, tokColon, tokEq, tokNeq, tokLt, tokLte, tokGt, tokGte:
		return true
	case tokIdent:
		switch strings.ToUpper(toks[len(toks)-1].val) {
		case "RETURN", "WHERE", "AND", "OR", "NOT", "IN", "AS", "LIMIT", "SKIP", "OFFSET":
			return true
		}
	}
	return false
}

func scanNumber(src string, start int) (tok token, next int) {
	i := start
	if src[i] == '-' {
		i++
	}
	for i < len(src) && isDigit(src[i]) {
		i++
	}
	isFloat := false
	if i+1 < len(src) && src[i] == '.' && isDigit(src[i+1]) {
		isFloat = true
		i++
		for i < len(src) && isDigit(src[i]) {
			i++
		}
	}
	raw := src[start:i]
	if isFloat {
		return token{tokFloat, raw}, i
	}
	if _, err := strconv.ParseInt(raw, 10, 64); err != nil {
		return token{tokFloat, raw}, i
	}
	return token{tokInt, raw}, i
}

func scanString(src string, start int) (out string, next int, err error) {
	quote := src[start]
	i := start + 1
	var sb strings.Builder
	for i < len(src) {
		c := src[i]
		if c == '\\' && i+1 < len(src) {
			next := src[i+1]
			switch next {
			case 'n':
				sb.WriteByte('\n')
			case 'r':
				sb.WriteByte('\r')
			case 't':
				sb.WriteByte('\t')
			default:
				sb.WriteByte(next)
			}
			i += 2
			continue
		}
		if c == quote {
			if i+1 < len(src) && src[i+1] == quote {
				sb.WriteByte(quote)
				i += 2
				continue
			}
			return sb.String(), i + 1, nil
		}
		sb.WriteByte(c)
		i++
	}
	return "", 0, fmt.Errorf("cypher: unclosed string literal")
}
