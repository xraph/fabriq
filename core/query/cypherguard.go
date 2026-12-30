package query

import (
	"fmt"
	"regexp"
	"strings"
)

// mutatingCypherClause matches openCypher write and procedural keywords as
// whole words (case-insensitive) after literals and comments have been stripped.
var mutatingCypherClause = regexp.MustCompile(`(?i)\b(CREATE|MERGE|DELETE|DETACH|SET|REMOVE|DROP|CALL|FOREACH|LOAD|USE|COPY|EXPORT|INSTALL|ATTACH|ALTER|GRANT|DENY|REVOKE)\b`)

// ValidateReadOnlyCypher checks that cypher contains only a single read-only
// openCypher statement. It strips quoted string literals, backtick-quoted
// identifiers, line comments (//), and block comments (/* ... */) before
// scanning for mutating/procedural keywords and multi-statement semicolons.
// Unclosed string literals, backtick identifiers, or block comments are
// rejected. This is a defense-in-depth guard; deployments handling untrusted
// callers should also enforce read-only execution at the database driver.
func ValidateReadOnlyCypher(cypher string) error {
	cleaned, err := stripCypherLiteralsAndComments(cypher)
	if err != nil {
		return err
	}
	if strings.ContainsRune(cleaned, ';') {
		return fmt.Errorf("fabriq: cypher query is read-only; multiple statements (';') are not permitted")
	}
	if loc := mutatingCypherClause.FindStringIndex(cleaned); loc != nil {
		return fmt.Errorf("fabriq: cypher query is read-only; rejected clause %q", cleaned[loc[0]:loc[1]])
	}
	return nil
}

// stripCypherLiteralsAndComments replaces string literals, backtick-quoted
// identifiers, and comments with spaces so keyword matching neither false-fires
// on data values (e.g. 'CREATE') nor misses keywords glued to comments
// (e.g. /*x*/SET).
func stripCypherLiteralsAndComments(s string) (string, error) {
	var sb strings.Builder
	sb.Grow(len(s))
	n := len(s)
	for i := 0; i < n; {
		c := s[i]
		// Line comment: // ... (\n, \r, U+2028, or U+2029)
		if c == '/' && i+1 < n && s[i+1] == '/' {
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				if s[i] == 0xE2 && i+2 < n && s[i+1] == 0x80 && (s[i+2] == 0xA8 || s[i+2] == 0xA9) {
					i += 3
					break
				}
				i++
			}
			sb.WriteByte(' ')
			continue
		}
		// Block comment: /* ... */
		if c == '/' && i+1 < n && s[i+1] == '*' {
			end := strings.Index(s[i+2:], "*/")
			if end < 0 {
				return "", fmt.Errorf("fabriq: cypher query has unclosed block comment")
			}
			i += 2 + end + 2
			sb.WriteByte(' ')
			continue
		}
		// String literals: '...' or "..." (supporting backslash and doubled-quote escapes).
		if c == '\'' || c == '"' {
			quote := c
			i++
			closed := false
			for i < n {
				ch := s[i]
				if ch == '\\' && i+1 < n {
					i += 2
					continue
				}
				if ch == quote {
					if i+1 < n && s[i+1] == quote {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", fmt.Errorf("fabriq: cypher query has unclosed string literal")
			}
			sb.WriteByte(' ')
			continue
		}
		// Backtick-quoted identifier: `...` (supporting doubled backticks).
		if c == '`' {
			i++
			closed := false
			for i < n {
				if s[i] == '`' {
					if i+1 < n && s[i+1] == '`' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", fmt.Errorf("fabriq: cypher query has unclosed backtick identifier")
			}
			sb.WriteByte(' ')
			continue
		}
		sb.WriteByte(c)
		i++
	}
	return sb.String(), nil
}
