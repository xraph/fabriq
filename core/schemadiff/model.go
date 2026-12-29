// Package schemadiff converts a fabriq registry into a canonical relational
// schema, diffs desired against actual database snapshots, classifies every
// change under expand/migrate/contract safety rules, and renders Grove Go
// migration files. It is a pure core package with zero driver dependencies.
package schemadiff

import (
	"go/token"
	"regexp"
	"strings"
)

const (
	defaultTenantPolicyName      = "tenant_isolation"
	defaultTenantPolicyUsing     = "tenant_id = current_setting('app.tenant_id', true)"
	defaultTenantPolicyWithCheck = "tenant_id = current_setting('app.tenant_id', true)"
	scopeAwarePolicyUsing        = "tenant_id = current_setting('app.tenant_id', true) AND (current_setting('app.scope_id', true) = '' OR scope_id IS NULL OR scope_id = current_setting('app.scope_id', true))"
)

var identPattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)

func validIdent(s string) bool { return identPattern.MatchString(s) }

func validGoIdent(s string) bool { return token.IsIdentifier(s) && !token.IsKeyword(s) }

var pgCastPattern = regexp.MustCompile(`^(.*)::\s*[a-zA-Z_][a-zA-Z0-9_ ]*(\[\])?$`)

// Schema is a canonical, engine-neutral snapshot of relational tables.
type Schema struct {
	Tables []Table `json:"tables"`
}

// DesiredSchema is the relational shape derived from a registry.Registry.
type DesiredSchema Schema

// ActualSchema is the relational shape observed from a live database.
type ActualSchema Schema

// Table describes one relational table, its indexes, and its RLS posture.
type Table struct {
	Name        string   `json:"name"`
	Columns     []Column `json:"columns"`
	Indexes     []Index  `json:"indexes,omitempty"`
	PrimaryKey  []string `json:"primary_key,omitempty"`
	RLSEnabled  bool     `json:"rls_enabled"`
	RLSForced   bool     `json:"rls_forced"`
	RLSPolicies []Policy `json:"rls_policies,omitempty"`
	HasScope    bool     `json:"has_scope,omitempty"`
}

// Column describes one physical column of a table.
type Column struct {
	Name    string `json:"name"`
	Type    string `json:"type"`
	NotNull bool   `json:"not_null"`
	Default string `json:"default,omitempty"`
	IsPK    bool   `json:"is_pk,omitempty"`
	Unique  bool   `json:"unique,omitempty"`
}

// Index describes one secondary or unique index on a table.
type Index struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
	Unique  bool     `json:"unique,omitempty"`
	Where   string   `json:"where,omitempty"`
}

// Policy describes one Postgres row-level security policy.
type Policy struct {
	Name      string `json:"name"`
	Using     string `json:"using,omitempty"`
	WithCheck string `json:"with_check,omitempty"`
}

// Safety classifies the operational risk of applying a schema change.
type Safety string

const (
	// SafetySafe marks additive or constraint-relaxing changes safe for online rollout.
	SafetySafe Safety = "safe"
	// SafetyWarning marks changes requiring operator review or precondition verification.
	SafetyWarning Safety = "warning"
	// SafetyBreaking marks destructive or lock-heavy changes that break running code or data.
	SafetyBreaking Safety = "breaking"
)

// Phase classifies where a change sits in the expand/migrate/contract lifecycle.
type Phase string

const (
	// PhaseExpand adds new nullable/defaulted structures compatible with old and new code.
	PhaseExpand Phase = "expand"
	// PhaseMigrate transitions data or types while bridging old and new shapes.
	PhaseMigrate Phase = "migrate"
	// PhaseContract removes or tightens obsolete structures after rollout completes.
	PhaseContract Phase = "contract"
)

// ChangeKind identifies one structural delta between desired and actual schemas.
type ChangeKind string

const (
	// ChangeAddTable creates a missing table.
	ChangeAddTable ChangeKind = "add_table"
	// ChangeDropTable removes an extra table.
	ChangeDropTable ChangeKind = "drop_table"
	// ChangeAddColumn adds a missing column.
	ChangeAddColumn ChangeKind = "add_column"
	// ChangeDropColumn removes an extra column.
	ChangeDropColumn ChangeKind = "drop_column"
	// ChangeAlterType changes an existing column's SQL type in place.
	ChangeAlterType ChangeKind = "alter_column_type"
	// ChangeSetNotNull adds a NOT NULL constraint to a nullable column.
	ChangeSetNotNull ChangeKind = "set_not_null"
	// ChangeDropNotNull drops a NOT NULL constraint from a column.
	ChangeDropNotNull ChangeKind = "drop_not_null"
	// ChangeSetDefault sets or changes a column's DEFAULT expression.
	ChangeSetDefault ChangeKind = "set_default"
	// ChangeDropDefault removes a column's DEFAULT expression.
	ChangeDropDefault ChangeKind = "drop_default"
	// ChangeAddIndex creates a missing index.
	ChangeAddIndex ChangeKind = "add_index"
	// ChangeDropIndex removes an extra index.
	ChangeDropIndex ChangeKind = "drop_index"
	// ChangeEnableRLS enables row-level security on a table.
	ChangeEnableRLS ChangeKind = "enable_rls"
	// ChangeForceRLS forces row-level security for table owners.
	ChangeForceRLS ChangeKind = "force_rls"
	// ChangeAddRLSPolicy creates a missing RLS policy.
	ChangeAddRLSPolicy ChangeKind = "add_rls_policy"
	// ChangeDropRLSPolicy removes an extra RLS policy.
	ChangeDropRLSPolicy ChangeKind = "drop_rls_policy"
)

// Change describes one schema delta with its safety classification.
type Change struct {
	Kind      ChangeKind `json:"kind"`
	Table     string     `json:"table"`
	Column    string     `json:"column,omitempty"`
	Index     string     `json:"index,omitempty"`
	Policy    string     `json:"policy,omitempty"`
	From      *Column    `json:"from,omitempty"`
	To        *Column    `json:"to,omitempty"`
	NewTable  *Table     `json:"new_table,omitempty"`
	NewIndex  *Index     `json:"new_index,omitempty"`
	NewPolicy *Policy    `json:"new_policy,omitempty"`
	Safety    Safety     `json:"safety"`
	Phase     Phase      `json:"phase"`
	Reason    string     `json:"reason"`
}

// Plan holds the ordered list of changes from Diff.
type Plan struct {
	Changes []Change `json:"changes"`
}

// Empty reports whether the plan contains no schema changes.
func (p Plan) Empty() bool { return len(p.Changes) == 0 }

// MaxSafety returns the highest safety severity across all changes in the plan.
// An empty plan reports SafetySafe.
func (p Plan) MaxSafety() Safety {
	maxLvl := SafetySafe
	for _, c := range p.Changes {
		if c.Safety.Rank() > maxLvl.Rank() {
			maxLvl = c.Safety
		}
	}
	return maxLvl
}

// HasBreaking reports whether any change in the plan is classified SafetyBreaking.
func (p Plan) HasBreaking() bool { return p.MaxSafety() == SafetyBreaking }

// BySafety returns all changes in the plan matching the given safety level.
func (p Plan) BySafety(s Safety) []Change {
	var out []Change
	for _, c := range p.Changes {
		if c.Safety == s {
			out = append(out, c)
		}
	}
	return out
}

// Rank returns the ordinal severity of s (0 unknown, 1 safe, 2 warning, 3 breaking).
func (s Safety) Rank() int {
	switch s {
	case SafetyBreaking:
		return 3
	case SafetyWarning:
		return 2
	case SafetySafe:
		return 1
	default:
		return 0
	}
}

// NormalizeType canonicalizes common Postgres type aliases so grove tags and
// information_schema.columns.data_type compare equal.
func NormalizeType(raw string) string {
	s := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(raw))), " ")
	switch s {
	case "text":
		return "TEXT"
	case "int", "int4", "integer":
		return "INTEGER"
	case "int2", "smallint":
		return "SMALLINT"
	case "int8", "bigint":
		return "BIGINT"
	case "float4", "real":
		return "REAL"
	case "float8", "double precision":
		return "DOUBLE PRECISION"
	case "bool", "boolean":
		return "BOOLEAN"
	case "timestamptz", "timestamp with time zone":
		return "TIMESTAMPTZ"
	case "timestamp", "timestamp without time zone":
		return "TIMESTAMP"
	case "character varying", "varchar":
		return "VARCHAR"
	case "jsonb":
		return "JSONB"
	case "json":
		return "JSON"
	case "uuid":
		return "UUID"
	case "bytea":
		return "BYTEA"
	case "numeric", "decimal":
		return "NUMERIC"
	case "date":
		return "DATE"
	default:
		return strings.ToUpper(s)
	}
}

// NormalizeDefault canonicalizes common Postgres default expressions so
// information_schema defaults (e.g. ”::text, ('open'::character varying),
// FALSE, NOW()) compare equal to migration/tag expressions.
func NormalizeDefault(raw string) string {
	s := unwrapOuterParens(strings.TrimSpace(raw))
	if m := pgCastPattern.FindStringSubmatch(s); m != nil {
		base := strings.TrimSpace(m[1])
		if isSimpleLiteral(base) {
			s = unwrapOuterParens(base)
		}
	}
	switch strings.ToLower(s) {
	case "true", "false", "null", "now()", "current_timestamp":
		return strings.ToLower(s)
	default:
		return s
	}
}

// NormalizePredicate canonicalizes SQL index WHERE predicates by trimming
// whitespace, collapsing internal whitespace runs, and unwrapping balanced
// outer parentheses added by Postgres pg_indexes.
func NormalizePredicate(raw string) string {
	s := strings.Join(strings.Fields(strings.TrimSpace(raw)), " ")
	return strings.TrimSpace(unwrapOuterParens(s))
}

func unwrapOuterParens(s string) string {
	for len(s) >= 2 && s[0] == '(' && s[len(s)-1] == ')' {
		depth := 0
		inQuote := false
		wrapsWhole := true
		for i := 0; i < len(s); i++ {
			ch := s[i]
			if inQuote {
				if ch == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i++
						continue
					}
					inQuote = false
				}
				continue
			}
			switch ch {
			case '\'':
				inQuote = true
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 && i < len(s)-1 {
					wrapsWhole = false
				}
			}
			if !wrapsWhole {
				break
			}
		}
		if !wrapsWhole || depth != 0 || inQuote {
			break
		}
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}

func isSimpleLiteral(s string) bool {
	if s == "" {
		return false
	}
	if strings.EqualFold(s, "null") || strings.EqualFold(s, "true") || strings.EqualFold(s, "false") {
		return true
	}
	if len(s) >= 2 && s[0] == '\'' && s[len(s)-1] == '\'' {
		for i := 1; i < len(s)-1; i++ {
			if s[i] == '\'' {
				if i+1 < len(s)-1 && s[i+1] == '\'' {
					i++
					continue
				}
				return false
			}
		}
		return true
	}
	start := 0
	if s[0] == '-' || s[0] == '+' {
		start = 1
	}
	if start >= len(s) {
		return false
	}
	dotSeen := false
	for i := start; i < len(s); i++ {
		if s[i] == '.' && !dotSeen {
			dotSeen = true
			continue
		}
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
