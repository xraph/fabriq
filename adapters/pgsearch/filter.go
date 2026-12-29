package pgsearch

import (
	"fmt"
	"reflect"

	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
)

var sqlOps = map[query.Op]string{
	query.OpEq:    "=",
	query.OpNe:    "!=",
	query.OpGt:    ">",
	query.OpGte:   ">=",
	query.OpLt:    "<",
	query.OpLte:   "<=",
	query.OpLike:  "LIKE",
	query.OpILike: "ILIKE",
}

// condJSONBSQL translates an engine-neutral query.Cond into a parameterized
// Postgres expression over fabriq_pg_search_docs (structural columns for
// id/tenant_id/version; doc->>$N for JSONB fields).
func condJSONBSQL(c query.Cond, argN *int) (frag string, args []any, err error) {
	if c.IsGroup() {
		var out string
		var groupArgs []any
		for i, sub := range c.Or {
			sf, sa, serr := condJSONBSQL(sub, argN)
			if serr != nil {
				return "", nil, serr
			}
			if i > 0 {
				out += " OR "
			}
			out += sf
			groupArgs = append(groupArgs, sa...)
		}
		return "(" + out + ")", groupArgs, nil
	}

	ph := func() string {
		p := fmt.Sprintf("$%d", *argN)
		*argN++
		return p
	}

	if col, structural := structuralColumn(c.Column); structural {
		return structuralCondSQL(col, c, ph)
	}

	keyParam := ph()
	args = append(args, c.Column)

	switch c.Op {
	case query.OpIsNull:
		return fmt.Sprintf("(doc->%s IS NULL OR jsonb_typeof(doc->%s) = 'null')", keyParam, keyParam), args, nil
	case query.OpIsNotNull:
		return fmt.Sprintf("(doc->%s IS NOT NULL AND jsonb_typeof(doc->%s) <> 'null')", keyParam, keyParam), args, nil
	case query.OpIn:
		valParam := ph()
		args = append(args, stringifySlice(c.Value))
		return fmt.Sprintf("doc->>%s = ANY(%s)", keyParam, valParam), args, nil
	case query.OpNotIn:
		valParam := ph()
		args = append(args, stringifySlice(c.Value))
		return fmt.Sprintf("NOT (doc->>%s = ANY(%s))", keyParam, valParam), args, nil
	case query.OpGt, query.OpGte, query.OpLt, query.OpLte:
		op := sqlOps[c.Op]
		valParam := ph()
		if isNumeric(c.Value) {
			args = append(args, c.Value)
			return fmt.Sprintf("(CASE WHEN jsonb_typeof(doc->%s) = 'number' THEN (doc->>%s)::double precision END) %s %s",
				keyParam, keyParam, op, valParam), args, nil
		}
		args = append(args, fmt.Sprint(c.Value))
		return fmt.Sprintf("doc->>%s %s %s", keyParam, op, valParam), args, nil
	case query.OpEq, query.OpNe, query.OpLike, query.OpILike:
		op := sqlOps[c.Op]
		valParam := ph()
		args = append(args, fmt.Sprint(c.Value))
		return fmt.Sprintf("doc->>%s %s %s", keyParam, op, valParam), args, nil
	default:
		return "", nil, fmt.Errorf("fabriq: pgsearch unsupported filter operator %q", c.Op)
	}
}

func structuralColumn(col string) (string, bool) {
	switch col {
	case registry.ColumnID:
		return "doc_id", true
	case registry.ColumnTenant:
		return "tenant_id", true
	case registry.ColumnVersion:
		return "version", true
	default:
		return "", false
	}
}

func structuralCondSQL(col string, c query.Cond, ph func() string) (frag string, args []any, err error) {
	switch c.Op {
	case query.OpEq, query.OpNe, query.OpGt, query.OpGte, query.OpLt, query.OpLte, query.OpLike, query.OpILike:
		return fmt.Sprintf("%s %s %s", col, sqlOps[c.Op], ph()), []any{c.Value}, nil
	case query.OpIn:
		return fmt.Sprintf("%s = ANY(%s)", col, ph()), []any{c.Value}, nil
	case query.OpNotIn:
		return fmt.Sprintf("NOT (%s = ANY(%s))", col, ph()), []any{c.Value}, nil
	case query.OpIsNull:
		return fmt.Sprintf("%s IS NULL", col), nil, nil
	case query.OpIsNotNull:
		return fmt.Sprintf("%s IS NOT NULL", col), nil, nil
	default:
		return "", nil, fmt.Errorf("fabriq: pgsearch unsupported filter operator %q", c.Op)
	}
}

func sortExpr(col string, argN *int) (expr string, args []any) {
	if s, ok := structuralColumn(col); ok {
		return s, nil
	}
	p := fmt.Sprintf("$%d", *argN)
	*argN++
	return "doc->>" + p, []any{col}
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

func stringifySlice(v any) []string {
	if ss, ok := v.([]string); ok {
		return ss
	}
	rv := reflect.ValueOf(v)
	if !rv.IsValid() || (rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array) {
		return []string{fmt.Sprint(v)}
	}
	out := make([]string, rv.Len())
	for i := range rv.Len() {
		out[i] = fmt.Sprint(rv.Index(i).Interface())
	}
	return out
}
