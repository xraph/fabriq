package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"

	"github.com/xraph/grove/driver"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/schemadiff"
)

type snapshotQuerier interface {
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
}

// SnapshotSchema reads tables, columns, indexes, and RLS metadata for
// schemaName (default "public") from Postgres catalog views into a
// schemadiff.ActualSchema.
func (a *Adapter) SnapshotSchema(ctx context.Context, schemaName string) (schemadiff.ActualSchema, error) {
	if a == nil || a.pg == nil {
		return schemadiff.ActualSchema{}, fmt.Errorf("fabriq: postgres adapter is not open")
	}
	if schemaName == "" {
		schemaName = "public"
	}
	if !ddlValid(schemaName) {
		return schemadiff.ActualSchema{}, fmt.Errorf("fabriq: invalid schema name %q", schemaName)
	}
	return snapshotSchema(ctx, a.pg, schemaName)
}

func snapshotSchema(ctx context.Context, q snapshotQuerier, schemaName string) (schemadiff.ActualSchema, error) {
	if schemaName == "" {
		schemaName = "public"
	}
	byName, order, err := loadSnapshotTables(ctx, q, schemaName)
	if err != nil {
		return schemadiff.ActualSchema{}, err
	}
	if len(order) == 0 {
		return schemadiff.ActualSchema{}, nil
	}
	if cerr := loadSnapshotColumns(ctx, q, schemaName, byName); cerr != nil {
		return schemadiff.ActualSchema{}, cerr
	}
	if ierr := loadSnapshotIndexes(ctx, q, schemaName, byName); ierr != nil {
		return schemadiff.ActualSchema{}, ierr
	}
	if perr := loadSnapshotPolicies(ctx, q, schemaName, byName); perr != nil {
		return schemadiff.ActualSchema{}, perr
	}

	tables := make([]schemadiff.Table, 0, len(order))
	for _, name := range order {
		tbl := *byName[name]
		sort.Slice(tbl.Indexes, func(i, j int) bool { return tbl.Indexes[i].Name < tbl.Indexes[j].Name })
		sort.Slice(tbl.RLSPolicies, func(i, j int) bool { return tbl.RLSPolicies[i].Name < tbl.RLSPolicies[j].Name })
		tables = append(tables, tbl)
	}
	return schemadiff.ActualSchema{Tables: tables}, nil
}

func loadSnapshotTables(ctx context.Context, q snapshotQuerier, schemaName string) (byName map[string]*schemadiff.Table, order []string, err error) {
	const sqlTables = `SELECT c.relname, c.relrowsecurity, c.relforcerowsecurity
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relkind IN ('r', 'p')
		ORDER BY c.relname`
	rows, qerr := q.Query(ctx, sqlTables, schemaName)
	if qerr != nil {
		return nil, nil, fmt.Errorf("fabriq: snapshot tables query: %w", qerr)
	}
	defer func() { _ = rows.Close() }()

	byName = map[string]*schemadiff.Table{}
	for rows.Next() {
		var name string
		var rlsEnabled, rlsForced bool
		if serr := rows.Scan(&name, &rlsEnabled, &rlsForced); serr != nil {
			return nil, nil, fmt.Errorf("fabriq: snapshot tables scan: %w", serr)
		}
		byName[name] = &schemadiff.Table{
			Name:       name,
			RLSEnabled: rlsEnabled,
			RLSForced:  rlsForced,
		}
		order = append(order, name)
	}
	if rerr := rows.Err(); rerr != nil {
		return nil, nil, fmt.Errorf("fabriq: snapshot tables rows: %w", rerr)
	}
	return byName, order, nil
}

func loadSnapshotColumns(ctx context.Context, q snapshotQuerier, schemaName string, byName map[string]*schemadiff.Table) error {
	const sqlCols = `SELECT table_name, column_name, data_type, udt_name, is_nullable, column_default
		FROM information_schema.columns
		WHERE table_schema = $1
		ORDER BY table_name, ordinal_position`
	rows, err := q.Query(ctx, sqlCols, schemaName)
	if err != nil {
		return fmt.Errorf("fabriq: snapshot columns query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var tblName, colName, dataType, udtName, isNullable string
		var colDefault sql.NullString
		if serr := rows.Scan(&tblName, &colName, &dataType, &udtName, &isNullable, &colDefault); serr != nil {
			return fmt.Errorf("fabriq: snapshot columns scan: %w", serr)
		}
		tbl, ok := byName[tblName]
		if !ok {
			continue
		}
		if colName == registry.ColumnScope {
			tbl.HasScope = true
		}
		def := ""
		if colDefault.Valid {
			def = schemadiff.NormalizeDefault(colDefault.String)
		}
		tbl.Columns = append(tbl.Columns, schemadiff.Column{
			Name:    colName,
			Type:    snapshotColumnType(dataType, udtName),
			NotNull: isNullable != "YES",
			Default: def,
		})
	}
	if rerr := rows.Err(); rerr != nil {
		return fmt.Errorf("fabriq: snapshot columns rows: %w", rerr)
	}
	return nil
}

func snapshotColumnType(dataType, udtName string) string {
	switch strings.ToUpper(strings.TrimSpace(dataType)) {
	case "ARRAY":
		return schemadiff.NormalizeType(strings.TrimPrefix(udtName, "_")) + "[]"
	case "USER-DEFINED":
		return schemadiff.NormalizeType(udtName)
	default:
		return schemadiff.NormalizeType(dataType)
	}
}

func loadSnapshotIndexes(ctx context.Context, q snapshotQuerier, schemaName string, byName map[string]*schemadiff.Table) error {
	const sqlIndexes = `SELECT i.tablename, i.indexname, i.indexdef, COALESCE(ix.indisprimary, false)
		FROM pg_indexes i
		LEFT JOIN pg_namespace n ON n.nspname = i.schemaname
		LEFT JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = i.indexname
		LEFT JOIN pg_index ix ON ix.indexrelid = c.oid
		WHERE i.schemaname = $1
		ORDER BY i.tablename, i.indexname`
	rows, err := q.Query(ctx, sqlIndexes, schemaName)
	if err != nil {
		return fmt.Errorf("fabriq: snapshot indexes query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var tblName, idxName, idxDef string
		var isPrimary bool
		if serr := rows.Scan(&tblName, &idxName, &idxDef, &isPrimary); serr != nil {
			return fmt.Errorf("fabriq: snapshot indexes scan: %w", serr)
		}
		tbl, ok := byName[tblName]
		if !ok {
			continue
		}
		uniq, cols, where := parseIndexDef(idxDef)
		if isPrimary || idxName == tblName+"_pkey" {
			tbl.PrimaryKey = cols
			pkSet := make(map[string]bool, len(cols))
			for _, pk := range cols {
				pkSet[pk] = true
			}
			for i := range tbl.Columns {
				if pkSet[tbl.Columns[i].Name] {
					tbl.Columns[i].IsPK = true
				}
			}
			continue
		}
		tbl.Indexes = append(tbl.Indexes, schemadiff.Index{
			Name:    idxName,
			Columns: cols,
			Unique:  uniq,
			Where:   schemadiff.NormalizePredicate(where),
		})
	}
	if rerr := rows.Err(); rerr != nil {
		return fmt.Errorf("fabriq: snapshot indexes rows: %w", rerr)
	}
	return nil
}

func loadSnapshotPolicies(ctx context.Context, q snapshotQuerier, schemaName string, byName map[string]*schemadiff.Table) error {
	const sqlPolicies = `SELECT tablename, policyname, qual, with_check
		FROM pg_policies
		WHERE schemaname = $1
		ORDER BY tablename, policyname`
	rows, err := q.Query(ctx, sqlPolicies, schemaName)
	if err != nil {
		return fmt.Errorf("fabriq: snapshot policies query: %w", err)
	}
	defer func() { _ = rows.Close() }()

	for rows.Next() {
		var tblName, polName string
		var qual, withCheck sql.NullString
		if serr := rows.Scan(&tblName, &polName, &qual, &withCheck); serr != nil {
			return fmt.Errorf("fabriq: snapshot policies scan: %w", serr)
		}
		tbl, ok := byName[tblName]
		if !ok {
			continue
		}
		tbl.RLSPolicies = append(tbl.RLSPolicies, schemadiff.Policy{
			Name:      polName,
			Using:     strings.TrimSpace(qual.String),
			WithCheck: strings.TrimSpace(withCheck.String),
		})
	}
	if rerr := rows.Err(); rerr != nil {
		return fmt.Errorf("fabriq: snapshot policies rows: %w", rerr)
	}
	return nil
}

// parseIndexDef extracts uniqueness, column names, and any trailing WHERE
// predicate from a Postgres pg_indexes.indexdef statement.
func parseIndexDef(def string) (unique bool, cols []string, where string) {
	trimmed := strings.TrimSpace(def)
	upper := strings.ToUpper(trimmed)
	unique = strings.HasPrefix(upper, "CREATE UNIQUE INDEX ")

	onIdx := strings.Index(upper, " ON ")
	if onIdx < 0 {
		return unique, nil, ""
	}
	rest := trimmed[onIdx+4:]
	openIdx := strings.IndexByte(rest, '(')
	if openIdx < 0 {
		return unique, nil, ""
	}
	depth := 0
	closeIdx := -1
	for i := openIdx; i < len(rest); i++ {
		switch rest[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				closeIdx = i
			}
		}
		if closeIdx >= 0 {
			break
		}
	}
	if closeIdx < 0 {
		return unique, nil, ""
	}

	cols = splitIndexColumns(rest[openIdx+1 : closeIdx])
	tail := strings.TrimSpace(rest[closeIdx+1:])
	if whereIdx := strings.Index(strings.ToUpper(tail), "WHERE "); whereIdx >= 0 {
		where = strings.TrimSpace(tail[whereIdx+6:])
	}
	return unique, cols, where
}

func splitIndexColumns(raw string) []string {
	var parts []string
	depth := 0
	start := 0
	for i := 0; i < len(raw); i++ {
		switch raw[i] {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				parts = append(parts, raw[start:i])
				start = i + 1
			}
		}
	}
	parts = append(parts, raw[start:])

	cols := make([]string, 0, len(parts))
	for _, p := range parts {
		token := strings.TrimSpace(p)
		if token == "" {
			continue
		}
		if token[0] == '"' {
			if end := strings.IndexByte(token[1:], '"'); end >= 0 {
				cols = append(cols, token[1:1+end])
				continue
			}
		}
		fields := strings.Fields(token)
		if len(fields) > 0 {
			cols = append(cols, fields[0])
		}
	}
	return cols
}
