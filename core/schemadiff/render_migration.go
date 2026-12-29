package schemadiff

import (
	"bytes"
	"fmt"
	"go/format"
	"strings"
	"unicode"
)

// RenderOptions configures Grove Go migration file rendering.
type RenderOptions struct {
	// Package is the output Go package name (default "migrations").
	Package string
	// VarName overrides the generated migration variable name.
	VarName string
	// Name is the migration name registered with Grove (required).
	Name string
	// Version is the migration version string (required).
	Version string
	// Comment is an optional human-readable migration comment.
	Comment string
	// ConcurrentIndexes emits CREATE INDEX CONCURRENTLY IF NOT EXISTS for ChangeAddIndex.
	ConcurrentIndexes bool
}

type renderedStmt struct {
	note string
	sql  string
}

// RenderMigration renders plan as a gofmt-clean Grove Go migration file with
// RLS policies and indexes included for new tables.
func RenderMigration(plan Plan, opts RenderOptions) ([]byte, error) {
	if opts.Package == "" {
		opts.Package = "migrations"
	}
	if !validGoIdent(opts.Package) {
		return nil, fmt.Errorf("schemadiff: invalid package name %q", opts.Package)
	}
	if opts.Name == "" {
		return nil, fmt.Errorf("schemadiff: migration name is required")
	}
	if opts.Version == "" {
		return nil, fmt.Errorf("schemadiff: migration version is required")
	}
	varName := opts.VarName
	if varName == "" {
		varName = "migration" + sanitizeAlnum(opts.Version) + toPascal(opts.Name)
	}
	if !validGoIdent(varName) {
		return nil, fmt.Errorf("schemadiff: invalid migration variable name %q", varName)
	}

	var upStmts []renderedStmt
	var downStmts []renderedStmt
	for _, c := range plan.Changes {
		if err := validateChangeIdents(c); err != nil {
			return nil, err
		}
		up, down := changeSQL(c, opts.ConcurrentIndexes)
		upStmts = append(upStmts, up...)
		downStmts = append(downStmts, down...)
	}

	var buf bytes.Buffer
	fmt.Fprintf(&buf, "package %s\n\n", opts.Package)
	buf.WriteString("import (\n\t\"context\"\n\n\t\"github.com/xraph/grove/migrate\"\n)\n\n")
	fmt.Fprintf(&buf, "var %s = &migrate.Migration{\n", varName)
	fmt.Fprintf(&buf, "\tName:    %q,\n", opts.Name)
	fmt.Fprintf(&buf, "\tVersion: %q,\n", opts.Version)
	if opts.Comment != "" {
		fmt.Fprintf(&buf, "\tComment: %q,\n", opts.Comment)
	}

	useExecAll := opts.Package == "migrations"
	writeMigrationFn(&buf, "Up", upStmts, useExecAll)
	writeMigrationFn(&buf, "Down", downStmts, useExecAll)
	buf.WriteString("}\n")

	formatted, err := format.Source(buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("schemadiff: format migration: %w", err)
	}
	return formatted, nil
}

func writeMigrationFn(buf *bytes.Buffer, field string, stmts []renderedStmt, useExecAll bool) {
	if len(stmts) == 0 {
		fmt.Fprintf(buf, "\t%s: func(_ context.Context, _ migrate.Executor) error { return nil },\n", field)
		return
	}
	fmt.Fprintf(buf, "\t%s: func(ctx context.Context, exec migrate.Executor) error {\n", field)
	buf.WriteString("\t\tstmts := []string{\n")
	for _, st := range stmts {
		if st.note != "" {
			fmt.Fprintf(buf, "\t\t\t// %s\n", st.note)
		}
		if st.sql != "" {
			fmt.Fprintf(buf, "\t\t\t%s,\n", quoteSQL(st.sql))
		}
	}
	buf.WriteString("\t\t}\n")
	if useExecAll {
		buf.WriteString("\t\treturn execAll(ctx, exec, stmts)\n")
	} else {
		buf.WriteString("\t\tfor _, stmt := range stmts {\n\t\t\tif _, err := exec.Exec(ctx, stmt); err != nil {\n\t\t\t\treturn err\n\t\t\t}\n\t\t}\n\t\treturn nil\n")
	}
	buf.WriteString("\t},\n")
}

func quoteSQL(s string) string {
	if !strings.ContainsRune(s, '`') {
		return "`" + s + "`"
	}
	return fmt.Sprintf("%q", s)
}

func changeSQL(c Change, concurrentIdx bool) (up, down []renderedStmt) {
	note := safetyNote(c)
	switch c.Kind {
	case ChangeAddTable:
		if c.NewTable == nil {
			return nil, nil
		}
		tbl := *c.NewTable
		colDefs := make([]string, 0, len(tbl.Columns))
		for _, col := range tbl.Columns {
			colDefs = append(colDefs, columnDef(col))
		}
		up = append(up, renderedStmt{
			sql: fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (\n\t%s\n)", tbl.Name, strings.Join(colDefs, ",\n\t")),
		})
		for _, idx := range tbl.Indexes {
			up = append(up, renderedStmt{sql: createIndexSQL(tbl.Name, idx, false)})
		}
		if tbl.RLSEnabled {
			up = append(up, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY", tbl.Name)})
		}
		if tbl.RLSForced {
			up = append(up, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s FORCE ROW LEVEL SECURITY", tbl.Name)})
		}
		for _, pol := range tbl.RLSPolicies {
			up = append(up, policyStmts(tbl.Name, pol)...)
		}
		down = append(down, renderedStmt{sql: fmt.Sprintf("DROP TABLE IF EXISTS %s", tbl.Name)})

	case ChangeDropTable:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("DROP TABLE IF EXISTS %s", c.Table)})
		down = append(down, renderedStmt{note: fmt.Sprintf("irreversible: table %s must be restored from backup", c.Table)})

	case ChangeAddColumn:
		if c.To == nil {
			return nil, nil
		}
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s", c.Table, columnDef(*c.To))})
		down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s DROP COLUMN IF EXISTS %s", c.Table, c.Column)})

	case ChangeDropColumn:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s DROP COLUMN IF EXISTS %s", c.Table, c.Column)})
		down = append(down, renderedStmt{note: fmt.Sprintf("irreversible: column %s.%s data cannot be restored automatically", c.Table, c.Column)})

	case ChangeAlterType:
		if c.To == nil {
			return nil, nil
		}
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s TYPE %s", c.Table, c.Column, NormalizeType(c.To.Type))})
		down = append(down, renderedStmt{note: fmt.Sprintf("irreversible: verify conversion before reverting %s.%s", c.Table, c.Column)})

	case ChangeSetNotNull:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET NOT NULL", c.Table, c.Column)})
		down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", c.Table, c.Column)})

	case ChangeDropNotNull:
		up = append(up, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP NOT NULL", c.Table, c.Column)})
		down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET NOT NULL", c.Table, c.Column)})

	case ChangeSetDefault:
		if c.To == nil {
			return nil, nil
		}
		up = append(up, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s", c.Table, c.Column, c.To.Default)})
		if c.From != nil && c.From.Default != "" {
			down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s", c.Table, c.Column, c.From.Default)})
		} else {
			down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT", c.Table, c.Column)})
		}

	case ChangeDropDefault:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s DROP DEFAULT", c.Table, c.Column)})
		if c.From != nil && c.From.Default != "" {
			down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s SET DEFAULT %s", c.Table, c.Column, c.From.Default)})
		}

	case ChangeAddIndex:
		if c.NewIndex == nil {
			return nil, nil
		}
		up = append(up, renderedStmt{sql: createIndexSQL(c.Table, *c.NewIndex, concurrentIdx)})
		down = append(down, renderedStmt{sql: fmt.Sprintf("DROP INDEX IF EXISTS %s", c.Index)})

	case ChangeDropIndex:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("DROP INDEX IF EXISTS %s", c.Index)})
		down = append(down, renderedStmt{note: fmt.Sprintf("recreate index %s manually if rolling back", c.Index)})

	case ChangeEnableRLS:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s ENABLE ROW LEVEL SECURITY", c.Table)})
		down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s DISABLE ROW LEVEL SECURITY", c.Table)})

	case ChangeForceRLS:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("ALTER TABLE %s FORCE ROW LEVEL SECURITY", c.Table)})
		down = append(down, renderedStmt{sql: fmt.Sprintf("ALTER TABLE %s NO FORCE ROW LEVEL SECURITY", c.Table)})

	case ChangeAddRLSPolicy:
		pol := Policy{Name: c.Policy, Using: defaultTenantPolicyUsing, WithCheck: defaultTenantPolicyWithCheck}
		if c.NewPolicy != nil {
			pol = *c.NewPolicy
		}
		up = append(up, policyStmts(c.Table, pol)...)
		down = append(down, renderedStmt{sql: fmt.Sprintf("DROP POLICY IF EXISTS %s ON %s", pol.Name, c.Table)})

	case ChangeDropRLSPolicy:
		up = append(up, renderedStmt{note: note, sql: fmt.Sprintf("DROP POLICY IF EXISTS %s ON %s", c.Policy, c.Table)})
		down = append(down, renderedStmt{note: fmt.Sprintf("recreate policy %s on %s manually if rolling back", c.Policy, c.Table)})
	}
	return up, down
}

func safetyNote(c Change) string {
	if c.Safety == SafetySafe {
		return ""
	}
	return fmt.Sprintf("%s (%s): %s", strings.ToUpper(string(c.Safety)), c.Phase, c.Reason)
}

func columnDef(col Column) string {
	var b strings.Builder
	b.WriteString(col.Name)
	b.WriteByte(' ')
	b.WriteString(NormalizeType(col.Type))
	if col.IsPK {
		b.WriteString(" PRIMARY KEY")
	} else if col.NotNull {
		b.WriteString(" NOT NULL")
	}
	if col.Default != "" {
		b.WriteString(" DEFAULT ")
		b.WriteString(col.Default)
	}
	return b.String()
}

func createIndexSQL(table string, idx Index, concurrent bool) string {
	var b strings.Builder
	b.WriteString("CREATE ")
	if idx.Unique {
		b.WriteString("UNIQUE ")
	}
	b.WriteString("INDEX ")
	if concurrent {
		b.WriteString("CONCURRENTLY ")
	}
	fmt.Fprintf(&b, "IF NOT EXISTS %s ON %s (%s)", idx.Name, table, strings.Join(idx.Columns, ", "))
	if idx.Where != "" {
		b.WriteString(" WHERE ")
		b.WriteString(idx.Where)
	}
	return b.String()
}

func policyStmts(table string, pol Policy) []renderedStmt {
	usingExpr := pol.Using
	if usingExpr == "" {
		usingExpr = defaultTenantPolicyUsing
	}
	withCheck := pol.WithCheck
	if withCheck == "" {
		withCheck = defaultTenantPolicyWithCheck
	}
	return []renderedStmt{
		{sql: fmt.Sprintf("DROP POLICY IF EXISTS %s ON %s", pol.Name, table)},
		{sql: fmt.Sprintf("CREATE POLICY %s ON %s USING (%s) WITH CHECK (%s)", pol.Name, table, usingExpr, withCheck)},
	}
}

func validateChangeIdents(c Change) error {
	if !validIdent(c.Table) {
		return fmt.Errorf("schemadiff: invalid table identifier %q", c.Table)
	}
	if c.Column != "" && !validIdent(c.Column) {
		return fmt.Errorf("schemadiff: invalid column identifier %q", c.Column)
	}
	if c.Index != "" && !validIdent(c.Index) {
		return fmt.Errorf("schemadiff: invalid index identifier %q", c.Index)
	}
	if c.Policy != "" && !validIdent(c.Policy) {
		return fmt.Errorf("schemadiff: invalid policy identifier %q", c.Policy)
	}
	if c.NewTable != nil {
		if !validIdent(c.NewTable.Name) {
			return fmt.Errorf("schemadiff: invalid table identifier %q", c.NewTable.Name)
		}
		for _, col := range c.NewTable.Columns {
			if !validIdent(col.Name) {
				return fmt.Errorf("schemadiff: invalid column identifier %q", col.Name)
			}
		}
		for _, idx := range c.NewTable.Indexes {
			if err := validateIndexIdents(idx); err != nil {
				return err
			}
		}
		for _, pol := range c.NewTable.RLSPolicies {
			if !validIdent(pol.Name) {
				return fmt.Errorf("schemadiff: invalid policy identifier %q", pol.Name)
			}
		}
	}
	if c.NewIndex != nil {
		if err := validateIndexIdents(*c.NewIndex); err != nil {
			return err
		}
	}
	if c.NewPolicy != nil && !validIdent(c.NewPolicy.Name) {
		return fmt.Errorf("schemadiff: invalid policy identifier %q", c.NewPolicy.Name)
	}
	return nil
}

func validateIndexIdents(idx Index) error {
	if !validIdent(idx.Name) {
		return fmt.Errorf("schemadiff: invalid index identifier %q", idx.Name)
	}
	for _, col := range idx.Columns {
		if !validIdent(col) {
			return fmt.Errorf("schemadiff: invalid index column identifier %q", col)
		}
	}
	return nil
}

func sanitizeAlnum(s string) string {
	var b strings.Builder
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func toPascal(s string) string {
	parts := strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	var b strings.Builder
	for _, p := range parts {
		if p == "" {
			continue
		}
		r := []rune(p)
		r[0] = unicode.ToUpper(r[0])
		b.WriteString(string(r))
	}
	return b.String()
}
