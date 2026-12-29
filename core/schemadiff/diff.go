package schemadiff

import (
	"slices"
	"sort"
	"strings"
)

// DiffOptions customizes how Diff compares desired and actual schemas.
type DiffOptions struct {
	// IgnoreTable skips a table completely (on both sides) when it returns true.
	IgnoreTable func(name string) bool
	// IgnoreExtraTable skips a table only when it is absent from desired and
	// present in actual (e.g. infra tables like fabriq_outbox that must not
	// suppress desired entity tables sharing the fabriq_ prefix).
	IgnoreExtraTable func(name string) bool
}

// Diff compares desired against actual and returns a classified, deterministic Plan.
func Diff(desired DesiredSchema, actual ActualSchema) Plan {
	return DiffWithOptions(desired, actual, DiffOptions{})
}

// DiffWithOptions compares desired against actual using opts and returns a
// classified, deterministic Plan.
func DiffWithOptions(desired DesiredSchema, actual ActualSchema, opts DiffOptions) Plan {
	wantTables := indexTables(desired.Tables, opts.IgnoreTable)
	haveTables := indexTables(actual.Tables, opts.IgnoreTable)

	names := sortedUnionKeys(wantTables, haveTables)
	var changes []Change
	add := func(c Change) {
		changes = append(changes, Classify(c))
	}

	for _, name := range names {
		want, inWant := wantTables[name]
		have, inHave := haveTables[name]

		switch {
		case inWant && !inHave:
			cp := want
			add(Change{Kind: ChangeAddTable, Table: name, NewTable: &cp})
		case !inWant && inHave:
			if opts.IgnoreExtraTable != nil && opts.IgnoreExtraTable(name) {
				continue
			}
			add(Change{Kind: ChangeDropTable, Table: name})
		default:
			diffTable(want, have, add)
		}
	}

	return Plan{Changes: changes}
}

func diffTable(want, have Table, add func(Change)) {
	diffColumns(want.Name, want.Columns, have.Columns, add)
	diffIndexes(want.Name, want.Indexes, have.Indexes, add)
	diffRLS(want, have, add)
}

func diffColumns(table string, wantCols, haveCols []Column, add func(Change)) {
	want := make(map[string]Column, len(wantCols))
	for _, c := range wantCols {
		want[c.Name] = c
	}
	have := make(map[string]Column, len(haveCols))
	for _, c := range haveCols {
		have[c.Name] = c
	}

	for _, colName := range sortedUnionKeys(want, have) {
		wc, inWant := want[colName]
		hc, inHave := have[colName]

		switch {
		case inWant && !inHave:
			to := wc
			add(Change{Kind: ChangeAddColumn, Table: table, Column: colName, To: &to})
		case !inWant && inHave:
			from := hc
			add(Change{Kind: ChangeDropColumn, Table: table, Column: colName, From: &from})
		default:
			if NormalizeType(wc.Type) != NormalizeType(hc.Type) {
				from, to := hc, wc
				add(Change{Kind: ChangeAlterType, Table: table, Column: colName, From: &from, To: &to})
			}
			if wc.NotNull && !hc.NotNull {
				from, to := hc, wc
				add(Change{Kind: ChangeSetNotNull, Table: table, Column: colName, From: &from, To: &to})
			} else if !wc.NotNull && hc.NotNull {
				from, to := hc, wc
				add(Change{Kind: ChangeDropNotNull, Table: table, Column: colName, From: &from, To: &to})
			}
			wd := NormalizeDefault(wc.Default)
			hd := NormalizeDefault(hc.Default)
			if wd != hd {
				from, to := hc, wc
				if wd == "" {
					add(Change{Kind: ChangeDropDefault, Table: table, Column: colName, From: &from, To: &to})
				} else {
					add(Change{Kind: ChangeSetDefault, Table: table, Column: colName, From: &from, To: &to})
				}
			}
		}
	}
}

func diffIndexes(table string, wantIdxs, haveIdxs []Index, add func(Change)) {
	pkIdx := table + "_pkey"
	want := make(map[string]Index, len(wantIdxs))
	for _, idx := range wantIdxs {
		if idx.Name == pkIdx {
			continue
		}
		want[idx.Name] = idx
	}
	have := make(map[string]Index, len(haveIdxs))
	for _, idx := range haveIdxs {
		if idx.Name == pkIdx {
			continue
		}
		have[idx.Name] = idx
	}

	for _, name := range sortedUnionKeys(want, have) {
		wi, inWant := want[name]
		hi, inHave := have[name]
		switch {
		case inWant && !inHave:
			cp := wi
			add(Change{Kind: ChangeAddIndex, Table: table, Index: name, NewIndex: &cp})
		case !inWant && inHave:
			add(Change{Kind: ChangeDropIndex, Table: table, Index: name})
		default:
			if wi.Unique != hi.Unique || !slices.Equal(wi.Columns, hi.Columns) || NormalizePredicate(wi.Where) != NormalizePredicate(hi.Where) {
				cp := wi
				add(Change{Kind: ChangeDropIndex, Table: table, Index: name})
				add(Change{Kind: ChangeAddIndex, Table: table, Index: name, NewIndex: &cp})
			}
		}
	}
}

func diffRLS(want, have Table, add func(Change)) {
	if want.RLSEnabled && !have.RLSEnabled {
		add(Change{Kind: ChangeEnableRLS, Table: want.Name})
	}
	if want.RLSForced && !have.RLSForced {
		add(Change{Kind: ChangeForceRLS, Table: want.Name})
	}
	wantPol := make(map[string]Policy, len(want.RLSPolicies))
	for _, p := range want.RLSPolicies {
		wantPol[p.Name] = p
	}
	havePol := make(map[string]Policy, len(have.RLSPolicies))
	for _, p := range have.RLSPolicies {
		havePol[p.Name] = p
	}
	for _, name := range sortedUnionKeys(wantPol, havePol) {
		wp, inWant := wantPol[name]
		hp, inHave := havePol[name]
		switch {
		case inWant && !inHave:
			cp := wp
			add(Change{Kind: ChangeAddRLSPolicy, Table: want.Name, Policy: name, NewPolicy: &cp})
		case !inWant && inHave:
			add(Change{Kind: ChangeDropRLSPolicy, Table: want.Name, Policy: name})
		case inWant && inHave && strings.Contains(wp.Using, "app.scope_id") && hp.Using != "" && !strings.Contains(hp.Using, "app.scope_id"):
			cp := wp
			add(Change{Kind: ChangeAddRLSPolicy, Table: want.Name, Policy: name, NewPolicy: &cp})
		}
	}
}

func indexTables(tables []Table, ignore func(string) bool) map[string]Table {
	out := make(map[string]Table, len(tables))
	for _, tbl := range tables {
		if ignore != nil && ignore(tbl.Name) {
			continue
		}
		out[tbl.Name] = tbl
	}
	return out
}

func sortedUnionKeys[V any](a, b map[string]V) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for k := range a {
		seen[k] = struct{}{}
		out = append(out, k)
	}
	for k := range b {
		if _, ok := seen[k]; !ok {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}
