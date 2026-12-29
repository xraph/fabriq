package schemadiff

import (
	"fmt"
	"reflect"
	"sort"
	"time"

	"github.com/xraph/grove/schema"

	"github.com/xraph/fabriq/core/registry"
)

var timeType = reflect.TypeOf(time.Time{})

// FromRegistry compiles every registered entity in reg (static Go models and
// dynamic schemas) into a deterministic DesiredSchema.
func FromRegistry(reg *registry.Registry) (DesiredSchema, error) {
	if reg == nil {
		return DesiredSchema{}, fmt.Errorf("schemadiff: registry is nil")
	}

	entities := reg.All()
	tables := make([]Table, 0, len(entities))
	for _, ent := range entities {
		var tbl Table
		var err error
		if ent.Binding.IsDynamic() {
			tbl = tableFromDynamic(ent)
		} else {
			tbl, err = tableFromModel(ent)
			if err != nil {
				return DesiredSchema{}, err
			}
		}
		sort.Slice(tbl.Indexes, func(i, j int) bool { return tbl.Indexes[i].Name < tbl.Indexes[j].Name })
		sort.Slice(tbl.RLSPolicies, func(i, j int) bool { return tbl.RLSPolicies[i].Name < tbl.RLSPolicies[j].Name })
		tables = append(tables, tbl)
	}

	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })
	return DesiredSchema{Tables: tables}, nil
}

func tableFromDynamic(ent *registry.Entity) Table {
	ds := ent.Spec.Schema
	cols := make([]Column, 0, len(ent.Binding.Columns))
	hasScope := false
	for _, name := range ent.Binding.Columns {
		dc, ok := ent.Binding.DynColumn(name)
		if !ok {
			continue
		}
		if name == registry.ColumnScope {
			hasScope = true
		}
		cols = append(cols, Column{
			Name:    name,
			Type:    dynamicSQLType(dc.Type),
			NotNull: dc.NotNull || name == registry.ColumnID,
			Default: NormalizeDefault(dc.Default),
			IsPK:    name == registry.ColumnID,
		})
	}

	idxs := make([]Index, 0, len(ds.Indexes)+1)
	seen := map[string]bool{}
	addIndex := func(idx Index) {
		if idx.Name == "" || seen[idx.Name] {
			return
		}
		seen[idx.Name] = true
		idxs = append(idxs, idx)
	}
	addIndex(Index{Name: ent.Binding.Table + "_tenant_idx", Columns: []string{registry.ColumnTenant}})
	for _, di := range ds.Indexes {
		cp := make([]string, len(di.Columns))
		copy(cp, di.Columns)
		addIndex(Index{Name: di.Name, Columns: cp, Unique: di.Unique})
	}

	return Table{
		Name:        ent.Binding.Table,
		Columns:     cols,
		Indexes:     idxs,
		PrimaryKey:  []string{registry.ColumnID},
		RLSEnabled:  true,
		RLSForced:   true,
		RLSPolicies: []Policy{tenantPolicy(hasScope)},
		HasScope:    hasScope,
	}
}

func tableFromModel(ent *registry.Entity) (Table, error) {
	gt, err := schema.NewTable(ent.Binding.NewModel())
	if err != nil {
		return Table{}, fmt.Errorf("schemadiff: entity %q: %w", ent.Spec.Name, err)
	}
	tableName := ent.Binding.Table
	cols := make([]Column, 0, len(gt.Fields))
	var pks []string
	hasScope := false

	seenIdx := map[string]bool{}
	var idxs []Index
	addIndex := func(idx Index) {
		if idx.Name == "" || seenIdx[idx.Name] {
			return
		}
		seenIdx[idx.Name] = true
		idxs = append(idxs, idx)
	}
	addIndex(Index{Name: tableName + "_tenant_idx", Columns: []string{registry.ColumnTenant}})

	composites := map[string][]string{}
	var compositeOrder []string

	for _, f := range gt.Fields {
		if f.Options.Skip || f.Options.Column == "" {
			continue
		}
		colName := f.Options.Column
		if colName == registry.ColumnScope {
			hasScope = true
		}
		if f.Options.IsPK {
			pks = append(pks, colName)
		}
		cols = append(cols, Column{
			Name:    colName,
			Type:    fieldSQLType(f),
			NotNull: f.Options.NotNull || f.Options.IsPK,
			Default: NormalizeDefault(f.Options.Default),
			IsPK:    f.Options.IsPK,
			Unique:  f.Options.Unique,
		})
		if f.Options.Index != "" {
			idxName := f.Options.Index
			if idxName == "true" {
				idxName = tableName + "_" + colName + "_idx"
			}
			addIndex(Index{Name: idxName, Columns: []string{colName}})
		}
		if f.Options.CompositeIdx != "" {
			if _, exists := composites[f.Options.CompositeIdx]; !exists {
				compositeOrder = append(compositeOrder, f.Options.CompositeIdx)
			}
			composites[f.Options.CompositeIdx] = append(composites[f.Options.CompositeIdx], colName)
		}
		if f.Options.Unique && !f.Options.IsPK {
			addIndex(Index{Name: tableName + "_" + colName + "_uniq", Columns: []string{colName}, Unique: true})
		}
	}

	for _, name := range compositeOrder {
		addIndex(Index{Name: name, Columns: composites[name]})
	}

	return Table{
		Name:        tableName,
		Columns:     cols,
		Indexes:     idxs,
		PrimaryKey:  pks,
		RLSEnabled:  true,
		RLSForced:   true,
		RLSPolicies: []Policy{tenantPolicy(hasScope)},
		HasScope:    hasScope,
	}, nil
}

func tenantPolicy(hasScope bool) Policy {
	usingExpr := defaultTenantPolicyUsing
	if hasScope {
		usingExpr = scopeAwarePolicyUsing
	}
	return Policy{
		Name:      defaultTenantPolicyName,
		Using:     usingExpr,
		WithCheck: defaultTenantPolicyWithCheck,
	}
}

func dynamicSQLType(t registry.ColumnType) string {
	switch t {
	case registry.ColText:
		return "TEXT"
	case registry.ColInt:
		return "BIGINT"
	case registry.ColFloat:
		return "DOUBLE PRECISION"
	case registry.ColBool:
		return "BOOLEAN"
	case registry.ColTime:
		return "TIMESTAMPTZ"
	case registry.ColJSON:
		return "JSONB"
	default:
		return "TEXT"
	}
}

func fieldSQLType(f *schema.Field) string {
	if f.Options.SQLType != "" {
		return NormalizeType(f.Options.SQLType)
	}
	return goTypeToSQLType(f.GoType)
}

func goTypeToSQLType(t reflect.Type) string {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == timeType {
		return "TIMESTAMPTZ"
	}
	switch t.Kind() {
	case reflect.String:
		return "TEXT"
	case reflect.Bool:
		return "BOOLEAN"
	case reflect.Int8, reflect.Int16, reflect.Uint8, reflect.Uint16:
		return "SMALLINT"
	case reflect.Int, reflect.Int32, reflect.Uint32:
		return "INTEGER"
	case reflect.Int64, reflect.Uint, reflect.Uint64:
		return "BIGINT"
	case reflect.Float32:
		return "REAL"
	case reflect.Float64:
		return "DOUBLE PRECISION"
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return "BYTEA"
		}
		return "JSONB"
	case reflect.Map, reflect.Struct, reflect.Interface:
		return "JSONB"
	default:
		return "TEXT"
	}
}
