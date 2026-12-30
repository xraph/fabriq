package query

import (
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
)

// ScanGraphRows maps decoded tabular graph query results (column names and row
// slices) into into. Supported destinations are:
//   - *[]string (single-column traversals; nil cells are skipped)
//   - *[]map[string]any (column-keyed rows)
//   - *[]S or *[]*S where S is a struct (matched by json tag, grove column tag,
//     or case-insensitive exported field name)
func ScanGraphRows(cols []string, rows [][]any, into any) error {
	switch dest := into.(type) {
	case *[]string:
		if dest == nil {
			return fmt.Errorf("fabriq: graph query destination *[]string is nil")
		}
		if len(rows) > 0 && len(cols) != 1 {
			return fmt.Errorf("fabriq: scanning %d columns into *[]string; single-column traversals only", len(cols))
		}
		for _, row := range rows {
			if len(row) == 0 || row[0] == nil {
				continue
			}
			*dest = append(*dest, cellToString(row[0]))
		}
		return nil
	case *[]map[string]any:
		if dest == nil {
			return fmt.Errorf("fabriq: graph query destination *[]map[string]any is nil")
		}
		for _, row := range rows {
			m := make(map[string]any, len(cols))
			for i, col := range cols {
				if i < len(row) {
					m[col] = row[i]
				}
			}
			*dest = append(*dest, m)
		}
		return nil
	}

	rv := reflect.ValueOf(into)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Slice {
		return fmt.Errorf("fabriq: graph queries scan into *[]string, *[]map[string]any, or pointer to struct slice, got %T", into)
	}
	sliceVal := rv.Elem()
	elemType := sliceVal.Type().Elem()
	isPtr := elemType.Kind() == reflect.Pointer
	structType := elemType
	if isPtr {
		structType = elemType.Elem()
	}
	if structType.Kind() != reflect.Struct {
		return fmt.Errorf("fabriq: graph queries scan into *[]string, *[]map[string]any, or pointer to struct slice, got %T", into)
	}

	fields := buildStructFieldIndex(structType)
	colIdx := make([][]int, len(cols))
	for i, c := range cols {
		if idx, ok := fields[strings.ToLower(c)]; ok {
			colIdx[i] = idx
		}
	}

	for _, row := range rows {
		elem := reflect.New(structType).Elem()
		for i := range cols {
			if i >= len(row) || row[i] == nil || len(colIdx[i]) == 0 {
				continue
			}
			fv := elem.FieldByIndex(colIdx[i])
			if !fv.CanSet() {
				continue
			}
			if err := assignGraphCell(fv, row[i]); err != nil {
				return fmt.Errorf("fabriq: scan column %q into %s: %w", cols[i], fv.Type(), err)
			}
		}
		if isPtr {
			ptr := reflect.New(structType)
			ptr.Elem().Set(elem)
			sliceVal.Set(reflect.Append(sliceVal, ptr))
		} else {
			sliceVal.Set(reflect.Append(sliceVal, elem))
		}
	}
	return nil
}

func buildStructFieldIndex(t reflect.Type) map[string][]int {
	idx := map[string][]int{}
	var walk func(typ reflect.Type, prefix []int)
	walk = func(typ reflect.Type, prefix []int) {
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			path := append(append([]int(nil), prefix...), i)
			if f.Anonymous && f.Type.Kind() == reflect.Struct && !f.IsExported() {
				continue
			}
			if !f.IsExported() {
				continue
			}
			if f.Anonymous && f.Type.Kind() == reflect.Struct {
				walk(f.Type, path)
				continue
			}
			if tag, ok := f.Tag.Lookup("json"); ok {
				name := strings.Split(tag, ",")[0]
				if name == "-" {
					continue
				}
				if name != "" {
					idx[strings.ToLower(name)] = path
					continue
				}
			}
			if tag, ok := f.Tag.Lookup("grove"); ok {
				name := strings.Split(tag, ",")[0]
				if name != "" && name != "-" && !strings.HasPrefix(name, "table:") {
					idx[strings.ToLower(name)] = path
					continue
				}
			}
			if _, exists := idx[strings.ToLower(f.Name)]; !exists {
				idx[strings.ToLower(f.Name)] = path
			}
		}
	}
	walk(t, nil)
	return idx
}

func assignGraphCell(dst reflect.Value, val any) error {
	if dst.Kind() == reflect.Pointer {
		if dst.IsNil() {
			dst.Set(reflect.New(dst.Type().Elem()))
		}
		return assignGraphCell(dst.Elem(), val)
	}
	src := reflect.ValueOf(val)
	if src.Type().AssignableTo(dst.Type()) {
		dst.Set(src)
		return nil
	}
	switch dst.Kind() {
	case reflect.Interface:
		if !src.Type().AssignableTo(dst.Type()) {
			return fmt.Errorf("cannot assign %T to interface %s", val, dst.Type())
		}
		dst.Set(src)
		return nil
	case reflect.String:
		dst.SetString(cellToString(val))
		return nil
	case reflect.Bool:
		b, ok := val.(bool)
		if !ok {
			return fmt.Errorf("cannot convert %T to bool", val)
		}
		dst.SetBool(b)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := cellToInt64(val)
		if err != nil {
			return err
		}
		if dst.OverflowInt(n) {
			return fmt.Errorf("integer %d overflows %s", n, dst.Type())
		}
		dst.SetInt(n)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := cellToUint64(val)
		if err != nil {
			return err
		}
		if dst.OverflowUint(n) {
			return fmt.Errorf("unsigned integer %d overflows %s", n, dst.Type())
		}
		dst.SetUint(n)
		return nil
	case reflect.Float32, reflect.Float64:
		f, err := cellToFloat64(val)
		if err != nil {
			return err
		}
		if dst.OverflowFloat(f) {
			return fmt.Errorf("float %g overflows %s", f, dst.Type())
		}
		dst.SetFloat(f)
		return nil
	case reflect.Slice:
		if src.Kind() != reflect.Slice {
			return fmt.Errorf("cannot convert %T to %s", val, dst.Type())
		}
		out := reflect.MakeSlice(dst.Type(), src.Len(), src.Len())
		for i := 0; i < src.Len(); i++ {
			item := src.Index(i).Interface()
			if item == nil {
				continue
			}
			if err := assignGraphCell(out.Index(i), item); err != nil {
				return err
			}
		}
		dst.Set(out)
		return nil
	default:
		if src.Type().ConvertibleTo(dst.Type()) {
			dst.Set(src.Convert(dst.Type()))
			return nil
		}
		return fmt.Errorf("cannot convert %T to %s", val, dst.Type())
	}
}

func cellToString(v any) string {
	switch val := v.(type) {
	case string:
		return val
	case []byte:
		return string(val)
	default:
		return fmt.Sprintf("%v", val)
	}
}

func cellToInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int:
		return int64(n), nil
	case int8:
		return int64(n), nil
	case int16:
		return int64(n), nil
	case int32:
		return int64(n), nil
	case int64:
		return n, nil
	case uint:
		if uint64(n) > math.MaxInt64 {
			return 0, fmt.Errorf("value %d overflows int64", n)
		}
		return int64(n), nil
	case uint8:
		return int64(n), nil
	case uint16:
		return int64(n), nil
	case uint32:
		return int64(n), nil
	case uint64:
		if n > math.MaxInt64 {
			return 0, fmt.Errorf("value %d overflows int64", n)
		}
		return int64(n), nil
	case float32:
		return floatToInt64(float64(n))
	case float64:
		return floatToInt64(n)
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

func cellToUint64(v any) (uint64, error) {
	switch n := v.(type) {
	case uint:
		return uint64(n), nil
	case uint8:
		return uint64(n), nil
	case uint16:
		return uint64(n), nil
	case uint32:
		return uint64(n), nil
	case uint64:
		return n, nil
	case int:
		if n < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to uint", n)
		}
		return uint64(n), nil
	case int64:
		if n < 0 {
			return 0, fmt.Errorf("negative value %d cannot convert to uint", n)
		}
		return uint64(n), nil
	case float32:
		return floatToUint64(float64(n))
	case float64:
		return floatToUint64(n)
	case string:
		return strconv.ParseUint(n, 10, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to uint64", v)
	}
}

func floatToInt64(f float64) (int64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || f < math.MinInt64 || f >= 9223372036854775808.0 {
		return 0, fmt.Errorf("float %g overflows int64", f)
	}
	return int64(f), nil
}

func floatToUint64(f float64) (uint64, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 || f >= 18446744073709551616.0 {
		return 0, fmt.Errorf("float %g overflows uint64", f)
	}
	return uint64(f), nil
}

func cellToFloat64(v any) (float64, error) {
	switch n := v.(type) {
	case float32:
		return float64(n), nil
	case float64:
		return n, nil
	case int:
		return float64(n), nil
	case int64:
		return float64(n), nil
	case uint64:
		return float64(n), nil
	case string:
		return strconv.ParseFloat(n, 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", v)
	}
}
