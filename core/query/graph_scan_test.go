package query_test

import (
	"testing"

	"github.com/xraph/fabriq/core/query"
)

func TestScanGraphRows(t *testing.T) {
	t.Run("string slice single column", func(t *testing.T) {
		var ids []string
		err := query.ScanGraphRows([]string{"id"}, [][]any{{"a1"}, {nil}, {"a2"}}, &ids)
		if err != nil {
			t.Fatal(err)
		}
		if len(ids) != 2 || ids[0] != "a1" || ids[1] != "a2" {
			t.Fatalf("ids = %v, want [a1 a2]", ids)
		}
	})

	t.Run("string slice rejects multi column", func(t *testing.T) {
		var ids []string
		if err := query.ScanGraphRows([]string{"id", "name"}, [][]any{{"a1", "Pump"}}, &ids); err == nil {
			t.Fatal("expected error scanning multi-column into *[]string")
		}
	})

	t.Run("map slice", func(t *testing.T) {
		var rows []map[string]any
		err := query.ScanGraphRows([]string{"id", "ver"}, [][]any{{"a1", int64(3)}}, &rows)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 || rows[0]["id"] != "a1" || rows[0]["ver"] != int64(3) {
			t.Fatalf("rows = %#v", rows)
		}
	})

	t.Run("struct slice by json, grove, and field name", func(t *testing.T) {
		type item struct {
			ID      string   `json:"id"`
			Name    string   `grove:"display_name,notnull"`
			Ver     int64    `json:"version,omitempty"`
			Active  bool     `json:"active"`
			Score   float64  `json:"score"`
			Tags    []string `json:"tags"`
			Ignored string   `json:"-"`
		}
		cols := []string{"id", "display_name", "version", "active", "score", "tags", "ignored"}
		raw := [][]any{
			{"a1", "Pump", float64(7), true, 0.75, []any{"hot", "v1"}, "skip"},
		}
		var out []item
		if err := query.ScanGraphRows(cols, raw, &out); err != nil {
			t.Fatal(err)
		}
		if len(out) != 1 {
			t.Fatalf("len = %d, want 1", len(out))
		}
		got := out[0]
		if got.ID != "a1" || got.Name != "Pump" || got.Ver != 7 || !got.Active || got.Score != 0.75 {
			t.Fatalf("unexpected struct: %+v", got)
		}
		if len(got.Tags) != 2 || got.Tags[0] != "hot" || got.Tags[1] != "v1" {
			t.Fatalf("tags = %v", got.Tags)
		}
		if got.Ignored != "" {
			t.Fatalf("json:\"-\" field should not be populated, got %q", got.Ignored)
		}
	})

	t.Run("pointer struct slice", func(t *testing.T) {
		type pair struct {
			ID   string
			Name string
		}
		var out []*pair
		if err := query.ScanGraphRows([]string{"id", "name"}, [][]any{{"a1", "Pump"}}, &out); err != nil {
			t.Fatal(err)
		}
		if len(out) != 1 || out[0] == nil || out[0].ID != "a1" || out[0].Name != "Pump" {
			t.Fatalf("out = %#v", out)
		}
	})

	t.Run("rejects unsupported target", func(t *testing.T) {
		var x int
		if err := query.ScanGraphRows([]string{"id"}, [][]any{{"a1"}}, &x); err == nil {
			t.Fatal("expected error for *int")
		}
		var s []string
		if err := query.ScanGraphRows([]string{"id"}, [][]any{{"a1"}}, s); err == nil {
			t.Fatal("expected error for non-pointer slice")
		}
	})
}
