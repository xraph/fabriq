package migrations

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/grove/driver"
	"github.com/xraph/grove/migrate"
)

type recordingExecutor struct {
	migrate.Executor
	stmts []string
}

func (r *recordingExecutor) Exec(_ context.Context, query string, _ ...any) (driver.Result, error) {
	r.stmts = append(r.stmts, query)
	return nil, nil
}

func (r *recordingExecutor) Query(_ context.Context, _ string, _ ...any) (driver.Rows, error) {
	return nil, nil
}

func TestMigration0037PgNativePlanes_RegisteredAndHead(t *testing.T) {
	ms := Group().Migrations()
	var found *migrate.Migration
	for _, m := range ms {
		if m.Version == "202612290037" {
			found = m
			break
		}
	}
	if found == nil {
		t.Fatalf("migration 202612290037 not registered in group %q", GroupName)
	}
	if found.Name != "pg_native_planes" {
		t.Fatalf("name = %q, want pg_native_planes", found.Name)
	}
	if got := HeadVersion(); got != "202612290040" {
		t.Fatalf("HeadVersion() = %q, want 202612290040", got)
	}
}

func TestMigration0037PgNativePlanes_UpAndDown(t *testing.T) {
	upExec := &recordingExecutor{}
	if err := migration0037PgNativePlanes.Up(context.Background(), upExec); err != nil {
		t.Fatalf("Up: %v", err)
	}
	upSQL := strings.Join(upExec.stmts, "\n")
	for _, want := range []string{
		"fabriq_pg_streams",
		"fabriq_pg_consumer_offsets",
		"fabriq_pg_search_docs",
		"fabriq_pg_graph_nodes",
		"fabriq_pg_graph_edges",
		"tsvector",
		"USING GIN",
		"ENABLE ROW LEVEL SECURITY",
		"FORCE ROW LEVEL SECURITY",
	} {
		if !strings.Contains(upSQL, want) {
			t.Errorf("Up DDL missing %q", want)
		}
	}
	for _, tbl := range []string{"fabriq_pg_search_docs", "fabriq_pg_graph_nodes"} {
		foundPolicy := false
		for _, stmt := range upExec.stmts {
			if strings.Contains(stmt, "CREATE POLICY tenant_isolation ON "+tbl) && strings.Contains(stmt, "app.scope_id") {
				foundPolicy = true
				break
			}
		}
		if !foundPolicy {
			t.Errorf("table %s missing scope-aware RLS policy referencing app.scope_id", tbl)
		}
	}

	downExec := &recordingExecutor{}
	if err := migration0037PgNativePlanes.Down(context.Background(), downExec); err != nil {
		t.Fatalf("Down: %v", err)
	}
	downSQL := strings.Join(downExec.stmts, "\n")
	for _, tbl := range []string{
		"fabriq_pg_graph_edges",
		"fabriq_pg_graph_nodes",
		"fabriq_pg_search_docs",
		"fabriq_pg_consumer_offsets",
		"fabriq_pg_streams",
	} {
		if !strings.Contains(downSQL, "DROP TABLE IF EXISTS "+tbl) {
			t.Errorf("Down DDL missing drop for %s", tbl)
		}
	}
}
