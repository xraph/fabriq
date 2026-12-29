package migrations

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/grove/driver"
	"github.com/xraph/grove/migrate"
)

type reactorsRecordingExecutor struct {
	stmts []string
}

func (e *reactorsRecordingExecutor) Exec(_ context.Context, query string, _ ...any) (driver.Result, error) {
	e.stmts = append(e.stmts, query)
	return nil, nil
}

func (e *reactorsRecordingExecutor) Query(context.Context, string, ...any) (driver.Rows, error) {
	return nil, nil
}

func (e *reactorsRecordingExecutor) EnsureMigrationTable(context.Context) error { return nil }
func (e *reactorsRecordingExecutor) EnsureLockTable(context.Context) error      { return nil }
func (e *reactorsRecordingExecutor) AcquireLock(context.Context, string) error  { return nil }
func (e *reactorsRecordingExecutor) ReleaseLock(context.Context) error          { return nil }
func (e *reactorsRecordingExecutor) ListApplied(context.Context) ([]*migrate.AppliedMigration, error) {
	return nil, nil
}
func (e *reactorsRecordingExecutor) RecordApplied(context.Context, *migrate.Migration) error {
	return nil
}
func (e *reactorsRecordingExecutor) RemoveApplied(context.Context, *migrate.Migration) error {
	return nil
}

func TestReactorsDLQMigrationRegistered(t *testing.T) {
	var found *migrate.Migration
	for _, m := range Group().Migrations() {
		if m.Version == "202612290040" {
			found = m
			break
		}
	}
	if found == nil {
		t.Fatal("migration 202612290040 (reactors_dlq) is not registered in migrations.Group()")
	}
	if found.Name != "reactors_dlq" {
		t.Fatalf("name = %q, want reactors_dlq", found.Name)
	}

	exec := &reactorsRecordingExecutor{}
	if err := found.Up(context.Background(), exec); err != nil {
		t.Fatalf("Up: %v", err)
	}
	joined := strings.Join(exec.stmts, "\n")
	for _, want := range []string{"fabriq_reactor_receipts", "fabriq_reactor_dlq", "fabriq_reactor_dlq_lookup_idx"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("Up DDL missing %q:\n%s", want, joined)
		}
	}

	exec.stmts = nil
	if err := found.Down(context.Background(), exec); err != nil {
		t.Fatalf("Down: %v", err)
	}
	joined = strings.Join(exec.stmts, "\n")
	for _, want := range []string{"DROP TABLE IF EXISTS fabriq_reactor_dlq", "DROP TABLE IF EXISTS fabriq_reactor_receipts"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("Down DDL missing %q:\n%s", want, joined)
		}
	}
}
