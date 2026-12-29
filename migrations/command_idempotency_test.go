package migrations

import (
	"context"
	"strings"
	"testing"
)

func TestCommandIdempotencyMigration_RegisteredAtReservedVersion(t *testing.T) {
	if migration0038CommandIdempotency.Version != "202612290038" {
		t.Fatalf("version = %q, want %q", migration0038CommandIdempotency.Version, "202612290038")
	}
	found := false
	for _, m := range Group().Migrations() {
		if m.Version == "202612290038" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("migration 202612290038 is not registered in Group()")
	}
	if err := migration0038CommandIdempotency.Down(context.Background(), nil); err == nil {
		t.Fatal("expected Down with nil executor to fail")
	}

	up := &recordingExecutor{}
	if err := migration0038CommandIdempotency.Up(context.Background(), up); err != nil {
		t.Fatalf("Up: %v", err)
	}
	upSQL := strings.Join(up.stmts, "\n")
	for _, want := range []string{
		"fabriq_command_idempotency",
		"changed_fields",
		"actor_id",
		"causation_id",
		"correlation_id",
	} {
		if !strings.Contains(upSQL, want) {
			t.Errorf("Up DDL missing %q", want)
		}
	}

	down := &recordingExecutor{}
	if err := migration0038CommandIdempotency.Down(context.Background(), down); err != nil {
		t.Fatalf("Down: %v", err)
	}
	downSQL := strings.Join(down.stmts, "\n")
	for _, want := range []string{
		"DROP COLUMN IF EXISTS changed_fields",
		"DROP COLUMN IF EXISTS actor_id",
		"DROP COLUMN IF EXISTS causation_id",
		"DROP COLUMN IF EXISTS correlation_id",
	} {
		if !strings.Contains(downSQL, want) {
			t.Errorf("Down DDL missing %q", want)
		}
	}
}
