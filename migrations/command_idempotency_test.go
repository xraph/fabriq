package migrations

import (
	"context"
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
}
