package fabriqtest_test

import (
	"errors"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/fabriqtest"
)

func TestFakeStore_SupportsOpPatchIdempotencyAndSimulate(t *testing.T) {
	w := fabriqtest.NewWorld(ftRegistry(t))
	x := w.Executor()
	ctx := ftCtx(t, "acme")

	created, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "ft-create-1",
		Payload:        &ftSite{Name: "Plant A"},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	// Idempotent replay returns cached Result without extra outbox events.
	replayed, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "ft-create-1",
		Payload:        &ftSite{Name: "Plant A"},
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if replayed != created {
		t.Fatalf("replayed %+v != created %+v", replayed, created)
	}
	if len(w.Store.Outbox()) != 1 {
		t.Fatalf("outbox = %d after replay, want 1", len(w.Store.Outbox()))
	}

	// Reusing key with different payload returns ErrConflict.
	if _, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "ft-create-1",
		Payload:        &ftSite{Name: "Plant B"},
	}); !errors.Is(err, fabriqerr.ErrConflict) {
		t.Fatalf("want ErrConflict, got %v", err)
	}

	// Failed transaction rolls back recorded idempotency key.
	boom := errors.New("outbox down")
	w.Store.FailOnOutbox(func() error { return boom })
	if _, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "ft-rollback-1",
		Payload:        &ftSite{Name: "Temp"},
	}); !errors.Is(err, boom) {
		t.Fatalf("want outbox failure, got %v", err)
	}
	w.Store.FailOnOutbox(nil)
	if _, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "ft-rollback-1",
		Payload:        &ftSite{Name: "Different After Rollback"},
	}); err != nil {
		t.Fatalf("idempotency key from rolled-back tx should not conflict: %v", err)
	}

	// OpPatch merges against CurrentRow inside FakeStore.
	patched, err := x.Exec(ctx, command.Command{
		Entity: "site",
		Op:     command.OpPatch,
		AggID:  created.AggID,
		Patch:  map[string]any{"name": "Plant A2"},
	})
	if err != nil {
		t.Fatalf("patch: %v", err)
	}
	if patched.Version != 2 {
		t.Fatalf("patch version = %d, want 2", patched.Version)
	}
	var got ftSite
	if err := w.Rel.Get(ctx, "site", created.AggID, &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "Plant A2" || got.Version != 2 {
		t.Fatalf("patched row = %+v", got)
	}

	// Simulate captures Before/After diffs and commits zero changes.
	outboxBefore := len(w.Store.Outbox())
	sim, err := x.Simulate(ctx, []command.Command{{
		Entity: "site",
		Op:     command.OpPatch,
		AggID:  created.AggID,
		Patch:  map[string]any{"name": "Simulated"},
	}})
	if err != nil {
		t.Fatalf("Simulate: %v", err)
	}
	if len(sim.ValidationErrors) != 0 || len(sim.Diffs) != 1 {
		t.Fatalf("unexpected simulation result: %+v", sim)
	}
	if sim.Diffs[0].Before["name"] != "Plant A2" || sim.Diffs[0].After["name"] != "Simulated" {
		t.Fatalf("unexpected sim diff: %+v", sim.Diffs[0])
	}
	if len(w.Store.Outbox()) != outboxBefore {
		t.Fatalf("Simulate committed outbox events: %d -> %d", outboxBefore, len(w.Store.Outbox()))
	}
	if err := w.Rel.Get(ctx, "site", created.AggID, &got); err != nil {
		t.Fatal(err)
	}
	if got.Name != "Plant A2" {
		t.Fatalf("Simulate mutated stored row: %+v", got)
	}
}
