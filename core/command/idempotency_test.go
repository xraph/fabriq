package command_test

import (
	"context"
	"errors"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/telemetry"
	"github.com/xraph/fabriq/core/tenant"
)

func TestIdempotency_ReturnsCachedResultOnMatchingReplay(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)

	cmd := command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "req-123",
		ActorID:        "actor-1",
		CausationID:    "cause-1",
		CorrelationID:  "corr-1",
		Payload:        &cmdSite{Name: "Plant A"},
	}
	first, err := x.Exec(ctx, cmd)
	if err != nil {
		t.Fatalf("first exec: %v", err)
	}
	second, err := x.Exec(ctx, cmd)
	if err != nil {
		t.Fatalf("replay exec: %v", err)
	}
	if second != first {
		t.Fatalf("replayed result %+v != first result %+v", second, first)
	}
	if len(store.outbox) != 1 {
		t.Fatalf("outbox has %d events after idempotent replay, want 1", len(store.outbox))
	}
	env := store.outbox[0]
	if env.ActorID != "actor-1" || env.CausationID != "cause-1" || env.CorrelationID != "corr-1" {
		t.Fatalf("causal metadata not stamped on envelope: %+v", env)
	}
}

func TestIdempotency_PayloadMismatchReturnsConflictError(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)

	if _, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "req-dup",
		Payload:        &cmdSite{Name: "Plant A"},
	}); err != nil {
		t.Fatal(err)
	}

	_, err := x.Exec(ctx, command.Command{
		Entity:         "site",
		Op:             command.OpCreate,
		IdempotencyKey: "req-dup",
		Payload:        &cmdSite{Name: "Plant B"},
	})
	if !errors.Is(err, fabriqerr.ErrConflict) {
		t.Fatalf("want fabriqerr.ErrConflict, got %v", err)
	}
	var ce *command.IdempotencyConflictError
	if !errors.As(err, &ce) || ce.Key != "req-dup" {
		t.Fatalf("want *command.IdempotencyConflictError with key req-dup, got %T %v", err, err)
	}
}

func TestIdempotency_ScopedPerTenant(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	acme := acmeCtx(t)
	beta, err := tenant.WithTenant(context.Background(), "beta")
	if err != nil {
		t.Fatal(err)
	}

	r1, err := x.Exec(acme, command.Command{
		Entity: "site", Op: command.OpCreate, IdempotencyKey: "shared-key",
		Payload: &cmdSite{Name: "Acme Plant"},
	})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := x.Exec(beta, command.Command{
		Entity: "site", Op: command.OpCreate, IdempotencyKey: "shared-key",
		Payload: &cmdSite{Name: "Beta Plant"},
	})
	if err != nil {
		t.Fatalf("same key on different tenant must not conflict: %v", err)
	}
	if r1.AggID == r2.AggID {
		t.Fatal("different tenants must produce distinct aggregates")
	}
}

func TestIdempotency_PostCommitSkippedOnReplay(t *testing.T) {
	store := newOntologyStore()
	var calls int
	x, err := command.NewExecutor(cmdRegistry(t), store, command.WithPostCommitHooks(
		command.PostCommitFunc(func(_ context.Context, changes []command.Change) {
			calls += len(changes)
		}),
	))
	if err != nil {
		t.Fatal(err)
	}
	ctx := acmeCtx(t)
	cmd := command.Command{
		Entity: "site", Op: command.OpCreate, IdempotencyKey: "pc-1",
		Payload: &cmdSite{Name: "A"},
	}
	if _, err := x.Exec(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := x.Exec(ctx, cmd); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("post-commit called %d times, want 1", calls)
	}
}

func TestIdempotency_FailsWhenTxDoesNotImplementIdempotencyTx(t *testing.T) {
	x := newExecutor(t, newFakeStore())
	_, err := x.Exec(acmeCtx(t), command.Command{
		Entity: "site", Op: command.OpCreate, IdempotencyKey: "k1",
		Payload: &cmdSite{Name: "A"},
	})
	if !errors.Is(err, fabriqerr.ErrStoreNotConfigured) {
		t.Fatalf("want ErrStoreNotConfigured, got %v", err)
	}
}

func TestIdempotencyConflictError_ClassifiesAsConflict(t *testing.T) {
	err := &command.IdempotencyConflictError{Key: "k"}
	if got := telemetry.Classify(err); got != telemetry.ResultConflict {
		t.Fatalf("telemetry.Classify(IdempotencyConflictError) = %q, want %q", got, telemetry.ResultConflict)
	}
}
