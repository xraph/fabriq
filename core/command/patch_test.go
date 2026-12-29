package command_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/registry"
)

func TestOpPatch_MergesOntoCurrentRowAndEmitsChangedFields(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)

	created, err := x.Exec(ctx, command.Command{
		Entity:  "site",
		Op:      command.OpCreate,
		Payload: &cmdSite{Name: "Plant A", Note: "initial"},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	patched, err := x.Exec(ctx, command.Command{
		Entity: "site",
		Op:     command.OpPatch,
		AggID:  created.AggID,
		Patch:  map[string]any{"note": "updated", "name": "Plant A"},
	})
	if err != nil {
		t.Fatalf("patch: %v", err)
	}
	if patched.Version != 2 {
		t.Fatalf("Version = %d, want 2", patched.Version)
	}
	if patched.Bookmark == "" {
		t.Fatal("expected Bookmark to be stamped on patch Result")
	}

	row := store.rows[key("site", created.AggID)]
	if row["name"] != "Plant A" || row["note"] != "updated" || row["version"] != int64(2) {
		t.Fatalf("merged row unexpected: %+v", row)
	}
	env := store.outbox[1]
	if env.Type != "site.updated" {
		t.Fatalf("event type = %q, want site.updated", env.Type)
	}
	if strings.Join(env.ChangedFields, ",") != "note" {
		t.Fatalf("ChangedFields = %v, want [note] (name was unchanged)", env.ChangedFields)
	}
}

func TestOpPatch_RejectsStructuralAndUnknownColumns(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)

	for _, col := range []string{"id", "tenant_id", "version", "nonexistent"} {
		_, err := x.Exec(ctx, command.Command{
			Entity: "site",
			Op:     command.OpPatch,
			AggID:  "01HSITE0000000000000000001",
			Patch:  map[string]any{col: "bad"},
		})
		if err == nil {
			t.Fatalf("expected error patching column %q", col)
		}
		if !strings.Contains(err.Error(), col) {
			t.Fatalf("expected error mentioning %q, got %v", col, err)
		}
	}
}

func TestOpPatch_ValidatesEmptyPatchAggIDPayloadAndMissingRow(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)

	if _, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, Patch: map[string]any{"note": "x"}}); err == nil {
		t.Fatal("expected error for missing AggID")
	}
	if _, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, AggID: "a1"}); err == nil {
		t.Fatal("expected error for empty Patch")
	}
	if _, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, AggID: "a1", Patch: map[string]any{"note": "x"}, Payload: &cmdSite{Name: "A"}}); err == nil {
		t.Fatal("expected error when both Patch and Payload are set")
	}
	if _, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, AggID: "missing", Patch: map[string]any{"note": "x"}}); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestOpPatch_RunsEntityValidateAndRequiredCheck(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name: "site", Kind: registry.KindAggregate, Model: (*cmdSite)(nil),
		Validate: func(vals map[string]any) error {
			if vals["note"] == "forbidden" {
				return errors.New("note is forbidden")
			}
			return nil
		},
	})
	store := newOntologyStore()
	x, err := command.NewExecutor(reg, store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := acmeCtx(t)
	created, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Plant A", Note: "ok"}})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, AggID: created.AggID, Patch: map[string]any{"note": "forbidden"}}); err == nil {
		t.Fatal("expected EntitySpec.Validate failure on merged patch")
	}
	if _, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, AggID: created.AggID, Patch: map[string]any{"name": ""}}); err == nil {
		t.Fatal("expected required-column failure when patching name to empty")
	}
	if store.versions[key("site", created.AggID)] != 1 {
		t.Fatal("failed patches must not modify row")
	}
}

func TestOpPatch_FailsWhenTxDoesNotImplementRowReaderTx(t *testing.T) {
	store := newFakeStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)
	created, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Plant A"}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = x.Exec(ctx, command.Command{Entity: "site", Op: command.OpPatch, AggID: created.AggID, Patch: map[string]any{"note": "new"}})
	if !errors.Is(err, fabriqerr.ErrStoreNotConfigured) {
		t.Fatalf("want ErrStoreNotConfigured, got %v", err)
	}
}

func TestOpPatch_RespectsExpectedVersionAndDynamicCoercion(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name: "order", Kind: registry.KindAggregate,
		Schema: &registry.DynamicSchema{
			Table: "ds_orders",
			Columns: []registry.DynamicColumn{
				{Name: "sku", Type: registry.ColText, NotNull: true},
				{Name: "qty", Type: registry.ColInt, NotNull: true},
			},
		},
	})
	store := newOntologyStore()
	x, err := command.NewExecutor(reg, store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := acmeCtx(t)
	created, err := x.Exec(ctx, command.Command{
		Entity: "order", Op: command.OpCreate,
		Payload: map[string]any{"sku": "SKU-1", "qty": 3},
	})
	if err != nil {
		t.Fatal(err)
	}
	wrong := int64(9)
	if _, err := x.Exec(ctx, command.Command{
		Entity: "order", Op: command.OpPatch, AggID: created.AggID,
		ExpectedVersion: &wrong, Patch: map[string]any{"qty": float64(5)},
	}); !errors.Is(err, fabriqerr.ErrVersionConflict) {
		t.Fatalf("want ErrVersionConflict, got %v", err)
	}
	right := int64(1)
	if _, err := x.Exec(ctx, command.Command{
		Entity: "order", Op: command.OpPatch, AggID: created.AggID,
		ExpectedVersion: &right, Patch: map[string]any{"qty": float64(5)},
	}); err != nil {
		t.Fatalf("patch dynamic: %v", err)
	}
	row := store.rows[key("order", created.AggID)]
	if row["sku"] != "SKU-1" || row["qty"] != int64(5) {
		t.Fatalf("unexpected dynamic row: %+v", row)
	}
}

func TestOpPatch_NoOpPatchStillEmitsChangedFieldsForDisjointFilter(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	ctx := acmeCtx(t)

	created, err := x.Exec(ctx, command.Command{
		Entity:  "site",
		Op:      command.OpCreate,
		Payload: &cmdSite{Name: "Plant A", Note: "initial"},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	if _, err := x.Exec(ctx, command.Command{
		Entity: "site",
		Op:     command.OpPatch,
		AggID:  created.AggID,
		Patch:  map[string]any{"note": "initial"},
	}); err != nil {
		t.Fatalf("no-op patch: %v", err)
	}

	env := store.outbox[1]
	if strings.Join(env.ChangedFields, ",") != "note" {
		t.Fatalf("ChangedFields = %v, want [note] so TouchesAny stays scoped after JSON round-trip", env.ChangedFields)
	}
	if env.TouchesAny([]string{"name"}) {
		t.Fatalf("no-op patch on note must not claim to touch name: ChangedFields=%v", env.ChangedFields)
	}
}
