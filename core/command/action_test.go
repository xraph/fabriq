package command_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/tenant"
)

func TestActionRegistry_RegisterGetAllAndRejectDuplicates(t *testing.T) {
	reg := command.NewActionRegistry()
	spec := command.ActionSpec{
		Name:        "rename_site",
		Description: "Rename a site",
		InputSchema: json.RawMessage(`{"type":"object"}`),
		Build: func(_ context.Context, _ json.RawMessage) ([]command.Command, error) {
			return nil, nil
		},
	}
	if err := reg.Register(spec); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := reg.Register(spec); err == nil {
		t.Fatal("duplicate registration must fail")
	}
	if err := reg.Register(command.ActionSpec{Name: "bad"}); err == nil {
		t.Fatal("nil Build must fail")
	}
	got, ok := reg.Get("rename_site")
	if !ok || got.Description != "Rename a site" {
		t.Fatalf("Get = (%+v, %v)", got, ok)
	}
	reg.MustRegister(command.ActionSpec{
		Name:  "archive_site",
		Build: spec.Build,
	})
	all := reg.All()
	if len(all) != 2 || all[0].Name != "archive_site" || all[1].Name != "rename_site" {
		t.Fatalf("All should be sorted by Name, got %+v", all)
	}
}

func TestExecutor_SimulateRollsBackAllChanges(t *testing.T) {
	store := newOntologyStore()
	postCommitCalled := false
	x, err := command.NewExecutor(cmdRegistry(t), store, command.WithPostCommitHooks(
		command.PostCommitFunc(func(_ context.Context, _ []command.Change) { postCommitCalled = true }),
	))
	if err != nil {
		t.Fatal(err)
	}
	ctx := acmeCtx(t)

	created, err := x.Exec(ctx, command.Command{
		Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Old", Note: "keep"},
	})
	if err != nil {
		t.Fatal(err)
	}

	sim, err := x.Simulate(ctx, []command.Command{
		{Entity: "site", Op: command.OpPatch, AggID: created.AggID, Patch: map[string]any{"name": "New"}},
		{Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Second"}},
	})
	if err != nil {
		t.Fatalf("Simulate: %v", err)
	}
	if len(sim.ValidationErrors) != 0 {
		t.Fatalf("unexpected validation errors: %v", sim.ValidationErrors)
	}
	if len(sim.Diffs) != 2 || len(sim.Events) != 2 {
		t.Fatalf("expected 2 diffs and 2 events, got %d diffs / %d events", len(sim.Diffs), len(sim.Events))
	}
	if sim.Diffs[0].Before["name"] != "Old" || sim.Diffs[0].After["name"] != "New" {
		t.Fatalf("unexpected diff[0]: %+v", sim.Diffs[0])
	}
	if strings.Join(sim.Diffs[0].ChangedFields, ",") != "name" {
		t.Fatalf("unexpected ChangedFields: %v", sim.Diffs[0].ChangedFields)
	}
	// Verify zero rows/events committed by Simulate.
	if len(store.rows) != 1 || store.rows[key("site", created.AggID)]["name"] != "Old" {
		t.Fatalf("Simulate mutated committed rows: %+v", store.rows)
	}
	if len(store.outbox) != 1 {
		t.Fatalf("Simulate emitted outbox events: %d", len(store.outbox))
	}
	postCommitCalled = false
	if _, err := x.Simulate(ctx, []command.Command{{Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Third"}}}); err != nil {
		t.Fatal(err)
	}
	if postCommitCalled {
		t.Fatal("Simulate must never fire post-commit hooks")
	}
}

func TestExecutor_SimulateCapturesValidationErrorsAndRequiresTenant(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)

	if _, err := x.Simulate(context.Background(), []command.Command{{Entity: "site", Op: command.OpCreate}}); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("want ErrNoTenant, got %v", err)
	}
	ctx := acmeCtx(t)
	sim, err := x.Simulate(ctx, []command.Command{
		{Entity: "site", Op: command.OpPatch, AggID: "missing", Patch: map[string]any{"note": "x"}},
	})
	if err != nil {
		t.Fatalf("Simulate missing row: %v", err)
	}
	if len(sim.ValidationErrors) == 0 {
		t.Fatal("expected ValidationErrors for missing row")
	}
	if len(store.outbox) != 0 {
		t.Fatal("failed simulation must commit zero events")
	}
}

func TestExecutor_SimulateAction(t *testing.T) {
	ar := command.NewActionRegistry()
	ar.MustRegister(command.ActionSpec{
		Name:        "rename_site",
		Description: "Rename a site",
		Build: func(_ context.Context, raw json.RawMessage) ([]command.Command, error) {
			var in struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, err
			}
			return []command.Command{{
				Entity: "site",
				Op:     command.OpPatch,
				AggID:  in.ID,
				Patch:  map[string]any{"name": in.Name},
			}}, nil
		},
	})
	store := newOntologyStore()
	x, err := command.NewExecutor(cmdRegistry(t), store, command.WithActions(ar))
	if err != nil {
		t.Fatal(err)
	}
	ctx := acmeCtx(t)
	created, err := x.Exec(ctx, command.Command{Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Before"}})
	if err != nil {
		t.Fatal(err)
	}

	raw, _ := json.Marshal(map[string]string{"id": created.AggID, "name": "After"})
	sim, err := x.SimulateAction(ctx, "rename_site", raw)
	if err != nil {
		t.Fatalf("SimulateAction: %v", err)
	}
	if len(sim.ValidationErrors) != 0 || len(sim.Diffs) != 1 || sim.Diffs[0].After["name"] != "After" {
		t.Fatalf("unexpected simulation result: %+v", sim)
	}
	if store.rows[key("site", created.AggID)]["name"] != "Before" {
		t.Fatal("SimulateAction must not commit changes")
	}
	if _, err := x.SimulateAction(ctx, "unknown_action", nil); err == nil {
		t.Fatal("expected error for unknown action")
	}
}
