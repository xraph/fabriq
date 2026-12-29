package fabriq

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type ontologyNote struct {
	grove.BaseModel `grove:"table:ontology_notes"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenant_id"`
	Version         int64  `grove:"version,notnull" json:"version"`
	Title           string `grove:"title,notnull" json:"title"`
}

func TestOntologyFacade_ActionsAndSimulate(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:  "note",
		Kind:  registry.KindAggregate,
		Model: (*ontologyNote)(nil),
	})
	actions := command.NewActionRegistry()
	actions.MustRegister(command.ActionSpec{
		Name:        "rename_note",
		Description: "Rename an existing note via OpPatch",
		Build: func(_ context.Context, input json.RawMessage) ([]command.Command, error) {
			var in struct {
				ID    string `json:"id"`
				Title string `json:"title"`
			}
			if err := json.Unmarshal(input, &in); err != nil {
				return nil, err
			}
			return []command.Command{{
				Entity: "note",
				Op:     command.OpPatch,
				AggID:  in.ID,
				Patch:  map[string]any{"title": in.Title},
			}}, nil
		},
	})

	world := fabriqtest.NewWorld(reg)
	f, err := New(reg, Ports{Store: world.Store, Relational: world.Rel}, WithActions(actions))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()

	if f.Actions() != actions {
		t.Fatal("Actions() did not return registered ActionRegistry")
	}

	ctx := tenant.MustWithTenant(context.Background(), "acme")
	created, err := f.Exec(ctx, command.Command{
		Entity:  "note",
		Op:      command.OpCreate,
		AggID:   "n1",
		Payload: &ontologyNote{Title: "Original"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// SimulateAction must report diff without mutating stored state.
	sim, err := f.SimulateAction(ctx, "rename_note", json.RawMessage(`{"id":"n1","title":"Simulated"}`))
	if err != nil {
		t.Fatalf("SimulateAction: %v", err)
	}
	if len(sim.Diffs) != 1 || sim.Diffs[0].After["title"] != "Simulated" {
		t.Fatalf("unexpected sim diffs: %+v", sim.Diffs)
	}
	var afterSim ontologyNote
	if gerr := f.Relational().Get(ctx, "note", "n1", &afterSim); gerr != nil {
		t.Fatal(gerr)
	}
	if afterSim.Title != "Original" || afterSim.Version != created.Version {
		t.Fatalf("SimulateAction mutated state: %+v", afterSim)
	}

	// Simulate raw commands must also roll back cleanly.
	rawSim, err := f.Simulate(ctx, []command.Command{{
		Entity: "note",
		Op:     command.OpPatch,
		AggID:  "n1",
		Patch:  map[string]any{"title": "RawSim"},
	}})
	if err != nil || len(rawSim.Diffs) != 1 {
		t.Fatalf("Simulate: (%+v, %v)", rawSim, err)
	}

	// ExecAction commits the change and returns a bookmark.
	res, err := f.ExecAction(ctx, "rename_note", json.RawMessage(`{"id":"n1","title":"Committed"}`))
	if err != nil {
		t.Fatalf("ExecAction: %v", err)
	}
	if len(res) != 1 || res[0].Version != 2 || res[0].Bookmark == "" {
		t.Fatalf("unexpected ExecAction result: %+v", res)
	}
	var afterExec ontologyNote
	if gerr := f.Relational().Get(ctx, "note", "n1", &afterExec); gerr != nil {
		t.Fatal(gerr)
	}
	if afterExec.Title != "Committed" {
		t.Fatalf("afterExec.Title = %q, want Committed", afterExec.Title)
	}
}
