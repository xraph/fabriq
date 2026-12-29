package fabriq_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/fabriqtest"
)

type ontologySite struct {
	grove.BaseModel `grove:"table:ontology_sites"`

	ID       string `grove:"id,pk"`
	TenantID string `grove:"tenant_id,notnull"`
	Version  int64  `grove:"version,notnull"`
	Name     string `grove:"name,notnull"`
}

func TestFabriqOntology_FacadeActionsSimulateAndErrConflict(t *testing.T) {
	if !errors.Is(fabriq.ErrConflict, fabriqerr.ErrConflict) {
		t.Fatalf("fabriq.ErrConflict must alias fabriqerr.ErrConflict")
	}

	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name: "site", Kind: registry.KindAggregate, Model: (*ontologySite)(nil),
	})
	ar := command.NewActionRegistry()
	ar.MustRegister(command.ActionSpec{
		Name:        "rename_site",
		Description: "Rename site",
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

	w := fabriqtest.NewWorld(reg)
	f, err := fabriq.New(reg, fabriq.Ports{Store: w.Store, Relational: w.Rel}, fabriq.WithActions(ar))
	if err != nil {
		t.Fatalf("fabriq.New: %v", err)
	}
	defer func() { _ = f.Close() }()

	if f.Actions() != ar {
		t.Fatal("f.Actions() did not return registered ActionRegistry")
	}

	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	created, err := f.Exec(ctx, command.Command{
		Entity:  "site",
		Op:      command.OpCreate,
		Payload: &ontologySite{Name: "Before"},
	})
	if err != nil {
		t.Fatalf("Exec create: %v", err)
	}

	input, _ := json.Marshal(map[string]string{"id": created.AggID, "name": "After"})
	sim, err := f.SimulateAction(ctx, "rename_site", input)
	if err != nil {
		t.Fatalf("SimulateAction: %v", err)
	}
	if len(sim.ValidationErrors) != 0 || len(sim.Diffs) != 1 || sim.Diffs[0].After["name"] != "After" {
		t.Fatalf("unexpected SimulateAction result: %+v", sim)
	}

	simCmd, err := f.Simulate(ctx, []command.Command{{
		Entity: "site", Op: command.OpPatch, AggID: created.AggID, Patch: map[string]any{"name": "DryRun"},
	}})
	if err != nil {
		t.Fatalf("Simulate: %v", err)
	}
	if len(simCmd.Diffs) != 1 || simCmd.Diffs[0].After["name"] != "DryRun" {
		t.Fatalf("unexpected Simulate result: %+v", simCmd)
	}

	results, err := f.ExecAction(ctx, "rename_site", input)
	if err != nil {
		t.Fatalf("ExecAction: %v", err)
	}
	if len(results) != 1 || results[0].Version != 2 {
		t.Fatalf("unexpected ExecAction results: %+v", results)
	}
}
