package agent

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/query"
)

type nonSimFabric struct {
	query.Fabric
}

func TestSimulateRemember_PolicyValidationAndZeroCommit(t *testing.T) {
	reg := testRegistry(t)
	w := fabriqtest.NewWorld(reg)
	ff := fabriqtest.NewFabric(w)
	ctx := testCtx(t)

	tk, err := NewToolkit(ff, reg, nil, Config{
		Write: WritePolicy{Allow: map[string][]command.Op{
			"doc": {command.OpCreate, command.OpUpdate},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Disallowed op rejected by WritePolicy BEFORE simulator runs.
	if _, serr := tk.SimulateRemember(ctx, RememberRequest{Entity: "doc", Op: "delete", AggID: "d1"}); serr == nil {
		t.Fatal("expected policy error for disallowed delete")
	} else {
		var we *WriteError
		if !errors.As(serr, &we) || we.Code != "not_allowed" {
			t.Fatalf("expected not_allowed WriteError, got %v", serr)
		}
	}

	// Unknown op / empty payload rejected with validation_failed.
	if _, serr := tk.SimulateRemember(ctx, RememberRequest{Entity: "doc", Op: "create"}); serr == nil {
		t.Fatal("expected validation_failed for empty create payload")
	} else {
		var we *WriteError
		if !errors.As(serr, &we) || we.Code != "validation_failed" {
			t.Fatalf("expected validation_failed, got %v", serr)
		}
	}

	// Non-simulating Fabric returns not_supported.
	noSimTK, _ := NewToolkit(nonSimFabric{Fabric: ff}, reg, nil, Config{
		Write: WritePolicy{Allow: map[string][]command.Op{"doc": {command.OpCreate}}},
	})
	if _, serr := noSimTK.SimulateRemember(ctx, RememberRequest{
		Entity: "doc", Op: "create", Payload: json.RawMessage(`{"title":"Dry"}`),
	}); serr == nil {
		t.Fatal("expected not_supported for non-simulator fabric")
	} else {
		var we *WriteError
		if !errors.As(serr, &we) || we.Code != "not_supported" {
			t.Fatalf("expected not_supported, got %v", serr)
		}
	}

	// Valid dry-run returns diffs + events and commits ZERO rows.
	sim, serr := tk.SimulateRemember(ctx, RememberRequest{
		Entity:  "doc",
		Op:      "create",
		AggID:   "dry-1",
		Payload: json.RawMessage(`{"title":"Dry Run","body":"preview only"}`),
	})
	if serr != nil {
		t.Fatalf("SimulateRemember: %v", serr)
	}
	if len(sim.Diffs) != 1 || len(sim.Events) != 1 {
		t.Fatalf("expected 1 diff and 1 event, got %+v", sim)
	}
	var rows []tDoc
	if lerr := w.Rel.List(ctx, "doc", query.ListQuery{}, &rows); lerr != nil {
		t.Fatal(lerr)
	}
	if len(rows) != 0 {
		t.Fatalf("SimulateRemember committed %d rows, want 0", len(rows))
	}
}
