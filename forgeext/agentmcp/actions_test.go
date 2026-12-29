package agentmcp

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/xraph/fabriq/core/command"
)

func TestDispatchWithActions_ListsAndSimulatesActions(t *testing.T) {
	tk, ff, ctx := newToolkit(t)
	actions := command.NewActionRegistry()
	actions.MustRegister(command.ActionSpec{
		Name:        "rename_doc",
		Description: "Rename an mcpdoc",
		InputSchema: json.RawMessage(`{"type":"object","required":["id","title"],"properties":{"id":{"type":"string"},"title":{"type":"string"}}}`),
		Build: func(_ context.Context, raw json.RawMessage) ([]command.Command, error) {
			var in struct {
				ID    string `json:"id"`
				Title string `json:"title"`
			}
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, err
			}
			return []command.Command{{
				Entity: "mcpdoc", Op: command.OpUpsert, AggID: in.ID,
				Payload: &mcpDoc{Title: in.Title},
			}}, nil
		},
	})
	exec, err := command.NewExecutor(ff.w.Registry, ff.w.Store, command.WithActions(actions))
	if err != nil {
		t.Fatal(err)
	}

	// tools/list must include rename_doc and rename_doc.simulate
	listResp := DispatchWithActions(ctx, tk, actions, exec, []byte(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	var listOut struct {
		Result struct {
			Tools []mcpTool `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal(listResp, &listOut); err != nil {
		t.Fatalf("bad list response %s: %v", listResp, err)
	}
	found := map[string]bool{}
	for _, tl := range listOut.Result.Tools {
		found[tl.Name] = true
	}
	if !found["rename_doc"] || !found["rename_doc.simulate"] {
		t.Fatalf("missing action tools in tools/list: %s", listResp)
	}

	// tools/call rename_doc.simulate must return simulation result without committing
	simResp := DispatchWithActions(ctx, tk, actions, exec, []byte(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"rename_doc.simulate","arguments":{"id":"d1","title":"Draft"}}}`))
	var callOut struct {
		Result callResult `json:"result"`
	}
	if err := json.Unmarshal(simResp, &callOut); err != nil {
		t.Fatalf("bad sim response %s: %v", simResp, err)
	}
	if callOut.Result.IsError {
		t.Fatalf("simulate returned error: %s", simResp)
	}
	if len(ff.w.Store.Outbox()) != 0 {
		t.Fatalf("simulate must not commit outbox events, got %d", len(ff.w.Store.Outbox()))
	}

	// tools/call rename_doc must execute and commit
	execResp := DispatchWithActions(ctx, tk, actions, exec, []byte(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"rename_doc","arguments":{"id":"d1","title":"Final"}}}`))
	callOut = struct {
		Result callResult `json:"result"`
	}{}
	if err := json.Unmarshal(execResp, &callOut); err != nil {
		t.Fatalf("bad exec response %s: %v", execResp, err)
	}
	if callOut.Result.IsError {
		t.Fatalf("action exec returned error: %s", execResp)
	}
	if len(ff.w.Store.Outbox()) != 1 {
		t.Fatalf("expected 1 committed event after action exec, got %d", len(ff.w.Store.Outbox()))
	}

	// nil executor returns isError=true instead of panicking
	noExecResp := DispatchWithActions(ctx, tk, actions, nil, []byte(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"rename_doc.simulate","arguments":{"id":"d1","title":"X"}}}`))
	callOut = struct {
		Result callResult `json:"result"`
	}{}
	if err := json.Unmarshal(noExecResp, &callOut); err != nil {
		t.Fatalf("bad no-exec response %s: %v", noExecResp, err)
	}
	if !callOut.Result.IsError {
		t.Fatalf("expected isError when ActionExecutor is nil, got %s", noExecResp)
	}
}

func TestWithActions_OptionSetsConfig(t *testing.T) {
	ar := command.NewActionRegistry()
	var cfg config
	WithActions(ar, nil)(&cfg)
	if cfg.Actions != ar {
		t.Fatal("WithActions did not set Actions")
	}
}
