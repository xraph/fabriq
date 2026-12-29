package agentmcp

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
)

// simulateSuffix is appended to an ActionSpec name to expose its dry-run MCP
// tool variant.
const simulateSuffix = ".simulate"

// ActionExecutor executes and simulates registered command.ActionSpecs.
// *command.Executor satisfies this interface directly.
type ActionExecutor interface {
	ExecAction(ctx context.Context, name string, input json.RawMessage) ([]command.Result, error)
	SimulateAction(ctx context.Context, name string, input json.RawMessage) (command.SimulationResult, error)
}

var _ ActionExecutor = (*command.Executor)(nil)

func actionTools(reg *command.ActionRegistry, exec ActionExecutor) []agent.Tool {
	if reg == nil {
		return nil
	}
	specs := reg.All()
	tools := make([]agent.Tool, 0, len(specs)*2)
	for _, spec := range specs {
		schema := spec.InputSchema
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		name := spec.Name
		desc := spec.Description
		simDesc := "Dry-run simulate action: " + desc
		if strings.TrimSpace(desc) == "" {
			simDesc = "Dry-run simulate action " + name
		}
		tools = append(tools,
			agent.Tool{
				Name:        name,
				Description: desc,
				InputSchema: schema,
				Handler: func(ctx context.Context, args json.RawMessage) (any, error) {
					if exec == nil {
						return nil, fmt.Errorf("agentmcp: action executor not configured for %q", name)
					}
					return exec.ExecAction(ctx, name, args)
				},
			},
			agent.Tool{
				Name:        name + simulateSuffix,
				Description: simDesc,
				InputSchema: schema,
				Handler: func(ctx context.Context, args json.RawMessage) (any, error) {
					if exec == nil {
						return nil, fmt.Errorf("agentmcp: action executor not configured for %q", name+simulateSuffix)
					}
					return exec.SimulateAction(ctx, name, args)
				},
			},
		)
	}
	return tools
}
