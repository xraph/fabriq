package agent

import (
	"context"

	"github.com/xraph/fabriq/core/command"
)

// CommandSimulator is optionally implemented by Fabrics that support dry-run
// transactional previews via command.Executor.Simulate.
type CommandSimulator interface {
	Simulate(ctx context.Context, cmds []command.Command) (command.SimulationResult, error)
}

// SimulateRemember validates req against WritePolicy and entity schema, then
// dry-runs the command inside a rolled-back transaction so callers preview
// diffs and emitted events with zero committed rows.
func (t *Toolkit) SimulateRemember(ctx context.Context, req RememberRequest) (command.SimulationResult, error) {
	cmd, err := t.prepareRememberCommand(req)
	if err != nil {
		return command.SimulationResult{}, err
	}
	sim, ok := t.fab.(CommandSimulator)
	if !ok {
		return command.SimulationResult{}, &WriteError{Code: "not_supported", Msg: "fabric does not support command simulation"}
	}
	return sim.Simulate(ctx, []command.Command{cmd})
}
