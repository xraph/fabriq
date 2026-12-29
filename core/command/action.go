package command

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/tenant"
)

// ActionSpec declares a named, schema-described ontology action that compiles
// JSON input into one or more Commands.
type ActionSpec struct {
	Name        string
	Description string
	InputSchema json.RawMessage
	Build       func(ctx context.Context, input json.RawMessage) ([]Command, error)
}

// ActionRegistry stores named ActionSpecs for execution, dry-run simulation,
// and agent tool export. Safe for concurrent reads and writes.
type ActionRegistry struct {
	mu      sync.RWMutex
	actions map[string]ActionSpec
}

// NewActionRegistry constructs an empty ActionRegistry.
func NewActionRegistry() *ActionRegistry {
	return &ActionRegistry{actions: map[string]ActionSpec{}}
}

// Register adds spec to the registry. It rejects empty names, nil Build
// callbacks, and duplicate names.
func (r *ActionRegistry) Register(spec ActionSpec) error {
	if spec.Name == "" {
		return fmt.Errorf("fabriq: action name is required")
	}
	if spec.Build == nil {
		return fmt.Errorf("fabriq: action %q requires a Build function", spec.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.actions[spec.Name]; dup {
		return fmt.Errorf("fabriq: duplicate action %q", spec.Name)
	}
	r.actions[spec.Name] = spec
	return nil
}

// MustRegister registers spec and panics on error.
func (r *ActionRegistry) MustRegister(spec ActionSpec) {
	if err := r.Register(spec); err != nil {
		panic(err)
	}
}

// Get returns the ActionSpec registered under name.
func (r *ActionRegistry) Get(name string) (ActionSpec, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	spec, ok := r.actions[name]
	return spec, ok
}

// All returns every registered ActionSpec sorted by Name.
func (r *ActionRegistry) All() []ActionSpec {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ActionSpec, 0, len(r.actions))
	for _, spec := range r.actions {
		out = append(out, spec)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// WithActions attaches an ActionRegistry to an Executor.
func WithActions(ar *ActionRegistry) ExecutorOption {
	return func(x *Executor) { x.actions = ar }
}

// Actions returns the ActionRegistry attached to the executor, or nil.
func (x *Executor) Actions() *ActionRegistry { return x.actions }

// SimulationDiff captures the before and after images for one simulated command.
type SimulationDiff struct {
	Entity        string         `json:"entity"`
	AggID         string         `json:"agg_id"`
	Op            string         `json:"op"`
	Before        map[string]any `json:"before,omitempty"`
	After         map[string]any `json:"after,omitempty"`
	ChangedFields []string       `json:"changed_fields,omitempty"`
}

// SimulationResult reports the dry-run outcome of Simulate or SimulateAction.
// No rows or outbox events are committed.
type SimulationResult struct {
	Diffs            []SimulationDiff `json:"diffs,omitempty"`
	Events           []event.Envelope `json:"events,omitempty"`
	ValidationErrors []string         `json:"validation_errors,omitempty"`
}

// errDryRunRollback aborts the InTenantTx closure after staging all simulated
// commands so zero rows, outbox events, or idempotency keys commit.
var errDryRunRollback = errors.New("fabriq: dry-run rollback")

// ExecAction resolves the named ActionSpec, builds its commands, and runs them
// atomically via ExecBatch.
func (x *Executor) ExecAction(ctx context.Context, name string, input json.RawMessage) ([]Result, error) {
	spec, err := x.resolveAction(ctx, name)
	if err != nil {
		return nil, err
	}
	cmds, berr := spec.Build(ctx, input)
	if berr != nil {
		return nil, fmt.Errorf("fabriq: build action %q: %w", name, berr)
	}
	return x.ExecBatch(ctx, cmds)
}

// SimulateAction resolves the named ActionSpec, builds its commands, and dry-runs
// them inside a rolled-back tenant transaction.
func (x *Executor) SimulateAction(ctx context.Context, name string, input json.RawMessage) (SimulationResult, error) {
	spec, err := x.resolveAction(ctx, name)
	if err != nil {
		return SimulationResult{}, err
	}
	cmds, berr := spec.Build(ctx, input)
	if berr != nil {
		return SimulationResult{ValidationErrors: []string{berr.Error()}}, nil
	}
	return x.Simulate(ctx, cmds)
}

func (x *Executor) resolveAction(ctx context.Context, name string) (ActionSpec, error) {
	if _, err := tenant.Require(ctx); err != nil {
		return ActionSpec{}, err
	}
	if x.actions == nil {
		return ActionSpec{}, &fabriqerr.NotFoundError{Entity: "action", ID: name}
	}
	spec, ok := x.actions.Get(name)
	if !ok {
		return ActionSpec{}, &fabriqerr.NotFoundError{Entity: "action", ID: name}
	}
	return spec, nil
}

// Simulate runs cmds through preparation, transactional apply, and lifecycle
// hooks inside InTenantTx, captures diffs, emitted events, and validation
// errors, and always aborts the transaction via errDryRunRollback so zero rows
// or outbox events commit. Post-commit hooks never run.
func (x *Executor) Simulate(ctx context.Context, cmds []Command) (SimulationResult, error) {
	if _, err := tenant.Require(ctx); err != nil {
		return SimulationResult{}, err
	}
	var sim SimulationResult
	if len(cmds) == 0 {
		return sim, nil
	}

	prepared := make([]*preparedCommand, 0, len(cmds))
	for i, cmd := range cmds {
		p, perr := x.prepare(ctx, cmd)
		if perr != nil {
			sim.ValidationErrors = append(sim.ValidationErrors,
				fmt.Sprintf("command %d (%s %s): %s", i, cmd.Op.Verb(), cmd.Entity, perr.Error()))
			continue
		}
		prepared = append(prepared, p)
	}
	if len(sim.ValidationErrors) > 0 {
		return sim, nil
	}

	err := x.store.InTenantTx(ctx, func(ctx context.Context, tx Tx) error {
		// Reset on retry: InTenantTx may invoke the closure more than once.
		sim.Diffs = sim.Diffs[:0]
		sim.Events = sim.Events[:0]
		sim.ValidationErrors = sim.ValidationErrors[:0]

		rr, hasReader := tx.(RowReaderTx)
		for _, p := range prepared {
			var before map[string]any
			if hasReader {
				row, rerr := rr.CurrentRow(ctx, p.entity, p.aggID)
				if rerr != nil {
					return rerr
				}
				before = row
			}
			_, change, aerr := x.apply(ctx, tx, p)
			if aerr != nil {
				if errors.Is(aerr, context.Canceled) || errors.Is(aerr, context.DeadlineExceeded) {
					return aerr
				}
				sim.ValidationErrors = append(sim.ValidationErrors, aerr.Error())
				return errDryRunRollback
			}
			if change.Envelope.ID == "" {
				continue // idempotent replay: no new diff or event
			}
			var after map[string]any
			if change.Op != OpDelete && len(change.Envelope.Payload) > 0 {
				_ = json.Unmarshal(change.Envelope.Payload, &after)
			}
			sim.Diffs = append(sim.Diffs, SimulationDiff{
				Entity:        p.entity.Spec.Name,
				AggID:         p.aggID,
				Op:            opName(p.cmd.Op),
				Before:        before,
				After:         after,
				ChangedFields: change.Envelope.ChangedFields,
			})
			sim.Events = append(sim.Events, change.Envelope)
		}
		return errDryRunRollback
	})
	if errors.Is(err, errDryRunRollback) {
		return sim, nil
	}
	if err != nil {
		return SimulationResult{}, err
	}
	return sim, nil
}
