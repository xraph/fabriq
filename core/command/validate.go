package command

import (
	"context"
	"fmt"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// preparedCommand is a validated command with its registry entity and
// column-keyed payload values, ready to apply inside the transaction.
type preparedCommand struct {
	cmd         Command
	entity      *registry.Entity
	tenantID    string
	scopeID     string
	aggID       string
	vals        map[string]any // nil for deletes and patches (merged in tx)
	patch       map[string]any // populated for OpPatch
	payloadHash string         // populated when IdempotencyKey is set
}

// prepare performs all pre-transaction validation: registry lookup, kind
// check, payload binding, spec-driven validation, structural stamping.
func (x *Executor) prepare(ctx context.Context, cmd Command) (*preparedCommand, error) {
	tenantID, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	ent, ok := x.reg.Get(cmd.Entity)
	if !ok {
		return nil, fabriqerr.New(fabriqerr.CodeInvalidInput,
			"Unknown entity type.", fabriqerr.WithEntity(cmd.Entity, ""))
	}
	if ent.Spec.Kind != registry.KindAggregate {
		return nil, fmt.Errorf("fabriq: entity %q is a %s; the command plane only writes aggregates (document writes go through the document plane)",
			cmd.Entity, ent.Spec.Kind)
	}

	p := &preparedCommand{cmd: cmd, entity: ent, tenantID: tenantID, scopeID: tenant.ScopeOrEmpty(ctx), aggID: cmd.AggID}

	switch cmd.Op {
	case OpCreate:
		if p.aggID == "" {
			p.aggID = event.NewID()
		}
	case OpUpdate, OpDelete, OpUpsert, OpPatch:
		if p.aggID == "" {
			return nil, fmt.Errorf("fabriq: %s requires AggID", opName(cmd.Op))
		}
	default:
		return nil, fmt.Errorf("fabriq: unknown op %d", cmd.Op)
	}

	switch cmd.Op {
	case OpDelete:
		if cmd.Payload != nil {
			return nil, fmt.Errorf("fabriq: delete must not carry a payload")
		}
		if cmd.Patch != nil {
			return nil, fmt.Errorf("fabriq: delete must not carry a patch")
		}
	case OpPatch:
		patchVals, perr := preparePatch(ent, cmd)
		if perr != nil {
			return nil, perr
		}
		p.patch = patchVals
	default:
		if cmd.Payload == nil {
			return nil, fmt.Errorf("fabriq: %s requires a payload", cmd.Op.Verb())
		}
		vals, verr := ent.Binding.ValuesByColumn(cmd.Payload)
		if verr != nil {
			return nil, verr
		}
		// Tenant forgery check: a payload may leave tenant_id empty (it will be
		// stamped) but must never carry a different tenant.
		if v, hasTenant := vals[registry.ColumnTenant].(string); hasTenant && v != "" && v != tenantID {
			return nil, fmt.Errorf("fabriq: payload tenant_id %q does not match context tenant %q", v, tenantID)
		}
		if rerr := validateRequired(ent, vals); rerr != nil {
			return nil, rerr
		}
		skipTypes := cmd.SkipTypeCheck || (ent.Spec.Schema != nil && ent.Spec.Schema.NoTypeCheck)
		if !skipTypes {
			if cerr := registry.CoerceRow(ent, vals); cerr != nil {
				return nil, cerr
			}
		}
		if ent.Spec.Validate != nil {
			if iverr := ent.Spec.Validate(vals); iverr != nil {
				return nil, fmt.Errorf("fabriq: entity %q validation: %w", ent.Spec.Name, iverr)
			}
		}
		p.vals = vals
	}

	if cmd.IdempotencyKey != "" {
		hash, herr := commandPayloadHash(p)
		if herr != nil {
			return nil, herr
		}
		p.payloadHash = hash
	}
	return p, nil
}

// validateRequired enforces the spec-driven v1 rule: NOT NULL columns
// without defaults must not be zero-valued strings.
func validateRequired(ent *registry.Entity, vals map[string]any) error {
	for _, col := range ent.Binding.Required() {
		v, ok := vals[col]
		if !ok || v == nil {
			return fmt.Errorf("fabriq: entity %q: required column %q missing", ent.Spec.Name, col)
		}
		if s, isStr := v.(string); isStr && s == "" {
			return fmt.Errorf("fabriq: entity %q: required column %q is empty", ent.Spec.Name, col)
		}
	}
	return nil
}

// stampedValues returns the column values with the structural columns
// forced: id, tenant_id and version always come from the executor, never
// from the caller.
func (p *preparedCommand) stampedValues(version int64) map[string]any {
	return stampRow(p, p.vals, version)
}

// stampRow returns a shallow copy of vals with id, tenant_id, version, and
// optional scope_id forced from p. Returns nil for deletes.
func stampRow(p *preparedCommand, vals map[string]any, version int64) map[string]any {
	if p.cmd.Op == OpDelete {
		return nil
	}
	out := make(map[string]any, len(vals))
	for k, v := range vals {
		out[k] = v
	}
	out[registry.ColumnID] = p.aggID
	out[registry.ColumnTenant] = p.tenantID
	out[registry.ColumnVersion] = version
	if p.scopeID != "" && p.entity.Binding.HasColumn(registry.ColumnScope) {
		out[registry.ColumnScope] = p.scopeID
	}
	return out
}
