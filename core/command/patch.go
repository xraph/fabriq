package command

import (
	"context"
	"fmt"
	"maps"
	"reflect"
	"sort"

	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/registry"
)

// RowReaderTx is an optional Tx capability that reads the current stored row
// for an aggregate (tenant-scoped and row-locked inside the write transaction).
// OpPatch uses it to merge partial column updates onto the persisted image, and
// Simulate uses it to capture before-images.
type RowReaderTx interface {
	CurrentRow(ctx context.Context, ent *registry.Entity, aggID string) (map[string]any, error)
}

// preparePatch validates an OpPatch command before a transaction is opened and
// returns a cloned (and dynamically coerced) patch map so caller state is never
// mutated across retries.
func preparePatch(ent *registry.Entity, cmd Command) (map[string]any, error) {
	if cmd.Payload != nil {
		return nil, fmt.Errorf("fabriq: patch must not carry a payload")
	}
	if len(cmd.Patch) == 0 {
		return nil, fabriqerr.New(fabriqerr.CodeInvalidInput, "patch requires at least one field",
			fabriqerr.WithEntity(ent.Spec.Name, cmd.AggID))
	}
	out := make(map[string]any, len(cmd.Patch))
	for col, val := range cmd.Patch {
		if registry.IsReservedColumn(col) {
			return nil, fabriqerr.New(fabriqerr.CodeInvalidInput,
				fmt.Sprintf("patch cannot modify structural column %q", col),
				fabriqerr.WithEntity(ent.Spec.Name, cmd.AggID))
		}
		if !ent.Binding.HasColumn(col) {
			return nil, fabriqerr.New(fabriqerr.CodeInvalidInput,
				fmt.Sprintf("entity %q has no column %q", ent.Spec.Name, col),
				fabriqerr.WithEntity(ent.Spec.Name, cmd.AggID))
		}
		out[col] = val
	}
	skipTypes := cmd.SkipTypeCheck || (ent.Spec.Schema != nil && ent.Spec.Schema.NoTypeCheck)
	if !skipTypes {
		if err := registry.CoerceRow(ent, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// mergePatchInTx reads the current row via RowReaderTx, overlays p.patch,
// re-validates the merged row against the entity binding and spec, and returns
// the merged column map plus the sorted list of columns whose values changed.
func mergePatchInTx(ctx context.Context, tx Tx, p *preparedCommand) (merged map[string]any, changed []string, err error) {
	rr, ok := tx.(RowReaderTx)
	if !ok {
		return nil, nil, fmt.Errorf("fabriq: store tx does not support OpPatch (missing CurrentRow): %w", fabriqerr.ErrStoreNotConfigured)
	}
	existing, rerr := rr.CurrentRow(ctx, p.entity, p.aggID)
	if rerr != nil {
		return nil, nil, rerr
	}
	if existing == nil {
		return nil, nil, &fabriqerr.NotFoundError{Entity: p.entity.Spec.Name, ID: p.aggID}
	}

	merged = maps.Clone(existing)
	if merged == nil {
		merged = make(map[string]any, len(p.patch))
	}
	for col, val := range p.patch {
		merged[col] = val
	}

	if !p.entity.Binding.IsDynamic() {
		model := p.entity.Binding.NewModel()
		if perr := p.entity.Binding.Populate(model, merged); perr != nil {
			return nil, nil, fabriqerr.Wrap(fabriqerr.CodeInvalidInput, perr, perr.Error(),
				fabriqerr.WithEntity(p.entity.Spec.Name, p.aggID))
		}
		normalized, nerr := p.entity.Binding.ValuesByColumn(model)
		if nerr != nil {
			return nil, nil, nerr
		}
		merged = normalized
	}

	if verr := validateRequired(p.entity, merged); verr != nil {
		return nil, nil, verr
	}
	if p.entity.Spec.Validate != nil {
		if iverr := p.entity.Spec.Validate(merged); iverr != nil {
			return nil, nil, fmt.Errorf("fabriq: entity %q validation: %w", p.entity.Spec.Name, iverr)
		}
	}

	changed = diffPatchedFields(existing, merged, p.patch)
	return merged, changed, nil
}

// diffPatchedFields returns the sorted column names from patch whose value in
// after differs from before. When a patch makes no value changes (all values
// matched the existing row), it falls back to the sorted patched keys so
// OpPatch never emits an empty ChangedFields that Envelope.TouchesAny would
// treat as a full-image update.
func diffPatchedFields(before, after, patch map[string]any) []string {
	var changed []string
	for col := range patch {
		if !reflect.DeepEqual(before[col], after[col]) {
			changed = append(changed, col)
		}
	}
	if len(changed) == 0 {
		for col := range patch {
			changed = append(changed, col)
		}
	}
	sort.Strings(changed)
	return changed
}
