package projection

import (
	"context"
	"fmt"
	"sync"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/tenant"
)

// Snapshotter streams a tenant's aggregates as synthetic envelopes at
// their current version (implemented by adapters/postgres — rebuilds
// always replay FROM POSTGRES, never from another projection).
type Snapshotter interface {
	SnapshotEntities(ctx context.Context, tenantID string, fn func(env event.Envelope) error) error
}

// TargetSink is a Sink whose targets can also be dropped (rebuild
// cleanup).
type TargetSink interface {
	Sink
	DropTarget(ctx context.Context, target string) error
}

// Rebuilder performs blue-green projection rebuilds:
//
//  1. Mark projection_state status=building. From this moment the live
//     engine dual-applies every event to the live AND building targets
//     (Engine.TargetsFor) — the live catch-up.
//  2. Replay the Postgres snapshot into the building target. Version
//     gating makes the overlap with live applies safe in both orders.
//  3. Flip: model_version++, target_name=building target, status=soaking.
//     Readers resolve targets through projection_state, so the flip is
//     atomic for them.
//  4. Finalize (after soak): drop the old target, status=live.
const defaultRebuildBatchSize = 256

type Rebuilder struct {
	mu         sync.Mutex // fallback serialization when State does not implement ConditionalStateRepo
	Projection string     // "graph" | "search"
	State      StateRepo
	Sink       TargetSink
	Applier    Applier
	Custom     []CustomApplier // MUST mirror the live Engine.Custom so rebuilds stay identical
	Snapshot   Snapshotter
	// BatchSize bounds how many mutations are buffered before flushing to
	// Sink.ApplyMutations during snapshot replay (<= 0 defaults to 256).
	BatchSize int
	// TargetName derives the versioned build target (registry naming).
	TargetName func(tenantID string, modelVersion int) string
	// OnFlip runs right after the state pointer flips — the seam for
	// engine-side cutovers that must accompany it (Elasticsearch swaps
	// the tenant aliases here, atomically, in one _aliases call).
	OnFlip func(ctx context.Context, tenantID string, oldModelVersion, newModelVersion int) error
}

// Rebuild builds and flips; it returns the old and new target names (the
// old one is dropped by Finalize after the soak window, or immediately if
// the operator passes --drop-old).
func (r *Rebuilder) Rebuild(ctx context.Context, tenantID string) (oldTarget, newTarget string, err error) {
	if r.State == nil || r.Sink == nil || r.Applier == nil || r.Snapshot == nil || r.TargetName == nil {
		return "", "", fmt.Errorf("fabriq: rebuilder %q not fully wired", r.Projection)
	}

	var prevState, buildingState State
	cs, hasCAS := r.State.(ConditionalStateRepo)
	if hasCAS {
		var acquired bool
		prevState, acquired, err = cs.TryStartRebuild(ctx, tenantID, r.Projection)
		if err != nil {
			return "", "", err
		}
		if !acquired {
			return "", "", fmt.Errorf("fabriq: rebuild already in progress for %s/%s", tenantID, r.Projection)
		}
		buildingState = prevState
		buildingState.Status = "building"
	} else {
		r.mu.Lock()
		st, gerr := r.State.Get(ctx, tenantID, r.Projection)
		if gerr != nil {
			r.mu.Unlock()
			return "", "", gerr
		}
		if st.Status == "building" {
			r.mu.Unlock()
			return "", "", fmt.Errorf("fabriq: rebuild already in progress for %s/%s", tenantID, r.Projection)
		}
		prevState = st
		buildingState = st
		buildingState.Status = "building"
		if upErr := r.State.Upsert(ctx, buildingState); upErr != nil {
			r.mu.Unlock()
			return "", "", upErr
		}
		r.mu.Unlock()
	}

	oldTarget = prevState.TargetName
	buildVersion := prevState.ModelVersion + 1
	newTarget = r.TargetName(tenantID, buildVersion)
	ownedState := buildingState

	revert := func() {
		bgCtx := context.WithoutCancel(ctx)
		if hasCAS {
			_, _ = cs.CompareAndSwap(bgCtx, ownedState, prevState)
			return
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		cur, gerr := r.State.Get(bgCtx, tenantID, r.Projection)
		if gerr != nil {
			return
		}
		if cur.ModelVersion != ownedState.ModelVersion || cur.Status != ownedState.Status || cur.TargetName != ownedState.TargetName {
			return
		}
		restore := prevState
		if cur.EventVersion > restore.EventVersion {
			restore.EventVersion = cur.EventVersion
		}
		_ = r.State.Upsert(bgCtx, restore)
	}

	tctx, err := tenant.WithTenant(ctx, tenantID)
	if err != nil {
		revert()
		return "", "", err
	}

	// A previous abandoned attempt may have left a partial target behind.
	if dropErr := r.Sink.DropTarget(tctx, newTarget); dropErr != nil {
		revert()
		return "", "", dropErr
	}

	// Snapshot replay. Payloads are current-shape: no upcasters here.
	batchSize := r.BatchSize
	if batchSize <= 0 {
		batchSize = defaultRebuildBatchSize
	}
	batch := make([]Mutation, 0, batchSize)
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if ferr := r.Sink.ApplyMutations(tctx, newTarget, batch); ferr != nil {
			return ferr
		}
		batch = batch[:0]
		return nil
	}
	err = r.Snapshot.SnapshotEntities(ctx, tenantID, func(env event.Envelope) error {
		muts, aerr := ApplyChain(r.Applier, r.Custom, r.Projection, env)
		if aerr != nil || len(muts) == 0 {
			return aerr
		}
		for _, m := range muts {
			batch = append(batch, m)
			if len(batch) >= batchSize {
				if ferr := flush(); ferr != nil {
					return ferr
				}
			}
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		revert()
		return "", "", fmt.Errorf("fabriq: rebuild %s/%s: %w", tenantID, r.Projection, err)
	}

	// Flip the pointer: readers follow projection_state atomically.
	// When OnFlip is configured, hold status="flipping" so a concurrent Finalize
	// cannot drop oldTarget before the engine-side cutover finishes.
	oldModel := buildVersion - 1
	targetStatus := "soaking"
	if r.OnFlip != nil {
		targetStatus = "flipping"
	}
	flippedState := buildingState
	flippedState.ModelVersion = buildVersion
	flippedState.TargetName = newTarget
	flippedState.Status = targetStatus
	if hasCAS {
		swapped, serr := cs.CompareAndSwap(ctx, buildingState, flippedState)
		if serr != nil {
			revert()
			return "", "", serr
		}
		if !swapped {
			return "", "", fmt.Errorf("fabriq: rebuild %s/%s state modified concurrently before flip", tenantID, r.Projection)
		}
	} else {
		r.mu.Lock()
		uerr := r.State.Upsert(ctx, flippedState)
		r.mu.Unlock()
		if uerr != nil {
			revert()
			return "", "", uerr
		}
	}
	ownedState = flippedState

	if r.OnFlip != nil {
		if ferr := r.OnFlip(ctx, tenantID, oldModel, buildVersion); ferr != nil {
			revert()
			return "", "", fmt.Errorf("fabriq: flip cutover %s/%s: %w", tenantID, r.Projection, ferr)
		}
		soakingState := flippedState
		soakingState.Status = "soaking"
		if hasCAS {
			swapped, serr := cs.CompareAndSwap(ctx, flippedState, soakingState)
			if serr != nil {
				return "", "", serr
			}
			if !swapped {
				return "", "", fmt.Errorf("fabriq: rebuild %s/%s state modified concurrently after flip", tenantID, r.Projection)
			}
		} else {
			r.mu.Lock()
			uerr := r.State.Upsert(ctx, soakingState)
			r.mu.Unlock()
			if uerr != nil {
				return "", "", uerr
			}
		}
	}
	return oldTarget, newTarget, nil
}

// Finalize ends the soak: drops the old target and marks the projection
// live. oldTarget may be empty (first rebuild: the unversioned default
// target was the implicit live one — pass it explicitly to drop it).
func (r *Rebuilder) Finalize(ctx context.Context, tenantID, oldTarget string) error {
	st, err := r.State.Get(ctx, tenantID, r.Projection)
	if err != nil {
		return err
	}
	if st.Status == "building" || st.Status == "flipping" {
		return fmt.Errorf("fabriq: cannot finalize %s/%s while a rebuild is in progress", tenantID, r.Projection)
	}
	if oldTarget != "" && oldTarget != st.TargetName {
		tctx, terr := tenant.WithTenant(ctx, tenantID)
		if terr != nil {
			return terr
		}
		if derr := r.Sink.DropTarget(tctx, oldTarget); derr != nil {
			return derr
		}
	}
	if st.Status == "live" {
		return nil
	}
	liveState := st
	liveState.Status = "live"
	if cs, ok := r.State.(ConditionalStateRepo); ok {
		swapped, serr := cs.CompareAndSwap(ctx, st, liveState)
		if serr != nil {
			return serr
		}
		if !swapped {
			return fmt.Errorf("fabriq: finalize %s/%s aborted due to concurrent state change", tenantID, r.Projection)
		}
		return nil
	}
	return r.State.Upsert(ctx, liveState)
}
