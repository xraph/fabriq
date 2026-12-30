package projection_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
)

type countingSnapshot struct {
	envs []event.Envelope
	hook func(context.Context) error
}

func (s countingSnapshot) SnapshotEntities(ctx context.Context, _ string, fn func(event.Envelope) error) error {
	if s.hook != nil {
		if err := s.hook(ctx); err != nil {
			return err
		}
	}
	for _, env := range s.envs {
		if err := fn(env); err != nil {
			return err
		}
	}
	return nil
}

type recordingSink struct {
	mu      sync.Mutex
	batches []int
	drops   atomic.Int64
}

func (s *recordingSink) ApplyMutations(_ context.Context, _ string, muts []projection.Mutation) error {
	s.mu.Lock()
	s.batches = append(s.batches, len(muts))
	s.mu.Unlock()
	return nil
}

func (s *recordingSink) DropTarget(context.Context, string) error {
	s.drops.Add(1)
	return nil
}

type memStateRepo struct {
	mu     sync.Mutex
	states map[string]projection.State
}

func (m *memStateRepo) Get(_ context.Context, tenantID, proj string) (projection.State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.states[tenantID+"/"+proj]
	if !ok {
		return projection.State{TenantID: tenantID, Projection: proj, ModelVersion: 1, Status: "live"}, nil
	}
	return st, nil
}

func (m *memStateRepo) Upsert(_ context.Context, st projection.State) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.states[st.TenantID+"/"+st.Projection] = st
	return nil
}

func (m *memStateRepo) AppliedVersion(context.Context, string, string, string, string) (int64, error) {
	return 0, nil
}

func (m *memStateRepo) TryStartRebuild(_ context.Context, tenantID, proj string) (projection.State, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := tenantID + "/" + proj
	st, ok := m.states[key]
	if !ok {
		st = projection.State{TenantID: tenantID, Projection: proj, ModelVersion: 1, Status: "live"}
	}
	if st.Status == "building" {
		return st, false, nil
	}
	building := st
	building.Status = "building"
	m.states[key] = building
	return st, true, nil
}

func (m *memStateRepo) CompareAndSwap(_ context.Context, expected, next projection.State) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := expected.TenantID + "/" + expected.Projection
	cur, ok := m.states[key]
	if !ok {
		cur = projection.State{TenantID: expected.TenantID, Projection: expected.Projection, ModelVersion: 1, Status: "live"}
	}
	if cur.ModelVersion != expected.ModelVersion || cur.Status != expected.Status || cur.TargetName != expected.TargetName {
		return false, nil
	}
	if cur.EventVersion > next.EventVersion {
		next.EventVersion = cur.EventVersion
	}
	m.states[key] = next
	return true, nil
}

var _ projection.ConditionalStateRepo = (*memStateRepo)(nil)

func TestRebuilder_BatchesSnapshotMutations(t *testing.T) {
	reg := testRegistry(t)
	envs := make([]event.Envelope, 600)
	for i := range envs {
		id := fmt.Sprintf("A%03d", i)
		envs[i] = event.Envelope{
			ID:        event.NewID(),
			TenantID:  "acme",
			Aggregate: "asset",
			AggID:     id,
			Version:   1,
			Type:      "asset.created",
			Payload:   []byte(fmt.Sprintf(`{"id":%q,"name":"Asset %d"}`, id, i)),
		}
	}
	sink := &recordingSink{}
	rb := &projection.Rebuilder{
		Projection: "graph",
		State:      &memStateRepo{states: map[string]projection.State{}},
		Sink:       sink,
		Applier:    projection.GraphApplier(reg),
		Snapshot:   countingSnapshot{envs: envs},
		TargetName: registry.GraphNameVersioned,
	}
	if _, _, err := rb.Rebuild(context.Background(), "acme"); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	// Each asset emits 3 mutations (NodeUpsert + 2 EdgeDelete for empty FKs):
	// 600 * 3 = 1800 mutations -> 7 full batches of 256 + trailing batch of 8.
	want := []int{256, 256, 256, 256, 256, 256, 256, 8}
	if len(sink.batches) != len(want) {
		t.Fatalf("batches = %v, want %v", sink.batches, want)
	}
	for i := range want {
		if sink.batches[i] != want[i] {
			t.Fatalf("batches = %v, want %v", sink.batches, want)
		}
	}
}

func TestRebuilder_ConcurrentRebuild_CASRejectsSecondWithoutDropTarget(t *testing.T) {
	reg := testRegistry(t)
	state := &memStateRepo{states: map[string]projection.State{}}
	sink := &recordingSink{}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	rb := &projection.Rebuilder{
		Projection: "graph",
		State:      state,
		Sink:       sink,
		Applier:    projection.GraphApplier(reg),
		Snapshot: countingSnapshot{
			hook: func(context.Context) error {
				once.Do(func() { close(entered) })
				<-release
				return nil
			},
		},
		TargetName: registry.GraphNameVersioned,
	}

	const workers = 4
	errs := make(chan error, workers)
	go func() {
		_, _, err := rb.Rebuild(context.Background(), "acme")
		errs <- err
	}()
	<-entered
	for i := 1; i < workers; i++ {
		go func() {
			_, _, err := rb.Rebuild(context.Background(), "acme")
			errs <- err
		}()
	}
	// Wait for losing callers to finish before releasing winner.
	var losers int
	for losers < workers-1 {
		err := <-errs
		if err == nil {
			t.Fatalf("concurrent rebuild unexpectedly succeeded while first rebuild holds lock")
		}
		if !strings.Contains(err.Error(), "rebuild already in progress") {
			t.Fatalf("unexpected concurrent rebuild error: %v", err)
		}
		losers++
	}
	close(release)
	if err := <-errs; err != nil {
		t.Fatalf("winning rebuild failed: %v", err)
	}
	if drops := sink.drops.Load(); drops != 1 {
		t.Fatalf("DropTarget called %d times, want 1", drops)
	}
}

func TestRebuilder_FinalizeDoesNotClobberConcurrentBuilding(t *testing.T) {
	reg := testRegistry(t)
	state := &memStateRepo{states: map[string]projection.State{
		"acme/graph": {TenantID: "acme", Projection: "graph", ModelVersion: 2, Status: "building", TargetName: "tenant_acme_v2"},
	}}
	sink := &recordingSink{}
	rb := &projection.Rebuilder{
		Projection: "graph",
		State:      state,
		Sink:       sink,
		Applier:    projection.GraphApplier(reg),
		Snapshot:   countingSnapshot{},
		TargetName: registry.GraphNameVersioned,
	}
	err := rb.Finalize(context.Background(), "acme", "tenant_acme_v1")
	if err == nil || !strings.Contains(err.Error(), "rebuild is in progress") {
		t.Fatalf("Finalize while building: got %v, want 'rebuild is in progress'", err)
	}
	st, _ := state.Get(context.Background(), "acme", "graph")
	if st.Status != "building" {
		t.Fatalf("Finalize clobbered building status: %+v", st)
	}
	if sink.drops.Load() != 0 {
		t.Fatalf("Finalize must not drop old target while rebuild is building")
	}
}

func TestRebuilder_PreservesConcurrentEventVersion(t *testing.T) {
	reg := testRegistry(t)
	state := &memStateRepo{states: map[string]projection.State{
		"acme/graph": {TenantID: "acme", Projection: "graph", ModelVersion: 1, EventVersion: "01AAA", Status: "live"},
	}}
	sink := &recordingSink{}
	rb := &projection.Rebuilder{
		Projection: "graph",
		State:      state,
		Sink:       sink,
		Applier:    projection.GraphApplier(reg),
		Snapshot: countingSnapshot{
			hook: func(ctx context.Context) error {
				st, _ := state.Get(ctx, "acme", "graph")
				st.EventVersion = "01ZZZ"
				return state.Upsert(ctx, st)
			},
		},
		TargetName: registry.GraphNameVersioned,
	}
	if _, _, err := rb.Rebuild(context.Background(), "acme"); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	st, _ := state.Get(context.Background(), "acme", "graph")
	if st.EventVersion != "01ZZZ" || st.Status != "soaking" || st.ModelVersion != 2 {
		t.Fatalf("flipped state did not preserve newer EventVersion: %+v", st)
	}
}

func TestRebuilder_FinalizeRejectsFlippingDuringOnFlip(t *testing.T) {
	reg := testRegistry(t)
	state := &memStateRepo{states: map[string]projection.State{
		"acme/graph": {TenantID: "acme", Projection: "graph", ModelVersion: 1, Status: "live", TargetName: "tenant_acme_v1"},
	}}
	sink := &recordingSink{}
	var finalizeErr error
	var statusDuringFlip string
	rb := &projection.Rebuilder{
		Projection: "graph",
		State:      state,
		Sink:       sink,
		Applier:    projection.GraphApplier(reg),
		Snapshot:   countingSnapshot{},
		TargetName: registry.GraphNameVersioned,
	}
	rb.OnFlip = func(ctx context.Context, tenantID string, _, _ int) error {
		st, _ := state.Get(ctx, tenantID, "graph")
		statusDuringFlip = st.Status
		finalizeErr = rb.Finalize(ctx, tenantID, "tenant_acme_v1")
		return nil
	}
	if _, _, err := rb.Rebuild(context.Background(), "acme"); err != nil {
		t.Fatalf("Rebuild: %v", err)
	}
	if statusDuringFlip != "flipping" {
		t.Fatalf("status during OnFlip = %q, want flipping", statusDuringFlip)
	}
	if finalizeErr == nil || !strings.Contains(finalizeErr.Error(), "rebuild is in progress") {
		t.Fatalf("Finalize during OnFlip = %v, want 'rebuild is in progress'", finalizeErr)
	}
	st, _ := state.Get(context.Background(), "acme", "graph")
	if st.Status != "soaking" {
		t.Fatalf("final status = %q, want soaking", st.Status)
	}
}
