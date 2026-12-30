package fabriq

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xraph/fabriq/core/projection"
)

type spyStateRepo struct {
	mu     sync.Mutex
	states map[string]projection.State
	gets   atomic.Int64
}

func (s *spyStateRepo) AppliedVersion(context.Context, string, string, string, string) (int64, error) {
	return 0, nil
}

func (s *spyStateRepo) Get(_ context.Context, tenantID, proj string) (projection.State, error) {
	s.gets.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	if st, ok := s.states[tenantID+"/"+proj]; ok {
		return st, nil
	}
	return projection.State{TenantID: tenantID, Projection: proj, ModelVersion: 1, Status: "live"}, nil
}

func (s *spyStateRepo) Upsert(_ context.Context, st projection.State) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.states[st.TenantID+"/"+st.Projection] = st
	return nil
}

func TestStateCache_CachesAndInvalidatesImmediately(t *testing.T) {
	repo := &spyStateRepo{states: map[string]projection.State{
		"acme/graph": {TenantID: "acme", Projection: "graph", ModelVersion: 1, Status: "live", TargetName: "tenant_acme"},
	}}
	var sc stateCache
	ctx := context.Background()

	st1, err := sc.get(ctx, repo, "acme", "graph")
	if err != nil || st1.Status != "live" {
		t.Fatalf("st1=%+v err=%v", st1, err)
	}
	st2, err := sc.get(ctx, repo, "acme", "graph")
	if err != nil || st2.Status != "live" {
		t.Fatalf("st2=%+v err=%v", st2, err)
	}
	if gets := repo.gets.Load(); gets != 1 {
		t.Fatalf("expected 1 Get due to cache hit, got %d", gets)
	}

	// Simulate rebuild starting and invalidating the cache immediately.
	_ = repo.Upsert(ctx, projection.State{TenantID: "acme", Projection: "graph", ModelVersion: 1, Status: "building", TargetName: "tenant_acme"})
	sc.invalidate("acme", "graph")

	st3, err := sc.get(ctx, repo, "acme", "graph")
	if err != nil || st3.Status != "building" {
		t.Fatalf("expected immediate building status after invalidate, got %+v err=%v", st3, err)
	}
	if gets := repo.gets.Load(); gets != 2 {
		t.Fatalf("expected 2 Gets after invalidate, got %d", gets)
	}
}

type blockingStateRepo struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	st      projection.State
}

func (b *blockingStateRepo) AppliedVersion(context.Context, string, string, string, string) (int64, error) {
	return 0, nil
}

func (b *blockingStateRepo) Get(context.Context, string, string) (projection.State, error) {
	b.once.Do(func() { close(b.entered) })
	<-b.release
	return b.st, nil
}

func (b *blockingStateRepo) Upsert(context.Context, projection.State) error { return nil }

func TestStateCache_InvalidatePreventsStaleInFlightFill(t *testing.T) {
	var sc stateCache
	staleRepo := &blockingStateRepo{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		st:      projection.State{TenantID: "acme", Projection: "graph", ModelVersion: 1, Status: "live", TargetName: "tenant_acme"},
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = sc.get(context.Background(), staleRepo, "acme", "graph")
	}()
	<-staleRepo.entered
	// Concurrent state transition invalidates cache while stale Get is in flight.
	sc.invalidate("acme", "graph")
	close(staleRepo.release)
	<-done

	freshRepo := &spyStateRepo{states: map[string]projection.State{
		"acme/graph": {TenantID: "acme", Projection: "graph", ModelVersion: 2, Status: "soaking", TargetName: "tenant_acme_v2"},
	}}
	got, err := sc.get(context.Background(), freshRepo, "acme", "graph")
	if err != nil {
		t.Fatal(err)
	}
	if got.ModelVersion != 2 || got.TargetName != "tenant_acme_v2" {
		t.Fatalf("stale in-flight Get polluted stateCache: got %+v, want v2", got)
	}
}
