package benchmarks_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/livequery"
	"github.com/xraph/fabriq/core/livequery/cluster"
	"github.com/xraph/fabriq/core/livequery/match"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/subscribe"
	"github.com/xraph/fabriq/core/tenant"
)

type scorecardWidget struct {
	grove.BaseModel `grove:"table:scorecard_widgets"`

	ID       string `grove:"id,pk"`
	TenantID string `grove:"tenant_id,notnull"`
	Version  int64  `grove:"version,notnull"`
	Name     string `grove:"name,notnull"`
	Status   string `grove:"status,notnull"`
	Score    int64  `grove:"score,notnull"`
}

func scorecardRegistry(t testing.TB) *registry.Registry {
	t.Helper()
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "widget",
		Kind:      registry.KindAggregate,
		Model:     (*scorecardWidget)(nil),
		GraphNode: "Widget",
		Search:    registry.SearchSpec{Index: "widgets", Fields: []string{"name", "status"}},
		Subscribe: []registry.Scope{registry.ByID, registry.ByTenant},
	})
	if err := reg.Validate(); err != nil {
		t.Fatalf("validate registry: %v", err)
	}
	return reg
}

// replaySource implements projection.Source by feeding a scripted sequence of
// envelopes (including simulated relay crashes/duplicates and retrying any
// envelope whose handler returns an error).
type replaySource struct {
	envelopes  []event.Envelope
	dupEvery   int
	deliveries atomic.Int64
	replays    atomic.Int64
	retries    atomic.Int64
}

func (s *replaySource) EnsureGroup(context.Context, string) error { return nil }

func (s *replaySource) Consume(ctx context.Context, _, _ string, handle func(string, event.Envelope) error) error {
	for i, env := range s.envelopes {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		streamID := fmt.Sprintf("%d-0", i+1)
		// Deliver once; retry on consumer failure (at-least-once redelivery).
		for attempt := 0; ; attempt++ {
			s.deliveries.Add(1)
			err := handle(streamID, env)
			if err == nil {
				break
			}
			s.retries.Add(1)
			if attempt >= 5 {
				return fmt.Errorf("exceeded retries for %s: %w", env.ID, err)
			}
		}
		// Simulate relay crash-after-publish / before mark_published: duplicate
		// the envelope immediately before advancing to later versions.
		if s.dupEvery > 0 && (i+1)%s.dupEvery == 0 {
			s.deliveries.Add(1)
			s.replays.Add(1)
			if err := handle(streamID, env); err != nil {
				return fmt.Errorf("duplicate replay %s failed: %w", env.ID, err)
			}
		}
	}
	return nil
}

// flakyRecorder wraps projection.AppliedRecorder to fail after the sink already
// applied mutations, simulating a crash between sink write and ack/bookkeeping.
type flakyRecorder struct {
	inner     projection.AppliedRecorder
	failEvery int64
	calls     atomic.Int64
	failed    map[int64]bool
	mu        sync.Mutex
}

func newFlakyRecorder(inner projection.AppliedRecorder, failEvery int64) *flakyRecorder {
	return &flakyRecorder{inner: inner, failEvery: failEvery, failed: map[int64]bool{}}
}

func (f *flakyRecorder) SetApplied(ctx context.Context, tenantID, proj, aggregate, aggID string, version int64) error {
	n := f.calls.Add(1)
	if f.failEvery > 0 && n%f.failEvery == 0 {
		f.mu.Lock()
		alreadyFailed := f.failed[n]
		if !alreadyFailed {
			f.failed[n] = true
		}
		f.mu.Unlock()
		if !alreadyFailed {
			return errors.New("injected crash after sink apply before ack")
		}
	}
	return f.inner.SetApplied(ctx, tenantID, proj, aggregate, aggID, version)
}

func TestScorecard_RelayCrashRedeliveryIdempotency(t *testing.T) {
	reg := scorecardRegistry(t)
	world := fabriqtest.NewWorld(reg)
	exec := world.Executor()
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}

	rng := rand.New(rand.NewPCG(42, 7))
	type expectedState struct {
		version int64
		name    string
		status  string
		deleted bool
	}
	truth := map[string]expectedState{}
	ids := make([]string, 20)
	for i := range ids {
		id := fmt.Sprintf("w-%02d", i)
		ids[i] = id
		name := fmt.Sprintf("widget-%02d", i)
		res, execErr := exec.Exec(ctx, command.Command{
			Entity: "widget",
			Op:     command.OpCreate,
			AggID:  id,
			Payload: &scorecardWidget{
				Name:   name,
				Status: "active",
				Score:  int64(rng.IntN(1000)),
			},
		})
		if execErr != nil {
			t.Fatalf("create %s: %v", id, execErr)
		}
		truth[id] = expectedState{version: res.Version, name: name, status: "active"}
	}

	// 80 additional deterministic updates and deletes (100 committed events total).
	activeIDs := slices.Clone(ids)
	for step := 0; step < 80; step++ {
		idx := rng.IntN(len(activeIDs))
		id := activeIDs[idx]
		st := truth[id]
		if len(activeIDs) > 1 && rng.IntN(8) == 0 {
			if _, execErr := exec.Exec(ctx, command.Command{
				Entity: "widget",
				Op:     command.OpDelete,
				AggID:  id,
			}); execErr != nil {
				t.Fatalf("delete %s: %v", id, execErr)
			}
			st.deleted = true
			truth[id] = st
			activeIDs = slices.Delete(activeIDs, idx, idx+1)
			continue
		}
		newName := fmt.Sprintf("widget-%s-r%d", id, step)
		newStatus := "active"
		if rng.IntN(3) == 0 {
			newStatus = "paused"
		}
		res, execErr := exec.Exec(ctx, command.Command{
			Entity: "widget",
			Op:     command.OpUpdate,
			AggID:  id,
			Payload: &scorecardWidget{
				Name:   newName,
				Status: newStatus,
				Score:  int64(rng.IntN(1000)),
			},
		})
		if execErr != nil {
			t.Fatalf("update %s: %v", id, execErr)
		}
		truth[id] = expectedState{version: res.Version, name: newName, status: newStatus}
	}

	outbox := world.Store.Outbox()
	if len(outbox) != 100 {
		t.Fatalf("outbox len = %d, want 100 committed events", len(outbox))
	}

	graphSrc := &replaySource{envelopes: outbox, dupEvery: 7}
	searchSrc := &replaySource{envelopes: outbox, dupEvery: 7}
	graphRec := newFlakyRecorder(world.Projections, 11)
	searchRec := newFlakyRecorder(world.Projections, 13)

	graphEng := &projection.Engine{
		Projection: "graph",
		Group:      "proj:graph",
		Source:     graphSrc,
		Sink:       world.Graph,
		Applier:    projection.GraphApplier(reg),
		State:      graphRec,
	}
	searchEng := &projection.Engine{
		Projection: "search",
		Group:      "proj:search",
		Source:     searchSrc,
		Sink:       world.Search,
		Applier:    projection.SearchApplier(reg),
		State:      searchRec,
	}

	if gerr := graphEng.Run(ctx, "scorecard-g"); gerr != nil {
		t.Fatalf("graph engine: %v", gerr)
	}
	if serr := searchEng.Run(ctx, "scorecard-s"); serr != nil {
		t.Fatalf("search engine: %v", serr)
	}

	// Inject stale v1 replays for surviving aggregates to prove version gating
	// prevents any regression.
	for _, env := range outbox {
		if st := truth[env.AggID]; !st.deleted && env.Version < st.version {
			muts, merr := projection.GraphApplier(reg).Apply(env)
			if merr != nil {
				t.Fatal(merr)
			}
			if aerr := world.Graph.ApplyMutations(ctx, "", muts); aerr != nil {
				t.Fatal(aerr)
			}
			smuts, merr := projection.SearchApplier(reg).Apply(env)
			if merr != nil {
				t.Fatal(merr)
			}
			if aerr := world.Search.ApplyMutations(ctx, "", smuts); aerr != nil {
				t.Fatal(aerr)
			}
		}
	}

	// Fetch all indexed search documents once per status to avoid filtering on non-indexed id.
	allSearch := map[string]map[string]any{}
	var searchHits []map[string]any
	if serr := world.Search.Search(ctx, query.SearchQuery{
		Entity: "widget",
		Limit:  100,
	}, &searchHits); serr != nil {
		t.Fatalf("search list: %v", serr)
	}
	for _, h := range searchHits {
		if id, ok := h["id"].(string); ok {
			allSearch[id] = h
		}
	}

	graphName := registry.GraphName("acme")
	drifts := 0
	for id, st := range truth {
		node, ok := world.Graph.Node(graphName, "Widget", id)
		sdoc, sok := allSearch[id]
		var relRow scorecardWidget
		relErr := world.Rel.Get(ctx, "widget", id, &relRow)

		if st.deleted {
			if relErr == nil || ok || sok {
				drifts++
				t.Errorf("deleted aggregate %s still present: relErr=%v graph=%v search=%v", id, relErr, ok, sok)
			}
			continue
		}
		if relErr != nil || relRow.Version != st.version || relRow.Name != st.name || relRow.Status != st.status {
			drifts++
			t.Errorf("relational drift for %s: err=%v row=%+v want ver=%d name=%s status=%s",
				id, relErr, relRow, st.version, st.name, st.status)
		}
		if !ok || node.Version != st.version || node.Props["name"] != st.name || node.Props["status"] != st.status {
			drifts++
			t.Errorf("graph drift for %s: got ok=%v ver=%d props=%v, want ver=%d name=%s status=%s",
				id, ok, node.Version, node.Props, st.version, st.name, st.status)
		}
		if !sok || sdoc["name"] != st.name || sdoc["status"] != st.status {
			drifts++
			t.Errorf("search drift for %s: got ok=%v doc=%+v, want name=%s status=%s", id, sok, sdoc, st.name, st.status)
		}
		gv, _ := world.Projections.AppliedVersion(ctx, "acme", "graph", "widget", id)
		sv, _ := world.Projections.AppliedVersion(ctx, "acme", "search", "widget", id)
		if gv != st.version || sv != st.version {
			drifts++
			t.Errorf("applied version drift for %s: graph=%d search=%d want=%d", id, gv, sv, st.version)
		}
	}

	t.Logf("scorecard.relay_idempotency events=%d graph_deliveries=%d graph_replays=%d graph_retries=%d search_deliveries=%d search_replays=%d search_retries=%d drifts=%d",
		len(outbox),
		graphSrc.deliveries.Load(), graphSrc.replays.Load(), graphSrc.retries.Load(),
		searchSrc.deliveries.Load(), searchSrc.replays.Load(), searchSrc.retries.Load(),
		drifts,
	)
}

// --- LiveQuery scorecard harness ---

type scRow struct {
	id      string
	version int64
}

type scClientWindow struct {
	mu     sync.Mutex
	rows   []scRow
	resets int
	deltas int
}

func (w *scClientWindow) apply(d livequery.LiveDelta) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.deltas++
	switch d.Op {
	case livequery.OpReset:
		w.rows = w.rows[:0]
		w.resets++
	case livequery.OpEnter:
		idx := d.NewIndex
		if idx < 0 || idx > len(w.rows) {
			idx = len(w.rows)
		}
		w.rows = slices.Insert(w.rows, idx, scRow{id: d.AggID, version: d.Version})
	case livequery.OpLeave:
		for i, r := range w.rows {
			if r.id == d.AggID {
				w.rows = slices.Delete(w.rows, i, i+1)
				break
			}
		}
	case livequery.OpMove:
		from := -1
		for i, r := range w.rows {
			if r.id == d.AggID {
				from = i
				break
			}
		}
		if from >= 0 {
			w.rows = slices.Delete(w.rows, from, from+1)
		}
		to := d.NewIndex
		if to < 0 || to > len(w.rows) {
			to = len(w.rows)
		}
		w.rows = slices.Insert(w.rows, to, scRow{id: d.AggID, version: d.Version})
	case livequery.OpUpdate:
		for i := range w.rows {
			if w.rows[i].id == d.AggID {
				w.rows[i].version = d.Version
				break
			}
		}
	}
}

func (w *scClientWindow) seed(snap livequery.Snapshot) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.rows = make([]scRow, len(snap.Rows))
	for i, r := range snap.Rows {
		w.rows[i] = scRow{id: r.AggID, version: r.Version}
	}
}

func (w *scClientWindow) matches(truth []livequery.Row) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.rows) != len(truth) {
		return false
	}
	for i := range truth {
		if w.rows[i].id != truth[i].AggID || w.rows[i].version != truth[i].Version {
			return false
		}
	}
	return true
}

func (w *scClientWindow) snapshotStats() (rows []scRow, resets, deltas int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	cp := make([]scRow, len(w.rows))
	copy(cp, w.rows)
	return cp, w.resets, w.deltas
}

type scStore struct {
	mu   sync.Mutex
	rows map[string]livequery.Row
	reg  map[string]livequery.Registration
}

func newSCStore() *scStore {
	return &scStore{rows: map[string]livequery.Row{}, reg: map[string]livequery.Registration{}}
}

func (s *scStore) setRow(id string, version int64, vals map[string]any) {
	raw, _ := json.Marshal(vals)
	s.mu.Lock()
	s.rows[id] = livequery.Row{AggID: id, Version: version, Vals: vals, Raw: raw}
	s.mu.Unlock()
}

func (s *scStore) deleteRow(id string) {
	s.mu.Lock()
	delete(s.rows, id)
	s.mu.Unlock()
}

func (s *scStore) Snapshot(ctx context.Context, q livequery.LiveQuery, limit int) ([]livequery.Row, error) {
	tid, _ := tenant.FromContext(ctx)
	pred, err := match.Compile(q.Where)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	var rows []livequery.Row
	for _, r := range s.rows {
		if r.Vals["tenant_id"] != tid || !pred.Eval(r.Vals) {
			continue
		}
		rc := r
		rc.Cursor = livequery.SortKeyOf(r.Vals, q.Sort, r.AggID)
		rows = append(rows, rc)
	}
	s.mu.Unlock()
	sort.Slice(rows, func(i, j int) bool {
		return livequery.CompareCursors(rows[i].Cursor, rows[j].Cursor, q.Sort) < 0
	})
	if limit > 0 && len(rows) > limit {
		rows = rows[:limit]
	}
	return rows, nil
}

func (s *scStore) After(ctx context.Context, q livequery.LiveQuery, after livequery.Cursor, limit int) ([]livequery.Row, error) {
	all, err := s.Snapshot(ctx, q, 0)
	if err != nil {
		return nil, err
	}
	var out []livequery.Row
	for _, r := range all {
		if livequery.CompareCursors(r.Cursor, after, q.Sort) > 0 {
			out = append(out, r)
			if limit > 0 && len(out) == limit {
				break
			}
		}
	}
	return out, nil
}

func (s *scStore) Put(_ context.Context, r livequery.Registration) error {
	s.mu.Lock()
	s.reg[r.SubID] = r
	s.mu.Unlock()
	return nil
}

func (s *scStore) Delete(_ context.Context, subID string) error {
	s.mu.Lock()
	delete(s.reg, subID)
	s.mu.Unlock()
	return nil
}

func (s *scStore) ByPartition(_ context.Context, tid, entity string) ([]livequery.Registration, error) {
	return s.filterReg(func(r livequery.Registration) bool { return r.TenantID == tid && r.Entity == entity }), nil
}

func (s *scStore) ByPartitionNum(_ context.Context, p int) ([]livequery.Registration, error) {
	return s.filterReg(func(r livequery.Registration) bool { return r.Partition == p }), nil
}

func (s *scStore) ByGateway(_ context.Context, gw string) ([]livequery.Registration, error) {
	return s.filterReg(func(r livequery.Registration) bool { return r.GatewayID == gw }), nil
}

func (s *scStore) filterReg(keep func(livequery.Registration) bool) []livequery.Registration {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []livequery.Registration
	for _, r := range s.reg {
		if keep(r) {
			out = append(out, r)
		}
	}
	return out
}

type scFeed struct {
	mu   sync.Mutex
	subs map[string][]chan livequery.Change
}

func newSCFeed() *scFeed { return &scFeed{subs: map[string][]chan livequery.Change{}} }

func (f *scFeed) Changes(ctx context.Context, q livequery.LiveQuery, _ string) (<-chan livequery.Change, func(), error) {
	tid, _ := tenant.FromContext(ctx)
	key := tid + "|" + q.Entity
	ch := make(chan livequery.Change, 4096)
	f.mu.Lock()
	f.subs[key] = append(f.subs[key], ch)
	f.mu.Unlock()
	cancel := func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		cs := f.subs[key]
		for i, c := range cs {
			if c == ch {
				f.subs[key] = append(cs[:i], cs[i+1:]...)
				break
			}
		}
	}
	return ch, cancel, nil
}

func (f *scFeed) publish(tid, entity string, c livequery.Change) {
	f.mu.Lock()
	chans := append([]chan livequery.Change(nil), f.subs[tid+"|"+entity]...)
	f.mu.Unlock()
	for _, ch := range chans {
		ch <- c
	}
}

type scBus struct {
	mu    sync.Mutex
	alive map[string]bool
	ctrl  map[string]chan cluster.Control
	delta map[string]chan cluster.GatewayDelta
	feeds map[string]*scFeed
}

func newSCBus() *scBus {
	return &scBus{
		alive: map[string]bool{},
		ctrl:  map[string]chan cluster.Control{},
		delta: map[string]chan cluster.GatewayDelta{},
		feeds: map[string]*scFeed{},
	}
}

func (b *scBus) Heartbeat(_ context.Context, id string) error {
	b.mu.Lock()
	b.alive[id] = true
	b.mu.Unlock()
	return nil
}

func (b *scBus) Leave(_ context.Context, id string) error {
	b.mu.Lock()
	delete(b.alive, id)
	b.mu.Unlock()
	return nil
}

func (b *scBus) LiveShards(_ context.Context) ([]string, error) {
	b.mu.Lock()
	out := make([]string, 0, len(b.alive))
	for id, ok := range b.alive {
		if ok {
			out = append(out, id)
		}
	}
	b.mu.Unlock()
	sort.Strings(out)
	return out, nil
}

func (b *scBus) ctrlChan(id string) chan cluster.Control {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := b.ctrl[id]
	if ch == nil {
		ch = make(chan cluster.Control, 256)
		b.ctrl[id] = ch
	}
	return ch
}

func (b *scBus) SendControl(_ context.Context, id string, c cluster.Control) error {
	b.ctrlChan(id) <- c
	return nil
}

func (b *scBus) Control(_ context.Context, id string) (<-chan cluster.Control, func(), error) {
	return b.ctrlChan(id), func() {}, nil
}

func (b *scBus) deltaChan(id string) chan cluster.GatewayDelta {
	b.mu.Lock()
	defer b.mu.Unlock()
	ch := b.delta[id]
	if ch == nil {
		ch = make(chan cluster.GatewayDelta, 4096)
		b.delta[id] = ch
	}
	return ch
}

func (b *scBus) SendDelta(_ context.Context, gw string, d cluster.GatewayDelta) error {
	b.deltaChan(gw) <- d
	return nil
}

func (b *scBus) Deltas(_ context.Context, gw string) (<-chan cluster.GatewayDelta, func(), error) {
	return b.deltaChan(gw), func() {}, nil
}

func (b *scBus) feed(shardID string) *scFeed {
	b.mu.Lock()
	defer b.mu.Unlock()
	f := b.feeds[shardID]
	if f == nil {
		f = newSCFeed()
		b.feeds[shardID] = f
	}
	return f
}

func (b *scBus) publishChange(tid, entity string, c livequery.Change) {
	live, _ := b.LiveShards(context.Background())
	owner := cluster.Owner(cluster.PartitionOf(tid, entity), live)
	if owner == "" {
		return
	}
	b.feed(owner).publish(tid, entity, c)
}

func applyRandomMutation(rng *rand.Rand, store *scStore, versions map[string]int64, ids []string, step int) (livequery.Change, []string) {
	// 15% insert new, 15% delete existing, 70% update existing.
	roll := rng.IntN(100)
	if len(ids) < 20 || roll < 15 {
		id := fmt.Sprintf("item-%04d", step)
		versions[id] = 1
		status := "active"
		if rng.IntN(4) == 0 {
			status = "paused"
		}
		vals := map[string]any{
			"id":        id,
			"tenant_id": "acme",
			"name":      fmt.Sprintf("item-%d", step),
			"status":    status,
			"score":     int64(rng.IntN(500)),
		}
		raw, _ := json.Marshal(vals)
		store.setRow(id, 1, vals)
		return livequery.Change{AggID: id, Version: 1, Vals: vals, Raw: raw}, append(ids, id)
	}
	idx := rng.IntN(len(ids))
	id := ids[idx]
	v := versions[id] + 1
	versions[id] = v
	if roll < 30 {
		store.deleteRow(id)
		ids = slices.Delete(ids, idx, idx+1)
		return livequery.Change{AggID: id, Version: v, Deleted: true}, ids
	}
	status := "active"
	if rng.IntN(3) == 0 {
		status = "paused"
	}
	vals := map[string]any{
		"id":        id,
		"tenant_id": "acme",
		"name":      fmt.Sprintf("item-%s-v%d", id, v),
		"status":    status,
		"score":     int64(rng.IntN(500)),
	}
	raw, _ := json.Marshal(vals)
	store.setRow(id, v, vals)
	return livequery.Change{AggID: id, Version: v, Vals: vals, Raw: raw}, ids
}

func waitForConvergence(t *testing.T, ctx context.Context, store *scStore, q livequery.LiveQuery, win *scClientWindow, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		truth, err := store.Snapshot(ctx, q, q.Limit)
		if err != nil {
			t.Fatalf("truth snapshot: %v", err)
		}
		if win.matches(truth) {
			return
		}
		if time.Now().After(deadline) {
			got, resets, deltas := win.snapshotStats()
			want := make([]scRow, len(truth))
			for i, r := range truth {
				want[i] = scRow{id: r.AggID, version: r.Version}
			}
			t.Fatalf("top-N window failed to converge (resets=%d deltas=%d):\n got=%+v\nwant=%+v", resets, deltas, got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForResets(t *testing.T, win *scClientWindow, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		_, resets, _ := win.snapshotStats()
		if resets >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d resets, got %d", want, resets)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestScorecard_LiveQueryConvergenceAndShardFailover(t *testing.T) {
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	q := livequery.LiveQuery{
		Entity: "widget",
		Where:  query.Where{query.Eq("status", "active")},
		Sort:   []livequery.SortKey{{Column: "score", Desc: true}},
		Limit:  15,
	}

	t.Run("SingleEngine1000Mutations", func(t *testing.T) {
		store := newSCStore()
		feed := newSCFeed()
		eng := livequery.NewEngine(store, store, feed, livequery.EngineOptions{Cushion: 4, Buffer: 4096})

		rng := rand.New(rand.NewPCG(101, 202))
		versions := map[string]int64{}
		var ids []string
		for i := 0; i < 30; i++ {
			id := fmt.Sprintf("init-%02d", i)
			versions[id] = 1
			store.setRow(id, 1, map[string]any{
				"id":        id,
				"tenant_id": "acme",
				"name":      id,
				"status":    "active",
				"score":     int64(rng.IntN(500)),
			})
			ids = append(ids, id)
		}

		snap, deltas, handle, serr := eng.Subscribe(ctx, q)
		if serr != nil {
			t.Fatal(serr)
		}
		defer handle.Close()

		win := &scClientWindow{}
		win.seed(snap)
		done := make(chan struct{})
		go func() {
			defer close(done)
			for d := range deltas {
				win.apply(d)
			}
		}()

		for step := 0; step < 1000; step++ {
			ch, nextIDs := applyRandomMutation(rng, store, versions, ids, step)
			ids = nextIDs
			feed.publish("acme", "widget", ch)
		}

		waitForConvergence(t, ctx, store, q, win, 5*time.Second)
		handle.Close()
		<-done

		_, resets, totalDeltas := win.snapshotStats()
		t.Logf("scorecard.livequery_single mutations=1000 deltas=%d resets=%d exact_top_n=%d", totalDeltas, resets, q.Limit)
	})

	t.Run("ClusterFailover1000Mutations", func(t *testing.T) {
		bus := newSCBus()
		store := newSCStore()
		opts := cluster.ShardOptions{HeartbeatInterval: 80 * time.Millisecond, OwnershipInterval: 25 * time.Millisecond}

		rootCtx, cancelAll := context.WithCancel(context.Background())
		defer cancelAll()
		shardCancel := map[string]context.CancelFunc{}
		for _, id := range []string{"shard-a", "shard-b", "shard-c"} {
			eng := livequery.NewEngine(store, store, bus.feed(id), livequery.EngineOptions{Cushion: 4, Buffer: 4096})
			sh := cluster.NewShard(id, cluster.ShardDeps{
				Engine: eng, Registry: store, Members: bus, Control: bus, Delta: bus,
			}, opts)
			sctx, scancel := context.WithCancel(rootCtx)
			shardCancel[id] = scancel
			go func() { _ = sh.Run(sctx) }()
		}

		gw := cluster.NewGateway("gw-score", cluster.GatewayDeps{Members: bus, Control: bus, Delta: bus})
		go func() { _ = gw.Run(rootCtx) }()

		deadline := time.Now().Add(2 * time.Second)
		for {
			live, _ := bus.LiveShards(ctx)
			if len(live) == 3 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("shards failed to become live: %v", live)
			}
			time.Sleep(10 * time.Millisecond)
		}

		rng := rand.New(rand.NewPCG(303, 404))
		versions := map[string]int64{}
		var ids []string
		for i := 0; i < 30; i++ {
			id := fmt.Sprintf("init-%02d", i)
			versions[id] = 1
			store.setRow(id, 1, map[string]any{
				"id":        id,
				"tenant_id": "acme",
				"name":      id,
				"status":    "active",
				"score":     int64(rng.IntN(500)),
			})
			ids = append(ids, id)
		}

		_, deltas, cancelSub, serr := gw.Subscribe(ctx, q)
		if serr != nil {
			t.Fatal(serr)
		}
		defer cancelSub()

		win := &scClientWindow{}
		stopConsumer := make(chan struct{})
		consumerDone := make(chan struct{})
		go func() {
			defer close(consumerDone)
			for {
				select {
				case <-stopConsumer:
					return
				case d := <-deltas:
					win.apply(d)
				}
			}
		}()

		// Wait for initial snapshot reset + convergence before blasting mutations.
		waitForResets(t, win, 1, 3*time.Second)
		waitForConvergence(t, ctx, store, q, win, 3*time.Second)

		failovers := 0
		for step := 0; step < 1000; step++ {
			if step == 350 || step == 700 {
				live, _ := bus.LiveShards(ctx)
				owner := cluster.Owner(cluster.PartitionOf("acme", "widget"), live)
				_ = bus.Leave(ctx, owner)
				shardCancel[owner]()
				failovers++
				waitForResets(t, win, 1+failovers, 4*time.Second)
			}
			ch, nextIDs := applyRandomMutation(rng, store, versions, ids, step)
			ids = nextIDs
			bus.publishChange("acme", "widget", ch)
			// Pace slightly so the gateway's 64-slot subscriber channel never drops a frame.
			if step%10 == 0 {
				time.Sleep(300 * time.Microsecond)
			}
		}

		waitForConvergence(t, ctx, store, q, win, 5*time.Second)
		close(stopConsumer)
		<-consumerDone

		_, resets, totalDeltas := win.snapshotStats()
		t.Logf("scorecard.livequery_cluster mutations=1000 failovers=%d deltas=%d resets=%d", failovers, totalDeltas, resets)
	})
}

func TestScorecard_CommandToSubscriberLatency(t *testing.T) {
	reg := scorecardRegistry(t)
	world := fabriqtest.NewWorld(reg)
	exec := world.Executor()
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}

	hub := subscribe.NewHub()
	defer hub.Close()
	channel := registry.ChannelName("acme", registry.ByTenant, "acme")
	deltas, cancel, err := hub.SubscribeRaw(ctx, channel, 2048)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	// Pump newly committed outbox envelopes into the Hub synchronously via a
	// background relay goroutine (simulating the hot relay path).
	const warmup = 50
	const measured = 1000
	const total = warmup + measured

	var sentAt sync.Map // aggID -> time.Time
	latencies := make([]time.Duration, 0, measured)
	relayStop := make(chan struct{})
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		cursor := 0
		for {
			ob := world.Store.Outbox()
			if cursor < len(ob) {
				for cursor < len(ob) {
					env := ob[cursor]
					cursor++
					chs, cerr := subscribe.ChannelsForEnvelope(reg, env)
					if cerr != nil {
						continue
					}
					for _, ch := range chs {
						hub.PublishRaw(ch, query.Delta{
							StreamID:  env.ID,
							Channel:   ch,
							TenantID:  env.TenantID,
							Aggregate: env.Aggregate,
							AggID:     env.AggID,
							Version:   env.Version,
							Type:      env.Type,
							At:        env.At,
							Payload:   env.Payload,
						})
					}
				}
				continue
			}
			select {
			case <-relayStop:
				return
			default:
				time.Sleep(20 * time.Microsecond)
			}
		}
	}()

	start := time.Now()
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("lat-%04d", i)
		t0 := time.Now()
		if i >= warmup {
			sentAt.Store(id, t0)
		}
		if _, execErr := exec.Exec(ctx, command.Command{
			Entity: "widget",
			Op:     command.OpCreate,
			AggID:  id,
			Payload: &scorecardWidget{
				Name:   id,
				Status: "active",
				Score:  int64(i),
			},
		}); execErr != nil {
			close(relayStop)
			<-relayDone
			t.Fatalf("exec %d: %v", i, execErr)
		}
		select {
		case d := <-deltas:
			if d.AggID != id {
				close(relayStop)
				<-relayDone
				t.Fatalf("out-of-order delta: got %s, want %s", d.AggID, id)
			}
			if v, ok := sentAt.LoadAndDelete(id); ok {
				latencies = append(latencies, time.Since(v.(time.Time)))
			}
		case <-time.After(5 * time.Second):
			close(relayStop)
			<-relayDone
			t.Fatalf("timed out waiting for delta %s", id)
		}
	}
	elapsed := time.Since(start)
	close(relayStop)
	<-relayDone

	slices.Sort(latencies)
	if len(latencies) != measured {
		t.Fatalf("measured %d samples, want %d", len(latencies), measured)
	}
	p50 := latencies[measured*50/100]
	p95 := latencies[measured*95/100]
	p99 := latencies[measured*99/100]
	maxLat := latencies[measured-1]
	opsPerSec := float64(total) / elapsed.Seconds()

	if p99 > 250*time.Millisecond {
		t.Fatalf("p99 latency too high: %v (limit 250ms)", p99)
	}
	t.Logf("scorecard.cmd_to_sub samples=%d p50=%s p95=%s p99=%s max=%s throughput=%.0f_ops_s",
		measured, p50, p95, p99, maxLat, opsPerSec)
}
