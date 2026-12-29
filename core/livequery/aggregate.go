package livequery

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xraph/fabriq/core/livequery/match"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/telemetry"
	"github.com/xraph/fabriq/core/tenant"
)

// AggregateOp identifies the incremental reduction applied by an AggregateMeasure.
type AggregateOp string

const (
	// AggCount counts matching rows (or non-nil values when Field is set).
	AggCount AggregateOp = "count"
	// AggSum sums numeric values of Field across matching rows in a bucket.
	AggSum AggregateOp = "sum"
	// AggMin tracks the exact minimum numeric value of Field in a bucket.
	AggMin AggregateOp = "min"
	// AggMax tracks the exact maximum numeric value of Field in a bucket.
	AggMax AggregateOp = "max"
	// AggAvg tracks the arithmetic mean of numeric values of Field in a bucket.
	AggAvg AggregateOp = "avg"
)

// AggregateMeasure declares one aggregated value within a grouped bucket.
type AggregateMeasure struct {
	Op    AggregateOp `json:"op"`
	Field string      `json:"field,omitempty"`
	As    string      `json:"as,omitempty"`
}

func (m AggregateMeasure) alias() string {
	if m.As != "" {
		return m.As
	}
	if m.Field == "" {
		return string(m.Op)
	}
	return string(m.Op) + "_" + m.Field
}

// AggregateQuery configures a live grouped aggregation over one entity stream.
type AggregateQuery struct {
	Entity   string             `json:"entity"`
	Where    query.Where        `json:"where,omitempty"`
	GroupBy  []string           `json:"group_by,omitempty"`
	Measures []AggregateMeasure `json:"measures"`
}

// Validate checks the aggregate query against the entity's column checker.
func (q AggregateQuery) Validate(hasColumn func(string) bool) error {
	if q.Entity == "" {
		return fmt.Errorf("fabriq: live aggregate query requires Entity")
	}
	if len(q.Measures) == 0 {
		return fmt.Errorf("fabriq: live aggregate query requires at least one measure")
	}
	if hasColumn != nil {
		if err := query.ValidateConds(q.Where, hasColumn); err != nil {
			return err
		}
		for _, col := range q.GroupBy {
			if col == "" || !hasColumn(col) {
				return fmt.Errorf("fabriq: live aggregate group_by references unknown column %q", col)
			}
		}
	}
	seen := make(map[string]struct{}, len(q.Measures))
	for _, m := range q.Measures {
		switch m.Op {
		case AggCount:
			if m.Field != "" && hasColumn != nil && !hasColumn(m.Field) {
				return fmt.Errorf("fabriq: live aggregate count references unknown column %q", m.Field)
			}
		case AggSum, AggMin, AggMax, AggAvg:
			if m.Field == "" {
				return fmt.Errorf("fabriq: live aggregate %s requires Field", m.Op)
			}
			if hasColumn != nil && !hasColumn(m.Field) {
				return fmt.Errorf("fabriq: live aggregate %s references unknown column %q", m.Op, m.Field)
			}
		default:
			return fmt.Errorf("fabriq: unknown live aggregate op %q", m.Op)
		}
		alias := m.alias()
		if _, dup := seen[alias]; dup {
			return fmt.Errorf("fabriq: duplicate live aggregate measure alias %q", alias)
		}
		seen[alias] = struct{}{}
	}
	return nil
}

// AggregateBucket is the materialized value snapshot of one group-by bucket.
type AggregateBucket struct {
	Key    string             `json:"key"`
	Group  map[string]any     `json:"group"`
	Values map[string]float64 `json:"values"`
	Count  int64              `json:"count"`
}

// AggregateDeltaOp classifies an incremental bucket transition.
type AggregateDeltaOp string

const (
	// AggDeltaUpsert indicates a bucket was created or its values changed.
	AggDeltaUpsert AggregateDeltaOp = "upsert"
	// AggDeltaDelete indicates a bucket became empty and was removed.
	AggDeltaDelete AggregateDeltaOp = "delete"
)

// AggregateDelta reports one changed group bucket emitted by LiveAggregateEngine.
type AggregateDelta struct {
	Op       AggregateDeltaOp `json:"op"`
	Bucket   AggregateBucket  `json:"bucket"`
	StreamID string           `json:"stream_id,omitempty"`
	At       time.Time        `json:"at"`
}

// AggregateEngineOption configures a LiveAggregateEngine.
type AggregateEngineOption func(*LiveAggregateEngine)

// WithAggregateBuffer sets the per-subscriber delta channel buffer size.
func WithAggregateBuffer(n int) AggregateEngineOption {
	return func(e *LiveAggregateEngine) {
		if n > 0 {
			e.buffer = n
		}
	}
}

// WithAggregateFeed attaches a Feed so subscriptions automatically consume
// entity change streams per (tenant, entity) partition.
func WithAggregateFeed(feed Feed) AggregateEngineOption {
	return func(e *LiveAggregateEngine) { e.feed = feed }
}

// LiveAggregateEngine incrementally maintains grouped COUNT, SUM, MIN, MAX,
// and AVG buckets over entity change streams and emits AggregateDelta updates.
type LiveAggregateEngine struct {
	feed   Feed
	buffer int

	mu         sync.Mutex
	subSeq     uint64
	subs       map[uint64]*aggSubscription
	byPart     map[string]map[uint64]*aggSubscription
	partitions map[string]*aggPartition
}

type aggPartition struct {
	cancel     context.CancelFunc
	feedCancel func()
	refs       int
}

type aggSubscription struct {
	id     uint64
	part   string
	q      AggregateQuery
	pred   match.Predicate
	out    chan AggregateDelta
	closed bool

	rows    map[string]aggRowState
	buckets map[string]*aggBucketState
}

type aggRowState struct {
	version  int64
	matched  bool
	groupKey string
	vals     map[string]any
}

type aggBucketState struct {
	key     string
	group   map[string]any
	members map[string]map[string]any
	acc     []measureState
}

type measureState struct {
	op    AggregateOp
	field string
	alias string
	count int64
	sum   float64
	hasMM bool
	min   float64
	max   float64
}

// NewLiveAggregateEngine constructs a new incremental aggregate engine.
func NewLiveAggregateEngine(opts ...AggregateEngineOption) *LiveAggregateEngine {
	e := &LiveAggregateEngine{
		buffer:     64,
		subs:       make(map[uint64]*aggSubscription),
		byPart:     make(map[string]map[uint64]*aggSubscription),
		partitions: make(map[string]*aggPartition),
	}
	for _, opt := range opts {
		opt(e)
	}
	return e
}

// Subscribe registers an aggregate query, folds any initial seed changes, and
// returns the initial bucket snapshot, live delta channel, and unsubscribe func.
func (e *LiveAggregateEngine) Subscribe(ctx context.Context, q AggregateQuery, seed ...Change) (snap []AggregateBucket, deltas <-chan AggregateDelta, unsub func(), err error) {
	if verr := q.Validate(nil); verr != nil {
		return nil, nil, nil, verr
	}
	pred, perr := match.Compile(q.Where)
	if perr != nil {
		return nil, nil, nil, perr
	}
	tid, _ := tenant.FromContext(ctx)
	part := tid + "|" + q.Entity

	sub := &aggSubscription{
		id:      atomic.AddUint64(&e.subSeq, 1),
		part:    part,
		q:       q,
		pred:    pred,
		out:     make(chan AggregateDelta, e.buffer),
		rows:    make(map[string]aggRowState),
		buckets: make(map[string]*aggBucketState),
	}
	for _, ch := range seed {
		sub.apply(ch)
	}

	e.mu.Lock()
	e.subs[sub.id] = sub
	if e.byPart[part] == nil {
		e.byPart[part] = make(map[uint64]*aggSubscription)
	}
	e.byPart[part][sub.id] = sub
	if ferr := e.ensurePartitionLocked(ctx, part, q); ferr != nil {
		delete(e.byPart[part], sub.id)
		if len(e.byPart[part]) == 0 {
			delete(e.byPart, part)
		}
		delete(e.subs, sub.id)
		close(sub.out)
		e.mu.Unlock()
		return nil, nil, nil, ferr
	}
	snap = sub.snapshot()
	e.mu.Unlock()

	var once sync.Once
	unsub = func() {
		once.Do(func() {
			e.unsubscribe(sub.id)
		})
	}
	return snap, sub.out, unsub, nil
}

// Apply folds one entity change into every active subscription matching
// (tenant, entity), fans out resulting deltas, and returns them.
func (e *LiveAggregateEngine) Apply(ctx context.Context, entity string, ch Change) ([]AggregateDelta, error) {
	tid, _ := tenant.FromContext(ctx)
	part := tid + "|" + entity

	e.mu.Lock()
	defer e.mu.Unlock()
	subs := e.byPart[part]
	if len(subs) == 0 {
		return nil, nil
	}
	var all []AggregateDelta
	for _, sub := range subs {
		deltas := sub.apply(ch)
		for _, d := range deltas {
			all = append(all, d)
			if !sub.closed {
				select {
				case sub.out <- d:
				default:
				}
			}
		}
	}
	return all, nil
}

func (e *LiveAggregateEngine) ensurePartitionLocked(ctx context.Context, part string, q AggregateQuery) error {
	if e.feed == nil {
		return nil
	}
	if p := e.partitions[part]; p != nil {
		p.refs++
		return nil
	}
	base := telemetry.Detach(context.WithoutCancel(ctx))
	fctx, cancel := context.WithCancel(base)
	changes, feedCancel, err := e.feed.Changes(fctx, LiveQuery{Entity: q.Entity, Where: q.Where}, "$")
	if err != nil {
		cancel()
		return err
	}
	e.partitions[part] = &aggPartition{cancel: cancel, feedCancel: feedCancel, refs: 1}
	go e.runPartition(fctx, q.Entity, changes)
	return nil
}

func (e *LiveAggregateEngine) runPartition(ctx context.Context, entity string, changes <-chan Change) {
	for {
		select {
		case <-ctx.Done():
			return
		case ch, ok := <-changes:
			if !ok {
				return
			}
			_, _ = e.Apply(ctx, entity, ch)
		}
	}
}

func (e *LiveAggregateEngine) unsubscribe(subID uint64) {
	e.mu.Lock()
	sub, ok := e.subs[subID]
	if !ok {
		e.mu.Unlock()
		return
	}
	delete(e.subs, subID)
	sub.closed = true
	close(sub.out)
	if group := e.byPart[sub.part]; group != nil {
		delete(group, subID)
		if len(group) == 0 {
			delete(e.byPart, sub.part)
		}
	}
	var cancel context.CancelFunc
	var feedCancel func()
	if p := e.partitions[sub.part]; p != nil {
		p.refs--
		if p.refs <= 0 {
			delete(e.partitions, sub.part)
			cancel = p.cancel
			feedCancel = p.feedCancel
		}
	}
	e.mu.Unlock()
	if feedCancel != nil {
		feedCancel()
	}
	if cancel != nil {
		cancel()
	}
}

func (s *aggSubscription) snapshot() []AggregateBucket {
	out := make([]AggregateBucket, 0, len(s.buckets))
	for _, b := range s.buckets {
		out = append(out, b.toBucket())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

func (s *aggSubscription) apply(ch Change) []AggregateDelta {
	prev, had := s.rows[ch.AggID]
	if had && ch.Version <= prev.version {
		return nil
	}
	matched := !ch.Deleted && s.pred.Eval(ch.Vals)

	if !had && !matched {
		s.rows[ch.AggID] = aggRowState{version: ch.Version, matched: false}
		return nil
	}

	var deltas []AggregateDelta
	if had && prev.matched && !matched {
		if d, ok := s.removeFromBucket(prev.groupKey, ch.AggID, prev.vals, ch); ok {
			deltas = append(deltas, d)
		}
		s.rows[ch.AggID] = aggRowState{version: ch.Version, matched: false}
		return deltas
	}

	groupVals, key := buildGroup(s.q.GroupBy, ch.Vals)
	nextVals := cloneMap(ch.Vals)

	if !had || !prev.matched {
		deltas = append(deltas, s.addToBucket(key, groupVals, ch.AggID, nextVals, ch))
		s.rows[ch.AggID] = aggRowState{version: ch.Version, matched: true, groupKey: key, vals: nextVals}
		return deltas
	}

	// Row moved to a different group bucket.
	if prev.groupKey != key {
		if d, ok := s.removeFromBucket(prev.groupKey, ch.AggID, prev.vals, ch); ok {
			deltas = append(deltas, d)
		}
		deltas = append(deltas, s.addToBucket(key, groupVals, ch.AggID, nextVals, ch))
		s.rows[ch.AggID] = aggRowState{version: ch.Version, matched: true, groupKey: key, vals: nextVals}
		return deltas
	}

	// Same bucket: update measures in place, emitting only if bucket changed.
	b := s.buckets[key]
	before := b.toBucket()
	b.removeRow(ch.AggID, prev.vals)
	b.addRow(ch.AggID, nextVals)
	after := b.toBucket()
	s.rows[ch.AggID] = aggRowState{version: ch.Version, matched: true, groupKey: key, vals: nextVals}
	if !bucketsEqual(before, after) {
		deltas = append(deltas, AggregateDelta{Op: AggDeltaUpsert, Bucket: after, StreamID: ch.StreamID, At: ch.At})
	}
	return deltas
}

func (s *aggSubscription) addToBucket(key string, group map[string]any, aggID string, vals map[string]any, ch Change) AggregateDelta {
	b := s.buckets[key]
	if b == nil {
		b = newBucketState(key, group, s.q.Measures)
		s.buckets[key] = b
	}
	b.addRow(aggID, vals)
	return AggregateDelta{Op: AggDeltaUpsert, Bucket: b.toBucket(), StreamID: ch.StreamID, At: ch.At}
}

func (s *aggSubscription) removeFromBucket(key, aggID string, vals map[string]any, ch Change) (AggregateDelta, bool) {
	b := s.buckets[key]
	if b == nil {
		return AggregateDelta{}, false
	}
	before := b.toBucket()
	b.removeRow(aggID, vals)
	if len(b.members) == 0 {
		delete(s.buckets, key)
		before.Count = 0
		return AggregateDelta{Op: AggDeltaDelete, Bucket: before, StreamID: ch.StreamID, At: ch.At}, true
	}
	after := b.toBucket()
	if bucketsEqual(before, after) {
		return AggregateDelta{}, false
	}
	return AggregateDelta{Op: AggDeltaUpsert, Bucket: after, StreamID: ch.StreamID, At: ch.At}, true
}

func newBucketState(key string, group map[string]any, measures []AggregateMeasure) *aggBucketState {
	acc := make([]measureState, len(measures))
	for i, m := range measures {
		acc[i] = measureState{op: m.Op, field: m.Field, alias: m.alias()}
	}
	return &aggBucketState{
		key:     key,
		group:   group,
		members: make(map[string]map[string]any),
		acc:     acc,
	}
}

func (b *aggBucketState) addRow(aggID string, vals map[string]any) {
	b.members[aggID] = vals
	for i := range b.acc {
		ms := &b.acc[i]
		if ms.op == AggCount {
			if ms.field == "" {
				ms.count++
			} else if v, ok := vals[ms.field]; ok && v != nil {
				ms.count++
			}
			continue
		}
		num, ok := toFloat64(vals[ms.field])
		if !ok {
			continue
		}
		ms.count++
		switch ms.op {
		case AggSum, AggAvg:
			ms.sum += num
		case AggMin:
			if !ms.hasMM || num < ms.min {
				ms.min = num
				ms.hasMM = true
			}
		case AggMax:
			if !ms.hasMM || num > ms.max {
				ms.max = num
				ms.hasMM = true
			}
		}
	}
}

func (b *aggBucketState) removeRow(aggID string, vals map[string]any) {
	delete(b.members, aggID)
	for i := range b.acc {
		ms := &b.acc[i]
		if ms.op == AggCount {
			if ms.field == "" {
				ms.count--
			} else if v, ok := vals[ms.field]; ok && v != nil {
				ms.count--
			}
			continue
		}
		num, ok := toFloat64(vals[ms.field])
		if !ok {
			continue
		}
		ms.count--
		switch ms.op {
		case AggSum, AggAvg:
			if ms.count == 0 {
				ms.sum = 0
			} else {
				ms.sum -= num
			}
		case AggMin:
			if ms.hasMM && num == ms.min {
				b.recomputeExtremum(ms)
			}
		case AggMax:
			if ms.hasMM && num == ms.max {
				b.recomputeExtremum(ms)
			}
		}
	}
}

func (b *aggBucketState) recomputeExtremum(ms *measureState) {
	ms.hasMM = false
	ms.min = 0
	ms.max = 0
	for _, rowVals := range b.members {
		num, ok := toFloat64(rowVals[ms.field])
		if !ok {
			continue
		}
		if !ms.hasMM {
			ms.min = num
			ms.max = num
			ms.hasMM = true
			continue
		}
		if num < ms.min {
			ms.min = num
		}
		if num > ms.max {
			ms.max = num
		}
	}
}

func (b *aggBucketState) toBucket() AggregateBucket {
	values := make(map[string]float64, len(b.acc))
	for _, ms := range b.acc {
		switch ms.op {
		case AggCount:
			values[ms.alias] = float64(ms.count)
		case AggSum:
			values[ms.alias] = ms.sum
		case AggAvg:
			if ms.count > 0 {
				values[ms.alias] = ms.sum / float64(ms.count)
			} else {
				values[ms.alias] = 0
			}
		case AggMin:
			if ms.hasMM {
				values[ms.alias] = ms.min
			}
		case AggMax:
			if ms.hasMM {
				values[ms.alias] = ms.max
			}
		}
	}
	return AggregateBucket{
		Key:    b.key,
		Group:  cloneMap(b.group),
		Values: values,
		Count:  int64(len(b.members)),
	}
}

func bucketsEqual(a, b AggregateBucket) bool {
	if a.Count != b.Count || len(a.Values) != len(b.Values) {
		return false
	}
	for k, av := range a.Values {
		bv, ok := b.Values[k]
		if !ok || math.Abs(av-bv) > 0 {
			return false
		}
	}
	return true
}

func buildGroup(cols []string, vals map[string]any) (group map[string]any, key string) {
	if len(cols) == 0 {
		return map[string]any{}, ""
	}
	group = make(map[string]any, len(cols))
	norm := make([]any, len(cols))
	for i, col := range cols {
		v := vals[col]
		group[col] = v
		if f, ok := toFloat64(v); ok {
			norm[i] = f
		} else {
			norm[i] = v
		}
	}
	raw, _ := json.Marshal(norm)
	return group, string(raw)
}

func cloneMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func toFloat64(raw any) (float64, bool) {
	switch v := raw.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		f, err := v.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}
