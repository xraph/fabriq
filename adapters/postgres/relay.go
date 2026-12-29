package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/xraph/grove/drivers/pgdriver"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/pathctx"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/subscribe"
	"github.com/xraph/fabriq/core/telemetry"
	"github.com/xraph/fabriq/internal/tracing"
)

// maxBatchLinks caps the links one "publish outbox batch" span carries, at
// the default batch size. A larger WithRelayBatch still publishes every row;
// only the links past the cap are dropped.
const maxBatchLinks = 128

// DrainMetrics reports timing and row counts for one relay drain cycle.
type DrainMetrics struct {
	BatchSize       int
	Published       int
	Err             error
	TotalDuration   time.Duration
	PublishDuration time.Duration
	MarkDuration    time.Duration
	WakeReason      string
}

// RelaySnapshot holds point-in-time counters for relay drain performance.
type RelaySnapshot struct {
	Batches             int64
	BatchErrors         int64
	EmptyPolls          int64
	Published           int64
	NotifyWakeups       int64
	PollWakeups         int64
	LastBatchSize       int
	LastBatchDuration   time.Duration
	MaxBatchDuration    time.Duration
	TotalBatchDuration  time.Duration
	LastPublishDuration time.Duration
	LastMarkDuration    time.Duration
}

// relayTx abstracts one outbox drain transaction so unit tests can verify
// pipelined batch marking and metrics without Docker.
type relayTx interface {
	StampSearchPath(ctx context.Context, searchPath string) error
	SelectUnpublished(ctx context.Context, limit int) ([]outboxScanRow, error)
	MarkPublishedBatch(ctx context.Context, ids, streamIDs []string) error
	Commit() error
	Rollback() error
}

type pgRelayTx struct {
	tx *pgdriver.PgTx
}

func (t *pgRelayTx) StampSearchPath(ctx context.Context, searchPath string) error {
	_, err := t.tx.NewRaw(`SELECT set_config('search_path', $1, true)`, searchPath).Exec(ctx)
	return err
}

func (t *pgRelayTx) SelectUnpublished(ctx context.Context, limit int) ([]outboxScanRow, error) {
	var rows []outboxScanRow
	const sel = `SELECT id, tenant_id, aggregate, agg_id, version, type, at::text AS at,
			payload_schema_version, payload::text AS payload, traceparent,
			changed_fields::text AS changed_fields, actor_id, causation_id, correlation_id
		FROM fabriq_outbox
		WHERE published_at IS NULL AND erased_at IS NULL
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`
	if err := t.tx.NewRaw(sel, limit).Scan(ctx, &rows); err != nil {
		return nil, err
	}
	return rows, nil
}

func (t *pgRelayTx) MarkPublishedBatch(ctx context.Context, ids, streamIDs []string) error {
	if len(ids) == 0 {
		return nil
	}
	const update = `UPDATE fabriq_outbox AS o
		SET published_at = now(), stream_id = u.stream_id
		FROM unnest($1::text[], $2::text[]) AS u(id, stream_id)
		WHERE o.id = u.id`
	_, err := t.tx.NewRaw(update, ids, streamIDs).Exec(ctx)
	return err
}

func (t *pgRelayTx) Commit() error   { return t.tx.Commit() }
func (t *pgRelayTx) Rollback() error { return t.tx.Rollback() }

// Relay is the outbox relay: it drains unpublished outbox rows (FOR UPDATE
// SKIP LOCKED, ULID order) and publishes them through an event.Publisher,
// woken by LISTEN/NOTIFY with interval polling as the safety net.
//
// Delivery is at-least-once: rows are published before being marked, so a
// crash between the two replays the event; consumers are version-gated
// idempotent by contract. Run exactly one active relay (wrap Run in an
// Elector) — multiple relays are safe (SKIP LOCKED) but waste publishes.
type Relay struct {
	pg           *pgdriver.PgDB
	reg          *registry.Registry
	pub          event.Publisher
	batch        int
	pollInterval time.Duration
	onPublish    func(n int)
	onBatch      func(result string, elapsed time.Duration)
	onDrain      func(DrainMetrics)
	coalescer    *NotifyCoalescer
	beginTx      func(ctx context.Context) (relayTx, error)
	// sharedSchema is set in schema-per-tenant consolidation mode; when a
	// tenant schema is on ctx the drain stamps SET LOCAL search_path so the
	// bare fabriq_outbox resolves to that tenant's schema.
	sharedSchema string

	batches             atomic.Int64
	batchErrors         atomic.Int64
	emptyPolls          atomic.Int64
	published           atomic.Int64
	notifyWakeups       atomic.Int64
	pollWakeups         atomic.Int64
	lastBatchSize       atomic.Int64
	lastBatchDuration   atomic.Int64
	maxBatchDuration    atomic.Int64
	totalBatchDuration  atomic.Int64
	lastPublishDuration atomic.Int64
	lastMarkDuration    atomic.Int64
}

// RelayOption tunes the relay.
type RelayOption func(*Relay)

// WithRelayBatch sets the per-transaction drain batch (default 128).
func WithRelayBatch(n int) RelayOption {
	return func(r *Relay) {
		if n > 0 {
			r.batch = n
		}
	}
}

// WithRelayPollInterval sets the fallback poll cadence (default 1s; NOTIFY
// normally wakes the relay first).
func WithRelayPollInterval(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.pollInterval = d
		}
	}
}

// WithRelayOnPublish installs a per-batch callback (metrics).
func WithRelayOnPublish(fn func(n int)) RelayOption {
	return func(r *Relay) { r.onPublish = fn }
}

// WithRelayOnBatch installs a per-batch duration callback (metrics). It fires
// once for every batch that found rows, with result "ok" or "error"; an empty
// poll reports nothing.
func WithRelayOnBatch(fn func(result string, elapsed time.Duration)) RelayOption {
	return func(r *Relay) { r.onBatch = fn }
}

// WithRelayOnDrain installs a detailed per-batch drain metrics callback.
func WithRelayOnDrain(fn func(DrainMetrics)) RelayOption {
	return func(r *Relay) { r.onDrain = fn }
}

// WithRelayCoalescer attaches a NotifyCoalescer to the relay for inspection.
func WithRelayCoalescer(c *NotifyCoalescer) RelayOption {
	return func(r *Relay) { r.coalescer = c }
}

// NewRelay builds a relay on the adapter's pool.
func NewRelay(a *Adapter, reg *registry.Registry, pub event.Publisher, opts ...RelayOption) *Relay {
	r := &Relay{
		pg:           a.pg,
		reg:          reg,
		pub:          pub,
		batch:        128,
		pollInterval: time.Second,
		sharedSchema: a.SharedSchema(),
		coalescer:    a.Coalescer(),
	}
	r.beginTx = r.pgBeginTx
	for _, opt := range opts {
		opt(r)
	}
	return r
}

func (r *Relay) pgBeginTx(ctx context.Context) (relayTx, error) {
	tx, err := r.pg.BeginTxQuery(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &pgRelayTx{tx: tx}, nil
}

// Coalescer returns the NotifyCoalescer associated with this relay, if any.
func (r *Relay) Coalescer() *NotifyCoalescer { return r.coalescer }

// Metrics returns a point-in-time snapshot of the relay's drain metrics.
func (r *Relay) Metrics() RelaySnapshot {
	return RelaySnapshot{
		Batches:             r.batches.Load(),
		BatchErrors:         r.batchErrors.Load(),
		EmptyPolls:          r.emptyPolls.Load(),
		Published:           r.published.Load(),
		NotifyWakeups:       r.notifyWakeups.Load(),
		PollWakeups:         r.pollWakeups.Load(),
		LastBatchSize:       int(r.lastBatchSize.Load()),
		LastBatchDuration:   time.Duration(r.lastBatchDuration.Load()),
		MaxBatchDuration:    time.Duration(r.maxBatchDuration.Load()),
		TotalBatchDuration:  time.Duration(r.totalBatchDuration.Load()),
		LastPublishDuration: time.Duration(r.lastPublishDuration.Load()),
		LastMarkDuration:    time.Duration(r.lastMarkDuration.Load()),
	}
}

// Run drains until ctx ends.
func (r *Relay) Run(ctx context.Context) error {
	// The relay outlives the span its ctx was started under (forge's boot
	// span, or a caller's). Drop it so idle polls trace nothing; each batch
	// that finds rows starts its own root span.
	ctx = telemetry.Detach(ctx)
	wake := make(chan struct{}, 1)
	go notifyLoop(ctx, r.pg, "fabriq_outbox", wake)

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()
	reason := "drain"
	for {
		// Drain until empty: a full batch means more may be waiting.
		for {
			n, err := r.drainOnceWithReason(ctx, reason)
			if r.onPublish != nil && n > 0 {
				r.onPublish(n)
			}
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return err
			}
			if n < r.batch {
				break
			}
			reason = "drain"
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
			r.notifyWakeups.Add(1)
			reason = "notify"
		case <-ticker.C:
			r.pollWakeups.Add(1)
			reason = "poll"
		}
	}
}

// DrainAll drains the outbox until empty (batches of the configured size)
// and returns the number of envelopes published — the single-pass form the
// catalog-mode sweeper runs under its per-tenant-database claim, where
// Run's LISTEN/NOTIFY loop would hold a connection per tenant forever.
func (r *Relay) DrainAll(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := r.drainOnce(ctx)
		if r.onPublish != nil && n > 0 {
			r.onPublish(n)
		}
		total += n
		if err != nil {
			return total, err
		}
		if n < r.batch {
			return total, nil
		}
	}
}

// outboxScanRow mirrors the relay's SELECT below.
type outboxScanRow struct {
	ID                   string `grove:"id"`
	TenantID             string `grove:"tenant_id"`
	Aggregate            string `grove:"aggregate"`
	AggID                string `grove:"agg_id"`
	Version              int64  `grove:"version"`
	Type                 string `grove:"type"`
	At                   string `grove:"at"`
	PayloadSchemaVersion int    `grove:"payload_schema_version"`
	Payload              string `grove:"payload"`
	Traceparent          string `grove:"traceparent"`
	ChangedFields        string `grove:"changed_fields"`
	ActorID              string `grove:"actor_id"`
	CausationID          string `grove:"causation_id"`
	CorrelationID        string `grove:"correlation_id"`
}

func (r *Relay) drainOnce(ctx context.Context) (int, error) {
	return r.drainOnceWithReason(ctx, "drain")
}

// drainOnceWithReason publishes one batch inside one transaction. The rows are
// selected before any span exists, so an empty poll records nothing; a batch
// that finds rows is published under a root "publish outbox batch" span and
// marked published via a single pipelined UPDATE ... FROM unnest(...).
func (r *Relay) drainOnceWithReason(ctx context.Context, reason string) (int, error) {
	if r.beginTx == nil {
		r.beginTx = r.pgBeginTx
	}
	tx, err := r.beginTx(ctx)
	if err != nil {
		return 0, fmt.Errorf("fabriq: relay begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	// Schema-per-tenant: stamp the tenant's search_path so the bare
	// fabriq_outbox below resolves to its schema (the sweeper puts the schema
	// on ctx). Inert in database/single/shards mode.
	if r.sharedSchema != "" {
		if schema := pathctx.SchemaOrEmpty(ctx); schema != "" {
			if serr := tx.StampSearchPath(ctx, schema+", "+r.sharedSchema); serr != nil {
				return 0, fmt.Errorf("fabriq: relay stamp search_path: %w", serr)
			}
		}
	}

	rows, err := tx.SelectUnpublished(ctx, r.batch)
	if err != nil {
		return 0, fmt.Errorf("fabriq: relay select: %w", err)
	}
	if len(rows) == 0 {
		r.emptyPolls.Add(1)
		return 0, nil
	}

	bctx, span := startBatchSpan(ctx, rows)
	start := time.Now()
	pubRes, perr := r.publishBatch(bctx, tx, rows)
	elapsed := time.Since(start)
	result := telemetry.ResultOK
	if perr != nil {
		result = telemetry.ResultError
		telemetry.Fail(span, pubRes.failClass, perr)
	}
	span.End()

	r.recordDrain(DrainMetrics{
		BatchSize:       len(rows),
		Published:       pubRes.published,
		Err:             perr,
		TotalDuration:   elapsed,
		PublishDuration: pubRes.publishDuration,
		MarkDuration:    pubRes.markDuration,
		WakeReason:      reason,
	})
	if r.onBatch != nil {
		r.onBatch(result, elapsed)
	}
	if perr != nil {
		return pubRes.published, perr
	}
	return pubRes.published, nil
}

func (r *Relay) recordDrain(m DrainMetrics) {
	r.batches.Add(1)
	if m.Err != nil {
		r.batchErrors.Add(1)
	}
	r.published.Add(int64(m.Published))
	r.lastBatchSize.Store(int64(m.BatchSize))
	ns := int64(m.TotalDuration)
	r.lastBatchDuration.Store(ns)
	r.totalBatchDuration.Add(ns)
	for {
		cur := r.maxBatchDuration.Load()
		if ns <= cur || r.maxBatchDuration.CompareAndSwap(cur, ns) {
			break
		}
	}
	r.lastPublishDuration.Store(int64(m.PublishDuration))
	r.lastMarkDuration.Store(int64(m.MarkDuration))
	if r.onDrain != nil {
		r.onDrain(m)
	}
}

// startBatchSpan starts the root Producer span for one outbox batch, linked
// to the span that wrote each row (its stored traceparent). Rows without a
// traceparent, and links past maxBatchLinks, are skipped.
func startBatchSpan(ctx context.Context, rows []outboxScanRow) (context.Context, trace.Span) {
	links := make([]trace.Link, 0, min(len(rows), maxBatchLinks))
	for _, row := range rows {
		if len(links) == maxBatchLinks {
			break
		}
		if l, ok := telemetry.LinkFromTraceparent(row.Traceparent); ok {
			links = append(links, l)
		}
	}
	return tracing.StartRoot(ctx, "publish outbox batch",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithLinks(links...),
		trace.WithAttributes(
			telemetry.AttrMessagingSystem.String("redis"),
			attribute.Int("messaging.batch.message_count", len(rows)),
		),
	)
}

type publishResult struct {
	published       int
	publishDuration time.Duration
	markDuration    time.Duration
	failClass       string
}

// publishBatch publishes every row and marks the published set in a single
// batched UPDATE. On a mid-batch failure, the already-published prefix is
// marked and committed so the next drain retries only the unpublished tail.
func (r *Relay) publishBatch(ctx context.Context, tx relayTx, rows []outboxScanRow) (publishResult, error) {
	ids := make([]string, 0, len(rows))
	streamIDs := make([]string, 0, len(rows))

	pubStart := time.Now()
	var res publishResult
	var failErr error
	for _, row := range rows {
		env, err := row.envelope()
		if err != nil {
			res.failClass = "invalid outbox row"
			failErr = err
			break
		}
		channels, err := subscribe.ChannelsForEnvelope(r.reg, env)
		if err != nil {
			res.failClass = "invalid outbox row"
			failErr = err
			break
		}
		streamID, err := r.pub.Publish(ctx, env, channels)
		if err != nil {
			res.failClass = "publish failed"
			failErr = fmt.Errorf("fabriq: relay publish %s: %w", env.ID, err)
			break
		}
		ids = append(ids, row.ID)
		streamIDs = append(streamIDs, streamID)
	}
	res.publishDuration = time.Since(pubStart)

	if len(ids) > 0 {
		markStart := time.Now()
		if err := tx.MarkPublishedBatch(ctx, ids, streamIDs); err != nil {
			res.markDuration = time.Since(markStart)
			res.failClass = "mark published failed"
			return res, fmt.Errorf("fabriq: relay mark batch: %w", err)
		}
		if err := tx.Commit(); err != nil {
			res.markDuration = time.Since(markStart)
			res.failClass = "commit failed"
			return res, fmt.Errorf("fabriq: relay commit: %w", err)
		}
		res.markDuration = time.Since(markStart)
	}
	res.published = len(ids)
	if failErr != nil {
		return res, failErr
	}
	return res, nil
}

// Backlog reports the unpublished outbox depth (metrics).
func (r *Relay) Backlog(ctx context.Context) (int64, error) {
	row := r.pg.QueryRow(ctx, `SELECT count(*) FROM fabriq_outbox WHERE published_at IS NULL AND erased_at IS NULL`)
	var n int64
	if err := row.Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func (row outboxScanRow) envelope() (event.Envelope, error) {
	at, err := parsePGTime(row.At)
	if err != nil {
		return event.Envelope{}, err
	}
	var changedFields []string
	if row.ChangedFields != "" && row.ChangedFields != "[]" {
		if uerr := json.Unmarshal([]byte(row.ChangedFields), &changedFields); uerr != nil {
			return event.Envelope{}, fmt.Errorf("fabriq: decode changed_fields for outbox %s: %w", row.ID, uerr)
		}
	}
	return event.Envelope{
		ID:                   row.ID,
		TenantID:             row.TenantID,
		Aggregate:            row.Aggregate,
		AggID:                row.AggID,
		Version:              row.Version,
		Type:                 row.Type,
		At:                   at,
		PayloadSchemaVersion: row.PayloadSchemaVersion,
		Payload:              json.RawMessage(row.Payload),
		Traceparent:          row.Traceparent,
		ChangedFields:        changedFields,
		ActorID:              row.ActorID,
		CausationID:          row.CausationID,
		CorrelationID:        row.CorrelationID,
	}, nil
}
