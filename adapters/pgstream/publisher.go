// Package pgstream implements event.Publisher, subscribe.Tailer, and
// projection.Source over Postgres tables (fabriq_pg_streams and
// fabriq_pg_consumer_offsets), woken by LISTEN/NOTIFY with cursor-poll
// fallback so single-Postgres deployments need no Redis.
package pgstream

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/subscribe"
)

const (
	notifyChannel      = "fabriq_pg_streams"
	defaultPollWindow  = 250 * time.Millisecond
	defaultBatchSize   = 64
	defaultRangeLimit  = 500
	listenProbeWindow  = 15 * time.Second
	listenRetryBackoff = time.Second
)

var (
	_ event.Publisher   = (*Adapter)(nil)
	_ subscribe.Tailer  = (*Adapter)(nil)
	_ projection.Source = (*Adapter)(nil)
)

// streamEntry is one row from fabriq_pg_streams.
type streamEntry struct {
	Seq      int64
	Channel  string
	TenantID string
	EventID  string
	Raw      []byte
}

// store is the minimal persistence and wake-up seam backing Adapter.
type store interface {
	Append(ctx context.Context, tenantID, eventID string, raw []byte, channels []string) (int64, error)
	ReadAfter(ctx context.Context, channel string, afterSeq int64, limit int) ([]streamEntry, error)
	LatestSeq(ctx context.Context, channel string) (int64, error)
	EnsureOffset(ctx context.Context, group, channel string) error
	LoadOffset(ctx context.Context, group, channel string) (int64, error)
	AdvanceOffset(ctx context.Context, group, channel string, seq int64) error
	WaitNotify(ctx context.Context, channel string, wake chan<- struct{})
	Ping(ctx context.Context) error
}

// Option configures an Adapter.
type Option func(*Adapter)

// WithPollInterval overrides the fallback cursor-poll cadence (default 250ms).
func WithPollInterval(d time.Duration) Option {
	return func(a *Adapter) {
		if d > 0 {
			a.pollInterval = d
		}
	}
}

// WithBatchSize overrides the per-poll read batch size (default 64).
func WithBatchSize(n int) Option {
	return func(a *Adapter) {
		if n > 0 {
			a.batchSize = n
		}
	}
}

// Adapter implements event.Publisher, subscribe.Tailer, and projection.Source
// over Postgres. It borrows the caller's *pgdriver.PgDB, so Close is a no-op.
type Adapter struct {
	store        store
	pollInterval time.Duration
	batchSize    int
}

// New constructs an Adapter over an open *pgdriver.PgDB.
func New(pg *pgdriver.PgDB, opts ...Option) *Adapter {
	return newWithStore(&pgStore{pg: pg}, opts...)
}

func newWithStore(s store, opts ...Option) *Adapter {
	a := &Adapter{
		store:        s,
		pollInterval: defaultPollWindow,
		batchSize:    defaultBatchSize,
	}
	for _, opt := range opts {
		opt(a)
	}
	return a
}

// Publish implements event.Publisher: appends the encoded envelope to the
// main event stream and every derived change channel inside one Postgres
// transaction, emitting pg_notify on commit.
func (a *Adapter) Publish(ctx context.Context, env event.Envelope, channels []string) (string, error) {
	raw, err := event.Encode(env)
	if err != nil {
		return "", err
	}
	seq, err := a.store.Append(ctx, env.TenantID, env.ID, raw, channels)
	if err != nil {
		return "", fmt.Errorf("fabriq: pgstream publish %s: %w", env.ID, err)
	}
	return strconv.FormatInt(seq, 10), nil
}

// Ping verifies Postgres reachability.
func (a *Adapter) Ping(ctx context.Context) error {
	return a.store.Ping(ctx)
}

// Close is a no-op because Adapter borrows its *pgdriver.PgDB handle.
func (a *Adapter) Close() error { return nil }

type pgStore struct {
	pg *pgdriver.PgDB
}

func (p *pgStore) Append(ctx context.Context, tenantID, eventID string, raw []byte, channels []string) (int64, error) {
	tx, err := p.pg.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	mainStream := registry.StreamKey()
	var mainSeq int64
	if qerr := tx.QueryRow(ctx,
		`INSERT INTO fabriq_pg_streams (channel, tenant_id, event_id, envelope) VALUES ($1, $2, $3, $4::jsonb) RETURNING seq`,
		mainStream, tenantID, eventID, string(raw),
	).Scan(&mainSeq); qerr != nil {
		return 0, qerr
	}
	if _, eerr := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, notifyChannel, mainStream); eerr != nil {
		return 0, eerr
	}

	seen := map[string]struct{}{mainStream: {}}
	for _, ch := range channels {
		if _, eerr := tx.Exec(ctx,
			`INSERT INTO fabriq_pg_streams (channel, tenant_id, event_id, envelope) VALUES ($1, $2, $3, $4::jsonb)`,
			ch, tenantID, eventID, string(raw),
		); eerr != nil {
			return 0, eerr
		}
		if _, dup := seen[ch]; !dup {
			seen[ch] = struct{}{}
			if _, eerr := tx.Exec(ctx, `SELECT pg_notify($1, $2)`, notifyChannel, ch); eerr != nil {
				return 0, eerr
			}
		}
	}
	if cerr := tx.Commit(); cerr != nil {
		return 0, cerr
	}
	return mainSeq, nil
}

func (p *pgStore) ReadAfter(ctx context.Context, channel string, afterSeq int64, limit int) ([]streamEntry, error) {
	rows, err := p.pg.Query(ctx,
		`SELECT seq, channel, tenant_id, event_id, envelope::text
		 FROM fabriq_pg_streams
		 WHERE channel = $1 AND seq > $2
		 ORDER BY seq ASC
		 LIMIT $3`,
		channel, afterSeq, limit,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []streamEntry
	for rows.Next() {
		var e streamEntry
		var raw string
		if scanErr := rows.Scan(&e.Seq, &e.Channel, &e.TenantID, &e.EventID, &raw); scanErr != nil {
			return nil, scanErr
		}
		e.Raw = []byte(raw)
		out = append(out, e)
	}
	return out, rows.Err()
}

func (p *pgStore) LatestSeq(ctx context.Context, channel string) (int64, error) {
	var seq int64
	if err := p.pg.QueryRow(ctx,
		`SELECT COALESCE(MAX(seq), 0) FROM fabriq_pg_streams WHERE channel = $1`,
		channel,
	).Scan(&seq); err != nil {
		return 0, err
	}
	return seq, nil
}

func (p *pgStore) EnsureOffset(ctx context.Context, group, channel string) error {
	_, err := p.pg.Exec(ctx,
		`INSERT INTO fabriq_pg_consumer_offsets (grp, channel, last_seq) VALUES ($1, $2, 0) ON CONFLICT (grp, channel) DO NOTHING`,
		group, channel,
	)
	return err
}

func (p *pgStore) LoadOffset(ctx context.Context, group, channel string) (int64, error) {
	var seq int64
	err := p.pg.QueryRow(ctx,
		`SELECT last_seq FROM fabriq_pg_consumer_offsets WHERE grp = $1 AND channel = $2`,
		group, channel,
	).Scan(&seq)
	if err != nil {
		return 0, err
	}
	return seq, nil
}

func (p *pgStore) AdvanceOffset(ctx context.Context, group, channel string, seq int64) error {
	_, err := p.pg.Exec(ctx,
		`INSERT INTO fabriq_pg_consumer_offsets (grp, channel, last_seq, updated_at)
		 VALUES ($1, $2, $3, now())
		 ON CONFLICT (grp, channel)
		 DO UPDATE SET last_seq = GREATEST(fabriq_pg_consumer_offsets.last_seq, EXCLUDED.last_seq), updated_at = now()`,
		group, channel, seq,
	)
	return err
}

func (p *pgStore) WaitNotify(ctx context.Context, channel string, wake chan<- struct{}) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := p.listenOnce(ctx, channel, wake); err != nil && ctx.Err() == nil {
			select {
			case <-ctx.Done():
				return
			case <-time.After(listenRetryBackoff):
			}
		}
	}
}

func (p *pgStore) listenOnce(ctx context.Context, channel string, wake chan<- struct{}) error {
	l, err := p.pg.Listen(ctx, notifyChannel, func(n *pgdriver.Notification) {
		if n != nil && n.Payload != "" && channel != "" && n.Payload != channel {
			return
		}
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	if err != nil {
		return err
	}
	defer func() { _ = l.Close() }()

	probe := time.NewTicker(listenProbeWindow)
	defer probe.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-probe.C:
			if lerr := l.Listen(ctx, notifyChannel); lerr != nil {
				return lerr
			}
		}
	}
}

func (p *pgStore) Ping(ctx context.Context) error {
	var one int
	return p.pg.QueryRow(ctx, `SELECT 1`).Scan(&one)
}
