package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/xraph/grove/driver"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/reactor"
)

// reactorDB is the minimal query surface ReactorStore uses from *pgdriver.PgDB,
// allowing unit tests to exercise SQL construction and row decoding without Docker.
type reactorDB interface {
	Exec(ctx context.Context, query string, args ...any) (driver.Result, error)
	QueryRow(ctx context.Context, query string, args ...any) driver.Row
	Query(ctx context.Context, query string, args ...any) (driver.Rows, error)
}

// ReactorStore persists durable reactor receipts and DLQ entries in Postgres
// (worker-plane tables fabriq_reactor_receipts and fabriq_reactor_dlq).
type ReactorStore struct {
	db reactorDB
}

var (
	_ reactor.ReceiptStore = (*ReactorStore)(nil)
	_ reactor.DLQStore     = (*ReactorStore)(nil)
)

// NewReactorStore builds a ReactorStore on the adapter's Postgres pool.
func NewReactorStore(a *Adapter) *ReactorStore {
	return newReactorStoreWithDB(a.pg)
}

func newReactorStoreWithDB(db reactorDB) *ReactorStore {
	return &ReactorStore{db: db}
}

// HasReceipt implements reactor.ReceiptStore.
func (s *ReactorStore) HasReceipt(ctx context.Context, reactorName, eventID string) (bool, error) {
	var seen bool
	row := s.db.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM fabriq_reactor_receipts WHERE reactor = $1 AND event_id = $2)`,
		reactorName, eventID)
	if err := row.Scan(&seen); err != nil {
		return false, translatePg("has_receipt", "reactor_receipt", eventID, fmt.Errorf("fabriq: has receipt: %w", err))
	}
	return seen, nil
}

// RecordReceipt implements reactor.ReceiptStore idempotently.
func (s *ReactorStore) RecordReceipt(ctx context.Context, reactorName, eventID, tenantID string, at time.Time) error {
	if at.IsZero() {
		at = time.Now().UTC()
	}
	_, err := s.db.Exec(ctx,
		`INSERT INTO fabriq_reactor_receipts (reactor, event_id, tenant_id, processed_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (reactor, event_id) DO NOTHING`,
		reactorName, eventID, tenantID, at.UTC())
	if err != nil {
		return translatePg("record_receipt", "reactor_receipt", eventID, fmt.Errorf("fabriq: record receipt: %w", err))
	}
	return nil
}

// Park implements reactor.DLQStore.
func (s *ReactorStore) Park(ctx context.Context, entry reactor.DLQEntry) error {
	if entry.ID == "" {
		entry.ID = event.NewID()
	}
	if entry.Reactor == "" || entry.EventID == "" {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "DLQ entry requires reactor and event id")
	}
	if entry.Status == "" {
		entry.Status = reactor.DLQStatusPending
	}
	if !reactor.ValidDLQStatus(entry.Status) {
		return fabriqerr.New(fabriqerr.CodeInvalidInput, "invalid DLQ status")
	}
	if entry.ParkedAt.IsZero() {
		entry.ParkedAt = time.Now().UTC()
	}
	if entry.Attempts <= 0 {
		entry.Attempts = 1
	}

	rawEnv, err := json.Marshal(entry.Envelope)
	if err != nil {
		return fmt.Errorf("fabriq: marshal DLQ envelope: %w", err)
	}

	_, err = s.db.Exec(ctx,
		`INSERT INTO fabriq_reactor_dlq
			(id, reactor, tenant_id, event_id, aggregate, agg_id, version, event_type,
			 stream_id, envelope, error, attempts, status, parked_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10::jsonb, $11, $12, $13, $14)`,
		entry.ID, entry.Reactor, entry.TenantID, entry.EventID,
		entry.Aggregate, entry.AggID, entry.Version, entry.EventType,
		entry.StreamID, rawEnv, entry.Error, entry.Attempts, string(entry.Status), entry.ParkedAt.UTC(),
	)
	if err != nil {
		return translatePg("park_dlq", "reactor_dlq", entry.ID, fmt.Errorf("fabriq: park DLQ entry: %w", err))
	}
	return nil
}

// Get implements reactor.DLQStore, scoping strictly to (reactorName, tenantID, id).
func (s *ReactorStore) Get(ctx context.Context, reactorName, tenantID, id string) (reactor.DLQEntry, error) {
	row := s.db.QueryRow(ctx,
		`SELECT id, reactor, tenant_id, event_id, aggregate, agg_id, version, event_type,
			stream_id, envelope, error, attempts, status, parked_at, replayed_at
		FROM fabriq_reactor_dlq
		WHERE reactor = $1 AND tenant_id = $2 AND id = $3`,
		reactorName, tenantID, id)
	entry, err := scanDLQEntry(row.Scan)
	if err != nil {
		if isNoRows(err) {
			return reactor.DLQEntry{}, &fabriqerr.NotFoundError{Entity: "reactor_dlq", ID: id}
		}
		return reactor.DLQEntry{}, translatePg("get_dlq", "reactor_dlq", id, fmt.Errorf("fabriq: get DLQ entry: %w", err))
	}
	return entry, nil
}

// List implements reactor.DLQStore with descending ULID keyset pagination.
func (s *ReactorStore) List(ctx context.Context, filter reactor.DLQFilter) ([]reactor.DLQEntry, error) {
	norm := filter.Normalized()
	var conds []string
	var args []any
	bind := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	if norm.Reactor != "" {
		conds = append(conds, "reactor = "+bind(norm.Reactor))
	}
	if norm.TenantID != "" {
		conds = append(conds, "tenant_id = "+bind(norm.TenantID))
	}
	if norm.Status != "" {
		if !reactor.ValidDLQStatus(norm.Status) {
			return nil, fabriqerr.New(fabriqerr.CodeInvalidInput, "invalid DLQ status filter")
		}
		conds = append(conds, "status = "+bind(string(norm.Status)))
	}
	if norm.Cursor != "" {
		conds = append(conds, "id < "+bind(norm.Cursor))
	}

	var sb strings.Builder
	sb.WriteString(`SELECT id, reactor, tenant_id, event_id, aggregate, agg_id, version, event_type,
			stream_id, envelope, error, attempts, status, parked_at, replayed_at
		FROM fabriq_reactor_dlq`)
	if len(conds) > 0 {
		sb.WriteString(" WHERE ")
		sb.WriteString(strings.Join(conds, " AND "))
	}
	sb.WriteString(" ORDER BY id DESC LIMIT ")
	sb.WriteString(bind(norm.Limit))

	rows, err := s.db.Query(ctx, sb.String(), args...)
	if err != nil {
		return nil, translatePg("list_dlq", "reactor_dlq", norm.Reactor, fmt.Errorf("fabriq: list DLQ entries: %w", err))
	}
	defer func() { _ = rows.Close() }()

	out := make([]reactor.DLQEntry, 0)
	for rows.Next() {
		entry, serr := scanDLQEntry(rows.Scan)
		if serr != nil {
			return nil, translatePg("list_dlq", "reactor_dlq", norm.Reactor, fmt.Errorf("fabriq: scan DLQ entry: %w", serr))
		}
		out = append(out, entry)
	}
	if rerr := rows.Err(); rerr != nil {
		return nil, translatePg("list_dlq", "reactor_dlq", norm.Reactor, fmt.Errorf("fabriq: list DLQ rows: %w", rerr))
	}
	return out, nil
}

// Count implements reactor.DLQStore.
func (s *ReactorStore) Count(ctx context.Context, reactorName, tenantID string, status reactor.DLQStatus) (int64, error) {
	conds := []string{"reactor = $1", "tenant_id = $2"}
	args := []any{reactorName, tenantID}
	if status != "" {
		if !reactor.ValidDLQStatus(status) {
			return 0, fabriqerr.New(fabriqerr.CodeInvalidInput, "invalid DLQ status filter")
		}
		conds = append(conds, "status = $3")
		args = append(args, string(status))
	}
	sql := `SELECT count(*) FROM fabriq_reactor_dlq WHERE ` + strings.Join(conds, " AND ")
	var n int64
	if err := s.db.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		return 0, translatePg("count_dlq", "reactor_dlq", reactorName, fmt.Errorf("fabriq: count DLQ entries: %w", err))
	}
	return n, nil
}

// MarkReplayed implements reactor.DLQStore.
func (s *ReactorStore) MarkReplayed(ctx context.Context, reactorName, tenantID, id string, at time.Time) error {
	if at.IsZero() {
		at = time.Now().UTC()
	}
	res, err := s.db.Exec(ctx,
		`UPDATE fabriq_reactor_dlq
		SET status = $4, replayed_at = $5
		WHERE reactor = $1 AND tenant_id = $2 AND id = $3`,
		reactorName, tenantID, id, string(reactor.DLQStatusReplayed), at.UTC())
	if err != nil {
		return translatePg("mark_dlq_replayed", "reactor_dlq", id, fmt.Errorf("fabriq: mark DLQ replayed: %w", err))
	}
	if res != nil {
		affected, aerr := res.RowsAffected()
		if aerr == nil && affected == 0 {
			return &fabriqerr.NotFoundError{Entity: "reactor_dlq", ID: id}
		}
	}
	return nil
}

func scanDLQEntry(scan func(dest ...any) error) (reactor.DLQEntry, error) {
	var (
		entry      reactor.DLQEntry
		rawEnv     []byte
		statusText string
	)
	err := scan(
		&entry.ID,
		&entry.Reactor,
		&entry.TenantID,
		&entry.EventID,
		&entry.Aggregate,
		&entry.AggID,
		&entry.Version,
		&entry.EventType,
		&entry.StreamID,
		&rawEnv,
		&entry.Error,
		&entry.Attempts,
		&statusText,
		&entry.ParkedAt,
		&entry.ReplayedAt,
	)
	if err != nil {
		return reactor.DLQEntry{}, err
	}
	entry.Status = reactor.DLQStatus(statusText)
	if len(rawEnv) > 0 {
		if uerr := json.Unmarshal(rawEnv, &entry.Envelope); uerr != nil {
			return reactor.DLQEntry{}, fmt.Errorf("unmarshal envelope: %w", uerr)
		}
	}
	return entry, nil
}
