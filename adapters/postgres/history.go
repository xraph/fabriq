package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/history"
	"github.com/xraph/fabriq/core/tenant"
)

const (
	recordHistorySQL = `INSERT INTO fabriq_aggregate_history
		(tenant_id, entity, agg_id, version, op, deleted, payload, event_id, recorded_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`

	getAsOfVersionSQL = `SELECT tenant_id, entity, agg_id, version, op, deleted, payload, event_id, recorded_at
		FROM fabriq_aggregate_history
		WHERE tenant_id = $1 AND entity = $2 AND agg_id = $3 AND version <= $4
		ORDER BY version DESC
		LIMIT 1`

	getAsOfTimeSQL = `SELECT tenant_id, entity, agg_id, version, op, deleted, payload, event_id, recorded_at
		FROM fabriq_aggregate_history
		WHERE tenant_id = $1 AND entity = $2 AND agg_id = $3 AND recorded_at <= $4
		ORDER BY recorded_at DESC, version DESC
		LIMIT 1`

	listVersionsSQL = `SELECT tenant_id, entity, agg_id, version, op, deleted, payload, event_id, recorded_at
		FROM fabriq_aggregate_history
		WHERE tenant_id = $1 AND entity = $2 AND agg_id = $3
		ORDER BY version ASC`

	listAsOfTimeSQL = `SELECT DISTINCT ON (agg_id)
		tenant_id, entity, agg_id, version, op, deleted, payload, event_id, recorded_at
		FROM fabriq_aggregate_history
		WHERE tenant_id = $1 AND entity = $2 AND recorded_at <= $3
		ORDER BY agg_id, recorded_at DESC, version DESC`

	saveBranchSQL = `INSERT INTO fabriq_tenant_branches
		(branch_tenant_id, parent_tenant_id, forked_at, created_at)
		VALUES ($1, $2, $3, $4)`

	getBranchSQL = `SELECT branch_tenant_id, parent_tenant_id, forked_at, created_at
		FROM fabriq_tenant_branches
		WHERE branch_tenant_id = $1
		LIMIT 1`

	listBranchesSQL = `SELECT branch_tenant_id, parent_tenant_id, forked_at, created_at
		FROM fabriq_tenant_branches
		WHERE parent_tenant_id = $1
		ORDER BY created_at DESC, branch_tenant_id ASC`
)

type historyExecutor interface {
	exec(ctx context.Context, sql string, args ...any) error
	queryVersions(ctx context.Context, sql string, args ...any) ([]history.VersionRecord, error)
	queryBranches(ctx context.Context, sql string, args ...any) ([]history.Branch, error)
}

type historyRow struct {
	TenantID   string    `grove:"tenant_id"`
	Entity     string    `grove:"entity"`
	AggID      string    `grove:"agg_id"`
	Version    int64     `grove:"version"`
	Op         string    `grove:"op"`
	Deleted    bool      `grove:"deleted"`
	Payload    []byte    `grove:"payload"`
	EventID    string    `grove:"event_id"`
	RecordedAt time.Time `grove:"recorded_at"`
}

func (r historyRow) toRecord() history.VersionRecord {
	payload := json.RawMessage(`{}`)
	if len(r.Payload) > 0 {
		payload = append(json.RawMessage(nil), r.Payload...)
	}
	return history.VersionRecord{
		TenantID:   r.TenantID,
		Entity:     r.Entity,
		AggID:      r.AggID,
		Version:    r.Version,
		Op:         r.Op,
		Deleted:    r.Deleted,
		Payload:    payload,
		EventID:    r.EventID,
		RecordedAt: r.RecordedAt,
	}
}

type branchRow struct {
	BranchTenantID string    `grove:"branch_tenant_id"`
	ParentTenantID string    `grove:"parent_tenant_id"`
	ForkedAt       time.Time `grove:"forked_at"`
	CreatedAt      time.Time `grove:"created_at"`
}

type adapterHistoryExec struct {
	a *Adapter
}

func (e adapterHistoryExec) exec(ctx context.Context, sql string, args ...any) error {
	return e.a.inTenantTx(ctx, func(ptx *pgdriver.PgTx) error {
		_, err := ptx.NewRaw(sql, args...).Exec(ctx)
		return err
	})
}

func (e adapterHistoryExec) queryVersions(ctx context.Context, sql string, args ...any) ([]history.VersionRecord, error) {
	var rows []historyRow
	if err := e.a.inTenantTx(ctx, func(ptx *pgdriver.PgTx) error {
		return ptx.NewRaw(sql, args...).Scan(ctx, &rows)
	}); err != nil {
		return nil, err
	}
	out := make([]history.VersionRecord, len(rows))
	for i, r := range rows {
		out[i] = r.toRecord()
	}
	return out, nil
}

func (e adapterHistoryExec) queryBranches(ctx context.Context, sql string, args ...any) ([]history.Branch, error) {
	var rows []branchRow
	if err := e.a.inTenantTx(ctx, func(ptx *pgdriver.PgTx) error {
		return ptx.NewRaw(sql, args...).Scan(ctx, &rows)
	}); err != nil {
		return nil, err
	}
	out := make([]history.Branch, len(rows))
	for i, r := range rows {
		out[i] = history.Branch{
			BranchTenantID: r.BranchTenantID,
			ParentTenantID: r.ParentTenantID,
			ForkedAt:       r.ForkedAt,
			CreatedAt:      r.CreatedAt,
		}
	}
	return out, nil
}

// HistoryStore implements history.HistoryStore, history.TxHistoryRecorder,
// history.EntityHistoryLister, and history.BranchStore over Postgres with RLS
// tenant isolation.
type HistoryStore struct {
	db historyExecutor
}

var (
	_ history.HistoryStore        = (*HistoryStore)(nil)
	_ history.TxHistoryRecorder   = (*HistoryStore)(nil)
	_ history.EntityHistoryLister = (*HistoryStore)(nil)
	_ history.BranchStore         = (*HistoryStore)(nil)
)

// NewHistoryStore constructs a Postgres-backed HistoryStore over a.
func NewHistoryStore(a *Adapter) *HistoryStore {
	return &HistoryStore{db: adapterHistoryExec{a: a}}
}

func newHistoryStoreWithExec(db historyExecutor) *HistoryStore {
	return &HistoryStore{db: db}
}

// Record implements history.HistoryStore.
func (s *HistoryStore) Record(ctx context.Context, rec history.VersionRecord) error {
	args, err := prepareHistoryArgs(ctx, rec)
	if err != nil {
		return err
	}
	return s.db.exec(ctx, recordHistorySQL, args...)
}

// RecordTx implements history.TxHistoryRecorder using the active command.Tx.
func (s *HistoryStore) RecordTx(ctx context.Context, tx command.Tx, rec history.VersionRecord) error {
	if tx == nil {
		return fmt.Errorf("fabriq: RecordTx requires a non-nil command.Tx")
	}
	args, err := prepareHistoryArgs(ctx, rec)
	if err != nil {
		return err
	}
	return tx.Exec(ctx, recordHistorySQL, args...)
}

func prepareHistoryArgs(ctx context.Context, rec history.VersionRecord) ([]any, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	if rec.TenantID != "" && rec.TenantID != tid {
		return nil, fmt.Errorf("fabriq: history tenant mismatch: record %q != context %q", rec.TenantID, tid)
	}
	payload := []byte(rec.Payload)
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	return []any{tid, rec.Entity, rec.AggID, rec.Version, rec.Op, rec.Deleted, payload, rec.EventID, rec.RecordedAt.UTC()}, nil
}

// GetAsOfVersion implements history.HistoryStore.
func (s *HistoryStore) GetAsOfVersion(ctx context.Context, entity, aggID string, version int64) (history.VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return history.VersionRecord{}, err
	}
	rows, err := s.db.queryVersions(ctx, getAsOfVersionSQL, tid, entity, aggID, version)
	if err != nil {
		return history.VersionRecord{}, err
	}
	if len(rows) == 0 {
		return history.VersionRecord{}, &fabriqerr.NotFoundError{Entity: entity, ID: aggID}
	}
	return rows[0], nil
}

// GetAsOfTime implements history.HistoryStore.
func (s *HistoryStore) GetAsOfTime(ctx context.Context, entity, aggID string, at time.Time) (history.VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return history.VersionRecord{}, err
	}
	rows, err := s.db.queryVersions(ctx, getAsOfTimeSQL, tid, entity, aggID, at.UTC())
	if err != nil {
		return history.VersionRecord{}, err
	}
	if len(rows) == 0 {
		return history.VersionRecord{}, &fabriqerr.NotFoundError{Entity: entity, ID: aggID}
	}
	return rows[0], nil
}

// ListVersions implements history.HistoryStore.
func (s *HistoryStore) ListVersions(ctx context.Context, entity, aggID string) ([]history.VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	return s.db.queryVersions(ctx, listVersionsSQL, tid, entity, aggID)
}

// ListAsOfTime implements history.EntityHistoryLister.
func (s *HistoryStore) ListAsOfTime(ctx context.Context, entity string, at time.Time) ([]history.VersionRecord, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	return s.db.queryVersions(ctx, listAsOfTimeSQL, tid, entity, at.UTC())
}

// SaveBranch implements history.BranchStore.
func (s *HistoryStore) SaveBranch(ctx context.Context, b history.Branch) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	if b.ParentTenantID != tid {
		return fmt.Errorf("fabriq: branch parent %q does not match context tenant %q", b.ParentTenantID, tid)
	}
	if err := s.db.exec(ctx, saveBranchSQL, b.BranchTenantID, b.ParentTenantID, b.ForkedAt.UTC(), b.CreatedAt.UTC()); err != nil {
		msg := strings.ToLower(err.Error())
		if strings.Contains(msg, "23505") || strings.Contains(msg, "duplicate key") {
			return fmt.Errorf("fabriq: branch tenant %q already exists: %w", b.BranchTenantID, fabriqerr.ErrConflict)
		}
		return err
	}
	return nil
}

// GetBranch implements history.BranchStore.
func (s *HistoryStore) GetBranch(ctx context.Context, branchTenantID string) (history.Branch, bool, error) {
	if _, err := tenant.Require(ctx); err != nil {
		return history.Branch{}, false, err
	}
	rows, err := s.db.queryBranches(ctx, getBranchSQL, branchTenantID)
	if err != nil {
		return history.Branch{}, false, err
	}
	if len(rows) == 0 {
		return history.Branch{}, false, nil
	}
	return rows[0], true, nil
}

// ListBranches implements history.BranchStore.
func (s *HistoryStore) ListBranches(ctx context.Context, parentTenantID string) ([]history.Branch, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	if parentTenantID != tid {
		return nil, fmt.Errorf("fabriq: branch parent %q does not match context tenant %q", parentTenantID, tid)
	}
	return s.db.queryBranches(ctx, listBranchesSQL, parentTenantID)
}
