package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

var (
	_ command.RowReaderTx   = (*storeTx)(nil)
	_ command.IdempotencyTx = (*storeTx)(nil)
)

// rawRunner abstracts PgTx.NewRaw for unit-testing SQL generation and row
// decoding without a live Postgres instance.
type rawRunner interface {
	scan(ctx context.Context, sql string, args []any, dest any) error
	exec(ctx context.Context, sql string, args []any) error
}

type ptxRunner struct {
	ptx *pgdriver.PgTx
}

func (r ptxRunner) scan(ctx context.Context, sql string, args []any, dest any) error {
	return r.ptx.NewRaw(sql, args...).Scan(ctx, dest)
}

func (r ptxRunner) exec(ctx context.Context, sql string, args []any) error {
	_, err := r.ptx.NewRaw(sql, args...).Exec(ctx)
	return err
}

type idempotencyRow struct {
	Key         string `grove:"key"`
	PayloadHash string `grove:"payload_hash"`
	AggID       string `grove:"agg_id"`
	Version     int64  `grove:"version"`
	EventID     string `grove:"event_id"`
	Bookmark    string `grove:"bookmark"`
}

type jsonRow struct {
	Row string `grove:"row"`
}

func buildCurrentRowSQL(ent *registry.Entity) (string, error) {
	if ent == nil || !ddlValid(ent.Binding.Table) {
		return "", fmt.Errorf("fabriq: invalid table for CurrentRow")
	}
	tbl := quoteIdent(ent.Binding.Table)
	if ent.Binding.IsDynamic() {
		return fmt.Sprintf(`SELECT to_jsonb(t)::text AS row FROM %s t WHERE t.id = $1 FOR UPDATE`, tbl), nil
	}
	return fmt.Sprintf(`SELECT * FROM %s WHERE id = $1 FOR UPDATE`, tbl), nil
}

func currentRow(ctx context.Context, runner rawRunner, ent *registry.Entity, aggID string) (map[string]any, error) {
	sql, err := buildCurrentRowSQL(ent)
	if err != nil {
		return nil, err
	}
	if ent.Binding.IsDynamic() {
		var rows []jsonRow
		if serr := runner.scan(ctx, sql, []any{aggID}, &rows); serr != nil {
			return nil, fmt.Errorf("fabriq: current row of %s/%s: %w", ent.Spec.Name, aggID, serr)
		}
		if len(rows) == 0 {
			return nil, nil
		}
		var vals map[string]any
		if uerr := json.Unmarshal([]byte(rows[0].Row), &vals); uerr != nil {
			return nil, fmt.Errorf("fabriq: decode dynamic row %s/%s: %w", ent.Spec.Name, aggID, uerr)
		}
		if cerr := registry.CoerceRow(ent, vals); cerr != nil {
			return nil, cerr
		}
		return vals, nil
	}
	slicePtr := reflect.New(reflect.SliceOf(ent.Binding.ModelType()))
	if serr := runner.scan(ctx, sql, []any{aggID}, slicePtr.Interface()); serr != nil {
		return nil, fmt.Errorf("fabriq: current row of %s/%s: %w", ent.Spec.Name, aggID, serr)
	}
	slice := slicePtr.Elem()
	if slice.Len() == 0 {
		return nil, nil
	}
	return ent.Binding.ValuesByColumn(slice.Index(0).Interface())
}

// LookupIdempotency returns the stored command outcome for key within the
// context tenant, or ok=false when no record exists.
func (t *storeTx) LookupIdempotency(ctx context.Context, key string) (command.IdempotencyRecord, bool, error) {
	return lookupIdempotency(ctx, ptxRunner{ptx: t.ptx}, key)
}

func lookupIdempotency(ctx context.Context, runner rawRunner, key string) (command.IdempotencyRecord, bool, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return command.IdempotencyRecord{}, false, err
	}
	// Serialize concurrent transactions sharing (tenant_id, key) before the
	// lookup SELECT so retries wait and replay cleanly instead of racing on
	// the primary key with SQLSTATE 23505 (matches lockAggregate in retention.go).
	lockKey, merr := json.Marshal([]string{"idempotency", tid, key})
	if merr != nil {
		return command.IdempotencyRecord{}, false, merr
	}
	if lerr := runner.exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, []any{string(lockKey)}); lerr != nil {
		return command.IdempotencyRecord{}, false, fmt.Errorf("fabriq: lock idempotency %q: %w", key, lerr)
	}
	const sql = `SELECT key, payload_hash, agg_id, version, event_id, bookmark
		FROM fabriq_command_idempotency
		WHERE tenant_id = $1 AND key = $2`
	var rows []idempotencyRow
	if serr := runner.scan(ctx, sql, []any{tid, key}, &rows); serr != nil {
		return command.IdempotencyRecord{}, false, fmt.Errorf("fabriq: lookup idempotency %q: %w", key, serr)
	}
	if len(rows) == 0 {
		return command.IdempotencyRecord{}, false, nil
	}
	r := rows[0]
	return command.IdempotencyRecord{
		Key:         r.Key,
		PayloadHash: r.PayloadHash,
		Result: command.Result{
			AggID:    r.AggID,
			Version:  r.Version,
			EventID:  r.EventID,
			Bookmark: r.Bookmark,
		},
	}, true, nil
}

// RecordIdempotency persists the committed command result for rec.Key inside
// the active tenant-scoped transaction.
func (t *storeTx) RecordIdempotency(ctx context.Context, rec command.IdempotencyRecord) error {
	return recordIdempotency(ctx, ptxRunner{ptx: t.ptx}, rec)
}

func recordIdempotency(ctx context.Context, runner rawRunner, rec command.IdempotencyRecord) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	const sql = `INSERT INTO fabriq_command_idempotency
		(tenant_id, key, payload_hash, agg_id, version, event_id, bookmark)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`
	if eerr := runner.exec(ctx, sql, []any{
		tid, rec.Key, rec.PayloadHash, rec.Result.AggID, rec.Result.Version, rec.Result.EventID, rec.Result.Bookmark,
	}); eerr != nil {
		return fmt.Errorf("fabriq: record idempotency %q: %w", rec.Key, eerr)
	}
	return nil
}
