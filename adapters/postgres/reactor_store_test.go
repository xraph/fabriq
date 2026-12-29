package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/xraph/grove/driver"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/reactor"
)

type fakeReactorDB struct {
	execs []recordedSQL
	rows  []fakeResultRow
	rowFn func(sql string, args []any) fakeReactorRow
}

type recordedSQL struct {
	sql  string
	args []any
}

type fakeResultRow struct {
	vals []any
}

type fakeReactorRow struct {
	vals []any
	err  error
}

func (r fakeReactorRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	for i := range dest {
		if err := assignAny(dest[i], r.vals[i]); err != nil {
			return err
		}
	}
	return nil
}

type fakeReactorRows struct {
	items []fakeResultRow
	idx   int
}

func (r *fakeReactorRows) Columns() ([]string, error) { return nil, nil }
func (r *fakeReactorRows) Next() bool {
	if r.idx >= len(r.items) {
		return false
	}
	r.idx++
	return true
}
func (r *fakeReactorRows) Scan(dest ...any) error {
	row := r.items[r.idx-1]
	for i := range dest {
		if err := assignAny(dest[i], row.vals[i]); err != nil {
			return err
		}
	}
	return nil
}
func (r *fakeReactorRows) Close() error { return nil }
func (r *fakeReactorRows) Err() error   { return nil }

func assignAny(dst, src any) error {
	switch d := dst.(type) {
	case *bool:
		*d = src.(bool)
	case *int:
		*d = src.(int)
	case *int64:
		*d = src.(int64)
	case *string:
		*d = src.(string)
	case *[]byte:
		*d = append((*d)[:0], src.([]byte)...)
	case *time.Time:
		*d = src.(time.Time)
	case **time.Time:
		if src == nil {
			*d = nil
		} else {
			t := src.(time.Time)
			*d = &t
		}
	default:
		return errors.New("unsupported fake scan dest")
	}
	return nil
}

func (db *fakeReactorDB) Exec(_ context.Context, sql string, args ...any) (driver.Result, error) {
	db.execs = append(db.execs, recordedSQL{sql: sql, args: args})
	return nil, nil
}

func (db *fakeReactorDB) QueryRow(_ context.Context, sql string, args ...any) driver.Row {
	if db.rowFn != nil {
		return db.rowFn(sql, args)
	}
	return fakeReactorRow{err: errors.New("no rows in result set")}
}

func (db *fakeReactorDB) Query(_ context.Context, sql string, args ...any) (driver.Rows, error) {
	db.execs = append(db.execs, recordedSQL{sql: sql, args: args})
	return &fakeReactorRows{items: db.rows}, nil
}

func TestReactorStore_Receipts(t *testing.T) {
	db := &fakeReactorDB{
		rowFn: func(sql string, _ []any) fakeReactorRow {
			if !strings.Contains(sql, "fabriq_reactor_receipts") {
				t.Errorf("unexpected SQL: %s", sql)
			}
			return fakeReactorRow{vals: []any{true}}
		},
	}
	store := newReactorStoreWithDB(db)

	seen, err := store.HasReceipt(context.Background(), "billing", "evt-1")
	if err != nil || !seen {
		t.Fatalf("HasReceipt = (%v, %v), want (true, nil)", seen, err)
	}

	at := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	if err := store.RecordReceipt(context.Background(), "billing", "evt-1", "acme", at); err != nil {
		t.Fatalf("RecordReceipt: %v", err)
	}
	if len(db.execs) != 1 || !strings.Contains(db.execs[0].sql, "ON CONFLICT (reactor, event_id) DO NOTHING") {
		t.Fatalf("unexpected RecordReceipt SQL: %+v", db.execs)
	}
}

func TestReactorStore_DLQParkGetListCountMarkReplayed(t *testing.T) {
	parkedAt := time.Date(2026, 12, 29, 12, 30, 0, 0, time.UTC)
	env := event.Envelope{
		ID: "evt-9", TenantID: "acme", Aggregate: "order", AggID: "O9",
		Version: 2, Type: "order.updated", At: parkedAt, PayloadSchemaVersion: 1,
		Payload: json.RawMessage(`{"total":42}`),
	}
	envJSON, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal env: %v", err)
	}

	db := &fakeReactorDB{
		rows: []fakeResultRow{{
			vals: []any{
				"dlq-1", "billing", "acme", "evt-9", "order", "O9", int64(2),
				"order.updated", "100-0", envJSON, "boom", 3, "pending", parkedAt, nil,
			},
		}},
		rowFn: func(sql string, _ []any) fakeReactorRow {
			if strings.Contains(sql, "count(*)") {
				return fakeReactorRow{vals: []any{int64(7)}}
			}
			return fakeReactorRow{vals: []any{
				"dlq-1", "billing", "acme", "evt-9", "order", "O9", int64(2),
				"order.updated", "100-0", envJSON, "boom", 3, "pending", parkedAt, nil,
			}}
		},
	}
	store := newReactorStoreWithDB(db)

	if err := store.Park(context.Background(), reactor.DLQEntry{
		ID: "dlq-1", Reactor: "billing", TenantID: "acme", EventID: "evt-9",
		Aggregate: "order", AggID: "O9", Version: 2, EventType: "order.updated",
		StreamID: "100-0", Envelope: env, Error: "boom", Attempts: 3, ParkedAt: parkedAt,
	}); err != nil {
		t.Fatalf("Park: %v", err)
	}
	if !strings.Contains(db.execs[0].sql, "INSERT INTO fabriq_reactor_dlq") {
		t.Fatalf("unexpected Park SQL: %s", db.execs[0].sql)
	}

	got, err := store.Get(context.Background(), "billing", "acme", "dlq-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.ID != "dlq-1" || got.Envelope.ID != "evt-9" || got.Status != reactor.DLQStatusPending {
		t.Fatalf("unexpected Get result: %+v", got)
	}

	list, err := store.List(context.Background(), reactor.DLQFilter{
		Reactor: "billing", TenantID: "acme", Status: reactor.DLQStatusPending, Limit: 10, Cursor: "dlq-2",
	})
	if err != nil || len(list) != 1 {
		t.Fatalf("List = (%v, %v), want 1 entry", list, err)
	}
	listSQL := db.execs[len(db.execs)-1].sql
	if !strings.Contains(listSQL, "id <") || !strings.Contains(listSQL, "ORDER BY id DESC") {
		t.Fatalf("expected keyset pagination SQL, got: %s", listSQL)
	}

	cnt, err := store.Count(context.Background(), "billing", "acme", reactor.DLQStatusPending)
	if err != nil || cnt != 7 {
		t.Fatalf("Count = (%d, %v), want (7, nil)", cnt, err)
	}

	if err := store.MarkReplayed(context.Background(), "billing", "acme", "dlq-1", parkedAt.Add(time.Minute)); err != nil {
		t.Fatalf("MarkReplayed: %v", err)
	}
	if !strings.Contains(db.execs[len(db.execs)-1].sql, "UPDATE fabriq_reactor_dlq") {
		t.Fatalf("unexpected MarkReplayed SQL: %s", db.execs[len(db.execs)-1].sql)
	}

	// Missing row maps to ErrNotFound.
	db.rowFn = func(string, []any) fakeReactorRow {
		return fakeReactorRow{err: errors.New("sql: no rows in result set")}
	}
	if _, err := store.Get(context.Background(), "billing", "acme", "missing"); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("missing Get err = %v, want ErrNotFound", err)
	}
}
