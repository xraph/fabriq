package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/xraph/grove/driver"
	"github.com/xraph/grove/migrate"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/history"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/migrations"
)

type fakeHistoryExec struct {
	calls []fakeSQLCall
	rows  []history.VersionRecord
	brs   []history.Branch
	err   error
}

type fakeSQLCall struct {
	sql  string
	args []any
}

func (f *fakeHistoryExec) exec(_ context.Context, sql string, args ...any) error {
	f.calls = append(f.calls, fakeSQLCall{sql: sql, args: args})
	return f.err
}

func (f *fakeHistoryExec) queryVersions(_ context.Context, sql string, args ...any) ([]history.VersionRecord, error) {
	f.calls = append(f.calls, fakeSQLCall{sql: sql, args: args})
	if f.err != nil {
		return nil, f.err
	}
	return f.rows, nil
}

func (f *fakeHistoryExec) queryBranches(_ context.Context, sql string, args ...any) ([]history.Branch, error) {
	f.calls = append(f.calls, fakeSQLCall{sql: sql, args: args})
	if f.err != nil {
		return nil, f.err
	}
	return f.brs, nil
}

type stubCmdTx struct {
	sql  string
	args []any
	err  error
}

func (s *stubCmdTx) CurrentVersion(context.Context, *registry.Entity, string) (int64, error) {
	return 0, nil
}
func (s *stubCmdTx) ApplyChange(context.Context, *registry.Entity, command.Op, string, int64, map[string]any) error {
	return nil
}
func (s *stubCmdTx) AppendOutbox(context.Context, event.Envelope) error { return nil }
func (s *stubCmdTx) Exec(_ context.Context, sql string, args ...any) error {
	s.sql = sql
	s.args = args
	return s.err
}

func TestHistoryStoreInterfacesAndMigration0039(t *testing.T) {
	var _ history.HistoryStore = (*HistoryStore)(nil)
	var _ history.TxHistoryRecorder = (*HistoryStore)(nil)
	var _ history.EntityHistoryLister = (*HistoryStore)(nil)
	var _ history.BranchStore = (*HistoryStore)(nil)

	found := false
	for _, m := range migrations.Group().Migrations() {
		if m.Version == "202612290039" && m.Name == "history_and_branches" {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("migration 202612290039 (history_and_branches) is not registered in migrations.Group()")
	}
}

func TestPostgresHistoryStoreOperations(t *testing.T) {
	ctx := tenant.MustWithTenant(context.Background(), "acme")
	t1 := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)

	exec := &fakeHistoryExec{}
	store := newHistoryStoreWithExec(exec)

	// Record normalizes empty payload to "{}" and requires tenant.
	if err := store.Record(context.Background(), history.VersionRecord{Entity: "asset", AggID: "a1", Version: 1}); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("expected ErrNoTenant, got %v", err)
	}
	if err := store.Record(ctx, history.VersionRecord{
		TenantID: "other", Entity: "asset", AggID: "a1", Version: 1, Op: "created", RecordedAt: t1,
	}); err == nil {
		t.Fatal("expected error for mismatched tenant_id")
	}
	if err := store.Record(ctx, history.VersionRecord{
		Entity: "asset", AggID: "a1", Version: 1, Op: "created", RecordedAt: t1,
	}); err != nil {
		t.Fatalf("Record: %v", err)
	}
	if len(exec.calls) != 1 || !strings.Contains(exec.calls[0].sql, "fabriq_aggregate_history") {
		t.Fatalf("unexpected Record SQL: %+v", exec.calls)
	}
	if string(exec.calls[0].args[6].([]byte)) != "{}" {
		t.Fatalf("empty payload = %q, want {}", exec.calls[0].args[6])
	}

	// RecordTx executes on the supplied command.Tx.
	tx := &stubCmdTx{}
	if err := store.RecordTx(ctx, tx, history.VersionRecord{
		Entity: "asset", AggID: "a1", Version: 2, Op: "updated",
		Payload: json.RawMessage(`{"name":"p"}`), RecordedAt: t1.Add(time.Minute),
	}); err != nil {
		t.Fatalf("RecordTx: %v", err)
	}
	if !strings.Contains(tx.sql, "INSERT INTO fabriq_aggregate_history") || tx.args[0] != "acme" || tx.args[3] != int64(2) {
		t.Fatalf("unexpected RecordTx call: sql=%q args=%+v", tx.sql, tx.args)
	}

	// GetAsOfVersion returns ErrNotFound when empty.
	if _, err := store.GetAsOfVersion(ctx, "asset", "a1", 1); !errors.Is(err, fabriqerr.ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}

	// GetAsOfTime returns matching row when present.
	wantRec := history.VersionRecord{
		TenantID: "acme", Entity: "asset", AggID: "a1", Version: 2,
		Op: "updated", Payload: json.RawMessage(`{"name":"p"}`), RecordedAt: t1,
	}
	exec.rows = []history.VersionRecord{wantRec}
	got, err := store.GetAsOfTime(ctx, "asset", "a1", t1)
	if err != nil || got.Version != 2 {
		t.Fatalf("GetAsOfTime = (%+v, %v), want v2", got, err)
	}

	// ListVersions & ListAsOfTime SQL predicates.
	if _, err := store.ListVersions(ctx, "asset", "a1"); err != nil {
		t.Fatalf("ListVersions: %v", err)
	}
	if _, err := store.ListAsOfTime(ctx, "asset", t1); err != nil {
		t.Fatalf("ListAsOfTime: %v", err)
	}

	// BranchStore operations.
	br := history.Branch{BranchTenantID: "b1", ParentTenantID: "acme", ForkedAt: t1, CreatedAt: t1}
	if err := store.SaveBranch(ctx, br); err != nil {
		t.Fatalf("SaveBranch: %v", err)
	}
	if err := store.SaveBranch(ctx, history.Branch{BranchTenantID: "b1", ParentTenantID: "other"}); err == nil {
		t.Fatal("expected error for mismatched parent tenant")
	}
	if _, ok, err := store.GetBranch(ctx, "b1"); err != nil || ok {
		t.Fatalf("GetBranch empty = (%v, %v), want (false, nil)", ok, err)
	}
	exec.brs = []history.Branch{br}
	gotBr, ok, err := store.GetBranch(ctx, "b1")
	if err != nil || !ok || gotBr.ParentTenantID != "acme" {
		t.Fatalf("GetBranch = (%+v, %v, %v), want found acme", gotBr, ok, err)
	}
	listBr, err := store.ListBranches(ctx, "acme")
	if err != nil || len(listBr) != 1 {
		t.Fatalf("ListBranches = (%+v, %v), want 1", listBr, err)
	}

	// RecordTx rejects nil tx.
	if err := store.RecordTx(ctx, nil, history.VersionRecord{Entity: "asset", AggID: "a1", Version: 3}); err == nil {
		t.Fatal("expected error for nil command.Tx")
	}
}

type fakeMigrateExec struct {
	stmts []string
}

func (f *fakeMigrateExec) Exec(_ context.Context, query string, _ ...any) (driver.Result, error) {
	f.stmts = append(f.stmts, query)
	return nil, nil
}

func (f *fakeMigrateExec) Query(context.Context, string, ...any) (driver.Rows, error) {
	return nil, nil
}

func (f *fakeMigrateExec) EnsureMigrationTable(context.Context) error { return nil }
func (f *fakeMigrateExec) EnsureLockTable(context.Context) error      { return nil }
func (f *fakeMigrateExec) AcquireLock(context.Context, string) error  { return nil }
func (f *fakeMigrateExec) ReleaseLock(context.Context) error          { return nil }
func (f *fakeMigrateExec) ListApplied(context.Context) ([]*migrate.AppliedMigration, error) {
	return nil, nil
}
func (f *fakeMigrateExec) RecordApplied(context.Context, *migrate.Migration) error { return nil }
func (f *fakeMigrateExec) RemoveApplied(context.Context, *migrate.Migration) error { return nil }

func TestMigration0039UpDownAndHistoryRowToRecord(t *testing.T) {
	if got := migrations.HeadVersion(); got < "202612290039" {
		t.Fatalf("migrations.HeadVersion() = %q, want >= 202612290039", got)
	}

	var mig *migrate.Migration
	for _, m := range migrations.Group().Migrations() {
		if m.Version == "202612290039" {
			mig = m
			break
		}
	}
	if mig == nil {
		t.Fatal("migration 202612290039 not found")
	}

	if err := mig.Down(context.Background(), nil); err == nil {
		t.Fatal("migration 0039 Down must fail with nil executor")
	}

	upExec := &fakeMigrateExec{}
	if err := mig.Up(context.Background(), upExec); err != nil {
		t.Fatalf("migration 0039 Up: %v", err)
	}
	joinedUp := strings.Join(upExec.stmts, "\n")
	for _, want := range []string{
		"fabriq_aggregate_history",
		"fabriq_tenant_branches",
		"FORCE ROW LEVEL SECURITY",
		"tenant_isolation",
		"tenant_branch_isolation",
	} {
		if !strings.Contains(joinedUp, want) {
			t.Fatalf("migration 0039 Up missing %q:\n%s", want, joinedUp)
		}
	}

	downExec := &fakeMigrateExec{}
	if err := mig.Down(context.Background(), downExec); err != nil {
		t.Fatalf("migration 0039 Down: %v", err)
	}
	joinedDown := strings.Join(downExec.stmts, "\n")
	if !strings.Contains(joinedDown, "DROP TABLE IF EXISTS fabriq_tenant_branches") ||
		!strings.Contains(joinedDown, "DROP TABLE IF EXISTS fabriq_aggregate_history") {
		t.Fatalf("migration 0039 Down missing drop statements:\n%s", joinedDown)
	}

	// historyRow.toRecord handles empty and populated payloads.
	empty := (historyRow{TenantID: "acme", Entity: "asset", AggID: "a1", Version: 1}).toRecord()
	if string(empty.Payload) != "{}" {
		t.Fatalf("empty toRecord payload = %q, want {}", empty.Payload)
	}
	raw := []byte(`{"name":"pump"}`)
	pop := (historyRow{TenantID: "acme", Entity: "asset", AggID: "a1", Version: 2, Payload: raw}).toRecord()
	raw[2] = 'X' // mutate caller slice; toRecord must have copied it.
	if string(pop.Payload) != `{"name":"pump"}` {
		t.Fatalf("populated toRecord payload aliased input: %q", pop.Payload)
	}
}
