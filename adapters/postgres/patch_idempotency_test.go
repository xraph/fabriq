package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

type pgPatchSite struct {
	grove.BaseModel `grove:"table:pg_patch_sites"`

	ID       string `grove:"id,pk"`
	TenantID string `grove:"tenant_id,notnull"`
	Version  int64  `grove:"version,notnull"`
	Name     string `grove:"name,notnull"`
}

func TestStoreTx_ImplementsRowReaderAndIdempotencyTx(_ *testing.T) {
	var _ command.RowReaderTx = (*storeTx)(nil)
	var _ command.IdempotencyTx = (*storeTx)(nil)
}

func TestPatchIdempotency_SQLBuilders(t *testing.T) {
	r := registry.New()
	r.MustRegister(registry.EntitySpec{Name: "site", Kind: registry.KindAggregate, Model: (*pgPatchSite)(nil)})
	ent, ok := r.Get("site")
	if !ok {
		t.Fatal("missing site entity")
	}

	sql, err := buildCurrentRowSQL(ent)
	if err != nil {
		t.Fatalf("buildCurrentRowSQL static: %v", err)
	}
	if !strings.Contains(sql, `"pg_patch_sites"`) || !strings.Contains(sql, "FOR UPDATE") {
		t.Fatalf("unexpected static SQL: %s", sql)
	}

	dr := registry.New()
	dr.MustRegister(registry.EntitySpec{
		Name: "order", Kind: registry.KindAggregate,
		Schema: &registry.DynamicSchema{
			Table:   "ds_orders",
			Columns: []registry.DynamicColumn{{Name: "sku", Type: registry.ColText, NotNull: true}},
		},
	})
	dent, _ := dr.Get("order")
	dsql, err := buildCurrentRowSQL(dent)
	if err != nil {
		t.Fatalf("buildCurrentRowSQL dynamic: %v", err)
	}
	if !strings.Contains(dsql, "to_jsonb") || !strings.Contains(dsql, "FOR UPDATE") {
		t.Fatalf("unexpected dynamic SQL: %s", dsql)
	}
}

func TestPatchIdempotency_LookupAndRecordRequireTenant(t *testing.T) {
	tx := &storeTx{}
	if _, _, err := tx.LookupIdempotency(context.Background(), "k1"); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("LookupIdempotency want ErrNoTenant, got %v", err)
	}
	if err := tx.RecordIdempotency(context.Background(), command.IdempotencyRecord{Key: "k1"}); !errors.Is(err, tenant.ErrNoTenant) {
		t.Fatalf("RecordIdempotency want ErrNoTenant, got %v", err)
	}
}

func TestPatchIdempotency_FakeRunnerRoundTrip(t *testing.T) {
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	var calls []string
	var lastSQL string
	var lastArgs []any
	runner := fakeRawRunner{
		scanFn: func(_ context.Context, sql string, args []any, dest any) error {
			calls = append(calls, "scan:"+sql)
			lastSQL = sql
			lastArgs = args
			rows, ok := dest.(*[]idempotencyRow)
			if !ok {
				return nil
			}
			*rows = []idempotencyRow{{
				Key:         "k1",
				PayloadHash: "hash-abc",
				AggID:       "agg-1",
				Version:     2,
				EventID:     "evt-1",
				Bookmark:    "bm-1",
			}}
			return nil
		},
		execFn: func(_ context.Context, sql string, args []any) error {
			calls = append(calls, "exec:"+sql)
			lastSQL = sql
			lastArgs = args
			return nil
		},
	}

	rec, found, err := lookupIdempotency(ctx, runner, "k1")
	if err != nil || !found {
		t.Fatalf("lookupIdempotency = (%+v, %v, %v)", rec, found, err)
	}
	if len(calls) != 2 || !strings.Contains(calls[0], "pg_advisory_xact_lock(hashtextextended($1, 0))") || !strings.Contains(calls[1], "fabriq_command_idempotency") {
		t.Fatalf("expected advisory lock before lookup SELECT, got calls=%v", calls)
	}
	if rec.PayloadHash != "hash-abc" || rec.Result.AggID != "agg-1" || rec.Result.Version != 2 || rec.Result.Bookmark != "bm-1" {
		t.Fatalf("unexpected record: %+v", rec)
	}
	if !strings.Contains(lastSQL, "fabriq_command_idempotency") || len(lastArgs) != 2 || lastArgs[0] != "acme" || lastArgs[1] != "k1" {
		t.Fatalf("unexpected lookup SQL/args: %s %v", lastSQL, lastArgs)
	}

	if err := recordIdempotency(ctx, runner, rec); err != nil {
		t.Fatalf("recordIdempotency: %v", err)
	}
	if !strings.Contains(lastSQL, "INSERT INTO fabriq_command_idempotency") || len(lastArgs) != 7 {
		t.Fatalf("unexpected insert SQL/args: %s %v", lastSQL, lastArgs)
	}
}

func TestCurrentRow_StaticAndDynamicDecoding(t *testing.T) {
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}

	r := registry.New()
	r.MustRegister(registry.EntitySpec{Name: "site", Kind: registry.KindAggregate, Model: (*pgPatchSite)(nil)})
	ent, _ := r.Get("site")

	staticRunner := fakeRawRunner{
		scanFn: func(_ context.Context, _ string, _ []any, dest any) error {
			rows := dest.(*[]pgPatchSite)
			*rows = []pgPatchSite{{ID: "s1", TenantID: "acme", Version: 3, Name: "Alpha"}}
			return nil
		},
	}
	got, err := currentRow(ctx, staticRunner, ent, "s1")
	if err != nil || got["name"] != "Alpha" || got["version"] != int64(3) {
		t.Fatalf("static currentRow = (%+v, %v)", got, err)
	}

	absentRunner := fakeRawRunner{
		scanFn: func(_ context.Context, _ string, _ []any, _ any) error { return nil },
	}
	absent, err := currentRow(ctx, absentRunner, ent, "missing")
	if err != nil || absent != nil {
		t.Fatalf("absent currentRow = (%+v, %v), want (nil, nil)", absent, err)
	}

	dr := registry.New()
	dr.MustRegister(registry.EntitySpec{
		Name: "order", Kind: registry.KindAggregate,
		Schema: &registry.DynamicSchema{
			Table: "ds_orders",
			Columns: []registry.DynamicColumn{
				{Name: "sku", Type: registry.ColText, NotNull: true},
				{Name: "qty", Type: registry.ColInt, NotNull: true},
			},
		},
	})
	dent, _ := dr.Get("order")
	dynRunner := fakeRawRunner{
		scanFn: func(_ context.Context, _ string, _ []any, dest any) error {
			rows := dest.(*[]jsonRow)
			*rows = []jsonRow{{Row: `{"id":"o1","tenant_id":"acme","version":2,"sku":"SKU-9","qty":7}`}}
			return nil
		},
	}
	dgot, err := currentRow(ctx, dynRunner, dent, "o1")
	if err != nil || dgot["sku"] != "SKU-9" || dgot["qty"] != int64(7) {
		t.Fatalf("dynamic currentRow = (%+v, %v)", dgot, err)
	}
}

type fakeRawRunner struct {
	scanFn func(ctx context.Context, sql string, args []any, dest any) error
	execFn func(ctx context.Context, sql string, args []any) error
}

func (f fakeRawRunner) scan(ctx context.Context, sql string, args []any, dest any) error {
	return f.scanFn(ctx, sql, args, dest)
}

func (f fakeRawRunner) exec(ctx context.Context, sql string, args []any) error {
	return f.execFn(ctx, sql, args)
}
