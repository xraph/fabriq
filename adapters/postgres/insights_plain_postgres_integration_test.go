//go:build integration

package postgres_test

// Insights on a stock Postgres. Many managed hosts ship no TimescaleDB, so
// time bucketing and additive rollups must not need it, and the sketch
// measures that do need timescaledb_toolkit must say so.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/xraph/fabriq/adapters/postgres"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/fabriqtest"
)

func TestPlainPostgres_InsightsConformance(t *testing.T) {
	runInsightsConformance(t, fabriqtest.StartPlainPostgres)
}

// TestPlainPostgres_Rollup maintains a rollup and reads it back stitched with
// the open bucket, at the rollup grain and at coarser ones, and compares each
// with the live path. The durations are chosen so that a wrong width passed to
// bucketExpr changes the result: 5h does not divide a day, and neither the seal
// grace nor the reroll window lands on the 1h grid.
func TestPlainPostgres_Rollup(t *testing.T) {
	runPlainRollup(t, fabriqtest.StartPlainPostgres(t), time.Date(2025, 1, 7, 0, 0, 0, 0, time.UTC))
}

// TestPlainPostgres_RollupBeforeOrigin rolls up events from before the bucket
// anchor on a Postgres whose date_bin misplaces instants that precede its origin.
func TestPlainPostgres_RollupBeforeOrigin(t *testing.T) {
	runPlainRollup(t, fabriqtest.StartOldMinorPostgres(t), time.Date(1999, 6, 1, 10, 0, 0, 0, time.UTC))
}

func runPlainRollup(t *testing.T, superDSN string, base time.Time) {
	t.Helper()
	reg := newRollupQueryRegistry(t, 11*time.Minute, 130*time.Minute)
	a, owner := newInsightsHarnessOn(t, reg, superDSN)
	assertNoTimescale(t, owner)
	ctx, err := tenant.WithTenant(context.Background(), "acme")
	if err != nil {
		t.Fatal(err)
	}
	m, ok := reg.Metric("revenue_rollup")
	if !ok {
		t.Fatal("revenue_rollup metric not found in registry")
	}
	if err := owner.EnsureRollupTable(context.Background(), m); err != nil {
		t.Fatalf("EnsureRollupTable: %v", err)
	}

	for i := 0; i < 4; i++ { // buckets 0-2 get sealed, bucket 3 stays open
		start := base.Add(time.Duration(i) * time.Hour)
		trackRevenue(t, a, ctx, start, "ok", 10+float64(i)) // exactly on a boundary
		trackRevenue(t, a, ctx, start.Add(5*time.Minute), "err", 3+float64(i))
	}
	if err := a.MaintainRollup(ctx, m, base.Add(3*time.Hour+15*time.Minute)); err != nil {
		t.Fatalf("MaintainRollup: %v", err)
	}
	var sealed int
	if err := owner.Driver().QueryRow(context.Background(),
		`SELECT count(*) FROM fabriq_insights_rollup_revenue_rollup`).Scan(&sealed); err != nil {
		t.Fatal(err)
	}
	if sealed != 6 { // 3 sealed buckets, 2 statuses
		t.Fatalf("sealed %d rollup rows, want 6", sealed)
	}

	anchor := time.Date(2000, 1, 3, 0, 0, 0, 0, time.UTC) // spelled out, so this doesn't move with bucketAnchor
	ia := postgres.NewInsightsAdapter(a)
	for _, bucket := range []time.Duration{time.Hour, 2 * time.Hour, 5 * time.Hour} {
		q := query.AnalyticsQuery{TimeBucket: bucket, From: base, To: base.Add(4 * time.Hour)}
		q.Source = "revenue_live"
		live := queryRows(t, ia, ctx, q)
		if len(live) == 0 {
			t.Fatal("no live rows, nothing was compared")
		}
		for _, row := range live {
			at, ok := row["bucket"].(time.Time)
			if !ok || at.Sub(anchor)%bucket != 0 || !at.After(base.Add(-bucket)) {
				t.Fatalf("%s bucket at %v, want one on the grid through %s that can hold events from %s on",
					bucket, row["bucket"], anchor, base)
			}
		}
		q.Source = "revenue_rollup"
		assertRowsExactlyEqual(t, queryRows(t, ia, ctx, q), live)
	}
}

func TestPlainPostgres_SketchRollupFailsLoudly(t *testing.T) {
	_, owner := newInsightsHarnessOn(t, registry.New(), fabriqtest.StartPlainPostgres(t))
	err := owner.EnsureRollupTable(context.Background(), sketchRollupMetric())
	if err == nil || !strings.Contains(err.Error(), "timescaledb_toolkit") {
		t.Fatalf("EnsureRollupTable = %v, want an error naming timescaledb_toolkit", err)
	}
}

func assertNoTimescale(t *testing.T, a *postgres.Adapter) {
	t.Helper()
	var n int
	if err := a.Driver().QueryRow(context.Background(),
		`SELECT count(*) FROM pg_available_extensions WHERE name LIKE 'timescaledb%'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatal("this image ships TimescaleDB, so the test proves nothing")
	}
}
