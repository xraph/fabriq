//go:build integration

package postgres

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/fabriqtest"
)

// TestBucketExpr_MatchesTimeBucket guards rollup rows written while fabriq
// still bucketed with TimescaleDB's time_bucket: bucketExpr has to put every
// instant in the same bucket, or stored rollups stop lining up with live data.
func TestBucketExpr_MatchesTimeBucket(t *testing.T) {
	ctx := context.Background()
	a, err := Open(ctx, fabriqtest.StartPostgres(t), registry.New())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	if _, err := a.Driver().Exec(ctx, `CREATE EXTENSION IF NOT EXISTS timescaledb`); err != nil {
		t.Fatal(err)
	}

	for _, width := range bucketTestWidths {
		assertBuckets(t, a, width, "time_bucket($1::interval, at)")
	}
}

// TestBucketExpr_OldMinor checks the same instants on a Postgres that still has
// the date_bin bug bucketOriginUnix works around. There is no time_bucket there,
// so the expected bucket comes from plain arithmetic on the epoch.
func TestBucketExpr_OldMinor(t *testing.T) {
	a, err := Open(context.Background(), fabriqtest.StartOldMinorPostgres(t), registry.New())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })

	for _, width := range bucketTestWidths {
		w := int64(width / time.Second)
		assertBuckets(t, a, width, fmt.Sprintf(
			"to_timestamp(%d + floor((extract(epoch FROM at) - %d) / %d) * %d)",
			bucketAnchor.Unix(), bucketAnchor.Unix(), w, w))
	}
}

var bucketTestWidths = []time.Duration{
	time.Second, 7 * time.Second, time.Minute, 15 * time.Minute, time.Hour, 6 * time.Hour,
	24 * time.Hour, 25 * time.Hour, 7 * 24 * time.Hour, 30 * 24 * time.Hour,
}

// assertBuckets compares bucketExpr with the want expression over instants on
// and off bucket boundaries, on both sides of bucketAnchor, from year 1 on.
func assertBuckets(t *testing.T, a *Adapter, width time.Duration, want string) {
	t.Helper()
	var total, mismatched int
	if err := a.Driver().QueryRow(context.Background(), fmt.Sprintf(`
		WITH i(at) AS (
			SELECT TIMESTAMPTZ '1999-12-01 00:00:00+00' + n * interval '6 hours 7 minutes 0.123 seconds'
			FROM generate_series(0, 20000) n
			UNION ALL SELECT TIMESTAMPTZ '2000-01-03 00:00:00+00' + n * $1::interval
			FROM generate_series(-300, 300) n
			UNION ALL SELECT TIMESTAMPTZ '2000-01-03 00:00:00+00' + n * interval '1 microsecond'
			FROM generate_series(-2, 2) n
			UNION ALL SELECT TIMESTAMPTZ '0001-01-01 00:00:00+00' + n * interval '100 days'
			FROM generate_series(0, 7000) n
		)
		SELECT count(*), count(*) FILTER (WHERE %s IS DISTINCT FROM %s) FROM i`,
		want, bucketExpr("$1", "at", width)),
		fmt.Sprintf("%d seconds", int64(width/time.Second))).Scan(&total, &mismatched); err != nil {
		t.Fatalf("%s: %v", width, err)
	}
	if total == 0 || mismatched != 0 {
		t.Errorf("%s: %d of %d instants are in the wrong bucket", width, mismatched, total)
	}
}
