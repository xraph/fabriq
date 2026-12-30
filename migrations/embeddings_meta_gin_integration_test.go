//go:build integration

package migrations_test

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/xraph/grove/drivers/pgdriver"
	"github.com/xraph/grove/migrate"

	"github.com/xraph/fabriq/fabriqtest"
	"github.com/xraph/fabriq/migrations"
)

// openPlainPG opens a stock Postgres: no pgvector, PostGIS or TimescaleDB.
func openPlainPG(t *testing.T) *pgdriver.PgDB {
	t.Helper()
	ctx := context.Background()
	pg, err := tcpostgres.Run(ctx, fabriqtest.PostgresPlainImage,
		tcpostgres.WithDatabase("fabriq"),
		tcpostgres.WithUsername("fabriq"),
		tcpostgres.WithPassword("fabriq"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(2*time.Minute),
		),
	)
	testcontainers.CleanupContainer(t, pg)
	if err != nil {
		t.Fatalf("start plain postgres: %v", err)
	}
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("connection string: %v", err)
	}
	db := pgdriver.New()
	if err := db.Open(ctx, dsn); err != nil {
		t.Fatalf("open pg: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func relationExists(t *testing.T, db *pgdriver.PgDB, name string) bool {
	t.Helper()
	var exists bool
	if err := db.QueryRow(context.Background(), `SELECT to_regclass($1::text) IS NOT NULL`, name).Scan(&exists); err != nil {
		t.Fatalf("look up %s: %v", name, err)
	}
	return exists
}

// TestMigrate_WithoutPGVector is the regression test for migration 0025
// indexing fabriq_embeddings unconditionally: 0006 skips that table when
// pgvector is missing, so the chain used to stop at 0025.
func TestMigrate_WithoutPGVector(t *testing.T) {
	db := openPlainPG(t)
	ctx := context.Background()

	orch, err := migrations.NewOrchestrator(db)
	if err != nil {
		t.Fatal(err)
	}
	res, err := orch.Migrate(ctx)
	if err != nil {
		t.Fatalf("migrate without pgvector: %v", err)
	}
	if want := len(migrations.Group().Migrations()); len(res.Applied) != want {
		t.Fatalf("applied %d migrations, want %d", len(res.Applied), want)
	}
	if relationExists(t, db, "fabriq_embeddings") {
		t.Fatal("fabriq_embeddings exists on a database without pgvector")
	}
}

// TestEmbeddingsMetaGIN_FollowsTable checks the guard on a database that does
// have pgvector: the index is still built when the table is there, and 0025 is
// a no-op when it isn't, which is the state left behind when pgvector is
// installed after 0006 was already recorded as applied.
func TestEmbeddingsMetaGIN_FollowsTable(t *testing.T) {
	db := openPG(t)
	ctx := context.Background()

	orch, err := migrations.NewOrchestrator(db)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = orch.Migrate(ctx); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if !relationExists(t, db, "fabriq_embeddings_meta_gin") {
		t.Fatal("fabriq_embeddings_meta_gin was not created although pgvector is available")
	}

	if _, err = db.Exec(ctx, `DROP TABLE fabriq_embeddings`); err != nil {
		t.Fatal(err)
	}
	exec, err := migrate.NewExecutorFor(db)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range migrations.Group().Migrations() {
		if m.Name != "embeddings_meta_gin" {
			continue
		}
		if err := m.Up(ctx, exec); err != nil {
			t.Fatalf("0025 with pgvector but no table: %v", err)
		}
		return
	}
	t.Fatal("embeddings_meta_gin migration not registered")
}
