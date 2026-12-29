package main

import (
	"context"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/xraph/forge"
	"github.com/xraph/forge/cli"

	"github.com/xraph/fabriq/forgeext"
)

func TestDevCommand_Registered(t *testing.T) {
	clearServeEnv(t)
	origArgs := os.Args
	os.Args = []string{"fabriq", "dev"}
	t.Cleanup(func() { os.Args = origArgs })

	r := cli.NewAppRunner(setup)
	for _, opt := range runAppOptions() {
		opt(r)
	}
	err := r.Execute()
	if err == nil || !strings.Contains(err.Error(), string(errMissingDSN)) {
		t.Fatalf("fabriq dev without DSN err = %v, want %q", err, errMissingDSN)
	}
}

func TestBuildDevApp_ConfiguresNativeFallbackAndAdmin(t *testing.T) {
	s := devSettings{
		DSN:               "postgres://u:p@localhost:5432/fabriq?sslmode=disable",
		HTTPAddr:          "127.0.0.1:0",
		DomainPack:        "example",
		ReconcileInterval: 30 * time.Second,
		AutoMigrate:       true,
	}
	app, err := buildDevApp(s)
	if err != nil {
		t.Fatalf("buildDevApp: %v", err)
	}
	if got := extensionNames(app); !slices.Equal(got, []string{"fabriq", "fabriq-admin-api"}) {
		t.Fatalf("extensions = %v, want [fabriq fabriq-admin-api]", got)
	}
	cfg := fabricExtension(t, app).Config()
	if !cfg.Postgres.NativeFallback {
		t.Fatal("Postgres.NativeFallback must be true in dev mode")
	}
	if !cfg.Projections.Graph || !cfg.Projections.Search {
		t.Fatalf("expected graph and search projections enabled, got %+v", cfg.Projections)
	}
	if !cfg.Dynamic.Persist {
		t.Fatal("expected Dynamic.Persist=true in dev mode")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("dev config failed Validate: %v", err)
	}
	if code := statusOf(t, app, "/_/livez"); code != http.StatusOK {
		t.Errorf("GET /_/livez = %d, want 200", code)
	}
	if code := statusOf(t, app, "/_/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("GET /_/readyz before Start = %d, want 503", code)
	}
}

func TestExecuteDev_MissingDSN(t *testing.T) {
	err := executeDev(context.Background(), devSettings{
		HTTPAddr:          ":8081",
		DomainPack:        "example",
		ReconcileInterval: 30 * time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), string(errMissingDSN)) {
		t.Fatalf("executeDev err = %v, want %q", err, errMissingDSN)
	}
}

func TestExecuteDev_MigrateToggleAndRun(t *testing.T) {
	origMigrate := runDevMigrations
	origRun := devRunApp
	t.Cleanup(func() {
		runDevMigrations = origMigrate
		devRunApp = origRun
	})

	var migratedDSN string
	var ranApp forge.App
	runDevMigrations = func(_ context.Context, dsn string) error {
		migratedDSN = dsn
		return nil
	}
	devRunApp = func(app forge.App) error {
		ranApp = app
		return nil
	}

	dsn := "postgres://u:p@localhost:5432/fabriq?sslmode=disable"
	if err := executeDev(context.Background(), devSettings{
		DSN:               dsn,
		HTTPAddr:          "127.0.0.1:0",
		DomainPack:        "none",
		ReconcileInterval: 10 * time.Second,
		AutoMigrate:       true,
	}); err != nil {
		t.Fatalf("executeDev with migrate=true: %v", err)
	}
	if migratedDSN != dsn {
		t.Fatalf("migratedDSN = %q, want %q", migratedDSN, dsn)
	}
	if ranApp == nil {
		t.Fatal("devRunApp was not called")
	}

	migratedDSN = ""
	ranApp = nil
	if err := executeDev(context.Background(), devSettings{
		DSN:               dsn,
		HTTPAddr:          "127.0.0.1:0",
		DomainPack:        "none",
		ReconcileInterval: 10 * time.Second,
		AutoMigrate:       false,
	}); err != nil {
		t.Fatalf("executeDev with migrate=false: %v", err)
	}
	if migratedDSN != "" {
		t.Fatalf("expected migrations skipped when AutoMigrate=false, got DSN %q", migratedDSN)
	}
	if ranApp == nil {
		t.Fatal("devRunApp was not called")
	}
}

func TestLoadConfig_PostgresNativeFallbackEnv(t *testing.T) {
	t.Setenv("FABRIQ_POSTGRES_NATIVE_FALLBACK", "true")
	app := forge.NewApp(appConfigForTest(t.TempDir()))
	cfg := forgeext.LoadConfig(app.Config(), "")
	if !cfg.Postgres.NativeFallback {
		t.Fatalf("expected FABRIQ_POSTGRES_NATIVE_FALLBACK=true to bind Postgres.NativeFallback, got %+v", cfg.Postgres)
	}
}
