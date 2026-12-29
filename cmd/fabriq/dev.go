package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/xraph/forge"
	"github.com/xraph/forge/cli"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/forgeext"
	"github.com/xraph/fabriq/forgeext/adminapi"
	"github.com/xraph/fabriq/migrations"
)

// devSettings configures `fabriq dev`, the local single-DSN worker + admin server.
type devSettings struct {
	DSN               string
	HTTPAddr          string
	DomainPack        string
	ReconcileInterval time.Duration
	AutoMigrate       bool
}

// Test seams for unit tests (never dial Postgres or block on signals).
var (
	runDevMigrations = func(ctx context.Context, dsn string) error {
		orch, closeFn, err := migrations.OpenOrchestrator(ctx, dsn)
		if err != nil {
			return err
		}
		defer func() { _ = closeFn() }()
		_, err = orch.Migrate(ctx)
		return err
	}
	devRunApp = func(app forge.App) error { return app.Run() }
)

func devCommand() cli.Command {
	cmd := cli.NewCommand("dev", "Run a local single-DSN worker and admin API using Postgres-native planes", func(ctx cli.CommandContext) error {
		dsn := dsnFromEnvOrFlag(ctx)
		addr := ctx.String("addr")
		if addr == "" {
			addr = os.Getenv("FABRIQ_HTTP_ADDR")
		}
		if addr == "" {
			addr = ":8081"
		}
		pack := ctx.String("domain-pack")
		if pack == "" {
			pack = os.Getenv("FABRIQ_DOMAIN_PACK")
		}
		if pack == "" {
			pack = "example"
		}
		reconcileStr := ctx.String("reconcile-interval")
		if reconcileStr == "" {
			reconcileStr = "30s"
		}
		reconcileInterval, err := time.ParseDuration(reconcileStr)
		if err != nil {
			return fmt.Errorf("--reconcile-interval: %q is not a duration (want something like 30s)", reconcileStr)
		}
		return executeDev(ctx.Context(), devSettings{
			DSN:               dsn,
			HTTPAddr:          addr,
			DomainPack:        pack,
			ReconcileInterval: reconcileInterval,
			AutoMigrate:       ctx.Bool("migrate"),
		})
	})
	cmd.AddFlag(cli.NewStringFlag("dsn", "", "Postgres DSN (overrides FABRIQ_POSTGRES_DSN)", ""))
	cmd.AddFlag(cli.NewStringFlag("addr", "", "HTTP listen address (default :8081)", ":8081"))
	cmd.AddFlag(cli.NewStringFlag("domain-pack", "", "Domain pack to register (example or none)", "example"))
	cmd.AddFlag(cli.NewStringFlag("reconcile-interval", "", "Projection reconcile interval (0 disables)", "30s"))
	cmd.AddFlag(cli.NewBoolFlag("migrate", "", "Apply pending fabriq migrations before starting", true))
	return cmd
}

func executeDev(ctx context.Context, s devSettings) error {
	if s.DSN == "" {
		return errMissingDSN
	}
	if s.AutoMigrate {
		if err := runDevMigrations(ctx, s.DSN); err != nil {
			return fmt.Errorf("fabriq dev: migrate: %w", err)
		}
	}
	app, err := buildDevApp(s)
	if err != nil {
		return err
	}
	return devRunApp(app)
}

func buildDevApp(s devSettings) (forge.App, error) {
	if s.HTTPAddr == "" {
		s.HTTPAddr = ":8081"
	}
	if s.DomainPack == "" {
		s.DomainPack = "example"
	}
	reg := registry.New()
	if err := registerDomainPack(reg, s.DomainPack); err != nil {
		return nil, err
	}
	cfg := fabriq.Config{
		Postgres: fabriq.PostgresConfig{
			DSN:            s.DSN,
			NativeFallback: true,
		},
		Projections: fabriq.ProjectionsConfig{
			Graph:  true,
			Search: true,
		},
		Dynamic: fabriq.DynamicConfig{
			Persist:      true,
			SyncInterval: 15 * time.Second,
		},
	}

	app := forge.NewApp(forge.AppConfig{
		Name:        "fabriq-dev",
		Version:     version,
		HTTPAddress: s.HTTPAddr,
	})
	emb, sum, aiErr := aiModelsFromEnv(os.Getenv)
	if aiErr != nil {
		return nil, aiErr
	}
	fabOpts := []forgeext.Option{
		forgeext.WithConfig(cfg),
		forgeext.WithWorker(true),
		forgeext.WithReconcileInterval(s.ReconcileInterval),
		forgeext.WithRequireRLS(false),
	}
	if emb != nil {
		fabOpts = append(fabOpts, forgeext.WithEmbedder(emb))
	}
	if sum != nil {
		fabOpts = append(fabOpts, forgeext.WithSummarizer(sum))
	}
	fabricExt := forgeext.New(reg, fabOpts...)
	if err := app.RegisterExtension(fabricExt); err != nil {
		return nil, err
	}
	adminOpts := []adminapi.Option{adminapi.WithTenantsAdmin()}
	if emb != nil {
		adminOpts = append(adminOpts, adminapi.WithEmbedder(emb))
	}
	adminExt := adminapi.NewAdminAPI(fabricExt, adminOpts...)
	if err := app.RegisterExtension(adminExt); err != nil {
		return nil, err
	}
	if err := forgeext.MountProbes(app.Router(), fabricExt.Ready, adminExt.Ready); err != nil {
		return nil, err
	}
	return app, nil
}
