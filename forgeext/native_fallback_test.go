package forgeext

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/core/registry"
)

func TestStart_NativeFallbackDoesNotRequireRedis(t *testing.T) {
	reg := registry.New()
	ext := New(reg,
		WithConfig(fabriq.Config{
			Postgres: fabriq.PostgresConfig{
				DSN:            "postgres://invalid:invalid@127.0.0.1:1/nonexistent?sslmode=disable&connect_timeout=1",
				NativeFallback: true,
			},
			Projections: fabriq.ProjectionsConfig{Graph: true, Search: true},
		}),
		WithWorker(true),
	)
	err := ext.Start(context.Background())
	if err != nil && strings.Contains(err.Error(), "Redis address is required") {
		t.Fatalf("NativeFallback must not require Redis, got: %v", err)
	}
}
