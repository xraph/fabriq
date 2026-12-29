package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xraph/forge/cli"

	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/schemadiff"
)

func runSchema(t *testing.T, args ...string) (int, string) {
	t.Helper()
	var out bytes.Buffer
	c := cli.New(cli.Config{
		Name:         "fabriq",
		Output:       &out,
		ErrorHandler: func(error) {},
	})
	if err := c.AddCommand(schemaCommand()); err != nil {
		t.Fatal(err)
	}
	err := c.Run(append([]string{"fabriq", "schema"}, args...))
	return cli.GetExitCode(err), out.String()
}

func stubSnapshot(t *testing.T, actual schemadiff.ActualSchema, err error) *[]string {
	t.Helper()
	var seenSchemas []string
	orig := snapshotSchemaFunc
	snapshotSchemaFunc = func(_ context.Context, _ string, schemaName string, _ *registry.Registry) (schemadiff.ActualSchema, error) {
		seenSchemas = append(seenSchemas, schemaName)
		return actual, err
	}
	t.Cleanup(func() { snapshotSchemaFunc = orig })
	return &seenSchemas
}

func TestSchemaDiff_InSyncAndDriftAndEmit(t *testing.T) {
	t.Setenv("FABRIQ_DOMAIN_PACK", "example")
	reg := registry.New()
	if err := registerDomainPack(reg, "example"); err != nil {
		t.Fatal(err)
	}
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}
	desired, err := schemadiff.FromRegistry(reg)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("in sync", func(t *testing.T) {
		actual := schemadiff.ActualSchema(desired)
		// Add an infra table which should be ignored by default.
		actual.Tables = append(actual.Tables, schemadiff.Table{Name: "fabriq_outbox"})
		seen := stubSnapshot(t, actual, nil)
		code, out := runSchema(t, "diff", "--dsn", "postgres://x", "--schema", "tenant_a")
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (out: %s)", code, out)
		}
		if len(*seen) != 1 || (*seen)[0] != "tenant_a" {
			t.Fatalf("schemas seen = %v, want [tenant_a]", *seen)
		}
		if !strings.Contains(out, "in sync") {
			t.Fatalf("expected in sync message, got:\n%s", out)
		}
	})

	t.Run("breaking drift exits 3 and emits migration", func(t *testing.T) {
		stubSnapshot(t, schemadiff.ActualSchema{
			Tables: []schemadiff.Table{
				{Name: "fabriq_outbox"},
				{Name: "grove_migrations"},
			},
		}, nil)
		migPath := filepath.Join(t.TempDir(), "0041_diff.go")
		code, out := runSchema(t, "diff", "--dsn", "postgres://x", "--fail-on", "safe", "--emit-migration", migPath, "--migration-version", "202612290041", "--migration-name", "init_diff")
		if code != exitSchemaDrift {
			t.Fatalf("exit code = %d, want %d (out: %s)", code, exitSchemaDrift, out)
		}
		if !strings.Contains(out, "wrote "+migPath) {
			t.Fatalf("expected wrote confirmation in output:\n%s", out)
		}
		data, err := os.ReadFile(migPath)
		if err != nil {
			t.Fatalf("read emitted migration: %v", err)
		}
		text := string(data)
		for _, want := range []string{
			"CREATE TABLE IF NOT EXISTS assets",
			"CREATE TABLE IF NOT EXISTS fabriq_fs_nodes",
			"CREATE TABLE IF NOT EXISTS fabriq_blob_objects",
		} {
			if !strings.Contains(text, want) {
				t.Fatalf("emitted migration missing %q:\n%s", want, text)
			}
		}
		for _, unwanted := range []string{
			"DROP TABLE IF EXISTS fabriq_outbox",
			"DROP TABLE IF EXISTS grove_migrations",
		} {
			if strings.Contains(text, unwanted) {
				t.Fatalf("emitted migration must ignore extra infra table (%s):\n%s", unwanted, text)
			}
		}
	})

	t.Run("json output and fail-on none", func(t *testing.T) {
		stubSnapshot(t, schemadiff.ActualSchema{}, nil)
		code, out := runSchema(t, "diff", "--dsn", "postgres://x", "--json", "--fail-on", "none")
		if code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		var plan schemadiff.Plan
		if err := json.Unmarshal([]byte(out), &plan); err != nil {
			t.Fatalf("stdout is not valid JSON plan: %v\n%s", err, out)
		}
		if plan.Empty() {
			t.Fatal("expected non-empty JSON diff plan")
		}
	})

	t.Run("missing dsn and db error and bad fail-on", func(t *testing.T) {
		t.Setenv("FABRIQ_POSTGRES_DSN", "")
		stubSnapshot(t, schemadiff.ActualSchema{}, nil)
		if code, _ := runSchema(t, "diff"); code != 1 {
			t.Fatalf("missing dsn exit code = %d, want 1", code)
		}
		if code, _ := runSchema(t, "diff", "--dsn", "postgres://x", "--fail-on", "bogus"); code != exitUsage {
			t.Fatalf("bad fail-on exit code = %d, want %d", code, exitUsage)
		}
		stubSnapshot(t, schemadiff.ActualSchema{}, errors.New("boom"))
		if code, _ := runSchema(t, "diff", "--dsn", "postgres://x"); code != 1 {
			t.Fatalf("db error exit code = %d, want 1", code)
		}
	})
}

func TestSchemaGen_StdoutAndFile(t *testing.T) {
	t.Setenv("FABRIQ_DOMAIN_PACK", "example")

	t.Run("stdout filtered", func(t *testing.T) {
		code, out := runSchema(t, "gen", "--package", "genpkg", "--entities", "asset")
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (out: %s)", code, out)
		}
		if !strings.Contains(out, "package genpkg") || !strings.Contains(out, "AssetFields") {
			t.Fatalf("unexpected generated stdout:\n%s", out)
		}
		if !strings.Contains(out, `"github.com/xraph/fabriq/domain"`) || !strings.Contains(out, "payload *domain.Asset") {
			t.Fatalf("expected *domain.Asset with domain import:\n%s", out)
		}
		if strings.Contains(out, "SiteFields") {
			t.Fatalf("filter failed; SiteFields present:\n%s", out)
		}
	})

	t.Run("same package-path omits domain import", func(t *testing.T) {
		code, out := runSchema(t, "gen", "--package", "domain", "--package-path", "github.com/xraph/fabriq/domain", "--entities", "asset")
		if code != 0 {
			t.Fatalf("exit code = %d, want 0 (out: %s)", code, out)
		}
		if !strings.Contains(out, "payload *Asset") {
			t.Fatalf("expected unqualified *Asset payload:\n%s", out)
		}
		if strings.Contains(out, `"github.com/xraph/fabriq/domain"`) {
			t.Fatalf("must not self-import domain package:\n%s", out)
		}
	})

	t.Run("write to file", func(t *testing.T) {
		outPath := filepath.Join(t.TempDir(), "schema_gen.go")
		code, _ := runSchema(t, "gen", "--package", "genpkg", "--out", outPath)
		if code != 0 {
			t.Fatalf("exit code = %d, want 0", code)
		}
		data, err := os.ReadFile(outPath)
		if err != nil {
			t.Fatalf("read generated file: %v", err)
		}
		if !strings.Contains(string(data), "func CreateAsset(") {
			t.Fatalf("missing CreateAsset in output file:\n%s", data)
		}
	})
}
