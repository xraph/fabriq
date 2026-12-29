package migrations

import (
	"context"
	"fmt"

	"github.com/xraph/grove/migrate"
)

var migration0038CommandIdempotency = &migrate.Migration{
	Name:    "command_idempotency",
	Version: "202612290038",
	Comment: "tenant-scoped command idempotency keys and cached results",
	Up: func(ctx context.Context, exec migrate.Executor) error {
		return execAll(ctx, exec, []string{
			`CREATE TABLE IF NOT EXISTS fabriq_command_idempotency (
				tenant_id    TEXT        NOT NULL,
				key          TEXT        NOT NULL,
				payload_hash TEXT        NOT NULL,
				agg_id       TEXT        NOT NULL,
				version      BIGINT      NOT NULL,
				event_id     TEXT        NOT NULL,
				bookmark     TEXT        NOT NULL DEFAULT '',
				created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
				PRIMARY KEY (tenant_id, key)
			)`,
			`ALTER TABLE fabriq_command_idempotency ENABLE ROW LEVEL SECURITY`,
			`ALTER TABLE fabriq_command_idempotency FORCE ROW LEVEL SECURITY`,
			`DROP POLICY IF EXISTS tenant_isolation ON fabriq_command_idempotency`,
			`CREATE POLICY tenant_isolation ON fabriq_command_idempotency
				USING (tenant_id = current_setting('app.tenant_id', true))
				WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`,
			`ALTER TABLE fabriq_outbox
				ADD COLUMN IF NOT EXISTS changed_fields JSONB NOT NULL DEFAULT '[]'::jsonb,
				ADD COLUMN IF NOT EXISTS actor_id TEXT NOT NULL DEFAULT '',
				ADD COLUMN IF NOT EXISTS causation_id TEXT NOT NULL DEFAULT '',
				ADD COLUMN IF NOT EXISTS correlation_id TEXT NOT NULL DEFAULT ''`,
		})
	},
	Down: func(ctx context.Context, exec migrate.Executor) error {
		if exec == nil {
			return fmt.Errorf("fabriq: command idempotency rollback requires storage")
		}
		return execAll(ctx, exec, []string{
			`ALTER TABLE fabriq_outbox
				DROP COLUMN IF EXISTS correlation_id,
				DROP COLUMN IF EXISTS causation_id,
				DROP COLUMN IF EXISTS actor_id,
				DROP COLUMN IF EXISTS changed_fields`,
			`DROP TABLE IF EXISTS fabriq_command_idempotency`,
		})
	},
}
