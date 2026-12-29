package migrations

import (
	"context"
	"fmt"

	"github.com/xraph/grove/migrate"
)

var migration0039HistoryAndBranches = &migrate.Migration{
	Name:    "history_and_branches",
	Version: "202612290039",
	Comment: "opt-in aggregate version history and copy-on-write tenant branches",
	Up: func(ctx context.Context, exec migrate.Executor) error {
		return execAll(ctx, exec, []string{
			`CREATE TABLE IF NOT EXISTS fabriq_aggregate_history (
				tenant_id   TEXT        NOT NULL,
				entity      TEXT        NOT NULL,
				agg_id      TEXT        NOT NULL,
				version     BIGINT      NOT NULL,
				op          TEXT        NOT NULL,
				deleted     BOOLEAN     NOT NULL DEFAULT FALSE,
				payload     JSONB       NOT NULL DEFAULT '{}'::jsonb,
				event_id    TEXT        NOT NULL DEFAULT '',
				recorded_at TIMESTAMPTZ NOT NULL,
				PRIMARY KEY (tenant_id, entity, agg_id, version)
			)`,
			`CREATE INDEX IF NOT EXISTS idx_fabriq_aggregate_history_asof_time
				ON fabriq_aggregate_history (tenant_id, entity, agg_id, recorded_at DESC, version DESC)`,
			`CREATE INDEX IF NOT EXISTS idx_fabriq_aggregate_history_entity_time
				ON fabriq_aggregate_history (tenant_id, entity, recorded_at DESC, version DESC)`,
			`ALTER TABLE fabriq_aggregate_history ENABLE ROW LEVEL SECURITY`,
			`ALTER TABLE fabriq_aggregate_history FORCE ROW LEVEL SECURITY`,
			`DROP POLICY IF EXISTS tenant_isolation ON fabriq_aggregate_history`,
			`CREATE POLICY tenant_isolation ON fabriq_aggregate_history
				USING (tenant_id = current_setting('app.tenant_id', true))
				WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`,
			`CREATE TABLE IF NOT EXISTS fabriq_tenant_branches (
				branch_tenant_id TEXT        PRIMARY KEY,
				parent_tenant_id TEXT        NOT NULL,
				forked_at        TIMESTAMPTZ NOT NULL,
				created_at       TIMESTAMPTZ NOT NULL,
				CHECK (branch_tenant_id <> parent_tenant_id)
			)`,
			`CREATE INDEX IF NOT EXISTS idx_fabriq_tenant_branches_parent
				ON fabriq_tenant_branches (parent_tenant_id, created_at DESC)`,
			`ALTER TABLE fabriq_tenant_branches ENABLE ROW LEVEL SECURITY`,
			`ALTER TABLE fabriq_tenant_branches FORCE ROW LEVEL SECURITY`,
			`DROP POLICY IF EXISTS tenant_branch_isolation ON fabriq_tenant_branches`,
			`CREATE POLICY tenant_branch_isolation ON fabriq_tenant_branches
				USING (
					branch_tenant_id = current_setting('app.tenant_id', true)
					OR parent_tenant_id = current_setting('app.tenant_id', true)
				)
				WITH CHECK (
					parent_tenant_id = current_setting('app.tenant_id', true)
				)`,
		})
	},
	Down: func(ctx context.Context, exec migrate.Executor) error {
		if exec == nil {
			return fmt.Errorf("fabriq: history_and_branches rollback requires storage")
		}
		return execAll(ctx, exec, []string{
			`DROP TABLE IF EXISTS fabriq_tenant_branches`,
			`DROP TABLE IF EXISTS fabriq_aggregate_history`,
		})
	},
}
