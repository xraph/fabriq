package migrations

import (
	"context"

	"github.com/xraph/grove/migrate"
)

// migration0040ReactorsDLQ creates the worker-plane bookkeeping tables for
// durable domain reactors: idempotency receipts (fabriq_reactor_receipts) and
// the dead-letter queue (fabriq_reactor_dlq).
//
// Like fabriq_outbox and fabriq_projection_state, these tables deliberately
// omit RLS because reactor workers consume cross-tenant streams; tenant_id is
// stored on every row and admin reads/replays filter explicitly by tenant.
var migration0040ReactorsDLQ = &migrate.Migration{
	Name:    "reactors_dlq",
	Version: "202612290040",
	Comment: "durable domain reactor receipts and dead-letter queue",
	Up: func(ctx context.Context, exec migrate.Executor) error {
		return execAll(ctx, exec, []string{
			`CREATE TABLE IF NOT EXISTS fabriq_reactor_receipts (
				reactor      TEXT NOT NULL,
				event_id     TEXT NOT NULL,
				tenant_id    TEXT NOT NULL,
				processed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
				PRIMARY KEY (reactor, event_id)
			)`,
			`CREATE INDEX IF NOT EXISTS fabriq_reactor_receipts_tenant_idx
				ON fabriq_reactor_receipts (tenant_id, reactor, processed_at DESC)`,
			`CREATE TABLE IF NOT EXISTS fabriq_reactor_dlq (
				id          TEXT PRIMARY KEY,
				reactor     TEXT NOT NULL,
				tenant_id   TEXT NOT NULL,
				event_id    TEXT NOT NULL,
				aggregate   TEXT NOT NULL,
				agg_id      TEXT NOT NULL,
				version     BIGINT NOT NULL,
				event_type  TEXT NOT NULL,
				stream_id   TEXT NOT NULL DEFAULT '',
				envelope    JSONB NOT NULL,
				error       TEXT NOT NULL DEFAULT '',
				attempts    INT NOT NULL DEFAULT 1,
				status      TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'replayed', 'resolved')),
				parked_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
				replayed_at TIMESTAMPTZ
			)`,
			`CREATE INDEX IF NOT EXISTS fabriq_reactor_dlq_lookup_idx
				ON fabriq_reactor_dlq (reactor, tenant_id, status, id DESC)`,
			`CREATE INDEX IF NOT EXISTS fabriq_reactor_dlq_event_idx
				ON fabriq_reactor_dlq (reactor, event_id)`,
		})
	},
	Down: func(ctx context.Context, exec migrate.Executor) error {
		return execAll(ctx, exec, []string{
			`DROP TABLE IF EXISTS fabriq_reactor_dlq`,
			`DROP TABLE IF EXISTS fabriq_reactor_receipts`,
		})
	},
}
