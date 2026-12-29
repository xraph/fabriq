package migrations

import (
	"context"

	"github.com/xraph/grove/migrate"
)

// migration0037PgNativePlanes provisions the tables that back Postgres-only
// full-fabric mode (Config.Postgres.NativeFallback):
//
//   - fabriq_pg_streams / fabriq_pg_consumer_offsets: worker-plane event
//     stream and consumer-group cursors (no RLS, mirroring fabriq_outbox).
//   - fabriq_pg_search_docs: tsvector full-text + JSONB projection store
//     (FORCE RLS keyed on app.tenant_id).
//   - fabriq_pg_graph_nodes / fabriq_pg_graph_edges: relational graph
//     projection store for recursive CTE traversals (FORCE RLS).
var migration0037PgNativePlanes = &migrate.Migration{
	Name:    "pg_native_planes",
	Version: "202612290037",
	Comment: "Postgres-native stream, full-text search, and graph projection planes",
	Up: func(ctx context.Context, exec migrate.Executor) error {
		return execAll(ctx, exec, []string{
			`CREATE TABLE IF NOT EXISTS fabriq_pg_streams (
				seq        BIGSERIAL PRIMARY KEY,
				channel    TEXT NOT NULL,
				tenant_id  TEXT NOT NULL,
				event_id   TEXT NOT NULL,
				envelope   JSONB NOT NULL,
				created_at TIMESTAMPTZ NOT NULL DEFAULT now()
			)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_streams_channel_seq_idx
				ON fabriq_pg_streams (channel, seq)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_streams_created_at_idx
				ON fabriq_pg_streams (created_at)`,

			`CREATE TABLE IF NOT EXISTS fabriq_pg_consumer_offsets (
				grp        TEXT NOT NULL,
				channel    TEXT NOT NULL,
				last_seq   BIGINT NOT NULL DEFAULT 0,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
				PRIMARY KEY (grp, channel)
			)`,

			`CREATE TABLE IF NOT EXISTS fabriq_pg_search_docs (
				tenant_id    TEXT NOT NULL,
				target_index TEXT NOT NULL,
				doc_id       TEXT NOT NULL,
				version      BIGINT NOT NULL DEFAULT 0,
				scope_id     TEXT,
				doc          JSONB NOT NULL DEFAULT '{}'::jsonb,
				search_vec   tsvector NOT NULL,
				updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
				PRIMARY KEY (tenant_id, target_index, doc_id)
			)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_search_docs_vec_idx
				ON fabriq_pg_search_docs USING GIN (search_vec)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_search_docs_doc_idx
				ON fabriq_pg_search_docs USING GIN (doc)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_search_docs_lookup_idx
				ON fabriq_pg_search_docs (tenant_id, target_index, version)`,
			`ALTER TABLE fabriq_pg_search_docs ENABLE ROW LEVEL SECURITY`,
			`ALTER TABLE fabriq_pg_search_docs FORCE ROW LEVEL SECURITY`,
			`DROP POLICY IF EXISTS tenant_isolation ON fabriq_pg_search_docs`,
			`CREATE POLICY tenant_isolation ON fabriq_pg_search_docs
				USING (tenant_id = current_setting('app.tenant_id', true))
				WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`,

			`CREATE TABLE IF NOT EXISTS fabriq_pg_graph_nodes (
				tenant_id    TEXT NOT NULL,
				graph        TEXT NOT NULL,
				node_id      TEXT NOT NULL,
				label        TEXT NOT NULL,
				extra_labels TEXT[] NOT NULL DEFAULT '{}',
				version      BIGINT NOT NULL DEFAULT 0,
				scope_id     TEXT,
				props        JSONB NOT NULL DEFAULT '{}'::jsonb,
				updated_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
				PRIMARY KEY (tenant_id, graph, node_id)
			)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_graph_nodes_label_idx
				ON fabriq_pg_graph_nodes (tenant_id, graph, label)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_graph_nodes_extra_labels_idx
				ON fabriq_pg_graph_nodes USING GIN (extra_labels)`,
			`ALTER TABLE fabriq_pg_graph_nodes ENABLE ROW LEVEL SECURITY`,
			`ALTER TABLE fabriq_pg_graph_nodes FORCE ROW LEVEL SECURITY`,
			`DROP POLICY IF EXISTS tenant_isolation ON fabriq_pg_graph_nodes`,
			`CREATE POLICY tenant_isolation ON fabriq_pg_graph_nodes
				USING (tenant_id = current_setting('app.tenant_id', true))
				WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`,

			`CREATE TABLE IF NOT EXISTS fabriq_pg_graph_edges (
				tenant_id  TEXT NOT NULL,
				graph      TEXT NOT NULL,
				edge_id    TEXT NOT NULL,
				rel_type   TEXT NOT NULL,
				from_label TEXT NOT NULL,
				from_id    TEXT NOT NULL,
				to_label   TEXT NOT NULL,
				to_id      TEXT NOT NULL,
				version    BIGINT NOT NULL DEFAULT 0,
				props      JSONB NOT NULL DEFAULT '{}'::jsonb,
				updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
				PRIMARY KEY (tenant_id, graph, edge_id)
			)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_graph_edges_from_idx
				ON fabriq_pg_graph_edges (tenant_id, graph, from_id, rel_type)`,
			`CREATE INDEX IF NOT EXISTS fabriq_pg_graph_edges_to_idx
				ON fabriq_pg_graph_edges (tenant_id, graph, to_id, rel_type)`,
			`ALTER TABLE fabriq_pg_graph_edges ENABLE ROW LEVEL SECURITY`,
			`ALTER TABLE fabriq_pg_graph_edges FORCE ROW LEVEL SECURITY`,
			`DROP POLICY IF EXISTS tenant_isolation ON fabriq_pg_graph_edges`,
			`CREATE POLICY tenant_isolation ON fabriq_pg_graph_edges
				USING (tenant_id = current_setting('app.tenant_id', true))
				WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`,
		})
	},
	Down: func(ctx context.Context, exec migrate.Executor) error {
		return execAll(ctx, exec, []string{
			`DROP TABLE IF EXISTS fabriq_pg_graph_edges`,
			`DROP TABLE IF EXISTS fabriq_pg_graph_nodes`,
			`DROP TABLE IF EXISTS fabriq_pg_search_docs`,
			`DROP TABLE IF EXISTS fabriq_pg_consumer_offsets`,
			`DROP TABLE IF EXISTS fabriq_pg_streams`,
		})
	},
}
