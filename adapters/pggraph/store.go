package pggraph

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"

	"github.com/xraph/grove"
	"github.com/xraph/grove/driver"
	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/projection"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/internal/cypher"
)

type pgStore struct {
	db     *pgdriver.PgDB
	ownsDB bool
}

var rlsTables = []string{
	"fabriq_graph_nodes",
	"fabriq_graph_edges",
	"fabriq_graph_tombstones",
}

// SchemaDDL returns the idempotent table and index DDL statements provisioned
// by pggraph. Every table is keyed with tenant_id as its leading column so
// Postgres RLS enforces strict tenant isolation.
func SchemaDDL() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS fabriq_graph_nodes (
			tenant_id    TEXT NOT NULL,
			target       TEXT NOT NULL,
			label        TEXT NOT NULL,
			id           TEXT NOT NULL,
			extra_labels JSONB NOT NULL DEFAULT '[]'::jsonb,
			version      BIGINT NOT NULL DEFAULT 0,
			props        JSONB NOT NULL DEFAULT '{}'::jsonb,
			PRIMARY KEY (tenant_id, target, label, id)
		)`,
		`CREATE INDEX IF NOT EXISTS fabriq_graph_nodes_target_idx
			ON fabriq_graph_nodes (tenant_id, target, label)`,
		`CREATE TABLE IF NOT EXISTS fabriq_graph_edges (
			tenant_id  TEXT NOT NULL,
			target     TEXT NOT NULL,
			edge_key   TEXT NOT NULL,
			rel_id     TEXT NOT NULL DEFAULT '',
			entity     TEXT NOT NULL DEFAULT '',
			rel_type   TEXT NOT NULL,
			from_label TEXT NOT NULL,
			from_id    TEXT NOT NULL,
			to_label   TEXT NOT NULL,
			to_id      TEXT NOT NULL,
			version    BIGINT NOT NULL DEFAULT 0,
			props      JSONB NOT NULL DEFAULT '{}'::jsonb,
			PRIMARY KEY (tenant_id, target, edge_key)
		)`,
		`CREATE INDEX IF NOT EXISTS fabriq_graph_edges_target_idx
			ON fabriq_graph_edges (tenant_id, target)`,
		`CREATE INDEX IF NOT EXISTS fabriq_graph_edges_rel_id_idx
			ON fabriq_graph_edges (tenant_id, target, rel_id) WHERE rel_id <> ''`,
		`CREATE TABLE IF NOT EXISTS fabriq_graph_tombstones (
			tenant_id TEXT NOT NULL,
			target    TEXT NOT NULL,
			tomb_key  TEXT NOT NULL,
			version   BIGINT NOT NULL,
			PRIMARY KEY (tenant_id, target, tomb_key)
		)`,
	}
}

// RLSPolicyDDL returns the per-table Row-Level Security statements applied when
// a table does not yet have the tenant_isolation policy.
func RLSPolicyDDL() map[string][]string {
	out := make(map[string][]string, len(rlsTables))
	for _, tbl := range rlsTables {
		out[tbl] = []string{
			fmt.Sprintf(`ALTER TABLE %s ENABLE ROW LEVEL SECURITY`, tbl),
			fmt.Sprintf(`ALTER TABLE %s FORCE ROW LEVEL SECURITY`, tbl),
			fmt.Sprintf(`CREATE POLICY tenant_isolation ON %s
				USING (tenant_id = current_setting('app.tenant_id', true))
				WITH CHECK (tenant_id = current_setting('app.tenant_id', true))`, tbl),
		}
	}
	return out
}

func openPGStore(ctx context.Context, dsn string) (*pgStore, error) {
	db := pgdriver.New()
	if err := db.Open(ctx, dsn); err != nil {
		return nil, fmt.Errorf("fabriq: open pggraph db: %w", err)
	}
	st := &pgStore{db: db, ownsDB: true}
	if err := st.ensureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return st, nil
}

func newPGStoreFromGrove(ctx context.Context, gdb *grove.DB) (*pgStore, error) {
	pg, ok := gdb.Driver().(*pgdriver.PgDB)
	if !ok {
		return nil, fmt.Errorf("fabriq: pggraph requires a pgdriver-backed grove.DB, got %T", gdb.Driver())
	}
	st := &pgStore{db: pg, ownsDB: false}
	if err := st.ensureSchema(ctx); err != nil {
		return nil, err
	}
	return st, nil
}

func (s *pgStore) ensureSchema(ctx context.Context) error {
	for _, stmt := range SchemaDDL() {
		if _, err := s.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("fabriq: pggraph ensure schema: %w", err)
		}
	}
	policies := RLSPolicyDDL()
	for _, tbl := range rlsTables {
		var rlsEnabled, rlsForced bool
		if err := s.db.QueryRow(ctx,
			`SELECT relrowsecurity, relforcerowsecurity FROM pg_class c
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname = current_schema() AND c.relname = $1`,
			tbl).Scan(&rlsEnabled, &rlsForced); err != nil {
			return fmt.Errorf("fabriq: pggraph check rls flags %s: %w", tbl, err)
		}
		if !rlsEnabled {
			if _, err := s.db.Exec(ctx, policies[tbl][0]); err != nil {
				return fmt.Errorf("fabriq: pggraph enable rls %s: %w", tbl, err)
			}
		}
		if !rlsForced {
			if _, err := s.db.Exec(ctx, policies[tbl][1]); err != nil {
				return fmt.Errorf("fabriq: pggraph force rls %s: %w", tbl, err)
			}
		}
		var count int
		if err := s.db.QueryRow(ctx,
			`SELECT count(*) FROM pg_policies WHERE schemaname = current_schema() AND tablename = $1 AND policyname = 'tenant_isolation'`,
			tbl).Scan(&count); err != nil {
			return fmt.Errorf("fabriq: pggraph check rls policy %s: %w", tbl, err)
		}
		if count > 0 {
			continue
		}
		if _, err := s.db.Exec(ctx, policies[tbl][2]); err != nil {
			if strings.Contains(strings.ToLower(err.Error()), "already exists") {
				continue
			}
			return fmt.Errorf("fabriq: pggraph ensure rls policy %s: %w", tbl, err)
		}
	}
	return nil
}

func nodeLockKey(tid, target, label, id string) string {
	return fmt.Sprintf("n:%d:%s:%d:%s:%d:%s:%d:%s", len(tid), tid, len(target), target, len(label), label, len(id), id)
}

func relLockKey(tid, target, id string) string {
	return fmt.Sprintf("r:%d:%s:%d:%s:%d:%s", len(tid), tid, len(target), target, len(id), id)
}

func lockKeysTx(ctx context.Context, tx driver.Tx, keys ...string) error {
	cp := append([]string(nil), keys...)
	sort.Strings(cp)
	var prev string
	for i, k := range cp {
		if i > 0 && k == prev {
			continue
		}
		prev = k
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, k); err != nil {
			return err
		}
	}
	return nil
}

func (s *pgStore) beginTenantTx(ctx context.Context, opts *driver.TxOptions) (tx driver.Tx, tid string, err error) {
	tid, err = tenant.Require(ctx)
	if err != nil {
		return nil, "", err
	}
	tx, err = s.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, "", err
	}
	if _, err = tx.Exec(ctx, `SELECT set_config('app.tenant_id', $1, true)`, tid); err != nil {
		_ = tx.Rollback()
		return nil, "", fmt.Errorf("fabriq: pggraph set tenant context: %w", err)
	}
	return tx, tid, nil
}

func (s *pgStore) ping(ctx context.Context) error { return s.db.Ping(ctx) }

func (s *pgStore) close() error {
	if s.ownsDB {
		return s.db.Close()
	}
	return nil
}

func (s *pgStore) dropTarget(ctx context.Context, target string) error {
	tx, tid, err := s.beginTenantTx(ctx, &driver.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.Exec(ctx, `DELETE FROM fabriq_graph_edges WHERE tenant_id = $1 AND target = $2`, tid, target); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2`, tid, target); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM fabriq_graph_tombstones WHERE tenant_id = $1 AND target = $2`, tid, target); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *pgStore) loadGraph(ctx context.Context, target string) (*cypher.Graph, error) {
	tx, tid, err := s.beginTenantTx(ctx, &driver.TxOptions{IsolationLevel: driver.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	g := cypher.NewGraph()
	nrows, err := tx.Query(ctx,
		`SELECT label, id, extra_labels, version, props FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2`, tid, target)
	if err != nil {
		return nil, err
	}
	defer func() { _ = nrows.Close() }()
	for nrows.Next() {
		var label, id string
		var extraRaw, propsRaw []byte
		var ver int64
		if serr := nrows.Scan(&label, &id, &extraRaw, &ver, &propsRaw); serr != nil {
			return nil, serr
		}
		var extras []string
		if len(extraRaw) > 0 {
			_ = json.Unmarshal(extraRaw, &extras)
		}
		props := map[string]any{}
		if len(propsRaw) > 0 {
			_ = json.Unmarshal(propsRaw, &props)
		}
		g.Nodes = append(g.Nodes, &cypher.Node{
			ID:           id,
			PrimaryLabel: label,
			ExtraLabels:  extras,
			Version:      ver,
			Props:        props,
		})
	}
	if rerr := nrows.Err(); rerr != nil {
		return nil, rerr
	}

	erows, err := tx.Query(ctx,
		`SELECT edge_key, rel_id, entity, rel_type, from_label, from_id, to_label, to_id, version, props FROM fabriq_graph_edges WHERE tenant_id = $1 AND target = $2`, tid, target)
	if err != nil {
		return nil, err
	}
	defer func() { _ = erows.Close() }()
	for erows.Next() {
		var e cypher.Edge
		var propsRaw []byte
		if serr := erows.Scan(&e.Key, &e.RelID, &e.Entity, &e.Type, &e.FromLabel, &e.FromID, &e.ToLabel, &e.ToID, &e.Version, &propsRaw); serr != nil {
			return nil, serr
		}
		if len(propsRaw) > 0 {
			e.Props = map[string]any{}
			_ = json.Unmarshal(propsRaw, &e.Props)
		}
		ec := e
		g.Edges = append(g.Edges, &ec)
	}
	if rerr := erows.Err(); rerr != nil {
		return nil, rerr
	}
	return g, nil
}

// applyMutations executes targeted, SQL-version-gated UPSERT/DELETE statements
// inside a single tenant-stamped transaction so concurrent worker replicas never
// clobber unrelated nodes or edges and RLS confines every row to the caller tenant.
func (s *pgStore) applyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	tx, tid, err := s.beginTenantTx(ctx, &driver.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	for _, m := range muts {
		switch mut := m.(type) {
		case projection.NodeUpsert:
			if aerr := applyNodeUpsertTx(ctx, tx, tid, target, mut); aerr != nil {
				return aerr
			}
		case projection.EdgeUpsert:
			if aerr := applyEdgeUpsertTx(ctx, tx, tid, target, mut); aerr != nil {
				return aerr
			}
		case projection.NodeDelete:
			if !cypher.ValidIdent(mut.Label) {
				return fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
			}
			if _, err = tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
				fmt.Sprintf("n:%d:%s:%d:%s:%d:%s:%d:%s", len(tid), tid, len(target), target, len(mut.Label), mut.Label, len(mut.ID), mut.ID)); err != nil {
				return err
			}
			if mut.Version > 0 {
				if terr := upsertTombstoneTx(ctx, tx, tid, target, cypher.NodeTombstoneKey(mut.Label, mut.ID), mut.Version); terr != nil {
					return terr
				}
				if _, err = tx.Exec(ctx,
					`DELETE FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4 AND version <= $5`,
					tid, target, mut.Label, mut.ID, mut.Version); err != nil {
					return err
				}
			} else {
				if _, err = tx.Exec(ctx,
					`DELETE FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4`,
					tid, target, mut.Label, mut.ID); err != nil {
					return err
				}
			}
			// Detach edges only if the node no longer exists.
			if _, err = tx.Exec(ctx,
				`DELETE FROM fabriq_graph_edges
				 WHERE tenant_id = $1 AND target = $2
				   AND ((from_label = $3 AND from_id = $4) OR (to_label = $3 AND to_id = $4))
				   AND NOT EXISTS (SELECT 1 FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4)`,
				tid, target, mut.Label, mut.ID); err != nil {
				return err
			}
		case projection.EdgeDelete:
			if !cypher.ValidIdent(mut.Rel) || !cypher.ValidIdent(mut.FromLabel) {
				return fmt.Errorf("fabriq: invalid edge identifiers %q/%q", mut.Rel, mut.FromLabel)
			}
			if _, err = tx.Exec(ctx,
				`DELETE FROM fabriq_graph_edges e
				 WHERE e.tenant_id = $1 AND e.target = $2 AND e.rel_id = '' AND e.rel_type = $3 AND e.from_label = $4 AND e.from_id = $5
				   AND EXISTS (SELECT 1 FROM fabriq_graph_nodes n WHERE n.tenant_id = $1 AND n.target = $2 AND n.label = $4 AND n.id = $5 AND n.version <= $6)`,
				tid, target, mut.Rel, mut.FromLabel, mut.FromID, mut.Version); err != nil {
				return err
			}
		case projection.RelUpsert:
			if aerr := applyRelUpsertTx(ctx, tx, tid, target, mut); aerr != nil {
				return aerr
			}
		case projection.RelDelete:
			if aerr := applyRelDeleteTx(ctx, tx, tid, target, mut); aerr != nil {
				return aerr
			}
		default:
			return fmt.Errorf("fabriq: mutation %T is not a graph mutation", m)
		}
	}
	return tx.Commit()
}

func upsertTombstoneTx(ctx context.Context, tx driver.Tx, tid, target, key string, version int64) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO fabriq_graph_tombstones (tenant_id, target, tomb_key, version)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (tenant_id, target, tomb_key) DO UPDATE
		 SET version = GREATEST(fabriq_graph_tombstones.version, EXCLUDED.version)`,
		tid, target, key, version)
	return err
}

func tombstoneVersionTx(ctx context.Context, tx driver.Tx, tid, target, key string) (int64, error) {
	var v int64
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE((SELECT version FROM fabriq_graph_tombstones WHERE tenant_id = $1 AND target = $2 AND tomb_key = $3), 0)`,
		tid, target, key).Scan(&v); err != nil {
		return 0, err
	}
	return v, nil
}

func applyNodeUpsertTx(ctx context.Context, tx driver.Tx, tid, target string, mut projection.NodeUpsert) error {
	if !cypher.ValidIdent(mut.Label) {
		return fmt.Errorf("fabriq: invalid graph label %q", mut.Label)
	}
	for _, l := range mut.ExtraLabels {
		if !cypher.ValidIdent(l) {
			return fmt.Errorf("fabriq: invalid extra label %q", l)
		}
	}
	for _, l := range mut.RemoveLabels {
		if !cypher.ValidIdent(l) {
			return fmt.Errorf("fabriq: invalid remove label %q", l)
		}
		if l == mut.Label {
			return fmt.Errorf("fabriq: cannot remove primary identity label %q", l)
		}
	}
	// Serialize concurrent mutations for the same node identity (even on initial insert).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		fmt.Sprintf("n:%d:%s:%d:%s:%d:%s:%d:%s", len(tid), tid, len(target), target, len(mut.Label), mut.Label, len(mut.ID), mut.ID)); err != nil {
		return err
	}
	tombV, err := tombstoneVersionTx(ctx, tx, tid, target, cypher.NodeTombstoneKey(mut.Label, mut.ID))
	if err != nil {
		return err
	}
	if tombV >= mut.Version {
		return nil
	}
	var curVer int64
	var curExtrasRaw, curPropsRaw []byte
	exists := false
	rows, err := tx.Query(ctx,
		`SELECT version, extra_labels, props FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4 FOR UPDATE`,
		tid, target, mut.Label, mut.ID)
	if err != nil {
		return err
	}
	if rows.Next() {
		exists = true
		if err = rows.Scan(&curVer, &curExtrasRaw, &curPropsRaw); err != nil {
			_ = rows.Close()
			return err
		}
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	if exists && curVer > mut.Version {
		return nil
	}
	props := map[string]any{}
	if exists && len(curPropsRaw) > 0 {
		_ = json.Unmarshal(curPropsRaw, &props)
	}
	for k, v := range mut.Props {
		if k == "id" || k == "version" || !cypher.ValidIdent(k) {
			continue
		}
		if v == nil {
			delete(props, k)
			continue
		}
		nv, nerr := cypher.NormalizePropValue(v)
		if nerr != nil {
			return fmt.Errorf("fabriq: property %q: %w", k, nerr)
		}
		props[k] = nv
	}
	props["id"] = mut.ID
	props["version"] = mut.Version

	labelSet := map[string]struct{}{}
	if exists && !mut.ReplaceExtraLabels && len(curExtrasRaw) > 0 {
		var curExtras []string
		_ = json.Unmarshal(curExtrasRaw, &curExtras)
		for _, l := range curExtras {
			labelSet[l] = struct{}{}
		}
	}
	for _, l := range mut.RemoveLabels {
		delete(labelSet, l)
	}
	for _, l := range mut.ExtraLabels {
		if l != "" && l != mut.Label {
			labelSet[l] = struct{}{}
		}
	}
	extras := make([]string, 0, len(labelSet))
	for l := range labelSet {
		extras = append(extras, l)
	}
	sort.Strings(extras)

	extraRaw, err := json.Marshal(extras)
	if err != nil {
		return err
	}
	propsRaw, err := json.Marshal(props)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO fabriq_graph_nodes (tenant_id, target, label, id, extra_labels, version, props)
		 VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7::jsonb)
		 ON CONFLICT (tenant_id, target, label, id) DO UPDATE
		 SET extra_labels = EXCLUDED.extra_labels, version = EXCLUDED.version, props = EXCLUDED.props
		 WHERE fabriq_graph_nodes.version <= EXCLUDED.version`,
		tid, target, mut.Label, mut.ID, string(extraRaw), mut.Version, string(propsRaw))
	return err
}

func applyEdgeUpsertTx(ctx context.Context, tx driver.Tx, tid, target string, mut projection.EdgeUpsert) error {
	if !cypher.ValidIdent(mut.Rel) || !cypher.ValidIdent(mut.FromLabel) || !cypher.ValidIdent(mut.ToLabel) {
		return fmt.Errorf("fabriq: invalid edge identifiers %q/%q/%q", mut.Rel, mut.FromLabel, mut.ToLabel)
	}
	// Serialize concurrent mutations on both endpoints (canonical sorted order)
	// so sibling FK edges and target tombstones cannot race.
	if err := lockKeysTx(ctx, tx,
		nodeLockKey(tid, target, mut.FromLabel, mut.FromID),
		nodeLockKey(tid, target, mut.ToLabel, mut.ToID),
	); err != nil {
		return err
	}
	var fromVer int64
	var found bool
	rows, err := tx.Query(ctx,
		`SELECT version FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4 FOR SHARE`,
		tid, target, mut.FromLabel, mut.FromID)
	if err != nil {
		return err
	}
	if rows.Next() {
		found = true
		if err = rows.Scan(&fromVer); err != nil {
			_ = rows.Close()
			return err
		}
	}
	if err = rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()
	if !found || fromVer > mut.Version {
		return nil
	}
	key := cypher.FKEdgeKey(mut.FromLabel, mut.FromID, mut.Rel, mut.ToLabel, mut.ToID)
	// Do not prune a newer sibling edge.
	var maxSibling int64
	if qerr := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM fabriq_graph_edges
		 WHERE tenant_id = $1 AND target = $2 AND rel_id = '' AND rel_type = $3 AND from_label = $4 AND from_id = $5 AND edge_key <> $6`,
		tid, target, mut.Rel, mut.FromLabel, mut.FromID, key).Scan(&maxSibling); qerr != nil {
		return qerr
	}
	if maxSibling > mut.Version {
		return nil
	}
	// Prune stale outgoing FK edges for the same (from, rel).
	if _, err = tx.Exec(ctx,
		`DELETE FROM fabriq_graph_edges
		 WHERE tenant_id = $1 AND target = $2 AND rel_id = '' AND rel_type = $3 AND from_label = $4 AND from_id = $5 AND edge_key <> $6 AND version <= $7`,
		tid, target, mut.Rel, mut.FromLabel, mut.FromID, key, mut.Version); err != nil {
		return err
	}
	// Check target existence/tombstone before creating a v0 placeholder stub.
	var toExists bool
	if qerr := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4)`,
		tid, target, mut.ToLabel, mut.ToID).Scan(&toExists); qerr != nil {
		return qerr
	}
	if !toExists {
		tombV, terr := tombstoneVersionTx(ctx, tx, tid, target, cypher.NodeTombstoneKey(mut.ToLabel, mut.ToID))
		if terr != nil {
			return terr
		}
		if tombV > 0 {
			_, err = tx.Exec(ctx,
				`DELETE FROM fabriq_graph_edges WHERE tenant_id = $1 AND target = $2 AND edge_key = $3 AND version <= $4`,
				tid, target, key, mut.Version)
			return err
		}
		if _, err = tx.Exec(ctx,
			`INSERT INTO fabriq_graph_nodes (tenant_id, target, label, id, extra_labels, version, props)
			 VALUES ($1, $2, $3, $4, '[]'::jsonb, 0, jsonb_build_object('id', $4::text))
			 ON CONFLICT (tenant_id, target, label, id) DO NOTHING`,
			tid, target, mut.ToLabel, mut.ToID); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO fabriq_graph_edges (tenant_id, target, edge_key, rel_id, entity, rel_type, from_label, from_id, to_label, to_id, version, props)
		 VALUES ($1, $2, $3, '', '', $4, $5, $6, $7, $8, $9, '{}'::jsonb)
		 ON CONFLICT (tenant_id, target, edge_key) DO UPDATE SET version = EXCLUDED.version
		 WHERE fabriq_graph_edges.version <= EXCLUDED.version`,
		tid, target, key, mut.Rel, mut.FromLabel, mut.FromID, mut.ToLabel, mut.ToID, mut.Version)
	return err
}

func applyRelUpsertTx(ctx context.Context, tx driver.Tx, tid, target string, mut projection.RelUpsert) error {
	if mut.ID == "" {
		return fmt.Errorf("fabriq: rel upsert requires non-empty id")
	}
	if !cypher.ValidIdent(mut.Type) || !cypher.ValidIdent(mut.FromLabel) || !cypher.ValidIdent(mut.ToLabel) {
		return fmt.Errorf("fabriq: invalid rel identifiers %q/%q/%q", mut.Type, mut.FromLabel, mut.ToLabel)
	}
	// Lock endpoints first (canonical order), then relationship id (without
	// Entity so wildcard RelDelete and typed RelUpsert always serialize).
	if err := lockKeysTx(ctx, tx,
		nodeLockKey(tid, target, mut.FromLabel, mut.FromID),
		nodeLockKey(tid, target, mut.ToLabel, mut.ToID),
	); err != nil {
		return err
	}
	if err := lockKeysTx(ctx, tx, relLockKey(tid, target, mut.ID)); err != nil {
		return err
	}
	tombV, err := tombstoneVersionTx(ctx, tx, tid, target, cypher.RelTombstoneKey(mut.Entity, mut.ID))
	if err != nil {
		return err
	}
	if mut.Entity != "" {
		anyV, aerr := tombstoneVersionTx(ctx, tx, tid, target, cypher.RelTombstoneKey("", mut.ID))
		if aerr != nil {
			return aerr
		}
		if anyV > tombV {
			tombV = anyV
		}
	}
	if tombV >= mut.Version {
		return nil
	}
	var maxVer int64
	if qerr := tx.QueryRow(ctx,
		`SELECT COALESCE(MAX(version), 0) FROM fabriq_graph_edges
		 WHERE tenant_id = $1 AND target = $2 AND rel_id = $3 AND ($4 = '' OR entity = '' OR entity = $4)`,
		tid, target, mut.ID, mut.Entity).Scan(&maxVer); qerr != nil {
		return qerr
	}
	if maxVer > mut.Version {
		return nil
	}
	// Preserve existing properties when type and endpoints are unchanged
	// (matching FalkorDB's MERGE ... SET semantics).
	key := cypher.RelEdgeKey(mut.Entity, mut.ID)
	props := map[string]any{}
	var prevPropsRaw []byte
	var prevType, prevFromLabel, prevFromID, prevToLabel, prevToID string
	prows, err := tx.Query(ctx,
		`SELECT rel_type, from_label, from_id, to_label, to_id, props FROM fabriq_graph_edges
		 WHERE tenant_id = $1 AND target = $2 AND edge_key = $3`,
		tid, target, key)
	if err != nil {
		return err
	}
	if prows.Next() {
		if serr := prows.Scan(&prevType, &prevFromLabel, &prevFromID, &prevToLabel, &prevToID, &prevPropsRaw); serr != nil {
			_ = prows.Close()
			return serr
		}
		if prevType == mut.Type && prevFromLabel == mut.FromLabel && prevFromID == mut.FromID &&
			prevToLabel == mut.ToLabel && prevToID == mut.ToID && len(prevPropsRaw) > 0 {
			_ = json.Unmarshal(prevPropsRaw, &props)
		}
	}
	if rerr := prows.Err(); rerr != nil {
		_ = prows.Close()
		return rerr
	}
	_ = prows.Close()

	if _, err = tx.Exec(ctx,
		`DELETE FROM fabriq_graph_edges
		 WHERE tenant_id = $1 AND target = $2 AND rel_id = $3 AND ($4 = '' OR entity = '' OR entity = $4) AND version <= $5`,
		tid, target, mut.ID, mut.Entity, mut.Version); err != nil {
		return err
	}
	endpoints := [][2]string{{mut.FromLabel, mut.FromID}, {mut.ToLabel, mut.ToID}}
	for _, ep := range endpoints {
		var exists bool
		if qerr := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM fabriq_graph_nodes WHERE tenant_id = $1 AND target = $2 AND label = $3 AND id = $4)`,
			tid, target, ep[0], ep[1]).Scan(&exists); qerr != nil {
			return qerr
		}
		if !exists {
			epTomb, terr := tombstoneVersionTx(ctx, tx, tid, target, cypher.NodeTombstoneKey(ep[0], ep[1]))
			if terr != nil {
				return terr
			}
			if epTomb > 0 {
				return nil
			}
		}
	}
	for _, ep := range endpoints {
		if _, err = tx.Exec(ctx,
			`INSERT INTO fabriq_graph_nodes (tenant_id, target, label, id, extra_labels, version, props)
			 VALUES ($1, $2, $3, $4, '[]'::jsonb, 0, jsonb_build_object('id', $4::text))
			 ON CONFLICT (tenant_id, target, label, id) DO NOTHING`,
			tid, target, ep[0], ep[1]); err != nil {
			return err
		}
	}
	for k, v := range mut.Props {
		if !cypher.ValidIdent(k) || k == "id" || k == "version" || k == "_entity" {
			continue
		}
		if v == nil {
			delete(props, k)
			continue
		}
		nv, nerr := cypher.NormalizePropValue(v)
		if nerr != nil {
			return fmt.Errorf("fabriq: rel property %q: %w", k, nerr)
		}
		props[k] = nv
	}
	propsRaw, err := json.Marshal(props)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO fabriq_graph_edges (tenant_id, target, edge_key, rel_id, entity, rel_type, from_label, from_id, to_label, to_id, version, props)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12::jsonb)
		 ON CONFLICT (tenant_id, target, edge_key) DO UPDATE
		 SET rel_type = EXCLUDED.rel_type, from_label = EXCLUDED.from_label, from_id = EXCLUDED.from_id,
		     to_label = EXCLUDED.to_label, to_id = EXCLUDED.to_id, version = EXCLUDED.version, props = EXCLUDED.props
		 WHERE fabriq_graph_edges.version <= EXCLUDED.version`,
		tid, target, key, mut.ID, mut.Entity, mut.Type, mut.FromLabel, mut.FromID, mut.ToLabel, mut.ToID, mut.Version, string(propsRaw))
	return err
}

func applyRelDeleteTx(ctx context.Context, tx driver.Tx, tid, target string, mut projection.RelDelete) error {
	if mut.ID == "" {
		return fmt.Errorf("fabriq: rel delete requires non-empty id")
	}
	if mut.FromLabel != "" && !cypher.ValidIdent(mut.FromLabel) {
		return fmt.Errorf("fabriq: invalid rel delete from label %q", mut.FromLabel)
	}
	if mut.ToLabel != "" && !cypher.ValidIdent(mut.ToLabel) {
		return fmt.Errorf("fabriq: invalid rel delete to label %q", mut.ToLabel)
	}
	if err := lockKeysTx(ctx, tx, relLockKey(tid, target, mut.ID)); err != nil {
		return err
	}
	if mut.Version > 0 {
		if mut.Entity != "" || (mut.FromLabel == "" && mut.ToLabel == "") {
			if err := upsertTombstoneTx(ctx, tx, tid, target, cypher.RelTombstoneKey(mut.Entity, mut.ID), mut.Version); err != nil {
				return err
			}
		}
		if mut.Entity == "" {
			rows, err := tx.Query(ctx,
				`DELETE FROM fabriq_graph_edges
				 WHERE tenant_id = $1 AND target = $2 AND rel_id = $3
				   AND ($4 = '' OR from_label = $4)
				   AND ($5 = '' OR to_label = $5)
				   AND version <= $6
				 RETURNING entity`,
				tid, target, mut.ID, mut.FromLabel, mut.ToLabel, mut.Version)
			if err != nil {
				return err
			}
			var entities []string
			for rows.Next() {
				var ent string
				if serr := rows.Scan(&ent); serr != nil {
					_ = rows.Close()
					return serr
				}
				if ent != "" {
					entities = append(entities, ent)
				}
			}
			rerr := rows.Err()
			_ = rows.Close()
			if rerr != nil {
				return rerr
			}
			for _, ent := range entities {
				if terr := upsertTombstoneTx(ctx, tx, tid, target, cypher.RelTombstoneKey(ent, mut.ID), mut.Version); terr != nil {
					return terr
				}
			}
			return nil
		}
	}
	_, err := tx.Exec(ctx,
		`DELETE FROM fabriq_graph_edges
		 WHERE tenant_id = $1 AND target = $2 AND rel_id = $3
		   AND ($4 = '' OR from_label = $4)
		   AND ($5 = '' OR to_label = $5)
		   AND ($6 = '' OR entity = '' OR entity = $6)
		   AND version <= $7`,
		tid, target, mut.ID, mut.FromLabel, mut.ToLabel, mut.Entity, mut.Version)
	return err
}

// memStore backs pggraph unit tests without requiring a live Postgres server.
type memStore struct {
	mu     sync.RWMutex
	graphs map[string]*cypher.Graph
}

func newMemStore() *memStore {
	return &memStore{graphs: map[string]*cypher.Graph{}}
}

func memStoreKey(tid, target string) string {
	return fmt.Sprintf("%d:%s:%s", len(tid), tid, target)
}

func (m *memStore) applyMutations(ctx context.Context, target string, muts []projection.Mutation) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	key := memStoreKey(tid, target)
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.graphs[key]
	if !ok {
		g = cypher.NewGraph()
		m.graphs[key] = g
	}
	return cypher.ApplyMutations(g, muts)
}

func (m *memStore) loadGraph(ctx context.Context, target string) (*cypher.Graph, error) {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return nil, err
	}
	key := memStoreKey(tid, target)
	m.mu.RLock()
	defer m.mu.RUnlock()
	g := m.graphs[key]
	if g == nil {
		return cypher.NewGraph(), nil
	}
	return g.Clone(), nil
}

func (m *memStore) dropTarget(ctx context.Context, target string) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	key := memStoreKey(tid, target)
	m.mu.Lock()
	delete(m.graphs, key)
	m.mu.Unlock()
	return nil
}

func (m *memStore) ping(context.Context) error { return nil }
func (m *memStore) close() error               { return nil }
