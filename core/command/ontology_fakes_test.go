package command_test

import (
	"context"
	"maps"
	"sync"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// ontologyStore wraps fakeStore semantics and adds optional RowReaderTx and
// IdempotencyTx support with real rollback on transaction error.
type ontologyStore struct {
	mu       sync.Mutex
	versions map[string]int64
	rows     map[string]map[string]any
	tenants  map[string]string
	idem     map[string]command.IdempotencyRecord // "tenant/key" -> record
	outbox   []event.Envelope
	execs    []execCall
	failOn   func(env event.Envelope) error
}

func newOntologyStore() *ontologyStore {
	return &ontologyStore{
		versions: map[string]int64{},
		rows:     map[string]map[string]any{},
		tenants:  map[string]string{},
		idem:     map[string]command.IdempotencyRecord{},
	}
}

func cloneRows(src map[string]map[string]any) map[string]map[string]any {
	out := make(map[string]map[string]any, len(src))
	for k, v := range src {
		out[k] = maps.Clone(v)
	}
	return out
}

func (s *ontologyStore) InTenantTx(ctx context.Context, fn func(ctx context.Context, tx command.Tx) error) error {
	tid, err := tenant.Require(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	tx := &ontologyTx{
		s:        s,
		tenantID: tid,
		versions: maps.Clone(s.versions),
		rows:     cloneRows(s.rows),
		tenants:  maps.Clone(s.tenants),
		idem:     maps.Clone(s.idem),
	}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	s.versions = tx.versions
	s.rows = tx.rows
	s.tenants = tx.tenants
	s.idem = tx.idem
	s.outbox = append(s.outbox, tx.outbox...)
	s.execs = append(s.execs, tx.execs...)
	return nil
}

type ontologyTx struct {
	s        *ontologyStore
	tenantID string
	versions map[string]int64
	rows     map[string]map[string]any
	tenants  map[string]string
	idem     map[string]command.IdempotencyRecord
	outbox   []event.Envelope
	execs    []execCall
}

func (t *ontologyTx) CurrentVersion(_ context.Context, ent *registry.Entity, aggID string) (int64, error) {
	k := key(ent.Spec.Name, aggID)
	if owner, ok := t.tenants[k]; ok && owner != t.tenantID {
		return 0, nil
	}
	return t.versions[k], nil
}

func (t *ontologyTx) CurrentRow(_ context.Context, ent *registry.Entity, aggID string) (map[string]any, error) {
	k := key(ent.Spec.Name, aggID)
	if owner, ok := t.tenants[k]; ok && owner != t.tenantID {
		return nil, nil
	}
	row, ok := t.rows[k]
	if !ok {
		return nil, nil
	}
	return maps.Clone(row), nil
}

func (t *ontologyTx) ApplyChange(_ context.Context, ent *registry.Entity, op command.Op, aggID string, version int64, vals map[string]any) error {
	k := key(ent.Spec.Name, aggID)
	if op == command.OpDelete {
		delete(t.versions, k)
		delete(t.rows, k)
		delete(t.tenants, k)
		return nil
	}
	t.versions[k] = version
	t.rows[k] = maps.Clone(vals)
	t.tenants[k] = t.tenantID
	return nil
}

func (t *ontologyTx) AppendOutbox(_ context.Context, env event.Envelope) error {
	if t.s.failOn != nil {
		if err := t.s.failOn(env); err != nil {
			return err
		}
	}
	t.outbox = append(t.outbox, env)
	return nil
}

func (t *ontologyTx) Exec(_ context.Context, sql string, args ...any) error {
	t.execs = append(t.execs, execCall{SQL: sql, Args: args})
	return nil
}

func (t *ontologyTx) LookupIdempotency(_ context.Context, idemKey string) (command.IdempotencyRecord, bool, error) {
	rec, ok := t.idem[t.tenantID+"/"+idemKey]
	return rec, ok, nil
}

func (t *ontologyTx) RecordIdempotency(_ context.Context, rec command.IdempotencyRecord) error {
	t.idem[t.tenantID+"/"+rec.Key] = rec
	return nil
}
