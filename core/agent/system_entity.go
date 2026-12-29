package agent

import (
	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/registry"
)

// DigestNode is the system entity backing the per-tenant context-distillation
// Merkle tree (table fabriq_digest_nodes). It matches domain.DigestNode column
// for column so apps using distillation no longer need to import the example
// domain package just to register digest_node.
type DigestNode struct {
	grove.BaseModel `grove:"table:fabriq_digest_nodes"`

	ID         string `grove:"id,pk"             json:"id"`
	TenantID   string `grove:"tenant_id,notnull" json:"tenantId"`
	Version    int64  `grove:"version,notnull"   json:"version"`
	Level      int    `grove:"level,notnull"     json:"level"`
	Kind       string `grove:"kind,notnull"      json:"kind"`
	ScopeName  string `grove:"scope_name"        json:"scopeName"`
	ScopeID    string `grove:"scope_id"          json:"scopeId"`
	SourceID   string `grove:"source_id"         json:"sourceId"`
	SourceKind string `grove:"source_kind"       json:"sourceKind"`

	SummaryHash string `grove:"summary_hash" json:"summaryHash"`
	ContentHash string `grove:"content_hash" json:"contentHash"`
	SemHash     string `grove:"sem_hash"     json:"semHash"`

	ChildIDs  []string `grove:"child_ids"  json:"childIds"`
	ParentIDs []string `grove:"parent_ids" json:"parentIds"`
	UpdatedAt int64    `grove:"updated_at" json:"updatedAt"`
	Tokens    int64    `grove:"tokens"     json:"tokens"`
}

// DigestNodeSpec returns the canonical registry EntitySpec for digest_node.
func DigestNodeSpec() registry.EntitySpec {
	return registry.EntitySpec{
		Name:      DigestEntity,
		Kind:      registry.KindAggregate,
		Model:     (*DigestNode)(nil),
		GraphNode: "DigestNode",
		Subscribe: []registry.Scope{registry.ByID, registry.ByTenant},
	}
}

// EnsureDigestEntity registers the system digest_node entity if it is not
// already registered. It is safe to call repeatedly and coexists cleanly with
// an existing domain.DigestNode registration.
func EnsureDigestEntity(reg *registry.Registry) error {
	if _, ok := reg.Get(DigestEntity); ok {
		return nil
	}
	if err := reg.Register(DigestNodeSpec()); err != nil {
		// Tolerate concurrent registration of digest_node.
		if _, ok := reg.Get(DigestEntity); ok {
			return nil
		}
		return err
	}
	return nil
}

// ensureDistillableDigestEntity auto-registers digest_node only when at least
// one entity in reg opts into distillation.
func ensureDistillableDigestEntity(reg *registry.Registry) error {
	for _, e := range reg.All() {
		if e.Spec.Distill != nil {
			return EnsureDigestEntity(reg)
		}
	}
	return nil
}
