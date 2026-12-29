package agenttest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/registry"
)

type testNote struct {
	grove.BaseModel `grove:"table:agenttest_notes"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenantId"`
	Version         int64  `grove:"version,notnull" json:"version"`
	SiteID          string `grove:"site_id" json:"siteId"`
	Title           string `grove:"title" json:"title"`
	Body            string `grove:"body" json:"body"`
}

func TestLexicalEmbedder_SynonymSimilarityAndDeterminism(t *testing.T) {
	emb := NewLexicalEmbedder(64, []string{"overheating", "hot", "thermal"})
	vecs, err := emb.Embed(context.Background(), []string{
		"pump overheating alert",
		"pump hot warning",
		"invoice billing schedule",
	})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if emb.EmbedCalls() != 1 {
		t.Fatalf("expected 1 embed call, got %d", emb.EmbedCalls())
	}
	simSyn := cosine(vecs[0], vecs[1])
	simDiff := cosine(vecs[0], vecs[2])
	if simSyn <= simDiff || simSyn < 0.4 {
		t.Fatalf("expected synonym cosine > unrelated cosine, got syn=%.3f diff=%.3f", simSyn, simDiff)
	}
}

func TestBrain_WriteAndSyncRecallAndGuardRedaction(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "note",
		Kind:      registry.KindAggregate,
		Model:     (*testNote)(nil),
		Subscribe: []registry.Scope{registry.ByID, registry.ByField("site", "site_id"), registry.ByTenant},
		AI:        registry.AIFields("title", "body"),
	})

	guard := NewPolicyGuard(map[string]string{"SECRET-123": "[REDACTED]"}, "FORBIDDEN_PAYLOAD")
	brain, err := NewBrain(reg, WithGuard(guard), WithSynonyms([]string{"overheating", "hot"}))
	if err != nil {
		t.Fatalf("NewBrain: %v", err)
	}
	ctx := brain.TenantCtx(t, "acme")

	if err = brain.WriteAndSync(ctx, "note", "n1", &testNote{
		SiteID: "site-1",
		Title:  "Pump 7 hot",
		Body:   "Contact owner SECRET-123 immediately",
	}); err != nil {
		t.Fatalf("WriteAndSync n1: %v", err)
	}
	if err = brain.WriteAndSync(ctx, "note", "n2", &testNote{
		SiteID: "site-1",
		Title:  "Blocked",
		Body:   "Contains FORBIDDEN_PAYLOAD",
	}); err != nil {
		t.Fatalf("WriteAndSync n2: %v", err)
	}

	view, err := brain.Toolkit.Digest(ctx, agent.L0ID("note", "n1"))
	if err != nil {
		t.Fatalf("Digest n1: %v", err)
	}
	if strings.Contains(view.Summary, "SECRET-123") || !strings.Contains(view.Summary, "[REDACTED]") {
		t.Fatalf("expected guard redaction in summary, got %q", view.Summary)
	}
	if _, err = brain.Toolkit.Digest(ctx, agent.L0ID("note", "n2")); err == nil {
		t.Fatal("expected blocked note digest not to be persisted")
	}

	pack, err := brain.Toolkit.Recall(ctx, agent.RecallRequest{
		Query: "overheating pump", Budget: 4000, Entities: []string{"note"},
	})
	if err != nil {
		t.Fatalf("Recall: %v", err)
	}
	if len(pack.Items) == 0 || pack.Items[0].ID != "n1" {
		t.Fatalf("expected n1 first in recall, got %+v", pack.Items)
	}

	// Fault injection on guard stays fail-closed.
	guard.FailNext(errors.New("policy outage"))
	if err = brain.WriteAndSync(ctx, "note", "n3", &testNote{SiteID: "site-1", Title: "Outage test", Body: "x"}); err != nil {
		t.Fatalf("WriteAndSync n3: %v", err)
	}
	if _, err = brain.Toolkit.Digest(ctx, agent.L0ID("note", "n3")); err == nil {
		t.Fatal("expected fail-closed guard outage not to persist digest n3")
	}
}
