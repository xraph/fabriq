package agent

import (
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/tenant"
)

func TestEpistemicDigest_FormatParseAndPlainTextSafety(t *testing.T) {
	in := EpistemicDigest{
		Narrative: "Pump 7 showed rising bearing temperature before replacement.",
		Claims: []EpistemicClaim{
			{
				Statement:    "Pump 7 hit 95C on Monday",
				Citations:    []Citation{{Entity: "note", ID: "n1", Version: 1}},
				ValidFrom:    "2026-12-28",
				SupersededBy: "2026-12-29 replacement",
				Confidence:   0.95,
			},
		},
		Anomalies:      []string{"95C spike exceeds 80C SLA"},
		Contradictions: []string{"n2 claims pump was offline during spike"},
	}

	raw := FormatEpistemicDigest(in)
	got, ok := ParseEpistemicDigest(raw)
	if !ok {
		t.Fatalf("expected ParseEpistemicDigest to succeed on %q", raw)
	}
	if got.Narrative != in.Narrative || len(got.Claims) != 1 || got.Claims[0].Citations[0].String() != "note:n1@v1" {
		t.Fatalf("round-trip mismatch: %+v", got)
	}
	if len(got.Anomalies) != 1 || len(got.Contradictions) != 1 {
		t.Fatalf("expected anomalies & contradictions preserved: %+v", got)
	}
	if _, ok = ParseEpistemicDigest("plain summary text"); ok {
		t.Fatal("plain text must not falsely parse as EpistemicDigest")
	}
	prompt := BuildEpistemicPrompt(SummaryInput{Level: LevelScope, Kind: KindScopeNode, Scope: ScopeRef{Name: "site", ID: "s1"}, Budget: 300})
	if !strings.Contains(prompt, "anomalies") || !strings.Contains(prompt, "contradictions") {
		t.Fatalf("prompt missing epistemic instructions: %s", prompt)
	}
}

func TestVerifyCitations_ValidStaleMissingAndTenantIsolated(t *testing.T) {
	r := distillRegistry(t)
	w := fabriqtest.NewWorld(r)
	fab := fabriqtest.NewFabric(w)
	ctxA, _ := tenant.WithTenant(t.Context(), "tenant-a")
	ctxB, _ := tenant.WithTenant(t.Context(), "tenant-b")

	res, err := fab.Exec(ctxA, command.Command{Entity: "note", Op: command.OpCreate, AggID: "n1", Payload: &tDoc{Title: "v1", Body: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	resStale, err := fab.Exec(ctxA, command.Command{Entity: "note", Op: command.OpCreate, AggID: "n2", Payload: &tDoc{Title: "v1", Body: "b"}})
	if err != nil {
		t.Fatal(err)
	}
	exp := resStale.Version
	if _, err = fab.Exec(ctxA, command.Command{Entity: "note", Op: command.OpUpdate, AggID: "n2", Payload: &tDoc{Title: "v2", Body: "b"}, ExpectedVersion: &exp}); err != nil {
		t.Fatal(err)
	}

	cits := []Citation{
		{Entity: "note", ID: res.AggID, Version: 1},
		{Entity: "note", ID: resStale.AggID, Version: 1},
		{Entity: "note", ID: "deleted-note", Version: 1},
	}
	statuses, err := VerifyCitations(ctxA, fab, r, cits)
	if err != nil {
		t.Fatalf("VerifyCitations tenant-a: %v", err)
	}
	if len(statuses) != 3 {
		t.Fatalf("want 3 statuses, got %d", len(statuses))
	}
	if statuses[0].State != CitationValid || statuses[1].State != CitationStale || statuses[1].CurrentVersion != 2 || statuses[2].State != CitationMissing {
		t.Fatalf("unexpected statuses: %+v", statuses)
	}

	// Tenant B must see tenant A's citations as missing (RLS isolation).
	other, err := VerifyCitations(ctxB, fab, r, cits[:1])
	if err != nil {
		t.Fatalf("VerifyCitations tenant-b: %v", err)
	}
	if other[0].State != CitationMissing {
		t.Fatalf("expected cross-tenant citation to be missing, got %+v", other[0])
	}
}
