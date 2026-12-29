package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/xraph/grove"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/agent/agenttest"
	"github.com/xraph/fabriq/core/registry"
)

type cliTestNote struct {
	grove.BaseModel `grove:"table:cli_test_notes"`
	ID              string `grove:"id,pk" json:"id"`
	TenantID        string `grove:"tenant_id,notnull" json:"tenantId"`
	Version         int64  `grove:"version,notnull" json:"version"`
	Title           string `grove:"title" json:"title"`
	Body            string `grove:"body" json:"body"`
}

func TestRenderAIDoctor_ReportsCapabilitiesAndEnv(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:      "note",
		Kind:      registry.KindAggregate,
		Model:     (*cliTestNote)(nil),
		GraphNode: "Note",
		AI:        registry.AIFields("title", "body"),
	})
	_ = agent.EnsureDigestEntity(reg)
	if err := reg.Validate(); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	env := map[string]string{
		"FABRIQ_POSTGRES_DSN": "postgres://localhost/fabriq",
		"FABRIQ_OPENAI_MODEL": "gpt-4o-mini",
	}
	renderAIDoctor(&buf, reg, func(k string) string { return env[k] })
	out := buf.String()
	for _, want := range []string{"note", "digest_node", "Search", "Embed", "Distill", "gpt-4o-mini", "configured"} {
		if !strings.Contains(out, want) {
			t.Fatalf("doctor output missing %q:\n%s", want, out)
		}
	}
}

func TestRenderMerkleTree_ShowsChangedAndUnchanged(t *testing.T) {
	var buf bytes.Buffer
	renderMerkleTree(&buf, []agent.MapLine{
		{ID: "digest:2:tenant", Level: 2, Kind: "tenant", ContentHash: "hroot", SemHash: "0000000000000001", Tokens: 50, Unchanged: false},
		{ID: "digest:1:scope:site:s1", Level: 1, Kind: "scope", Scope: "s1", ContentHash: "hscope", SemHash: "0000000000000002", Tokens: 20, Unchanged: true},
	})
	out := buf.String()
	if !strings.Contains(out, "[CHANGED]") || !strings.Contains(out, "[UNCHANGED]") || !strings.Contains(out, "digest:2:tenant") {
		t.Fatalf("unexpected tree output:\n%s", out)
	}
}

func TestRunMCPStdio_FullRoundTrip(t *testing.T) {
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name:  "note",
		Kind:  registry.KindAggregate,
		Model: (*cliTestNote)(nil),
		AI:    registry.AIFields("title", "body"),
	})
	brain, err := agenttest.NewBrain(reg)
	if err != nil {
		t.Fatal(err)
	}
	ctx := brain.TenantCtx(t, "acme")
	if err = brain.WriteAndSync(ctx, "note", "n1", &cliTestNote{Title: "Pump 7", Body: "Bearing vibration high"}); err != nil {
		t.Fatal(err)
	}

	req1 := `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	req2 := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"describe_fabric","arguments":{}}}`
	req3 := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"recall","arguments":{"query":"pump bearing","budget":4000,"entities":["note"],"format":"markdown"}}}`
	req4 := `{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"reground","arguments":{"budget":4000}}}`

	in := strings.Join([]string{req1, "", req2, req3, req4}, "\n") + "\n"
	var out bytes.Buffer
	if err = runMCPStdio(ctx, brain.Toolkit, strings.NewReader(in), &out); err != nil {
		t.Fatalf("runMCPStdio: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 JSON-RPC responses, got %d:\n%s", len(lines), out.String())
	}
	for i, line := range lines {
		var parsed map[string]any
		if uerr := json.Unmarshal([]byte(line), &parsed); uerr != nil {
			t.Fatalf("response %d invalid JSON: %v\n%s", i+1, uerr, line)
		}
		if parsed["error"] != nil {
			t.Fatalf("response %d returned error: %s", i+1, line)
		}
	}
	if !strings.Contains(lines[0], "describe_fabric") || !strings.Contains(lines[0], "reground") {
		t.Fatalf("tools/list missing new tools: %s", lines[0])
	}
	if !strings.Contains(lines[2], "## Authoritative Records") {
		t.Fatalf("recall markdown missing section header: %s", lines[2])
	}
	if !strings.Contains(lines[3], "nextCursor") {
		t.Fatalf("reground missing nextCursor: %s", lines[3])
	}
}
