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

func TestAIModelsFromEnv_UnsetAndConfigured(t *testing.T) {
	// Unset returns nil, nil, nil.
	emb, sum, err := aiModelsFromEnv(func(string) string { return "" })
	if err != nil {
		t.Fatalf("unset error: %v", err)
	}
	if emb != nil || sum != nil {
		t.Fatalf("expected nil models when unset, got emb=%v sum=%v", emb, sum)
	}

	// Configured builds OpenAI-compatible Embedder and Summarizer with custom dims.
	env := map[string]string{
		"FABRIQ_OPENAI_API_KEY":     "sk-test",
		"FABRIQ_OPENAI_BASE_URL":    "http://localhost:11434/v1",
		"FABRIQ_OPENAI_EMBED_MODEL": "nomic-embed-text",
		"FABRIQ_OPENAI_MODEL":       "llama3.2",
		"FABRIQ_OPENAI_DIMS":        "512",
	}
	emb, sum, err = aiModelsFromEnv(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("configured error: %v", err)
	}
	if emb == nil || emb.Dims() != 512 {
		t.Fatalf("expected embedder with dims=512, got %v", emb)
	}
	if sum == nil {
		t.Fatal("expected non-nil summarizer")
	}

	// Default dims is 768 when FABRIQ_OPENAI_DIMS is unset.
	delete(env, "FABRIQ_OPENAI_DIMS")
	emb, _, err = aiModelsFromEnv(func(k string) string { return env[k] })
	if err != nil {
		t.Fatalf("default dims error: %v", err)
	}
	if emb == nil || emb.Dims() != 768 {
		t.Fatalf("expected default dims=768, got %v", emb)
	}

	// Invalid dims returns error naming FABRIQ_OPENAI_DIMS.
	env["FABRIQ_OPENAI_DIMS"] = "not-a-number"
	if _, _, err = aiModelsFromEnv(func(k string) string { return env[k] }); err == nil || !strings.Contains(err.Error(), "FABRIQ_OPENAI_DIMS") {
		t.Fatalf("expected FABRIQ_OPENAI_DIMS error, got %v", err)
	}
}

func TestAIModelsFromEnv_OllamaAndPrecedence(t *testing.T) {
	// Ollama fallback when no FABRIQ_OPENAI_* vars are set.
	ollamaEnv := map[string]string{
		"FABRIQ_OLLAMA_EMBED_MODEL": "nomic-embed-text",
		"FABRIQ_OLLAMA_MODEL":       "llama3.2",
	}
	emb, sum, err := aiModelsFromEnv(func(k string) string { return ollamaEnv[k] })
	if err != nil {
		t.Fatalf("ollama fallback error: %v", err)
	}
	if emb == nil || emb.Dims() != 768 {
		t.Fatalf("expected ollama embedder with default dims=768, got %v", emb)
	}
	if sum == nil {
		t.Fatal("expected ollama summarizer")
	}

	// Custom FABRIQ_OLLAMA_DIMS and invalid dims error.
	ollamaEnv["FABRIQ_OLLAMA_DIMS"] = "384"
	ollamaEnv["FABRIQ_OLLAMA_BASE_URL"] = "http://127.0.0.1:11434/v1"
	emb, _, err = aiModelsFromEnv(func(k string) string { return ollamaEnv[k] })
	if err != nil || emb == nil || emb.Dims() != 384 {
		t.Fatalf("expected ollama dims=384, got emb=%v err=%v", emb, err)
	}
	ollamaEnv["FABRIQ_OLLAMA_DIMS"] = "0"
	if _, _, err = aiModelsFromEnv(func(k string) string { return ollamaEnv[k] }); err == nil || !strings.Contains(err.Error(), "FABRIQ_OLLAMA_DIMS") {
		t.Fatalf("expected FABRIQ_OLLAMA_DIMS error, got %v", err)
	}

	// Doctor reports active provider name and models.
	reg := registry.New()
	reg.MustRegister(registry.EntitySpec{
		Name: "note", Kind: registry.KindAggregate, Model: (*cliTestNote)(nil),
		AI: registry.AIFields("title", "body"),
	})
	_ = agent.EnsureDigestEntity(reg)
	_ = reg.Validate()

	ollamaEnv["FABRIQ_OLLAMA_DIMS"] = "768"
	var buf bytes.Buffer
	renderAIDoctor(&buf, reg, func(k string) string { return ollamaEnv[k] })
	out := buf.String()
	for _, want := range []string{"ai_provider: ollama", "llama3.2", "nomic-embed-text"} {
		if !strings.Contains(out, want) {
			t.Fatalf("doctor output missing %q:\n%s", want, out)
		}
	}

	// FABRIQ_OPENAI_* takes precedence over FABRIQ_OLLAMA_*.
	both := map[string]string{
		"FABRIQ_OPENAI_MODEL":       "gpt-4o-mini",
		"FABRIQ_OPENAI_EMBED_MODEL": "text-embedding-3-small",
		"FABRIQ_OPENAI_DIMS":        "512",
		"FABRIQ_OLLAMA_MODEL":       "llama3.2",
		"FABRIQ_OLLAMA_EMBED_MODEL": "nomic-embed-text",
		"FABRIQ_OLLAMA_DIMS":        "384",
	}
	emb, sum, err = aiModelsFromEnv(func(k string) string { return both[k] })
	if err != nil || emb == nil || emb.Dims() != 512 || sum == nil {
		t.Fatalf("expected openai precedence (dims=512), got emb=%v sum=%v err=%v", emb, sum, err)
	}
	buf.Reset()
	renderAIDoctor(&buf, reg, func(k string) string { return both[k] })
	if !strings.Contains(buf.String(), "ai_provider: openai") || !strings.Contains(buf.String(), "gpt-4o-mini") {
		t.Fatalf("expected openai in doctor output:\n%s", buf.String())
	}
}
