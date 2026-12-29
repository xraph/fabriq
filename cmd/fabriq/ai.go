package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/xraph/forge/cli"

	"github.com/xraph/fabriq"
	"github.com/xraph/fabriq/adapters/openai"
	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
	"github.com/xraph/fabriq/domain"
	"github.com/xraph/fabriq/forgeext/agentmcp"
)

const (
	maxMCPStdioLineBytes = 4 << 20
	defaultOpenAIDims    = 768
	defaultOllamaBaseURL = "http://localhost:11434/v1"
)

type aiEnvSpec struct {
	provider   string
	baseURL    string
	apiKey     string
	embedModel string
	chatModel  string
	dimsVar    string
	dimsRaw    string
}

func resolveAIEnv(getenv func(string) string) aiEnvSpec {
	oEmbed := strings.TrimSpace(getenv("FABRIQ_OPENAI_EMBED_MODEL"))
	oChat := strings.TrimSpace(getenv("FABRIQ_OPENAI_MODEL"))
	if oEmbed != "" || oChat != "" {
		return aiEnvSpec{
			provider:   "openai",
			baseURL:    strings.TrimSpace(getenv("FABRIQ_OPENAI_BASE_URL")),
			apiKey:     strings.TrimSpace(getenv("FABRIQ_OPENAI_API_KEY")),
			embedModel: oEmbed,
			chatModel:  oChat,
			dimsVar:    "FABRIQ_OPENAI_DIMS",
			dimsRaw:    strings.TrimSpace(getenv("FABRIQ_OPENAI_DIMS")),
		}
	}
	lEmbed := strings.TrimSpace(getenv("FABRIQ_OLLAMA_EMBED_MODEL"))
	lChat := strings.TrimSpace(getenv("FABRIQ_OLLAMA_MODEL"))
	if lEmbed != "" || lChat != "" {
		base := strings.TrimSpace(getenv("FABRIQ_OLLAMA_BASE_URL"))
		if base == "" {
			base = defaultOllamaBaseURL
		}
		return aiEnvSpec{
			provider:   "ollama",
			baseURL:    base,
			apiKey:     strings.TrimSpace(getenv("FABRIQ_OLLAMA_API_KEY")),
			embedModel: lEmbed,
			chatModel:  lChat,
			dimsVar:    "FABRIQ_OLLAMA_DIMS",
			dimsRaw:    strings.TrimSpace(getenv("FABRIQ_OLLAMA_DIMS")),
		}
	}
	return aiEnvSpec{provider: "unset"}
}

// aiModelsFromEnv builds optional OpenAI-compatible Embedder and Summarizer
// clients from FABRIQ_OPENAI_* (preferred) or FABRIQ_OLLAMA_* environment
// variables. Returns (nil, nil, nil) when neither provider is configured.
func aiModelsFromEnv(getenv func(string) string) (*openai.Embedder, *openai.Summarizer, error) {
	spec := resolveAIEnv(getenv)
	if spec.provider == "unset" {
		return nil, nil, nil
	}

	var emb *openai.Embedder
	if spec.embedModel != "" {
		dims := defaultOpenAIDims
		if spec.dimsRaw != "" {
			parsed, err := strconv.Atoi(spec.dimsRaw)
			if err != nil || parsed <= 0 {
				return nil, nil, fmt.Errorf("%s must be a positive integer, got %q", spec.dimsVar, spec.dimsRaw)
			}
			dims = parsed
		}
		var err error
		emb, err = openai.NewEmbedder(openai.EmbedConfig{
			BaseURL:            spec.baseURL,
			APIKey:             spec.apiKey,
			Model:              spec.embedModel,
			Dims:               dims,
			SendDimensions:     true,
			TruncateMatryoshka: true,
		})
		if err != nil {
			return nil, nil, err
		}
	}

	var sum *openai.Summarizer
	if spec.chatModel != "" {
		var err error
		sum, err = openai.NewSummarizer(openai.SummarizeConfig{
			BaseURL: spec.baseURL,
			APIKey:  spec.apiKey,
			Model:   spec.chatModel,
		})
		if err != nil {
			return nil, nil, err
		}
	}
	return emb, sum, nil
}

func aiCommand() cli.Command {
	cmd := cli.NewCommand("ai", "AI toolkit, distillation, and local MCP commands", func(ctx cli.CommandContext) error {
		ctx.Println("usage: fabriq ai doctor|tree|mcp-stdio")
		return nil
	})

	doctor := cli.NewCommand("doctor", "Inspect AI, embedding, distillation, and graph readiness", func(_ cli.CommandContext) error {
		r := registry.New()
		if err := domain.RegisterAll(r); err != nil {
			return err
		}
		if err := agent.EnsureDigestEntity(r); err != nil {
			return err
		}
		if err := r.Validate(); err != nil {
			return err
		}
		renderAIDoctor(os.Stdout, r, os.Getenv)
		return nil
	})

	tree := cli.NewCommand("tree", "Render a tenant's context-distillation Merkle tree", func(ctx cli.CommandContext) error {
		dsn, ok := dsnFromContext(ctx)
		if !ok {
			return errMissingDSN
		}
		tenantID := strings.TrimSpace(ctx.String("tenant"))
		if tenantID == "" {
			return cliError("--tenant is required")
		}
		r := registry.New()
		if err := domain.RegisterAll(r); err != nil {
			return err
		}
		if err := agent.EnsureDigestEntity(r); err != nil {
			return err
		}
		fab, _, err := fabriq.Open(ctx.Context(), r, fabriq.Config{Postgres: fabriq.PostgresConfig{DSN: dsn}})
		if err != nil {
			return err
		}
		defer func() { _ = fab.Close() }()

		tk, err := agent.NewToolkit(fab, r, nil, agent.Config{})
		if err != nil {
			return err
		}
		tctx, err := tenant.WithTenant(ctx.Context(), tenantID)
		if err != nil {
			return err
		}
		known := map[string]string{}
		if kh := strings.TrimSpace(ctx.String("known-hash")); kh != "" {
			known[agent.TenantRootID()] = kh
		}
		lines, err := tk.Map(tctx, agent.MapRequest{Scope: strings.TrimSpace(ctx.String("scope")), KnownHashes: known})
		if err != nil {
			return err
		}
		renderMerkleTree(os.Stdout, lines)
		return nil
	})
	tree.AddFlag(cli.NewStringFlag("tenant", "t", "tenant id", ""))
	tree.AddFlag(cli.NewStringFlag("scope", "s", "optional scope_id filter", ""))
	tree.AddFlag(cli.NewStringFlag("known-hash", "", "optional known root ContentHash for diffing", ""))

	mcpStdio := cli.NewCommand("mcp-stdio", "Run a newline-delimited JSON-RPC 2.0 MCP server over stdin/stdout", func(ctx cli.CommandContext) error {
		dsn, ok := dsnFromContext(ctx)
		if !ok {
			return errMissingDSN
		}
		tenantID := strings.TrimSpace(ctx.String("tenant"))
		if tenantID == "" {
			return cliError("--tenant is required")
		}
		r := registry.New()
		if err := domain.RegisterAll(r); err != nil {
			return err
		}
		if err := agent.EnsureDigestEntity(r); err != nil {
			return err
		}
		fab, stores, err := fabriq.Open(ctx.Context(), r, fabriq.Config{Postgres: fabriq.PostgresConfig{DSN: dsn}})
		if err != nil {
			return err
		}
		defer func() { _ = fab.Close() }()

		tk, err := agent.NewToolkit(fab, r, nil, agent.Config{CAS: stores.CAS})
		if err != nil {
			return err
		}
		tctx, err := tenant.WithTenant(ctx.Context(), tenantID)
		if err != nil {
			return err
		}
		return runMCPStdio(tctx, tk, os.Stdin, os.Stdout)
	})
	mcpStdio.AddFlag(cli.NewStringFlag("tenant", "t", "tenant id", ""))

	_ = cmd.AddSubcommand(doctor)
	_ = cmd.AddSubcommand(tree)
	_ = cmd.AddSubcommand(mcpStdio)
	return cmd
}

func renderAIDoctor(out io.Writer, r *registry.Registry, getenv func(string) string) {
	_, _ = fmt.Fprintf(out, "%-16s %-8s %-8s %-10s %s\n", "Entity", "Search", "Embed", "Distill", "Graph")
	for _, ent := range r.All() {
		search := "no"
		if ent.Spec.Search.Index != "" {
			search = "yes"
		}
		embed := "no"
		if ent.Spec.Embed != nil {
			embed = "yes"
		}
		distill := "no"
		if ent.Spec.Distill != nil {
			distill = "yes"
		}
		graph := ent.Spec.GraphNode
		if graph == "" {
			graph = "-"
		}
		_, _ = fmt.Fprintf(out, "%-16s %-8s %-8s %-10s %s\n", ent.Spec.Name, search, embed, distill, graph)
	}
	_, digestOK := r.Get(agent.DigestEntity)
	dsnStatus := "unset"
	if getenv("FABRIQ_POSTGRES_DSN") != "" {
		dsnStatus = "configured"
	}
	spec := resolveAIEnv(getenv)
	model := spec.chatModel
	if model == "" {
		model = "unset"
	}
	embedModel := spec.embedModel
	if embedModel == "" {
		embedModel = "unset"
	}
	_, _ = fmt.Fprintf(out, "\ndigest_node: %v | postgres_dsn: %s | ai_provider: %s | chat_model: %s | embed_model: %s\n",
		digestOK, dsnStatus, spec.provider, model, embedModel)
}

func renderMerkleTree(out io.Writer, lines []agent.MapLine) {
	if len(lines) == 0 {
		_, _ = fmt.Fprintln(out, "(empty digest tree)")
		return
	}
	for _, ln := range lines {
		indent := strings.Repeat("  ", max(0, 2-ln.Level))
		status := "[CHANGED]"
		if ln.Unchanged {
			status = "[UNCHANGED]"
		}
		_, _ = fmt.Fprintf(out, "%s%s L%d %s content=%s sem=%s tokens=%d %s\n",
			indent, ln.ID, ln.Level, ln.Kind, ln.ContentHash, ln.SemHash, ln.Tokens, status)
	}
}

func runMCPStdio(ctx context.Context, tk *agent.Toolkit, in io.Reader, out io.Writer) error {
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 0, 64*1024), maxMCPStdioLineBytes)
	bw := bufio.NewWriter(out)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		resp := agentmcp.Dispatch(ctx, tk, []byte(line))
		if _, err := bw.Write(resp); err != nil {
			return err
		}
		if err := bw.WriteByte('\n'); err != nil {
			return err
		}
		if err := bw.Flush(); err != nil {
			return err
		}
	}
	return scanner.Err()
}
