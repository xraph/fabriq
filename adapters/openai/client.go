// Package openai provides stdlib-only OpenAI-compatible Embedder and Summarizer
// adapters for core/agent. It works with OpenAI, Ollama, vLLM, LiteLLM, Gemini
// OpenAI-compatible endpoints, and Voyage without pulling external SDKs.
package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/xraph/fabriq/core/agent"
)

const (
	defaultBaseURL    = "https://api.openai.com/v1"
	defaultTimeout    = 30 * time.Second
	maxErrorBodyBytes = 512
	defaultSystemRole = "You are a precise knowledge-distillation engine. Preserve concrete IDs, numeric measurements, dates, anomalies, and contradictions. Stay within the requested token budget."
)

// EmbedConfig configures an OpenAI-compatible embedding client.
type EmbedConfig struct {
	BaseURL            string
	APIKey             string
	Model              string
	Dims               int
	SendDimensions     bool
	TruncateMatryoshka bool
	Timeout            time.Duration
	HTTPClient         *http.Client
}

// Embedder implements agent.Embedder over POST {BaseURL}/embeddings.
type Embedder struct {
	cfg    EmbedConfig
	client *http.Client
}

// NewEmbedder validates cfg and returns an Embedder.
func NewEmbedder(cfg EmbedConfig) (*Embedder, error) {
	if strings.TrimSpace(cfg.Model) == "" {
		return nil, fmt.Errorf("openai: embedder requires Model")
	}
	if cfg.Dims <= 0 {
		return nil, fmt.Errorf("openai: embedder requires positive Dims")
	}
	cfg.BaseURL = normalizeBaseURL(cfg.BaseURL)
	return &Embedder{cfg: cfg, client: resolveHTTPClient(cfg.HTTPClient, cfg.Timeout)}, nil
}

// Dims returns the configured embedding dimensionality.
func (e *Embedder) Dims() int { return e.cfg.Dims }

type embeddingRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

type embeddingResponse struct {
	Data []struct {
		Index     int       `json:"index"`
		Embedding []float64 `json:"embedding"`
	} `json:"data"`
}

// Embed calls the configured OpenAI-compatible /embeddings endpoint and returns
// vectors in input order, validating finite values and exact dimensionality.
func (e *Embedder) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	payload := embeddingRequest{Model: e.cfg.Model, Input: texts}
	if e.cfg.SendDimensions {
		payload.Dimensions = e.cfg.Dims
	}
	var resp embeddingResponse
	if err := doJSON(ctx, e.client, e.cfg.BaseURL+"/embeddings", e.cfg.APIKey, payload, &resp); err != nil {
		return nil, fmt.Errorf("openai: embed: %w", err)
	}
	if len(resp.Data) != len(texts) {
		return nil, fmt.Errorf("openai: embed: got %d embeddings for %d inputs", len(resp.Data), len(texts))
	}
	sort.Slice(resp.Data, func(i, j int) bool { return resp.Data[i].Index < resp.Data[j].Index })

	out := make([][]float32, len(texts))
	for i, item := range resp.Data {
		if item.Index != i {
			return nil, fmt.Errorf("openai: embed: non-contiguous embedding index %d at position %d", item.Index, i)
		}
		vec, err := validateVector(item.Embedding, e.cfg.Dims, e.cfg.TruncateMatryoshka)
		if err != nil {
			return nil, fmt.Errorf("openai: embed[%d]: %w", i, err)
		}
		out[i] = vec
	}
	return out, nil
}

func validateVector(vec []float64, wantDims int, truncate bool) ([]float32, error) {
	conv := make([]float32, len(vec))
	for i, x := range vec {
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return nil, fmt.Errorf("vector contains non-finite coordinate")
		}
		f := float32(x)
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return nil, fmt.Errorf("vector contains non-finite coordinate")
		}
		conv[i] = f
	}
	if len(conv) > wantDims && truncate {
		sliced := make([]float32, wantDims)
		copy(sliced, conv[:wantDims])
		normalizeL2(sliced)
		return sliced, nil
	}
	if len(conv) != wantDims {
		return nil, fmt.Errorf("dimension mismatch: model returned %d, Fabriq configured %d (enable SendDimensions or TruncateMatryoshka for Matryoshka models)", len(conv), wantDims)
	}
	return conv, nil
}

func normalizeL2(v []float32) {
	var sumSq float64
	for _, x := range v {
		sumSq += float64(x) * float64(x)
	}
	if sumSq == 0 {
		return
	}
	inv := float32(1.0 / math.Sqrt(sumSq))
	for i := range v {
		v[i] *= inv
	}
}

// SummarizeConfig configures an OpenAI-compatible chat-completions summarizer.
type SummarizeConfig struct {
	BaseURL      string
	APIKey       string
	Model        string
	SystemPrompt string
	MaxTokens    int
	Temperature  *float64
	Timeout      time.Duration
	HTTPClient   *http.Client
}

// Summarizer implements agent.Summarizer over POST {BaseURL}/chat/completions.
type Summarizer struct {
	cfg    SummarizeConfig
	client *http.Client
}

// NewSummarizer validates cfg and returns a Summarizer.
func NewSummarizer(cfg SummarizeConfig) (*Summarizer, error) {
	if strings.TrimSpace(cfg.Model) == "" {
		return nil, fmt.Errorf("openai: summarizer requires Model")
	}
	cfg.BaseURL = normalizeBaseURL(cfg.BaseURL)
	if strings.TrimSpace(cfg.SystemPrompt) == "" {
		cfg.SystemPrompt = defaultSystemRole
	}
	return &Summarizer{cfg: cfg, client: resolveHTTPClient(cfg.HTTPClient, cfg.Timeout)}, nil
}

type chatRequest struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	MaxTokens   int           `json:"max_tokens,omitempty"`
	Temperature *float64      `json:"temperature,omitempty"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatResponse struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
}

// Summarize generates a summary for one distillation node via /chat/completions.
func (s *Summarizer) Summarize(ctx context.Context, in agent.SummaryInput) (string, error) {
	maxTokens := s.cfg.MaxTokens
	if maxTokens <= 0 && in.Budget > 0 {
		maxTokens = in.Budget * 2
	}
	req := chatRequest{
		Model: s.cfg.Model,
		Messages: []chatMessage{
			{Role: "system", Content: s.cfg.SystemPrompt},
			{Role: "user", Content: buildSummaryPrompt(in)},
		},
		MaxTokens:   maxTokens,
		Temperature: s.cfg.Temperature,
	}
	var resp chatResponse
	if err := doJSON(ctx, s.client, s.cfg.BaseURL+"/chat/completions", s.cfg.APIKey, req, &resp); err != nil {
		return "", fmt.Errorf("openai: summarize: %w", err)
	}
	if len(resp.Choices) == 0 {
		return "", fmt.Errorf("openai: summarize: empty choices in response")
	}
	return strings.TrimSpace(resp.Choices[0].Message.Content), nil
}

func buildSummaryPrompt(in agent.SummaryInput) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Summarize this level-%d (%s) node in at most %d tokens.\n", in.Level, in.Kind, in.Budget)
	if in.Scope.Name != "" {
		fmt.Fprintf(&b, "Scope: %s=%s\n", in.Scope.Name, in.Scope.ID)
	}
	if in.Level == agent.LevelEntity {
		b.WriteString("Source:\n")
		b.Write(in.Raw)
		return b.String()
	}
	b.WriteString("Children:\n")
	for _, ch := range in.Children {
		fmt.Fprintf(&b, "- [%s | %s] %s\n", ch.ID, ch.Kind, ch.Summary)
	}
	return b.String()
}

func normalizeBaseURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return defaultBaseURL
	}
	return strings.TrimRight(raw, "/")
}

func resolveHTTPClient(client *http.Client, timeout time.Duration) *http.Client {
	if client != nil {
		return client
	}
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	return &http.Client{Timeout: timeout}
}

func doJSON(ctx context.Context, client *http.Client, endpoint, apiKey string, reqBody, out any) error {
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("marshal request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("http call: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
		return fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(snippet)))
	}
	if err = json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

var (
	_ agent.Embedder   = (*Embedder)(nil)
	_ agent.Summarizer = (*Summarizer)(nil)
)
