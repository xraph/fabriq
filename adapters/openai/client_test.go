package openai

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/agent"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func fakeClient(fn func(r *http.Request) (int, string)) *http.Client {
	return &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			status, body := fn(r)
			return &http.Response{
				StatusCode: status,
				Header:     make(http.Header),
				Body:       io.NopCloser(bytes.NewBufferString(body)),
				Request:    r,
			}, nil
		}),
	}
}

func TestEmbedder_BatchOrderingAndAuthHeader(t *testing.T) {
	client := fakeClient(func(r *http.Request) (int, string) {
		if r.URL.Path != "/embeddings" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer test-key" {
			t.Fatalf("missing bearer token: %q", r.Header.Get("Authorization"))
		}
		var req map[string]any
		_ = json.NewDecoder(r.Body).Decode(&req)
		if req["model"] != "text-embedding-3-small" {
			t.Fatalf("unexpected model: %v", req["model"])
		}
		// Return out-of-order indices to verify sorting.
		return http.StatusOK, `{"data":[{"index":1,"embedding":[0,1,0]},{"index":0,"embedding":[1,0,0]}]}`
	})

	emb, err := NewEmbedder(EmbedConfig{
		BaseURL:    "https://example.test",
		APIKey:     "test-key",
		Model:      "text-embedding-3-small",
		Dims:       3,
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("NewEmbedder: %v", err)
	}
	vecs, err := emb.Embed(context.Background(), []string{"first", "second"})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(vecs) != 2 || vecs[0][0] != 1 || vecs[1][1] != 1 {
		t.Fatalf("unexpected ordered vectors: %+v", vecs)
	}
}

func TestEmbedder_MatryoshkaTruncateAndNormalize(t *testing.T) {
	client := fakeClient(func(_ *http.Request) (int, string) {
		return http.StatusOK, `{"data":[{"index":0,"embedding":[3,4,9,10]}]}`
	})

	emb, err := NewEmbedder(EmbedConfig{
		BaseURL:            "https://example.test",
		Model:              "m",
		Dims:               2,
		TruncateMatryoshka: true,
		HTTPClient:         client,
	})
	if err != nil {
		t.Fatalf("NewEmbedder: %v", err)
	}
	vecs, err := emb.Embed(context.Background(), []string{"a"})
	if err != nil {
		t.Fatalf("Embed: %v", err)
	}
	if len(vecs[0]) != 2 {
		t.Fatalf("want 2 dims, got %d", len(vecs[0]))
	}
	if math.Abs(float64(vecs[0][0]-0.6)) > 1e-5 || math.Abs(float64(vecs[0][1]-0.8)) > 1e-5 {
		t.Fatalf("expected L2-normalized [0.6, 0.8], got %v", vecs[0])
	}
}

func TestEmbedder_RejectsDimensionMismatchAndBadNumbersAndHTTPStatus(t *testing.T) {
	t.Run("dimension mismatch", func(t *testing.T) {
		client := fakeClient(func(_ *http.Request) (int, string) {
			return http.StatusOK, `{"data":[{"index":0,"embedding":[1,2,3,4]}]}`
		})
		emb, _ := NewEmbedder(EmbedConfig{BaseURL: "https://example.test", Model: "m", Dims: 2, HTTPClient: client})
		_, err := emb.Embed(context.Background(), []string{"x"})
		if err == nil || !strings.Contains(err.Error(), "Matryoshka") {
			t.Fatalf("expected actionable dim mismatch error, got %v", err)
		}
	})

	t.Run("non-finite float", func(t *testing.T) {
		client := fakeClient(func(_ *http.Request) (int, string) {
			return http.StatusOK, `{"data":[{"index":0,"embedding":[1e300,0]}]}`
		})
		emb, _ := NewEmbedder(EmbedConfig{BaseURL: "https://example.test", Model: "m", Dims: 2, HTTPClient: client})
		_, err := emb.Embed(context.Background(), []string{"x"})
		if err == nil || !strings.Contains(err.Error(), "non-finite") {
			t.Fatalf("expected non-finite error, got %v", err)
		}
	})

	t.Run("http 429", func(t *testing.T) {
		client := fakeClient(func(_ *http.Request) (int, string) {
			return http.StatusTooManyRequests, `{"error":"rate limited"}`
		})
		emb, _ := NewEmbedder(EmbedConfig{BaseURL: "https://example.test", Model: "m", Dims: 2, HTTPClient: client})
		_, err := emb.Embed(context.Background(), []string{"x"})
		if err == nil || !strings.Contains(err.Error(), "429") {
			t.Fatalf("expected 429 error, got %v", err)
		}
	})
}

func TestSummarizer_ChatCompletions(t *testing.T) {
	client := fakeClient(func(r *http.Request) (int, string) {
		if r.URL.Path != "/chat/completions" {
			t.Fatalf("unexpected path %q", r.URL.Path)
		}
		return http.StatusOK, `{"choices":[{"message":{"content":"  Pump 7 overheating at Site 1.  "}}]}`
	})

	sum, err := NewSummarizer(SummarizeConfig{
		BaseURL:    "https://example.test",
		APIKey:     "k",
		Model:      "gpt-4o-mini",
		HTTPClient: client,
	})
	if err != nil {
		t.Fatalf("NewSummarizer: %v", err)
	}
	out, err := sum.Summarize(context.Background(), agent.SummaryInput{
		Level:  agent.LevelEntity,
		Kind:   agent.KindEntityNode,
		Raw:    []byte("Pump 7 temp=95C"),
		Budget: 128,
	})
	if err != nil {
		t.Fatalf("Summarize: %v", err)
	}
	if out != "Pump 7 overheating at Site 1." {
		t.Fatalf("unexpected summary %q", out)
	}
}
