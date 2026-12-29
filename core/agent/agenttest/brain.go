// Package agenttest provides deterministic, zero-API-key test doubles and a
// one-call in-memory Brain harness for testing Fabriq AI recall, distillation,
// and guard policies under strict TDD.
package agenttest

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode"

	"github.com/xraph/fabriq/core/agent"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/fabriqtest"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// DefaultDims is the default vector dimensionality for Brain and LexicalEmbedder.
const DefaultDims = 64

// LexicalEmbedder is a deterministic, synonym-aware token-bucket embedder
// with zero external calls. It tracks invocation counts for cost assertions.
type LexicalEmbedder struct {
	dims     int
	synonyms map[string]string
	calls    atomic.Int64
}

// NewLexicalEmbedder constructs a deterministic embedder of the given
// dimensionality. Each synonym group maps all member tokens to the group's
// first token so synonyms share cosine direction.
func NewLexicalEmbedder(dims int, synonymGroups ...[]string) *LexicalEmbedder {
	if dims <= 0 {
		dims = DefaultDims
	}
	syn := make(map[string]string)
	for _, group := range synonymGroups {
		if len(group) == 0 {
			continue
		}
		canon := strings.ToLower(group[0])
		for _, word := range group {
			syn[strings.ToLower(word)] = canon
		}
	}
	return &LexicalEmbedder{dims: dims, synonyms: syn}
}

// Dims returns the configured vector dimensionality.
func (e *LexicalEmbedder) Dims() int { return e.dims }

// EmbedCalls returns how many times Embed has been invoked.
func (e *LexicalEmbedder) EmbedCalls() int64 { return e.calls.Load() }

// Embed turns each input string into an L2-normalized signed token-bucket vector.
func (e *LexicalEmbedder) Embed(_ context.Context, texts []string) ([][]float32, error) {
	e.calls.Add(1)
	out := make([][]float32, len(texts))
	for i, text := range texts {
		out[i] = e.embedOne(text)
	}
	return out, nil
}

func (e *LexicalEmbedder) embedOne(text string) []float32 {
	vec := make([]float32, e.dims)
	for _, tok := range tokenize(text) {
		if canon, ok := e.synonyms[tok]; ok {
			tok = canon
		}
		h := fnv.New32a()
		_, _ = h.Write([]byte(tok))
		sum := h.Sum32()
		bucket := int(int64(sum) % int64(e.dims))
		if sum&0x80000000 != 0 {
			vec[bucket]--
		} else {
			vec[bucket]++
		}
	}
	l2Normalize(vec)
	return vec
}

func tokenize(s string) []string {
	return strings.FieldsFunc(strings.ToLower(s), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

func l2Normalize(v []float32) {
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

func cosine(a, b []float32) float64 {
	var dot, na, nb float64
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	for i := 0; i < n; i++ {
		dot += float64(a[i]) * float64(b[i])
		na += float64(a[i]) * float64(a[i])
		nb += float64(b[i]) * float64(b[i])
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// StructuralSummarizer is a deterministic, non-LLM agent.Summarizer for tests
// and local development. It tracks Summarize call counts.
type StructuralSummarizer struct {
	calls atomic.Int64
}

// NewStructuralSummarizer creates a deterministic StructuralSummarizer.
func NewStructuralSummarizer() *StructuralSummarizer { return &StructuralSummarizer{} }

// SummarizeCalls returns how many times Summarize was called.
func (s *StructuralSummarizer) SummarizeCalls() int64 { return s.calls.Load() }

// Summarize renders L0 source text and rolls up L1/L2 child digests deterministically.
func (s *StructuralSummarizer) Summarize(_ context.Context, in agent.SummaryInput) (string, error) {
	s.calls.Add(1)
	if in.Level == agent.LevelEntity {
		raw := strings.TrimSpace(string(in.Raw))
		if raw == "" {
			return "(empty)", nil
		}
		maxChars := in.Budget * 4
		if maxChars <= 0 || maxChars > 320 {
			maxChars = 320
		}
		if len(raw) > maxChars {
			raw = raw[:maxChars]
		}
		return "Summary: " + raw, nil
	}
	parts := make([]string, 0, len(in.Children))
	for _, ch := range in.Children {
		snippet := strings.TrimSpace(ch.Summary)
		if len(snippet) > 80 {
			snippet = snippet[:80]
		}
		parts = append(parts, fmt.Sprintf("[%s] %s", ch.ID, snippet))
	}
	sort.Strings(parts)
	header := fmt.Sprintf("L%d %s (%d children)", in.Level, in.Kind, len(in.Children))
	if in.Scope.Name != "" {
		header = fmt.Sprintf("L%d %s %s=%s (%d children)", in.Level, in.Kind, in.Scope.Name, in.Scope.ID, len(in.Children))
	}
	if len(parts) == 0 {
		return header, nil
	}
	return header + ": " + strings.Join(parts, "; "), nil
}

// PolicyGuard is a deterministic two-stage agent.Guard supporting string
// redactions, term blocks, call counting, and one-shot error fault injection.
type PolicyGuard struct {
	mu         sync.Mutex
	redactions map[string]string
	blockTerms []string
	nextErr    error
	calls      atomic.Int64
}

// NewPolicyGuard builds a deterministic PolicyGuard.
func NewPolicyGuard(redactions map[string]string, blockTerms ...string) *PolicyGuard {
	cp := make(map[string]string, len(redactions))
	for k, v := range redactions {
		cp[k] = v
	}
	return &PolicyGuard{
		redactions: cp,
		blockTerms: append([]string(nil), blockTerms...),
	}
}

// FailNext injects an error returned by the next Guard invocation.
func (g *PolicyGuard) FailNext(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.nextErr = err
}

// Calls returns the total number of Guard invocations.
func (g *PolicyGuard) Calls() int64 { return g.calls.Load() }

// Guard inspects text for injected failures, blocked terms, and redactions.
func (g *PolicyGuard) Guard(_ context.Context, in agent.GuardInput) (agent.GuardResult, error) {
	g.calls.Add(1)
	g.mu.Lock()
	injected := g.nextErr
	g.nextErr = nil
	g.mu.Unlock()
	if injected != nil {
		return agent.GuardResult{}, injected
	}
	for _, term := range g.blockTerms {
		if strings.Contains(in.Text, term) {
			return agent.GuardResult{Blocked: true, Reason: "blocked term: " + term}, nil
		}
	}
	text := in.Text
	for old, repl := range g.redactions {
		text = strings.ReplaceAll(text, old, repl)
	}
	return agent.GuardResult{Text: text}, nil
}

// BrainOption configures a test Brain.
type BrainOption func(*brainOptions)

type brainOptions struct {
	dims       int
	synonyms   [][]string
	guard      agent.Guard
	distillCfg agent.DistillConfig
	toolkitCfg agent.Config
}

// WithDims overrides the default embedding dimension.
func WithDims(dims int) BrainOption {
	return func(o *brainOptions) { o.dims = dims }
}

// WithSynonyms registers synonym groups on the Brain's LexicalEmbedder.
func WithSynonyms(groups ...[]string) BrainOption {
	return func(o *brainOptions) { o.synonyms = append(o.synonyms, groups...) }
}

// WithGuard attaches a Guard to the Brain's Distiller.
func WithGuard(g agent.Guard) BrainOption {
	return func(o *brainOptions) { o.guard = g }
}

// WithDistillConfig merges custom DistillConfig tuning (VectorDims is synced automatically).
func WithDistillConfig(cfg agent.DistillConfig) BrainOption {
	return func(o *brainOptions) { o.distillCfg = cfg }
}

// WithToolkitConfig merges custom Toolkit Config tuning (VectorDims and CAS are synced).
func WithToolkitConfig(cfg agent.Config) BrainOption {
	return func(o *brainOptions) { o.toolkitCfg = cfg }
}

// Brain bundles a complete, zero-Docker, zero-API-key Fabriq AI stack for TDD.
type Brain struct {
	Registry   *registry.Registry
	World      *fabriqtest.World
	Fabric     query.Fabric
	CAS        *fabriqtest.FakeCAS
	Embedder   *LexicalEmbedder
	Summarizer *StructuralSummarizer
	Guard      agent.Guard
	Distiller  *agent.Distiller
	Toolkit    *agent.Toolkit
}

// NewBrain validates reg (auto-registering digest_node if needed) and wires
// in-memory relational/vector/search/graph/CAS stores, Distiller, and Toolkit.
func NewBrain(reg *registry.Registry, opts ...BrainOption) (*Brain, error) {
	bo := brainOptions{dims: DefaultDims}
	for _, opt := range opts {
		opt(&bo)
	}
	if err := agent.EnsureDigestEntity(reg); err != nil {
		return nil, err
	}
	if err := reg.Validate(); err != nil {
		return nil, err
	}
	w := fabriqtest.NewWorld(reg)
	fab := fabriqtest.NewFabric(w)
	cas := fabriqtest.NewFakeCAS()
	emb := NewLexicalEmbedder(bo.dims, bo.synonyms...)
	sum := NewStructuralSummarizer()

	dcfg := bo.distillCfg
	dcfg.VectorDims = bo.dims
	dist, err := agent.NewDistiller(fab, reg, emb, sum, bo.guard, cas, dcfg)
	if err != nil {
		return nil, err
	}
	tcfg := bo.toolkitCfg
	tcfg.VectorDims = bo.dims
	tcfg.CAS = cas
	tk, err := agent.NewToolkit(fab, reg, emb, tcfg)
	if err != nil {
		return nil, err
	}
	return &Brain{
		Registry:   reg,
		World:      w,
		Fabric:     fab,
		CAS:        cas,
		Embedder:   emb,
		Summarizer: sum,
		Guard:      bo.guard,
		Distiller:  dist,
		Toolkit:    tk,
	}, nil
}

// TenantCtx returns a tenant-scoped context or fails the test.
func (*Brain) TenantCtx(t testing.TB, tenantID string) context.Context {
	t.Helper()
	ctx, err := tenant.WithTenant(context.Background(), tenantID)
	if err != nil {
		t.Fatalf("agenttest: tenant context %q: %v", tenantID, err)
	}
	return ctx
}

// WriteAndSync executes an OpUpsert command, indexes vector fields, runs L0
// distillation when opted in, and refreshes the Merkle rollup tree.
func (b *Brain) WriteAndSync(ctx context.Context, entity, id string, payload any) error {
	if _, err := b.Fabric.Exec(ctx, command.Command{
		Entity:  entity,
		Op:      command.OpUpsert,
		AggID:   id,
		Payload: payload,
	}); err != nil {
		return err
	}
	ent, ok := b.Registry.Get(entity)
	if !ok {
		return fmt.Errorf("agenttest: unknown entity %q", entity)
	}
	vals, err := extractVals(ent, payload)
	if err != nil {
		return err
	}
	vals["id"] = id

	if ent.Spec.Embed != nil {
		text := joinText(ent.Spec.Embed.Text, ent.Spec.Embed.Fields, vals)
		if strings.TrimSpace(text) != "" {
			vecs, eerr := b.Embedder.Embed(ctx, []string{text})
			if eerr != nil {
				return eerr
			}
			if verr := b.World.Vector.Upsert(ctx, entity, id, vecs[0], nil); verr != nil {
				return verr
			}
		}
	}
	if ent.Spec.Distill != nil {
		if _, derr := b.Distiller.DistillL0(ctx, entity, id, vals); derr != nil {
			return derr
		}
		if _, rerr := b.Distiller.Rollup(ctx); rerr != nil {
			return rerr
		}
	}
	return nil
}

func extractVals(ent *registry.Entity, payload any) (map[string]any, error) {
	if m, ok := payload.(map[string]any); ok {
		cp := make(map[string]any, len(m))
		for k, v := range m {
			cp[k] = v
		}
		return cp, nil
	}
	return ent.Binding.ValuesByColumn(payload)
}

func joinText(fn func(map[string]any) string, fields []string, vals map[string]any) string {
	if fn != nil {
		return fn(vals)
	}
	parts := make([]string, 0, len(fields))
	for _, f := range fields {
		if v, ok := vals[f]; ok && v != nil {
			parts = append(parts, fmt.Sprintf("%v", v))
		}
	}
	return strings.Join(parts, " ")
}

var (
	_ agent.Embedder   = (*LexicalEmbedder)(nil)
	_ agent.Summarizer = (*StructuralSummarizer)(nil)
	_ agent.Guard      = (*PolicyGuard)(nil)
)
