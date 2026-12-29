package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/xraph/fabriq/core/blob"
	"github.com/xraph/fabriq/core/command"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/registry"
	"github.com/xraph/fabriq/core/tenant"
)

// ErrSummaryBlocked is the internal sentinel for a guard veto. DistillL0 does
// NOT return it — a blocked summary is fail-closed (changed=false, nothing
// stored) — but the rollup paths reuse it to distinguish a block from an error.
var ErrSummaryBlocked = errors.New("agent: summary blocked by guard")

// DistillObserver receives distillation events for metrics/audit. All methods
// are optional via a nil observer. Kept in core (not the worker) so the
// Prometheus dependency stays out of core/agent: the worker passes a small
// adapter that increments counters.
type DistillObserver interface {
	Summarized()     // a Summarize call was made (L0 or internal node)
	ShortCircuited() // a Merkle hash matched — the node was not re-summarized
	NodeBuilt()      // a node summary was persisted (CAS + vector + row)
	GuardBlocked()   // a guard vetoed an ingest or emit (fail-closed drop)
	Split()          // an aggregating node overflowed and was split into intermediate nodes
	Deduped()        // an L0 reused an existing summary via exact source-hash match
	GCed()           // an orphaned adaptive-depth intermediate node was garbage-collected
}

// DistillConfig tunes the Distiller. Zero values get defaults via withDefaults.
type DistillConfig struct {
	RecipeVersion string // salts ContentHash; bump to invalidate the whole tree
	VectorDims    int
	SemSeed       int64
	ClusterBits   int // top-p SemHash bits used as the cluster bucket key
	NoiseFloor    int // min members for a bucket to become a cluster node
	ProbeRadius   int // multi-probe Hamming radius for cluster membership (0 = single-bucket, today's behavior)
	FailOpenGuard bool
	Budget        int // default L0 summary token budget

	SummarizerInputBudget int              // max child-summary tokens before a node splits (adaptive depth)
	MaxFanIn              int              // max children before a node splits (adaptive depth backstop)
	ClusterSubBits        int              // prefix-bit increment per split level (Δ)
	NearDupHammingBits    int              // >0 enables tenant-scoped SemHash near-dup L0 summary reuse
	Tokenizer             func(string) int // summary token counter; nil = whitespace-word default
	Clusterer             Clusterer        // nil = default SimHashClusterer from ClusterBits/ProbeRadius
}

func (c *DistillConfig) withDefaults() {
	if c.RecipeVersion == "" {
		c.RecipeVersion = "v1"
	}
	if c.VectorDims <= 0 {
		c.VectorDims = defaultVectorDims
	}
	if c.SemSeed == 0 {
		c.SemSeed = 1
	}
	if c.ClusterBits <= 0 {
		c.ClusterBits = 12
	}
	if c.NoiseFloor <= 0 {
		c.NoiseFloor = 2
	}
	if c.ProbeRadius < 0 {
		c.ProbeRadius = 0
	}
	if c.Budget <= 0 {
		c.Budget = 256
	}
	if c.SummarizerInputBudget <= 0 {
		c.SummarizerInputBudget = 6000
	}
	if c.MaxFanIn <= 0 {
		c.MaxFanIn = 32
	}
	if c.ClusterSubBits <= 0 {
		// Default Δ=4 satisfies the design assumption: 2^ClusterSubBits ≤ MaxFanIn
		// (16 ≤ 32). When rollupGroup partitions an overflowing node it produces at
		// most 2^ClusterSubBits sub-groups, so the synthetic parent that summarizes
		// those sub-groups stays within MaxFanIn and does not itself need splitting.
		// Violating this (ClusterSubBits > log2(MaxFanIn)) is harmless — the parent
		// simply exceeds MaxFanIn and triggers another split — but defeats the intent
		// of the fan-in cap.
		c.ClusterSubBits = 4
	}
	if c.Tokenizer == nil {
		c.Tokenizer = func(s string) int { return len(strings.Fields(s)) }
	}
}

// Distiller builds and maintains a tenant's context-distillation Merkle tree.
// L0 leaves are derived from distillable source rows; internal nodes (scope,
// cluster, tenant) are produced by rollup. A ContentHash Merkle short-circuit
// keeps re-distillation cheap, and a two-stage Guard (ingest + emit) fences PII
// out of both the model and the content-addressed store.
type Distiller struct {
	fab       query.Fabric
	reg       *registry.Registry
	emb       Embedder
	sum       Summarizer
	guard     Guard
	cas       blob.CAS
	cfg       DistillConfig
	planes    [64][]float32
	obs       DistillObserver // optional; nil = no instrumentation
	clusterer Clusterer
	nearDup   *nearDupIndex
}

// SetObserver attaches an optional DistillObserver for metrics/audit. Pass nil
// to detach. Not safe to call concurrently with distillation.
func (d *Distiller) SetObserver(o DistillObserver) { d.obs = o }

// NewDistiller builds a Distiller. emb, sum, cas are required; guard is optional
// (nil = identity). The embedder's dimensionality must match the configured
// VectorDims (after defaults).
func NewDistiller(fab query.Fabric, reg *registry.Registry, emb Embedder, sum Summarizer, guard Guard, cas blob.CAS, cfg DistillConfig) (*Distiller, error) {
	if fab == nil || reg == nil {
		return nil, fmt.Errorf("agent: distiller requires Fabric and Registry")
	}
	if emb == nil || sum == nil || cas == nil {
		return nil, fmt.Errorf("agent: distiller requires Embedder, Summarizer, and CAS")
	}
	cfg.withDefaults()
	if emb.Dims() != cfg.VectorDims {
		return nil, fmt.Errorf("agent: distiller embedder dims %d != configured %d", emb.Dims(), cfg.VectorDims)
	}
	if err := ensureDistillableDigestEntity(reg); err != nil {
		return nil, fmt.Errorf("agent: auto-register %s: %w", DigestEntity, err)
	}
	clusterer := cfg.Clusterer
	if clusterer == nil {
		clusterer = NewSimHashClusterer(cfg.ClusterBits, cfg.ProbeRadius)
	}
	return &Distiller{
		fab: fab, reg: reg, emb: emb, sum: sum, guard: guard, cas: cas, cfg: cfg,
		planes:    NewSemPlanes(cfg.VectorDims, cfg.SemSeed),
		clusterer: clusterer,
		nearDup:   newNearDupIndex(),
	}, nil
}

// distillSpec returns the DistillSpec for an entity, or nil when the entity is
// unknown or not opted into distillation.
func (d *Distiller) distillSpec(entity string) *registry.DistillSpec {
	e, ok := d.reg.Get(entity)
	if !ok {
		return nil
	}
	return e.Spec.Distill
}

// DistillSpecFor returns the DistillSpec for an entity, or nil when the entity
// is unknown or not opted into distillation. Exported for the worker's
// distillable-aggregate predicate.
func (d *Distiller) DistillSpecFor(entity string) *registry.DistillSpec {
	return d.distillSpec(entity)
}

// DistillEvent distills a create/update event whose aggregate is distillable.
// It mirrors the embed worker's IndexEvent: the L0 source values come from the
// event payload (no store reload), so callers need no relational seeding.
//
// A ".deleted" event routes to DeleteL0 (returning removed/err). Otherwise it
// returns (false, nil) — a no-op — for a non-distillable aggregate or an empty
// payload, or unmarshals the payload into a column-keyed map and runs DistillL0,
// returning its changed/err.
func (d *Distiller) DistillEvent(ctx context.Context, env event.Envelope) (bool, error) {
	if d.distillSpec(env.Aggregate) == nil {
		return false, nil
	}
	if strings.HasSuffix(env.Type, ".deleted") {
		removed, err := d.DeleteL0(ctx, env.Aggregate, env.AggID)
		return removed, err
	}
	if len(env.Payload) == 0 {
		return false, nil
	}
	var vals map[string]any
	if err := json.Unmarshal(env.Payload, &vals); err != nil {
		return false, fmt.Errorf("agent: distill event %q/%s: %w", env.Aggregate, env.AggID, err)
	}
	return d.DistillL0(ctx, env.Aggregate, env.AggID, vals)
}

// distillTextFor builds the L0 source text from a row's column values. Mirrors
// embedTextFor: spec.Text overrides SourceFields when set.
func distillTextFor(spec *registry.DistillSpec, vals map[string]any) string {
	if spec.Text != nil {
		return spec.Text(vals)
	}
	parts := make([]string, 0, len(spec.SourceFields))
	for _, f := range spec.SourceFields {
		if v, ok := vals[f]; ok && v != nil {
			parts = append(parts, fmt.Sprintf("%v", v))
		}
	}
	return strings.Join(parts, " ")
}

// prepareL0 runs the L0 Merkle short-circuit, guard-ingest, summarize, and
// guard-emit for one row, returning the persistArgs (with summaryText set) and
// build=true when a node must be (re)written. build=false means skip: a
// short-circuit (unchanged source), a guard block (fail-closed), a
// non-distillable entity, an empty id, or empty source text. It performs NO
// embedding and NO persistence — the caller embeds (batched) and persists.
//
// fetchDonorVector controls whether, on an exact-dedup hit, the donor's stored
// vector is fetched and placed in args.reuseVector (allowing the single-write
// path in DistillL0 to skip its Embed call). The batched backfill path (Distill)
// passes false: it batch-embeds every pending summary and calls
// persistSummaryVec directly, so fetching the donor vector would be wasted.
// Both paths still use args.reuseSummaryHash to skip the cas.Store call.
//
//nolint:gocritic // multi-typed results; named returns would collide with body locals (args/donorText/err)
func (d *Distiller) prepareL0(ctx context.Context, entity, id string, vals map[string]any, fetchDonorVector bool) (persistArgs, string, bool, error) {
	spec := d.distillSpec(entity)
	if spec == nil {
		return persistArgs{}, "", false, nil
	}
	if id == "" {
		return persistArgs{}, "", false, fmt.Errorf("agent: distill %q: empty id", entity)
	}
	raw := distillTextFor(spec, vals)
	if strings.TrimSpace(raw) == "" {
		return persistArgs{}, "", false, nil
	}
	nodeID := L0ID(entity, id)

	newContentHash := L0ContentHash(d.cfg.RecipeVersion, SourceFieldHash(raw))
	if existing, ok, err := d.getNode(ctx, nodeID); err != nil {
		return persistArgs{}, "", false, err
	} else if ok && existing.ContentHash == newContentHash {
		if d.obs != nil {
			d.obs.ShortCircuited()
		}
		return persistArgs{}, "", false, nil
	}

	// Exact-source dedup: if another node already summarized byte-identical
	// source (same ContentHash), reuse its summary blob — skip summarize + guard
	// (an identical source yields identical guard verdicts; the donor passed both
	// stages). Still embed (caller) for this node's own vector/SemHash.
	if donor, ok, err := d.getByContentHash(ctx, newContentHash); err != nil {
		return persistArgs{}, "", false, err
	} else if ok && donor.SummaryHash != "" {
		donorText, rerr := d.retrieveSummary(ctx, donor.SummaryHash)
		if rerr != nil {
			return persistArgs{}, "", false, rerr
		}
		if d.obs != nil {
			d.obs.Deduped()
		}
		args := persistArgs{
			id: nodeID, level: LevelEntity, kind: KindEntityNode,
			sourceKind: entity, sourceID: id,
			contentHash:      newContentHash,
			reuseSummaryHash: donor.SummaryHash,
			parents:          d.l0Parents(spec, vals),
		}
		args.summaryText = donorText
		if fetchDonorVector {
			if vec, verr := d.fab.Vector().Get(ctx, DigestEntity, donor.ID); verr == nil {
				args.reuseVector = vec // skip the embed; nil on miss → re-embed
			}
		}
		return args, donorText, true, nil
	}

	gi := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardIngest, TenantID: tenantOf(ctx), Level: LevelEntity, Text: raw,
	}, d.cfg.FailOpenGuard)
	if gi.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return persistArgs{}, "", false, nil
	}

	// Optional tenant-isolated SemHash near-dup collapse (runs ONLY on the
	// already-guarded text so unguarded PII is never embedded or matched).
	donorText, donorHash, donorVec, srcSem, ndHit := d.tryNearDupReuse(ctx, entity, gi.Text, fetchDonorVector)
	if ndHit {
		args := persistArgs{
			id: nodeID, level: LevelEntity, kind: KindEntityNode,
			sourceKind: entity, sourceID: id,
			contentHash:      newContentHash,
			reuseSummaryHash: donorHash,
			reuseVector:      donorVec,
			sourceSemHash:    srcSem,
			parents:          d.l0Parents(spec, vals),
		}
		args.summaryText = donorText
		return args, donorText, true, nil
	}

	budget := spec.Budget
	if budget <= 0 {
		budget = d.cfg.Budget
	}
	if d.obs != nil {
		d.obs.Summarized()
	}
	summary, err := summarizeText(ctx, d.sum, SummaryInput{
		Level: LevelEntity, Kind: KindEntityNode, Raw: []byte(gi.Text), Budget: budget,
	})
	if err != nil {
		return persistArgs{}, "", false, fmt.Errorf("agent: summarize %q/%s: %w", entity, id, err)
	}

	ge := applyGuard(ctx, d.guard, GuardInput{
		Stage: GuardEmit, TenantID: tenantOf(ctx), Level: LevelEntity, Text: summary,
	}, d.cfg.FailOpenGuard)
	if ge.Blocked {
		if d.obs != nil {
			d.obs.GuardBlocked()
		}
		return persistArgs{}, "", false, nil
	}

	args := persistArgs{
		id: nodeID, level: LevelEntity, kind: KindEntityNode,
		sourceKind: entity, sourceID: id,
		contentHash:   newContentHash,
		sourceSemHash: srcSem,
		parents:       d.l0Parents(spec, vals),
	}
	args.summaryText = ge.Text
	return args, ge.Text, true, nil
}

// DistillL0 distills one source row into its L0 digest node. Returns changed=true
// when the node was (re)summarized and persisted; false on a Merkle
// short-circuit (unchanged source), on a guard block (fail-closed: nothing is
// stored), for non-distillable entities, or for empty source text.
func (d *Distiller) DistillL0(ctx context.Context, entity, id string, vals map[string]any) (bool, error) {
	args, _, build, err := d.prepareL0(ctx, entity, id, vals, true)
	if err != nil || !build {
		return false, err
	}
	if err := d.persistSummary(ctx, args); err != nil {
		return false, err
	}
	if d.obs != nil {
		d.obs.NodeBuilt()
	}
	return true, nil
}

// persistArgs are the inputs to persistSummary: the digest node identity, the
// already-guarded summary text, the structural ContentHash, and the parent
// scope/cluster ids to back-link.
type persistArgs struct {
	id               string
	level            int
	kind             string
	scopeName        string
	scopeID          string
	sourceKind       string
	sourceID         string
	summaryText      string
	contentHash      string
	reuseSummaryHash string
	reuseVector      []float32 // non-nil → skip the Embed call; still upserted as this node's vector
	sourceSemHash    uint64    // guarded source SemHash for near-dup index updates
	parents          []string
	children         []string // ChildIDs for internal (rollup) nodes; nil for L0 leaves
}

// persistSummary embeds the summary then persists the node (CAS + row + vector +
// parent back-links). Used by the single-write path (one summary, no batching).
// When args.reuseVector is non-nil the Embed call is skipped and the donor's
// vector is used directly (exact-source-dedup fast path).
func (d *Distiller) persistSummary(ctx context.Context, args persistArgs) error {
	vec := args.reuseVector
	if vec == nil {
		vecs, err := embedTexts(ctx, d.emb, []string{args.summaryText})
		if err != nil {
			return fmt.Errorf("agent: embed summary %s: %w", args.id, err)
		}
		if len(vecs) != 1 {
			return fmt.Errorf("agent: embed summary %s: got %d vectors for 1 input", args.id, len(vecs))
		}
		vec = vecs[0]
	}
	return d.persistSummaryVec(ctx, args, vec)
}

// persistSummaryVec persists a node whose summary has ALREADY been embedded
// (vec). It stores the summary in CAS, computes the SemHash, writes the row
// through the command plane, upserts the vector, and back-links into parents.
// Used by the batched backfill path (one Embed call per page).
func (d *Distiller) persistSummaryVec(ctx context.Context, args persistArgs, vec []float32) error {
	hash := args.reuseSummaryHash
	if hash == "" {
		stored, _, err := d.cas.Store(ctx, bytes.NewReader([]byte(args.summaryText)))
		if err != nil {
			return fmt.Errorf("agent: cas store %s: %w", args.id, err)
		}
		hash = stored
	}
	sem := FormatSemHash(SemHash(vec, d.planes))

	row := digestRow{
		ID:          args.id,
		Level:       args.level,
		Kind:        args.kind,
		ScopeName:   args.scopeName,
		ScopeID:     args.scopeID,
		SourceID:    args.sourceID,
		SourceKind:  args.sourceKind,
		SummaryHash: hash,
		ContentHash: args.contentHash,
		SemHash:     sem,
		ChildIDs:    args.children,
		ParentIDs:   args.parents,
		UpdatedAt:   time.Now().UnixNano(),
		Tokens:      int64(d.tokenize(args.summaryText)),
	}
	if err := d.upsertNode(ctx, row); err != nil {
		return err
	}
	if err := d.fab.Vector().Upsert(ctx, DigestEntity, args.id, vec, nil); err != nil {
		return fmt.Errorf("agent: vector upsert %s: %w", args.id, err)
	}
	if d.cfg.NearDupHammingBits > 0 && args.level == LevelEntity {
		d.nearDup.record(tenantOf(ctx), args.sourceKind, args.id, hash, args.sourceSemHash)
	}
	for _, pid := range args.parents {
		if err := d.linkChild(ctx, pid, args.id); err != nil {
			return err
		}
	}
	return nil
}

// l0Parents returns the scope-node parents of an L0 leaf: one ScopeID per
// declared scope whose value is present in vals. The cluster parent is assigned
// later (during rollup) once the SemHash is known, so it is NOT included here.
func (d *Distiller) l0Parents(spec *registry.DistillSpec, vals map[string]any) []string {
	parents := make([]string, 0, len(spec.Scopes))
	for _, name := range spec.Scopes {
		if v := scopeValue(vals, name); v != "" {
			parents = append(parents, ScopeID(name, v))
		}
	}
	return parents
}

// scopeValue reads a scope's value from a row: it prefers the "<name>_id"
// column, falling back to "<name>". Returns "" when neither is a non-empty
// string.
func scopeValue(vals map[string]any, name string) string {
	for _, col := range []string{name + "_id", name} {
		if v, ok := vals[col]; ok && v != nil {
			if s, ok := v.(string); ok && s != "" {
				return s
			}
		}
	}
	return ""
}

// linkChild appends childID to a parent node's ChildIDs (idempotently),
// re-upserting the parent. The parent may not exist yet (its summary is written
// during rollup); in that case linkChild is a no-op — rollup will gather
// children from the source side.
func (d *Distiller) linkChild(ctx context.Context, parentID, childID string) error {
	parent, ok, err := d.getNode(ctx, parentID)
	if err != nil {
		return err
	}
	if !ok {
		return nil // parent not materialized yet; rollup will build it
	}
	for _, c := range parent.ChildIDs {
		if c == childID {
			return nil // already linked
		}
	}
	parent.ChildIDs = append(parent.ChildIDs, childID)
	return d.upsertNode(ctx, parent)
}

// DeleteL0 removes an entity's L0 digest node: it unlinks the node from each of
// its parents' ChildIDs, deletes the digest row through the command plane, and
// removes its vector. Returns (false, nil) when the node is already gone
// (idempotent). The next Rollup re-rolls the affected parents and collapses any
// scope/cluster node that drops below the noise floor (see Rollup's cleanup pass).
func (d *Distiller) DeleteL0(ctx context.Context, entity, id string) (bool, error) {
	nodeID := L0ID(entity, id)
	node, ok, err := d.getNode(ctx, nodeID)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil // already gone
	}

	// Unlink this node from each parent's ChildIDs so the next Rollup re-rolls
	// the parent over the remaining members.
	for _, pid := range node.ParentIDs {
		parent, ok, err := d.getNode(ctx, pid)
		if err != nil {
			return false, err
		}
		if !ok {
			continue // parent already gone
		}
		filtered := filterOut(parent.ChildIDs, nodeID)
		if len(filtered) == len(parent.ChildIDs) {
			continue // not linked; nothing to rewrite
		}
		parent.ChildIDs = filtered
		if err := d.upsertNode(ctx, parent); err != nil {
			return false, err
		}
	}

	if err := d.deleteNode(ctx, nodeID); err != nil {
		return false, err
	}
	d.nearDup.remove(tenantOf(ctx), entity, nodeID)
	return true, nil
}

// deleteNode removes a digest node by id: it deletes the row through the command
// plane (OpDelete carries no payload) and removes its vector. A not-found error
// from the command plane is tolerated as already-deleted. Reused for both L0
// leaves and L1 (scope/cluster) nodes during Rollup's cleanup pass.
func (d *Distiller) deleteNode(ctx context.Context, id string) error {
	if _, err := d.fab.Exec(ctx, command.Command{
		Entity: DigestEntity,
		Op:     command.OpDelete,
		AggID:  id,
	}); err != nil {
		var nfe *fabriqerr.NotFoundError
		if !errors.Is(err, fabriqerr.ErrNotFound) && !errors.As(err, &nfe) {
			return fmt.Errorf("agent: delete digest node %s: %w", id, err)
		}
		// already deleted — fall through to vector cleanup
	}
	if err := d.fab.Vector().Delete(ctx, DigestEntity, id); err != nil {
		return fmt.Errorf("agent: vector delete %s: %w", id, err)
	}
	return nil
}

// filterOut returns ss with every occurrence of v removed, preserving order.
// Returns a new slice; the input is not mutated.
func filterOut(ss []string, v string) []string {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		if s != v {
			out = append(out, s)
		}
	}
	return out
}

// tenantOf returns the tenant id stamped on ctx (empty if unstamped).
func tenantOf(ctx context.Context) string {
	id, _ := tenant.Require(ctx)
	return id
}

// tokenize counts the tokens of a summary via the configured Tokenizer.
func (d *Distiller) tokenize(s string) int { return d.cfg.Tokenizer(s) }

// digestRow is the in-package, domain-free projection of a digest_node row.
// Exported fields let white-box tests assert on the Merkle/scope state.
type digestRow struct {
	ID          string
	Level       int
	Kind        string
	ScopeName   string
	ScopeID     string
	SourceID    string
	SourceKind  string
	SummaryHash string
	ContentHash string
	SemHash     string
	ChildIDs    []string
	ParentIDs   []string
	UpdatedAt   int64
	Tokens      int64
}

// toVals renders the row as a column-keyed map for Binding.Populate. It omits
// version and tenant_id — the command plane stamps both (tenant from ctx).
func (r digestRow) toVals() map[string]any {
	return map[string]any{
		"id":           r.ID,
		"level":        r.Level,
		"kind":         r.Kind,
		"scope_name":   r.ScopeName,
		"scope_id":     r.ScopeID,
		"source_id":    r.SourceID,
		"source_kind":  r.SourceKind,
		"summary_hash": r.SummaryHash,
		"content_hash": r.ContentHash,
		"sem_hash":     r.SemHash,
		"child_ids":    nonNilStrings(r.ChildIDs),
		"parent_ids":   nonNilStrings(r.ParentIDs),
		"updated_at":   r.UpdatedAt,
		"tokens":       r.Tokens,
	}
}

// digestRowFromVals builds a digestRow from Binding.ValuesByColumn output.
// version and tenant_id are present in the map but irrelevant to Merkle logic
// and are ignored.
func digestRowFromVals(m map[string]any) digestRow {
	return digestRow{
		ID:          asString(m["id"]),
		Level:       asInt(m["level"]),
		Kind:        asString(m["kind"]),
		ScopeName:   asString(m["scope_name"]),
		ScopeID:     asString(m["scope_id"]),
		SourceID:    asString(m["source_id"]),
		SourceKind:  asString(m["source_kind"]),
		SummaryHash: asString(m["summary_hash"]),
		ContentHash: asString(m["content_hash"]),
		SemHash:     asString(m["sem_hash"]),
		ChildIDs:    asStrings(m["child_ids"]),
		ParentIDs:   asStrings(m["parent_ids"]),
		UpdatedAt:   asInt64(m["updated_at"]),
		Tokens:      asInt64(m["tokens"]),
	}
}

// nonNilStrings returns an empty (non-nil) slice for a nil input so the
// JSONB NOT NULL columns fabriq_digest_nodes.child_ids / parent_ids receive '[]'
// rather than SQL NULL. Read-back stays []string (asStrings-compatible).
func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// getNode reads a digest_node row by id, returning (zero, false, nil) when the
// row is absent within the tenant's scope.
func (d *Distiller) getNode(ctx context.Context, id string) (digestRow, bool, error) {
	ent, ok := d.reg.Get(DigestEntity)
	if !ok {
		return digestRow{}, false, fmt.Errorf("agent: %q not registered", DigestEntity)
	}
	model := ent.Binding.NewModel()
	if err := d.fab.Relational().Get(ctx, DigestEntity, id, model); err != nil {
		var nfe *fabriqerr.NotFoundError
		if errors.Is(err, fabriqerr.ErrNotFound) || errors.As(err, &nfe) {
			return digestRow{}, false, nil
		}
		return digestRow{}, false, err
	}
	vals, err := ent.Binding.ValuesByColumn(model)
	if err != nil {
		return digestRow{}, false, err
	}
	return digestRowFromVals(vals), true, nil
}

// getByContentHash returns any existing digest node (this tenant) whose
// ContentHash equals the argument — used by exact-source dedup to reuse a
// summary. Returns (zero,false,nil) when none exists.
func (d *Distiller) getByContentHash(ctx context.Context, contentHash string) (digestRow, bool, error) {
	ent, ok := d.reg.Get(DigestEntity)
	if !ok {
		return digestRow{}, false, fmt.Errorf("agent: %q not registered", DigestEntity)
	}
	q := query.ListQuery{Where: query.Where{query.Eq("content_hash", contentHash)}, Limit: mapBatch}
	mt := ent.Binding.ModelType()
	slicePtr := reflect.New(reflect.SliceOf(mt))
	if err := d.fab.Relational().List(ctx, DigestEntity, q, slicePtr.Interface()); err != nil {
		return digestRow{}, false, err
	}
	slice := slicePtr.Elem()
	for i := 0; i < slice.Len(); i++ {
		vals, err := ent.Binding.ValuesByColumn(slice.Index(i).Interface())
		if err != nil {
			return digestRow{}, false, err
		}
		row := digestRowFromVals(vals)
		if isLensNodeID(row.ID) {
			continue
		}
		return row, true, nil
	}
	return digestRow{}, false, nil
}

// upsertNode writes a digest_node row through the command plane using the
// registry's type-erased model primitives. A map payload is rejected by the
// command plane for a typed entity, so the row is materialized into the
// registered model via Binding.Populate. version and tenant_id are stamped by
// the command plane (tenant from ctx) and must not be in toVals().
func (d *Distiller) upsertNode(ctx context.Context, row digestRow) error {
	ent, ok := d.reg.Get(DigestEntity)
	if !ok {
		return fmt.Errorf("agent: %q not registered", DigestEntity)
	}
	model := ent.Binding.NewModel()
	if err := ent.Binding.Populate(model, row.toVals()); err != nil {
		return fmt.Errorf("agent: populate digest node %s: %w", row.ID, err)
	}
	if _, err := d.fab.Exec(ctx, command.Command{
		Entity:  DigestEntity,
		Op:      command.OpUpsert,
		AggID:   row.ID,
		Payload: model,
	}); err != nil {
		return fmt.Errorf("agent: upsert digest node %s: %w", row.ID, err)
	}
	return nil
}

// --- value coercion helpers (ValuesByColumn returns interface-typed fields) --

func asString(v any) string {
	if v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

func asInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	}
	return 0
}

func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

func asStrings(v any) []string {
	if s, ok := v.([]string); ok {
		if len(s) == 0 {
			return nil
		}
		cp := make([]string, len(s))
		copy(cp, s)
		return cp
	}
	return nil
}

// distillBatch is the page size used by Distill. A package-level var (not
// const) so tests can reduce it to exercise the multi-page loop.
var distillBatch = 200

// BackfillReport summarises one Distill pass over the tenant in ctx.
type BackfillReport struct {
	Entities int // number of distillable entities enumerated
	Rows     int // total source rows seen across all entities
	Built    int // L0 nodes that were (re)summarized and persisted (changed=true)
}

// Distill performs a per-tenant backfill/rebuild of the context-distillation
// Merkle tree. For every registered entity that has a DistillSpec it pages
// through all source rows (Reindex-style) and calls DistillL0 per row, then
// calls Rollup once to rebuild the L1/L2 backbone.
//
// Distill is tenant-scoped: it operates on the tenant present in ctx (RLS).
// Call once per tenant for a full cluster-wide rebuild.
func (d *Distiller) Distill(ctx context.Context) (BackfillReport, error) {
	var rep BackfillReport

	for _, e := range d.reg.All() {
		if e.Spec.Distill == nil {
			continue
		}
		rep.Entities++

		ent, ok := d.reg.Get(e.Spec.Name)
		if !ok {
			continue
		}

		batch := distillBatch
		for offset := 0; ; offset += batch {
			rows, err := listEntityVals(ctx, d.fab.Relational(), ent, batch, offset)
			if err != nil {
				return rep, fmt.Errorf("agent: distill %q list: %w", e.Spec.Name, err)
			}
			pendingArgs := make([]persistArgs, 0, len(rows))
			pendingText := make([]string, 0, len(rows))
			for _, vals := range rows {
				id, _ := vals["id"].(string)
				if id == "" {
					continue
				}
				rep.Rows++
				args, text, build, perr := d.prepareL0(ctx, e.Spec.Name, id, vals, false)
				if perr != nil {
					return rep, fmt.Errorf("agent: distill %q/%s: %w", e.Spec.Name, id, perr)
				}
				if !build {
					continue
				}
				pendingArgs = append(pendingArgs, args)
				pendingText = append(pendingText, text)
			}
			if len(pendingText) > 0 {
				vecs, eerr := embedTexts(ctx, d.emb, pendingText)
				if eerr != nil {
					return rep, fmt.Errorf("agent: distill %q embed: %w", e.Spec.Name, eerr)
				}
				if len(vecs) != len(pendingText) {
					return rep, fmt.Errorf("agent: distill %q: embedder returned %d vectors for %d inputs", e.Spec.Name, len(vecs), len(pendingText))
				}
				for i := range pendingArgs {
					if perr := d.persistSummaryVec(ctx, pendingArgs[i], vecs[i]); perr != nil {
						return rep, fmt.Errorf("agent: distill %q/%s: %w", e.Spec.Name, pendingArgs[i].id, perr)
					}
					if d.obs != nil {
						d.obs.NodeBuilt()
					}
					rep.Built++
				}
			}
			if len(rows) < batch {
				break
			}
		}
	}

	if _, err := d.Rollup(ctx); err != nil {
		return rep, fmt.Errorf("agent: distill rollup: %w", err)
	}
	return rep, nil
}
