package agent

import (
	"context"
	"fmt"
	"strings"

	"github.com/xraph/fabriq/core/query"
)

// SemanticWatchOptions configures Toolkit.WatchSemantic drift filtering.
type SemanticWatchOptions struct {
	Scope          string
	MinHammingBits int // 0..64; 0 emits every ContentHash change
	IncludeSummary bool
}

// SemanticDriftEvent is emitted when a digest node's meaning shifts by at
// least MinHammingBits (or when a tracked node is created or deleted).
type SemanticDriftEvent struct {
	NodeID          string `json:"nodeId"`
	Level           int    `json:"level"`
	Kind            string `json:"kind"`
	Scope           string `json:"scope,omitempty"`
	PrevContentHash string `json:"prevContentHash,omitempty"`
	ContentHash     string `json:"contentHash,omitempty"`
	PrevSemHash     string `json:"prevSemHash,omitempty"`
	SemHash         string `json:"semHash,omitempty"`
	HammingBits     int    `json:"hammingBits"`
	Deleted         bool   `json:"deleted,omitempty"`
	Summary         string `json:"summary,omitempty"`
}

type nodeFingerprint struct {
	contentHash string
	semHash     string
	level       int
	kind        string
	scope       string
}

// WatchSemantic subscribes to digest_node changes and emits SemanticDriftEvent
// only when a node's ContentHash changes AND its SemHash drifts by at least
// opts.MinHammingBits (brand-new nodes report HammingBits=64).
func (t *Toolkit) WatchSemantic(ctx context.Context, opts SemanticWatchOptions) (<-chan SemanticDriftEvent, error) {
	if opts.MinHammingBits < 0 || opts.MinHammingBits > 64 {
		return nil, fmt.Errorf("agent: MinHammingBits must be in [0, 64], got %d", opts.MinHammingBits)
	}
	lines, err := t.Map(ctx, MapRequest{Scope: opts.Scope})
	if err != nil {
		return nil, fmt.Errorf("agent: watch semantic baseline: %w", err)
	}
	baseline := make(map[string]nodeFingerprint, len(lines))
	for _, ln := range lines {
		baseline[ln.ID] = nodeFingerprint{
			contentHash: ln.ContentHash,
			semHash:     ln.SemHash,
			level:       ln.Level,
			kind:        ln.Kind,
			scope:       ln.Scope,
		}
	}

	deltas, err := t.Watch(ctx, query.SubscribeScope{Entity: DigestEntity, Scope: "tenant"})
	if err != nil {
		return nil, fmt.Errorf("agent: watch semantic subscribe: %w", err)
	}

	out := make(chan SemanticDriftEvent, 16)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-deltas:
				if !ok {
					return
				}
				if d.Aggregate != "" && d.Aggregate != DigestEntity {
					continue
				}
				ev, emit := t.evaluateSemanticDelta(ctx, d, baseline, opts)
				if !emit {
					continue
				}
				select {
				case out <- ev:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	return out, nil
}

func (t *Toolkit) evaluateSemanticDelta(ctx context.Context, d query.Delta, baseline map[string]nodeFingerprint, opts SemanticWatchOptions) (SemanticDriftEvent, bool) {
	if strings.HasSuffix(d.Type, ".deleted") {
		prev, existed := baseline[d.AggID]
		if !existed {
			return SemanticDriftEvent{}, false
		}
		delete(baseline, d.AggID)
		return SemanticDriftEvent{
			NodeID:          d.AggID,
			Level:           prev.level,
			Kind:            prev.kind,
			Scope:           prev.scope,
			PrevContentHash: prev.contentHash,
			PrevSemHash:     prev.semHash,
			Deleted:         true,
		}, true
	}

	row, ok, err := t.getDigestRow(ctx, d.AggID)
	if err != nil || !ok {
		return SemanticDriftEvent{}, false
	}
	if opts.Scope != "" && row.ID != TenantRootID() && row.ScopeID != opts.Scope {
		return SemanticDriftEvent{}, false
	}

	prev, existed := baseline[row.ID]
	if existed && prev.contentHash == row.ContentHash {
		return SemanticDriftEvent{}, false
	}

	hamming := 64
	if existed && prev.semHash != "" && row.SemHash != "" {
		ps, pe := ParseSemHash(prev.semHash)
		cs, ce := ParseSemHash(row.SemHash)
		if pe == nil && ce == nil {
			hamming = HammingDistance(ps, cs)
		}
	}
	baseline[row.ID] = nodeFingerprint{
		contentHash: row.ContentHash,
		semHash:     row.SemHash,
		level:       row.Level,
		kind:        row.Kind,
		scope:       row.ScopeID,
	}

	if opts.MinHammingBits > 0 && hamming < opts.MinHammingBits {
		return SemanticDriftEvent{}, false
	}

	ev := SemanticDriftEvent{
		NodeID:          row.ID,
		Level:           row.Level,
		Kind:            row.Kind,
		Scope:           row.ScopeID,
		PrevContentHash: prev.contentHash,
		ContentHash:     row.ContentHash,
		PrevSemHash:     prev.semHash,
		SemHash:         row.SemHash,
		HammingBits:     hamming,
	}
	if opts.IncludeSummary {
		if txt, rerr := t.retrieveSummary(ctx, row.SummaryHash); rerr == nil {
			ev.Summary = txt
		}
	}
	return ev, true
}
