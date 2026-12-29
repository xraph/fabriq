package agent

import (
	"math"
	"sort"
)

// topScoredSeeds returns the top n fused candidates preserving their pre-fused
// RRF scores for specificity-weighted graph expansion (n<=0 returns all).
func topScoredSeeds(fused []scoredRef, n int) []scoredRef {
	limit := len(fused)
	if n > 0 && n < limit {
		limit = n
	}
	out := make([]scoredRef, limit)
	copy(out, fused[:limit])
	return out
}

// hubPenaltyWeight computes a HippoRAG-inspired specificity weight: neighbors
// discovered through a high-degree super-hub receive lower weight than rare
// causal neighbors, and nodes reached from multiple high-scoring seeds sum up.
func hubPenaltyWeight(seedScore float64, fanOut int) float64 {
	if seedScore <= 0 {
		seedScore = 1.0
	}
	if fanOut < 0 {
		fanOut = 0
	}
	return seedScore / math.Log2(2.0+float64(fanOut))
}

func rankGraphRefs(scores map[ref]float64) []ref {
	if len(scores) == 0 {
		return nil
	}
	out := make([]ref, 0, len(scores))
	for r := range scores {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool {
		si, sj := scores[out[i]], scores[out[j]]
		if si != sj {
			return si > sj
		}
		if out[i].Entity != out[j].Entity {
			return out[i].Entity < out[j].Entity
		}
		return out[i].ID < out[j].ID
	})
	return out
}
