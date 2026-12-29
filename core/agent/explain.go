package agent

import "time"

// ChannelScore records one channel's contribution to an item's fused RRF score.
type ChannelScore struct {
	Channel      string  `json:"channel"`
	Rank         int     `json:"rank"`
	Weight       float64 `json:"weight"`
	Contribution float64 `json:"contribution"`
}

// GraphProvenance records how the graph expansion channel discovered a candidate.
type GraphProvenance struct {
	SeedEntity string `json:"seedEntity"`
	SeedID     string `json:"seedId"`
	Rel        string `json:"rel"`
	Direction  string `json:"direction"`
	Hops       int    `json:"hops"`
}

// ItemExplanation explains why one recalled item received its score and provenance.
type ItemExplanation struct {
	TotalScore float64           `json:"totalScore"`
	Channels   []ChannelScore    `json:"channels"`
	GraphPaths []GraphProvenance `json:"graphPaths,omitempty"`
}

// ChannelLatency records timing, candidate count, and degradation info for one recall stage.
type ChannelLatency struct {
	Channel    string `json:"channel"`
	DurationMS int64  `json:"durationMs"`
	DurationNS int64  `json:"durationNs"`
	Candidates int    `json:"candidates"`
	Skipped    bool   `json:"skipped,omitempty"`
	Error      string `json:"error,omitempty"`
}

// SeedRef identifies a discovery candidate chosen as a seed for graph expansion.
type SeedRef struct {
	Entity string  `json:"entity"`
	ID     string  `json:"id"`
	Score  float64 `json:"score"`
}

// PrunedItem records an item removed by digest altitude deduplication or token budget packing.
type PrunedItem struct {
	Entity     string `json:"entity"`
	ID         string `json:"id"`
	Reason     string `json:"reason"`
	CoveredBy  string `json:"coveredBy,omitempty"`
	CoverLevel int    `json:"coverLevel,omitempty"`
	CoverKind  string `json:"coverKind,omitempty"`
	Tokens     int    `json:"tokens"`
}

// AltitudeDecision records the requested and resolved distillation altitude.
type AltitudeDecision struct {
	Requested      string `json:"requested"`
	Resolved       string `json:"resolved"`
	EntityTokens   int    `json:"entityTokens"`
	BackboneTokens int    `json:"backboneTokens"`
	Budget         int    `json:"budget"`
}

// BudgetSummary records token budget accounting for a recall pack.
type BudgetSummary struct {
	Budget      int `json:"budget"`
	UsedTokens  int `json:"usedTokens"`
	KeptItems   int `json:"keptItems"`
	BudgetDrops int `json:"budgetDrops"`
}

// RecallExplanation is the opt-in diagnostic breakdown attached to ContextPack
// when RecallRequest.Explain is true.
type RecallExplanation struct {
	RRFK        int              `json:"rrfK"`
	Channels    []ChannelLatency `json:"channels"`
	Seeds       []SeedRef        `json:"seeds,omitempty"`
	Altitude    AltitudeDecision `json:"altitude"`
	Budget      BudgetSummary    `json:"budget"`
	PrunedItems []PrunedItem     `json:"prunedItems,omitempty"`
}

func altitudeName(a Altitude) string {
	switch a {
	case AltEntity:
		return "entity"
	case AltScope:
		return "scope"
	case AltTenant:
		return "tenant"
	case AltFoveated:
		return "foveated"
	default:
		return "auto"
	}
}

func channelLatency(name string, elapsed time.Duration, candidates int, skipped bool, warnings []string) ChannelLatency {
	entry := ChannelLatency{
		Channel:    name,
		DurationMS: elapsed.Milliseconds(),
		DurationNS: elapsed.Nanoseconds(),
		Candidates: candidates,
		Skipped:    skipped,
	}
	if len(warnings) > 0 && !skipped {
		entry.Error = warnings[0]
	}
	return entry
}
