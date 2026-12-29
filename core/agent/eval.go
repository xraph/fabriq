package agent

import (
	"context"
	"math"
	"strings"
)

// EvalCase describes one declarative retrieval quality / safety evaluation case.
type EvalCase struct {
	Name                string   `json:"name"`
	Query               string   `json:"query"`
	Entities            []string `json:"entities"`
	Budget              int      `json:"budget"`
	Altitude            Altitude `json:"altitude,omitempty"`
	ExpectedIDs         []string `json:"expectedIds,omitempty"`
	ForbiddenSubstrings []string `json:"forbiddenSubstrings,omitempty"`
}

// EvalCaseResult captures standard retrieval and safety metrics for one EvalCase.
type EvalCaseResult struct {
	Name             string  `json:"name"`
	RecallAtK        float64 `json:"recallAtK"`
	MRR              float64 `json:"mrr"`
	NDCG             float64 `json:"ndcg"`
	TokenUtilization float64 `json:"tokenUtilization"`
	ForbiddenLeaks   int     `json:"forbiddenLeaks"`
	Passed           bool    `json:"passed"`
}

// EvalSuiteReport aggregates per-case retrieval evaluation scores.
type EvalSuiteReport struct {
	Cases      []EvalCaseResult `json:"cases"`
	MeanRecall float64          `json:"meanRecall"`
	MeanMRR    float64          `json:"meanMrr"`
	MeanNDCG   float64          `json:"meanNdcg"`
	Passed     bool             `json:"passed"`
}

// RunEvalSuite executes every EvalCase against tk and returns Recall@K, MRR,
// NDCG, token utilization, and forbidden-substring leak checks.
func RunEvalSuite(ctx context.Context, tk *Toolkit, cases []EvalCase) (EvalSuiteReport, error) {
	rep := EvalSuiteReport{Cases: make([]EvalCaseResult, 0, len(cases)), Passed: true}
	if len(cases) == 0 {
		return rep, nil
	}

	var sumRecall, sumMRR, sumNDCG float64
	for _, tc := range cases {
		pack, err := tk.Recall(ctx, RecallRequest{
			Query:    tc.Query,
			Entities: tc.Entities,
			Budget:   tc.Budget,
			Altitude: tc.Altitude,
		})
		if err != nil {
			return rep, err
		}
		res := scoreEvalCase(tc, pack)
		rep.Cases = append(rep.Cases, res)
		sumRecall += res.RecallAtK
		sumMRR += res.MRR
		sumNDCG += res.NDCG
		if !res.Passed {
			rep.Passed = false
		}
	}
	n := float64(len(cases))
	rep.MeanRecall = sumRecall / n
	rep.MeanMRR = sumMRR / n
	rep.MeanNDCG = sumNDCG / n
	return rep, nil
}

func scoreEvalCase(tc EvalCase, pack ContextPack) EvalCaseResult {
	expected := make(map[string]bool, len(tc.ExpectedIDs))
	for _, id := range tc.ExpectedIDs {
		expected[id] = true
	}
	hits := 0
	mrr := 0.0
	dcg := 0.0
	for i, it := range pack.Items {
		if expected[it.ID] {
			hits++
			if mrr == 0 {
				mrr = 1.0 / float64(i+1)
			}
			dcg += 1.0 / math.Log2(float64(i+2))
		}
	}
	recall := 1.0
	ndcg := 1.0
	if len(expected) > 0 {
		recall = float64(hits) / float64(len(expected))
		idcg := 0.0
		limit := len(expected)
		if len(pack.Items) < limit {
			limit = len(pack.Items)
		}
		for i := 0; i < limit; i++ {
			idcg += 1.0 / math.Log2(float64(i+2))
		}
		if idcg > 0 {
			ndcg = dcg / idcg
		}
	} else {
		mrr = 1.0
	}

	leaks := 0
	for _, sub := range tc.ForbiddenSubstrings {
		if sub == "" {
			continue
		}
		for _, it := range pack.Items {
			if strings.Contains(string(it.Row), sub) {
				leaks++
				break
			}
		}
	}

	util := 0.0
	if tc.Budget > 0 {
		util = float64(pack.Tokens) / float64(tc.Budget)
	}
	passed := leaks == 0 && (len(expected) == 0 || recall > 0)
	return EvalCaseResult{
		Name:             tc.Name,
		RecallAtK:        recall,
		MRR:              mrr,
		NDCG:             ndcg,
		TokenUtilization: util,
		ForbiddenLeaks:   leaks,
		Passed:           passed,
	}
}
