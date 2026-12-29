package agent

import (
	"context"
	"testing"
)

func TestConsolidatePlaybooks_GroupsFiltersAndGuards(t *testing.T) {
	traces := []EpisodicTrace{
		{ID: "t1", Goal: "restart failing pump", Tools: []string{"recall", "remember"}, Outcome: "ok", Succeeded: true, Summary: "Checked vibration then logged work order"},
		{ID: "t2", Goal: "restart failing pump", Tools: []string{"recall", "remember"}, Outcome: "ok", Succeeded: true, Summary: "Verified bearing temp then logged work order"},
		{ID: "t3", Goal: "restart failing pump", Tools: []string{"recall", "remember"}, Outcome: "timeout", Succeeded: false, Summary: "Skipped lock check and timed out"},
		{ID: "t4", Goal: "rare one-off task", Tools: []string{"get"}, Outcome: "ok", Succeeded: true, Summary: "One-off lookup"},
	}

	sum := &fakeSummarizer{}
	playbooks, err := ConsolidatePlaybooks(context.Background(), sum, nil, traces, 2)
	if err != nil {
		t.Fatalf("ConsolidatePlaybooks: %v", err)
	}
	if len(playbooks) != 1 {
		t.Fatalf("expected 1 recurring playbook (minOccurrences=2), got %+v", playbooks)
	}
	pb := playbooks[0]
	if pb.SupportCount != 2 || pb.FailureCount != 1 {
		t.Fatalf("expected support=2 failure=1, got %+v", pb)
	}
	if len(pb.TraceIDs) != 3 {
		t.Fatalf("expected 3 trace IDs, got %v", pb.TraceIDs)
	}
	if len(pb.Digest.Claims) == 0 || len(pb.Digest.Claims[0].Citations) == 0 {
		t.Fatalf("expected citation-grounded playbook digest, got %+v", pb.Digest)
	}
	if pb.Digest.Claims[0].Citations[0].Entity != "trace" {
		t.Fatalf("expected trace citation entity, got %+v", pb.Digest.Claims[0].Citations[0])
	}

	// Guard blocks PII trace summaries fail-closed.
	guard := &spyGuard{blockSubstr: "SECRET"}
	piiTraces := []EpisodicTrace{
		{ID: "p1", Goal: "g", Tools: []string{"search"}, Succeeded: true, Summary: "contains SECRET token"},
		{ID: "p2", Goal: "g", Tools: []string{"search"}, Succeeded: true, Summary: "contains SECRET token"},
	}
	blocked, err := ConsolidatePlaybooks(context.Background(), sum, guard, piiTraces, 2)
	if err != nil {
		t.Fatalf("guarded ConsolidatePlaybooks err: %v", err)
	}
	if len(blocked) != 0 {
		t.Fatalf("expected guard-blocked playbook to be dropped fail-closed, got %+v", blocked)
	}
}
