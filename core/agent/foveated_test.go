package agent

import (
	"encoding/json"
	"testing"
)

func TestAltitude_JSONRoundTrip(t *testing.T) {
	var req RecallRequest
	if err := json.Unmarshal([]byte(`{"query":"pump","budget":100,"entities":["note"],"altitude":"foveated"}`), &req); err != nil {
		t.Fatalf("unmarshal string altitude: %v", err)
	}
	if req.Altitude != AltFoveated {
		t.Fatalf("expected AltFoveated, got %v", req.Altitude)
	}
	b, err := json.Marshal(req.Altitude)
	if err != nil {
		t.Fatalf("marshal altitude: %v", err)
	}
	if string(b) != `"foveated"` {
		t.Fatalf("expected \"foveated\", got %s", b)
	}
	// Backwards-compatible numeric decoding.
	var reqNum RecallRequest
	if err = json.Unmarshal([]byte(`{"query":"pump","budget":100,"entities":["note"],"altitude":2}`), &reqNum); err != nil {
		t.Fatalf("unmarshal numeric altitude: %v", err)
	}
	if reqNum.Altitude != AltScope {
		t.Fatalf("expected AltScope from 2, got %v", reqNum.Altitude)
	}
}

func TestDedupeFoveated_KeepsFocalRawAndPeripheralScopeDigests(t *testing.T) {
	items := []ContextItem{
		{Entity: "note", ID: "n1", Row: json.RawMessage(`{"id":"n1","site":"s1"}`), Tokens: 100, Score: 1.0},
		{Entity: "note", ID: "n2", Row: json.RawMessage(`{"id":"n2","site":"s1"}`), Tokens: 100, Score: 0.9},
		{Entity: "note", ID: "n3", Row: json.RawMessage(`{"id":"n3","site":"s2"}`), Tokens: 100, Score: 0.8},
		{Entity: "note", ID: "n4", Row: json.RawMessage(`{"id":"n4","site":"s2"}`), Tokens: 100, Score: 0.7},
		{Entity: "note", ID: "n5", Row: json.RawMessage(`{"id":"n5","site":"s3"}`), Tokens: 100, Score: 0.6},
		{Entity: "note", ID: "n6", Row: json.RawMessage(`{"id":"n6","site":"s3"}`), Tokens: 100, Score: 0.5},
		{Entity: DigestEntity, ID: ScopeID("site", "s1"), Row: json.RawMessage(`{"id":"digest:1:scope:site:s1","level":1,"kind":"scope","scopeId":"s1","childIds":["digest:0:note:n1","digest:0:note:n2"]}`), Tokens: 30, Score: 0.75},
		{Entity: DigestEntity, ID: ScopeID("site", "s2"), Row: json.RawMessage(`{"id":"digest:1:scope:site:s2","level":1,"kind":"scope","scopeId":"s2","childIds":["digest:0:note:n3","digest:0:note:n4"]}`), Tokens: 30, Score: 0.72},
		{Entity: DigestEntity, ID: ScopeID("site", "s3"), Row: json.RawMessage(`{"id":"digest:1:scope:site:s3","level":1,"kind":"scope","scopeId":"s3","childIds":["digest:0:note:n5","digest:0:note:n6"]}`), Tokens: 30, Score: 0.55},
		{Entity: DigestEntity, ID: L0ID("note", "n1"), Row: json.RawMessage(`{"id":"digest:0:note:n1","level":0,"kind":"entity","sourceKind":"note","sourceId":"n1"}`), Tokens: 20, Score: 0.95},
		{Entity: DigestEntity, ID: TenantRootID(), Row: json.RawMessage(`{"id":"digest:2:tenant","level":2,"kind":"tenant"}`), Tokens: 40, Score: 0.40},
	}

	out := dedupeFoveated(items, 3) // focal: n1, n2, n3
	gotIDs := make(map[string]bool, len(out))
	for _, it := range out {
		gotIDs[it.ID] = true
	}

	// Focal raw entities must always survive.
	for _, fid := range []string{"n1", "n2", "n3"} {
		if !gotIDs[fid] {
			t.Fatalf("focal entity %s missing from foveated output: %+v", fid, out)
		}
	}
	// L0 digest of focal entity n1 must be dropped (redundant with raw n1).
	if gotIDs[L0ID("note", "n1")] {
		t.Fatal("expected L0 digest of focal entity n1 to be pruned")
	}
	// Scope s1 ONLY contains focal entities (n1, n2) -> redundant, drop it.
	if gotIDs[ScopeID("site", "s1")] {
		t.Fatal("expected scope s1 (100% focal) to be pruned")
	}
	// Scopes s2 (covers non-focal n4) and s3 (covers n5, n6) must survive; raw n4, n5, n6 are compressed.
	for _, sid := range []string{ScopeID("site", "s2"), ScopeID("site", "s3")} {
		if !gotIDs[sid] {
			t.Fatalf("expected peripheral scope digest %s to survive: %+v", sid, out)
		}
	}
	for _, nid := range []string{"n4", "n5", "n6"} {
		if gotIDs[nid] {
			t.Fatalf("expected non-focal covered entity %s to be compressed by scope digest", nid)
		}
	}
	// Focal raw entities must be ordered before digests, and tenant root last.
	if out[0].ID != "n1" || out[1].ID != "n2" || out[2].ID != "n3" {
		t.Fatalf("expected focal items first in rank order, got %s, %s, %s", out[0].ID, out[1].ID, out[2].ID)
	}
	if out[len(out)-1].ID != TenantRootID() {
		t.Fatalf("expected tenant root last for global framing, got %s", out[len(out)-1].ID)
	}
}

func TestPackSkipFit_FillsBudgetPastOversizedItem(t *testing.T) {
	items := []ContextItem{
		{ID: "big", Tokens: 200},
		{ID: "small1", Tokens: 40},
		{ID: "small2", Tokens: 50},
		{ID: "small3", Tokens: 30},
	}
	kept, omitted, used := packSkipFit(items, 100)
	if len(kept) != 2 || kept[0].ID != "small1" || kept[1].ID != "small2" {
		t.Fatalf("expected [small1 small2], got %+v", kept)
	}
	if omitted != 2 || used != 90 {
		t.Fatalf("expected omitted=2 used=90, got omitted=%d used=%d", omitted, used)
	}
}
