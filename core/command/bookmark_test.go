package command_test

import (
	"context"
	"strings"
	"testing"

	"github.com/xraph/fabriq/core/command"
)

func TestBookmark_RoundTripAndValidation(t *testing.T) {
	in := command.Bookmark{TenantID: "acme", EventID: "01HEVENT", Version: 4}
	token := command.EncodeBookmark(in)
	if token == "" || strings.ContainsAny(token, "+/=") {
		t.Fatalf("bookmark must be unpadded base64url, got %q", token)
	}
	out, err := command.DecodeBookmark(token)
	if err != nil {
		t.Fatalf("DecodeBookmark: %v", err)
	}
	if out != in {
		t.Fatalf("round-trip mismatch: got %+v, want %+v", out, in)
	}

	for _, bad := range []string{"", "!!!", "e30"} {
		if _, err := command.DecodeBookmark(bad); err == nil {
			t.Fatalf("DecodeBookmark(%q) should fail", bad)
		}
	}
}

func TestBookmark_ContextRoundTrip(t *testing.T) {
	if _, ok := command.BookmarkFromContext(context.Background()); ok {
		t.Fatal("empty context must not carry a bookmark")
	}
	ctx := command.WithBookmark(context.Background(), "tok-1")
	got, ok := command.BookmarkFromContext(ctx)
	if !ok || got != "tok-1" {
		t.Fatalf("BookmarkFromContext = (%q, %v), want (%q, true)", got, ok, "tok-1")
	}
}

func TestExec_StampsBookmarkOnResult(t *testing.T) {
	store := newOntologyStore()
	x := newExecutor(t, store)
	res, err := x.Exec(acmeCtx(t), command.Command{
		Entity: "site", Op: command.OpCreate, Payload: &cmdSite{Name: "Plant A"},
	})
	if err != nil {
		t.Fatal(err)
	}
	bm, err := command.DecodeBookmark(res.Bookmark)
	if err != nil {
		t.Fatalf("Result.Bookmark invalid: %v", err)
	}
	if bm.TenantID != "acme" || bm.EventID != res.EventID || bm.Version != res.Version {
		t.Fatalf("bookmark mismatch: %+v vs result %+v", bm, res)
	}
}
