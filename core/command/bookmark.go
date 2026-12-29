package command

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
)

// Bookmark is an opaque base64url causal watermark stamped on command.Result
// after a write commits. Callers echo it back via WithBookmark to express the
// minimum causal position they have observed.
type Bookmark struct {
	TenantID string `json:"t"`
	EventID  string `json:"e"`
	Version  int64  `json:"v"`
}

// EncodeBookmark serializes b as an unpadded base64url string.
func EncodeBookmark(b Bookmark) string {
	raw, err := json.Marshal(b)
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// DecodeBookmark parses and validates an opaque base64url bookmark token.
func DecodeBookmark(token string) (Bookmark, error) {
	if token == "" {
		return Bookmark{}, fmt.Errorf("fabriq: empty bookmark")
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return Bookmark{}, fmt.Errorf("fabriq: invalid bookmark encoding: %w", err)
	}
	var b Bookmark
	if uerr := json.Unmarshal(raw, &b); uerr != nil {
		return Bookmark{}, fmt.Errorf("fabriq: invalid bookmark payload: %w", uerr)
	}
	if b.EventID == "" || b.Version < 1 {
		return Bookmark{}, fmt.Errorf("fabriq: incomplete bookmark")
	}
	return b, nil
}

type bookmarkCtxKey struct{}

// WithBookmark returns a child context carrying token as its causal bookmark.
func WithBookmark(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, bookmarkCtxKey{}, token)
}

// BookmarkFromContext returns the causal bookmark token stamped on ctx, or
// ok=false when absent.
func BookmarkFromContext(ctx context.Context) (string, bool) {
	token, ok := ctx.Value(bookmarkCtxKey{}).(string)
	if !ok || token == "" {
		return "", false
	}
	return token, true
}
