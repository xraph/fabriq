package agent

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// maxSessionCursorBytes bounds decoded cursor size to prevent memory-exhaustion
// payloads from untrusted clients.
const maxSessionCursorBytes = 1 << 20

const sessionCursorVersion = 1

type sessionCursorPayload struct {
	Version int               `json:"v"`
	Hashes  map[string]string `json:"h"`
}

// Session tracks a caller's last-seen distillation Merkle hashes so multi-turn
// agents re-ground in O(changed) tokens via a compact serializable cursor.
type Session struct {
	tk    *Toolkit
	mu    sync.Mutex
	known map[string]string
}

// NewSession starts an empty Merkle re-grounding session.
func (t *Toolkit) NewSession() *Session {
	return &Session{tk: t, known: make(map[string]string)}
}

// ResumeSession restores a Session from a cursor emitted by Session.Cursor or
// RegroundDelta.NextCursor. An empty cursor starts a fresh session.
func (t *Toolkit) ResumeSession(cursor string) (*Session, error) {
	if strings.TrimSpace(cursor) == "" {
		return t.NewSession(), nil
	}
	// Pre-check encoded length before decoding into memory.
	if base64.RawURLEncoding.DecodedLen(len(cursor)) > maxSessionCursorBytes {
		return nil, fmt.Errorf("agent: session cursor exceeds max size of %d bytes", maxSessionCursorBytes)
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return nil, fmt.Errorf("agent: invalid session cursor encoding: %w", err)
	}
	if len(raw) > maxSessionCursorBytes {
		return nil, fmt.Errorf("agent: session cursor exceeds max size of %d bytes", maxSessionCursorBytes)
	}
	var payload sessionCursorPayload
	if uerr := json.Unmarshal(raw, &payload); uerr != nil {
		return nil, fmt.Errorf("agent: invalid session cursor payload: %w", uerr)
	}
	if payload.Version != sessionCursorVersion {
		return nil, fmt.Errorf("agent: unsupported session cursor version %d", payload.Version)
	}
	known := make(map[string]string, len(payload.Hashes))
	for k, v := range payload.Hashes {
		known[k] = v
	}
	return &Session{tk: t, known: known}, nil
}

// KnownHashes returns a defensive copy of the session's tracked Merkle hashes.
func (s *Session) KnownHashes() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make(map[string]string, len(s.known))
	for k, v := range s.known {
		cp[k] = v
	}
	return cp
}

// Cursor encodes the session's current Merkle hashes as an opaque base64url string.
func (s *Session) Cursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return encodeSessionCursor(s.known)
}

func encodeSessionCursor(known map[string]string) string {
	raw, err := json.Marshal(sessionCursorPayload{Version: sessionCursorVersion, Hashes: known})
	if err != nil {
		return ""
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// RegroundRequest configures one Merkle-diff re-grounding pass.
type RegroundRequest struct {
	Scope  string `json:"scope,omitempty"`
	Budget int    `json:"budget,omitempty"` // <= 0 means unlimited
}

// DigestDelta represents one new or modified digest node returned by Reground.
type DigestDelta struct {
	Node    MapLine `json:"node"`
	Summary string  `json:"summary,omitempty"`
}

// RegroundDelta carries only the digest nodes that changed or disappeared since
// the session's previous cursor, plus NextCursor for the next turn.
type RegroundDelta struct {
	Changed    []DigestDelta `json:"changed"`
	Deleted    []string      `json:"deleted"`
	Unchanged  int           `json:"unchanged"`
	Tokens     int           `json:"tokens"`
	Omitted    int           `json:"omitted"`
	NextCursor string        `json:"nextCursor"`
	Markdown   string        `json:"markdown"`
}

// Reground computes the Merkle diff against the session's previous snapshot,
// hydrates CAS summaries ONLY for changed nodes, updates the session snapshot,
// and returns a compact token-budgeted delta.
func (s *Session) Reground(ctx context.Context, req RegroundRequest) (RegroundDelta, error) {
	prev := s.KnownHashes()
	lines, err := s.tk.Map(ctx, MapRequest{Scope: req.Scope, KnownHashes: prev})
	if err != nil {
		return RegroundDelta{}, err
	}

	next := make(map[string]string, len(lines))
	changed := make([]DigestDelta, 0)
	unchanged := 0
	used := 0
	omitted := 0

	for _, ln := range lines {
		next[ln.ID] = ln.ContentHash
		if ln.Unchanged {
			unchanged++
			continue
		}
		row, ok, gerr := s.tk.getDigestRow(ctx, ln.ID)
		summary := ""
		if gerr == nil && ok {
			if txt, rerr := s.tk.retrieveSummary(ctx, row.SummaryHash); rerr == nil {
				summary = txt
			}
		}
		toks := int(ln.Tokens)
		if summary != "" {
			toks = s.tk.cfg.Tokenizer([]byte(summary))
		}
		if req.Budget > 0 && used+toks > req.Budget {
			omitted++
			continue
		}
		used += toks
		changed = append(changed, DigestDelta{Node: ln, Summary: summary})
	}

	deleted := make([]string, 0)
	for id := range prev {
		if _, exists := next[id]; !exists {
			if req.Scope == "" || id == TenantRootID() || strings.Contains(id, ":"+req.Scope) {
				deleted = append(deleted, id)
			}
		}
	}
	sort.Strings(deleted)

	// Merge into session snapshot (preserving out-of-scope hashes when scoped).
	s.mu.Lock()
	if req.Scope == "" {
		s.known = next
	} else {
		for _, id := range deleted {
			delete(s.known, id)
		}
		for id, hash := range next {
			s.known[id] = hash
		}
	}
	cursor := encodeSessionCursor(s.known)
	s.mu.Unlock()

	delta := RegroundDelta{
		Changed:    changed,
		Deleted:    deleted,
		Unchanged:  unchanged,
		Tokens:     used,
		Omitted:    omitted,
		NextCursor: cursor,
	}
	delta.Markdown = formatRegroundMarkdown(delta)
	return delta, nil
}

func formatRegroundMarkdown(d RegroundDelta) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Context Delta (%d Changed, %d Deleted, %d Unchanged)\n", len(d.Changed), len(d.Deleted), d.Unchanged)
	for _, ch := range d.Changed {
		if ch.Summary != "" {
			fmt.Fprintf(&b, "- [%s | L%d %s] %s\n", ch.Node.ID, ch.Node.Level, ch.Node.Kind, ch.Summary)
		} else {
			fmt.Fprintf(&b, "- [%s | L%d %s] (hash=%s)\n", ch.Node.ID, ch.Node.Level, ch.Node.Kind, ch.Node.ContentHash)
		}
	}
	for _, id := range d.Deleted {
		fmt.Fprintf(&b, "- DELETED [%s]\n", id)
	}
	return strings.TrimSpace(b.String())
}
