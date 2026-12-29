package pgstream

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/query"
)

// Tail implements subscribe.Tailer: delivers every entry strictly after fromID
// (or from the current end when fromID is "" or "$") until ctx ends. Uses
// LISTEN/NOTIFY for immediate wakeups with periodic cursor polling as fallback.
func (a *Adapter) Tail(ctx context.Context, channel, fromID string, deliver func(query.Delta)) error {
	cursor, fromEnd, err := parseCursor(fromID)
	if err != nil {
		return err
	}
	if fromEnd {
		cursor, err = a.store.LatestSeq(ctx, channel)
		if err != nil {
			return fmt.Errorf("fabriq: pgstream latest seq %s: %w", channel, err)
		}
	}

	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wake := make(chan struct{}, 1)
	go a.store.WaitNotify(lctx, channel, wake)

	ticker := time.NewTicker(a.pollInterval)
	defer ticker.Stop()

	for {
		entries, rerr := a.store.ReadAfter(ctx, channel, cursor, a.batchSize)
		if rerr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("fabriq: pgstream tail %s: %w", channel, rerr)
		}
		for _, entry := range entries {
			cursor = entry.Seq
			if d, ok := deltaFromEntry(channel, entry); ok {
				deliver(d)
			}
		}
		if len(entries) >= a.batchSize {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wake:
		case <-ticker.C:
		}
	}
}

// ReadRange implements subscribe.Tailer's catch-up read: returns up to limit
// deltas strictly after afterID ("" or "0" reads from the beginning).
func (a *Adapter) ReadRange(ctx context.Context, channel, afterID string, limit int) ([]query.Delta, error) {
	afterSeq, fromEnd, err := parseCursor(afterID)
	if err != nil {
		return nil, err
	}
	if fromEnd {
		afterSeq = 0
	}
	if limit <= 0 {
		limit = defaultRangeLimit
	}
	entries, err := a.store.ReadAfter(ctx, channel, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("fabriq: pgstream read range %s: %w", channel, err)
	}
	out := make([]query.Delta, 0, len(entries))
	for _, entry := range entries {
		if d, ok := deltaFromEntry(channel, entry); ok {
			out = append(out, d)
		}
	}
	return out, nil
}

func parseCursor(id string) (seq int64, fromEnd bool, err error) {
	switch id {
	case "", "$":
		return 0, true, nil
	case "0", "0-0":
		return 0, false, nil
	default:
		n, perr := strconv.ParseInt(id, 10, 64)
		if perr != nil || n < 0 {
			return 0, false, fmt.Errorf("fabriq: invalid pgstream cursor %q", id)
		}
		return n, false, nil
	}
}

func deltaFromEntry(channel string, entry streamEntry) (query.Delta, bool) {
	env, err := event.Decode(entry.Raw)
	if err != nil {
		return query.Delta{}, false
	}
	return query.DeltaFromEnvelope(channel, strconv.FormatInt(entry.Seq, 10), env), true
}
