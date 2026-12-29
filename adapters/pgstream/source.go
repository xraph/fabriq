package pgstream

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/registry"
)

// EnsureGroup implements projection.Source by creating the durable consumer
// offset row for group on the main event stream (idempotent).
func (a *Adapter) EnsureGroup(ctx context.Context, group string) error {
	if err := a.store.EnsureOffset(ctx, group, registry.StreamKey()); err != nil {
		return fmt.Errorf("fabriq: pgstream ensure group %s: %w", group, err)
	}
	return nil
}

// Consume implements projection.Source: reads the main event stream from the
// group's durable offset in fabriq_pg_consumer_offsets, woken by LISTEN/NOTIFY
// with cursor polling as fallback. Handler success advances the offset; handler
// failure pauses before the entry so it is redelivered (at-least-once). Poison
// entries that fail event.Decode are skipped so they cannot wedge the group.
func (a *Adapter) Consume(ctx context.Context, group, _ string, handle func(streamID string, env event.Envelope) error) error {
	channel := registry.StreamKey()
	cursor, err := a.store.LoadOffset(ctx, group, channel)
	if err != nil {
		return fmt.Errorf("fabriq: pgstream load offset %s: %w", group, err)
	}

	lctx, cancel := context.WithCancel(ctx)
	defer cancel()
	wake := make(chan struct{}, 1)
	go a.store.WaitNotify(lctx, channel, wake)

	ticker := time.NewTicker(a.pollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		entries, rerr := a.store.ReadAfter(ctx, channel, cursor, a.batchSize)
		if rerr != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return fmt.Errorf("fabriq: pgstream consume %s: %w", group, rerr)
		}

		paused := false
		for _, entry := range entries {
			env, derr := event.Decode(entry.Raw)
			if derr != nil {
				// Skip malformed entry so it never wedges the consumer group.
				if aerr := a.store.AdvanceOffset(ctx, group, channel, entry.Seq); aerr != nil {
					return fmt.Errorf("fabriq: pgstream advance offset %s: %w", group, aerr)
				}
				cursor = entry.Seq
				continue
			}
			streamID := strconv.FormatInt(entry.Seq, 10)
			if herr := handle(streamID, env); herr != nil {
				// Leave cursor before this entry for redelivery on the next tick.
				paused = true
				break
			}
			if aerr := a.store.AdvanceOffset(ctx, group, channel, entry.Seq); aerr != nil {
				return fmt.Errorf("fabriq: pgstream advance offset %s: %w", group, aerr)
			}
			cursor = entry.Seq
		}

		if !paused && len(entries) >= a.batchSize {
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
