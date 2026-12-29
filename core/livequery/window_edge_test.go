package livequery_test

import (
	"context"
	"testing"

	"github.com/xraph/fabriq/core/livequery"
	"github.com/xraph/fabriq/core/query"
)

func TestWindowEvictionEmitsLeave(t *testing.T) {
	// N=2, full visible [Alpha, Charlie], with a deeper Echo for refill.
	seed := []livequery.Row{row("a", "Alpha", 1), row("c", "Charlie", 1)}
	all := []livequery.Row{row("a", "Alpha", 1), row("b", "Bravo", 1), row("c", "Charlie", 1), row("e", "Echo", 1)}
	w := newWindow(t, 2, seed, all)

	// Inserting Bravo at index 1 evicts Charlie (was visible index 1) → it must LEAVE.
	d := w.Apply(context.Background(), change("b", "Bravo", 1, "active"))
	var sawEnterB, sawLeaveC bool
	for _, x := range d {
		if x.Op == livequery.OpEnter && x.AggID == "b" && x.NewIndex == 1 {
			sawEnterB = true
		}
		if x.Op == livequery.OpLeave && x.AggID == "c" {
			sawLeaveC = true
		}
	}
	if !sawEnterB || !sawLeaveC {
		t.Fatalf("insert into full window must emit enter(b)+leave(c); got %+v", d)
	}
	vis := w.Visible()
	if len(vis) != 2 || vis[0].AggID != "a" || vis[1].AggID != "b" {
		t.Fatalf("visible window wrong: %+v", vis)
	}
}

func TestWindowCushionPromotionEmitsLeave(t *testing.T) {
	// N=2, cushion holds Charlie at index 2 (outside visible [Alpha, Bravo]).
	seed := []livequery.Row{row("a", "Alpha", 1), row("b", "Bravo", 1), row("c", "Charlie", 1)}
	w := newWindow(t, 2, seed, seed)

	// Promoting Charlie from cushion (index 2) to visible index 0 pushes Bravo
	// out of the visible window (from index 1 to 2) -> must emit enter(c)+leave(b).
	d := w.Apply(context.Background(), change("c", "Aardvark", 2, "active"))
	var sawEnterC, sawLeaveB bool
	for _, x := range d {
		if x.Op == livequery.OpEnter && x.AggID == "c" && x.NewIndex == 0 {
			sawEnterC = true
		}
		if x.Op == livequery.OpLeave && x.AggID == "b" {
			sawLeaveB = true
		}
	}
	if !sawEnterC || !sawLeaveB {
		t.Fatalf("cushion promotion into full window must emit enter(c)+leave(b); got %+v", d)
	}
}

func TestEngine_RefilledRowTracksLeave(t *testing.T) {
	// N=1, cushion=2. Initial snapshot limit=3 fetches [a, b, c] (full cap ->
	// complete=false). Wait: use [a, b, c, d] so refill pulls d after a and b leave.
	sortKeys := []livequery.SortKey{{Column: "name"}}
	mk := func(id, name, status string, v int64) livequery.Row {
		r := row(id, name, 1)
		r.Vals["status"] = status
		r.Version = v
		r.Cursor = livequery.SortKeyOf(r.Vals, sortKeys, id)
		return r
	}
	all := []livequery.Row{
		mk("a", "Alpha", "active", 1),
		mk("b", "Bravo", "active", 1),
		mk("c", "Charlie", "active", 1),
		mk("d", "Delta", "active", 1),
	}
	snap := &driftSnap{rows: all}
	refill := &fakeRefiller{all: all, sort: sortKeys}
	feed := &fakeFeed{ch: make(chan livequery.Change, 16)}
	eng := livequery.NewEngine(snap, refill, feed,
		livequery.EngineOptions{Cushion: 2, Buffer: 16})
	q := livequery.LiveQuery{
		Entity: "asset",
		Sort:   sortKeys,
		Limit:  1,
		Where:  query.Where{query.Eq("status", "active")},
	}
	initial, deltas, h, err := eng.Subscribe(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if len(initial.Rows) != 1 || initial.Rows[0].AggID != "a" {
		t.Fatalf("initial = %+v, want [a]", initial.Rows)
	}

	// Remove a and b -> promotes c to visible and triggers refill of d into cushion.
	feed.ch <- change("a", "Alpha", 2, "paused")
	feed.ch <- change("b", "Bravo", 2, "paused")
	// Drain leave(a), enter(b), leave(b), enter(c).
	for i := 0; i < 4; i++ {
		_ = recvDelta(t, deltas)
	}
	// Remove c -> promotes refilled row d into visible window.
	feed.ch <- change("c", "Charlie", 2, "paused")
	_ = recvDelta(t, deltas) // leave(c)
	if d := recvDelta(t, deltas); d.Op != livequery.OpEnter || d.AggID != "d" {
		t.Fatalf("expected enter(d) after promoting refilled row, got %+v", d)
	}
	// Now pause d: if d was NOT registered in partition.memberOf on refill, this
	// non-matching update is silently dropped and leave(d) never arrives!
	feed.ch <- change("d", "Delta", 2, "paused")
	if d := recvDelta(t, deltas); d.Op != livequery.OpLeave || d.AggID != "d" {
		t.Fatalf("expected leave(d) for refilled row, got %+v", d)
	}
}
