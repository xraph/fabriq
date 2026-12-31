//go:build integration

package redis_test

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	fredis "github.com/xraph/fabriq/adapters/redis"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/core/subscribe"
	"github.com/xraph/fabriq/fabriqtest"
)

const tailChannel = "changes:acme:id:T1"

// tailFixture is an adapter plus a plain client on the same Redis, which the
// tests use to look at the adapter's blocked reads and to end them.
func tailFixture(t *testing.T) (*fredis.Adapter, *goredis.Client) {
	t.Helper()
	addr := fabriqtest.StartRedis(t)
	a, err := fredis.Open(context.Background(), fredis.Config{Addr: addr})
	if err != nil {
		t.Fatalf("redis.Open: %v", err)
	}
	t.Cleanup(func() { _ = a.Close() })
	raw := goredis.NewClient(&goredis.Options{Addr: addr})
	t.Cleanup(func() { _ = raw.Close() })
	return a, raw
}

// publishBetweenPolls ends the tail's blocked XREAD the way its timeout would
// and adds entries in the same transaction. Redis runs nothing in between, so
// they land after one poll and before the next.
func publishBetweenPolls(t *testing.T, raw *goredis.Client, versions ...int64) {
	t.Helper()
	ctx := context.Background()
	reader := blockedReader(t, raw)
	pipe := raw.TxPipeline()
	unblocked := pipe.ClientUnblock(ctx, reader)
	for _, v := range versions {
		entry, err := event.Encode(env("T1", v))
		if err != nil {
			t.Fatal(err)
		}
		pipe.XAdd(ctx, &goredis.XAddArgs{Stream: tailChannel, Values: map[string]any{"env": entry}})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if unblocked.Val() != 1 {
		// The poll timed out by itself first, and the next one may already have
		// been waiting on another connection. Rare, and then the gap was missed.
		t.Logf("versions %v: the poll had already ended", versions)
	}
}

// blockedReader waits for a connection that is blocked in XREAD.
func blockedReader(t *testing.T, raw *goredis.Client) int64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		clients, err := raw.Do(context.Background(), "CLIENT", "LIST").Text()
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(clients, "\n") {
			fields := map[string]string{}
			for _, f := range strings.Fields(line) {
				k, v, _ := strings.Cut(f, "=")
				fields[k] = v
			}
			if fields["cmd"] == "xread" && strings.Contains(fields["flags"], "b") {
				return mustInt(t, fields["id"])
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no connection is blocked in XREAD")
	return 0
}

func mustInt(t *testing.T, s string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func wantVersion(t *testing.T, got <-chan query.Delta, version int64) {
	t.Helper()
	select {
	case d, ok := <-got:
		if !ok || d.Version != version {
			t.Fatalf("delta = %+v (open %v), want version %d", d, ok, version)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("version %d was never delivered", version)
	}
}

// Redis resolves "$" to the newest entry each time it reads it, so a tail that
// sends "$" again after an empty poll skips what was published in between.
func TestRedis_TailFromNowKeepsEventsBetweenPolls(t *testing.T) {
	for _, from := range []string{"$", ""} {
		for _, history := range []int64{0, 2} {
			t.Run(fmt.Sprintf("from %q with %d older entries", from, history), func(t *testing.T) {
				a, raw := tailFixture(t)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				for v := int64(1); v <= history; v++ {
					if _, err := a.PublishToChannel(ctx, tailChannel, env("T1", v)); err != nil {
						t.Fatal(err)
					}
				}

				got := make(chan query.Delta, 8)
				go func() { _ = a.Tail(ctx, tailChannel, from, func(d query.Delta) { got <- d }) }()

				// The older entries must not arrive, so the first delta is the
				// first one published into the gap.
				publishBetweenPolls(t, raw, history+1, history+2)
				wantVersion(t, got, history+1)
				wantVersion(t, got, history+2)
				publishBetweenPolls(t, raw, history+3)
				wantVersion(t, got, history+3)
			})
		}
	}
}

// The same gap through the hub, which is how Fabriq.Subscribe (conflated) and
// document sync and presence (raw) reach Tail.
func TestRedis_HubKeepsEventsBetweenPolls(t *testing.T) {
	for _, raw := range []bool{false, true} {
		t.Run(fmt.Sprintf("raw %v", raw), func(t *testing.T) {
			a, client := tailFixture(t)
			h := subscribe.NewHub(subscribe.WithConflationWindow(5*time.Millisecond), subscribe.WithTailer(a))
			defer h.Close()
			attach := h.Subscribe
			if raw {
				attach = h.SubscribeRaw
			}
			got, cancel, err := attach(context.Background(), tailChannel, 8)
			if err != nil {
				t.Fatal(err)
			}
			defer cancel()
			publishBetweenPolls(t, client, 1)
			wantVersion(t, got, 1)
		})
	}
}

// An explicit position is used as given: everything after it is delivered, also
// what was published before the tail started.
func TestRedis_TailFromExplicitID(t *testing.T) {
	a, _ := tailFixture(t)
	ctx := context.Background()
	ids := make([]string, 4)
	for v := int64(1); v <= 3; v++ {
		id, err := a.PublishToChannel(ctx, tailChannel, env("T1", v))
		if err != nil {
			t.Fatal(err)
		}
		ids[v] = id
	}
	for _, tc := range []struct {
		from  string
		first int64
	}{{"0", 1}, {"0-0", 1}, {ids[1], 2}, {ids[2], 3}} {
		t.Run(tc.from, func(t *testing.T) {
			tctx, cancel := context.WithCancel(ctx)
			defer cancel()
			got := make(chan query.Delta, 8)
			go func() { _ = a.Tail(tctx, tailChannel, tc.from, func(d query.Delta) { got <- d }) }()
			for v := tc.first; v <= 3; v++ {
				wantVersion(t, got, v)
			}
		})
	}
}

// Only the lookup of "now" fails here: this user may run XREAD but not
// XREVRANGE. The tail must return that error, neither starting somewhere else
// nor polling with "$". A tail from an explicit id needs no lookup.
func TestRedis_TailReportsFailedLookup(t *testing.T) {
	_, raw := tailFixture(t)
	ctx := context.Background()
	if err := raw.Do(ctx, "ACL", "SETUSER", "reader", "on", ">fixture-password", "~*", "+@all", "-xrevrange").Err(); err != nil {
		t.Fatal(err)
	}
	a, err := fredis.Open(ctx, fredis.Config{Addr: raw.Options().Addr, Username: "reader", Password: "fixture-password"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	if _, err := a.PublishToChannel(ctx, tailChannel, env("T1", 1)); err != nil {
		t.Fatal(err)
	}

	tctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	got := make(chan query.Delta, 8)
	deliver := func(d query.Delta) { got <- d }
	var fe *fabriqerr.Error
	if err := a.Tail(tctx, tailChannel, "$", deliver); tctx.Err() != nil || !errors.As(err, &fe) {
		t.Fatalf("Tail = %v (ctx %v), want a translated lookup error", err, tctx.Err())
	}
	if len(got) != 0 {
		t.Fatalf("delivered %+v after a failed lookup", <-got)
	}

	stopped, stop := context.WithCancel(ctx)
	stop()
	if err := a.Tail(stopped, tailChannel, "$", deliver); err != context.Canceled { //nolint:errorlint // the bare error, as from the read loop
		t.Fatalf("Tail with a cancelled context = %v, want context.Canceled itself", err)
	}

	go func() { _ = a.Tail(tctx, tailChannel, "0-0", deliver) }()
	wantVersion(t, got, 1)
}

// Redis stops answering for 8s just as a channel gets its first subscriber. A
// poll waits that long for its reply, so the lookup before it has to as well:
// the hub doesn't restart a pump that ended.
func TestRedis_HubSurvivesStallWhileSubscribing(t *testing.T) {
	a, raw := tailFixture(t)
	h := subscribe.NewHub(subscribe.WithConflationWindow(5*time.Millisecond), subscribe.WithTailer(a))
	defer h.Close()
	if err := raw.Do(context.Background(), "CLIENT", "PAUSE", "8000", "ALL").Err(); err != nil {
		t.Fatal(err)
	}
	got, cancel, err := h.Subscribe(context.Background(), tailChannel, 8)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	time.Sleep(10 * time.Second) // the stall is over and the tail has attached
	if _, err := a.PublishToChannel(context.Background(), tailChannel, env("T1", 1)); err != nil {
		t.Fatal(err)
	}
	wantVersion(t, got, 1)
}
