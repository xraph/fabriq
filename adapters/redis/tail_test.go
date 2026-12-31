package redis_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xraph/fabriq/adapters/redis"
	"github.com/xraph/fabriq/core/event"
	"github.com/xraph/fabriq/core/fabriqerr"
	"github.com/xraph/fabriq/core/query"
	"github.com/xraph/fabriq/internal/enginetest"
)

const (
	tailed   = "changes:acme:id:T1"
	lookedUp = "xrevrange " + tailed + " + - count 1"
	denied   = "-NOAUTH Authentication required\r\n"
	stopped  = "-ERR stopped\r\n"

	// maxSent is more than any case needs, so a tail that reads the same entry
	// for ever fails its case instead of hanging.
	maxSent = 20
)

// fakeStream is a Redis with one stream, for the two commands Tail sends. The
// entry ids are "1-0", "2-0" and so on. Like Redis, it works out "$" on every
// read. Each poll that finds nothing is followed by the next entry in gap, which
// so lands between two polls. Once gap is used up, an empty poll ends the tail
// with an error.
type fakeStream struct {
	entries []string // encoded envelopes; entry i has the id "i+1-0"
	gap     []string
	lookup  func() string // when set, its reply to the lookup
	onEnd   func()        // when set, called before the poll that ends the tail

	mu   sync.Mutex
	sent []string // the lookups, and the id each poll asked from
}

func (f *fakeStream) serve(conn net.Conn) {
	r := bufio.NewReader(conn)
	for {
		args := enginetest.ReadCommand(r)
		if len(args) == 0 {
			return
		}
		if _, err := io.WriteString(conn, f.reply(args)); err != nil {
			return
		}
	}
}

func (f *fakeStream) reply(args []string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch strings.ToLower(args[0]) {
	case "ping":
		return "+PONG\r\n"
	case "client":
		return "+OK\r\n"
	case "xrevrange":
		f.sent = append(f.sent, strings.Join(args, " "))
		if f.lookup != nil {
			return f.lookup()
		}
		return f.entriesAfter(max(len(f.entries)-1, 0))
	case "xread":
		stream, from := args[len(args)-2], args[len(args)-1]
		f.sent = append(f.sent, from)
		if stream != tailed || len(f.sent) > maxSent {
			return stopped
		}
		return f.poll(from)
	default: // HELLO too, which makes go-redis speak RESP2
		return "-ERR unknown command\r\n"
	}
}

func (f *fakeStream) poll(from string) string {
	after := len(f.entries)
	if from != "$" {
		n, err := strconv.Atoi(strings.TrimSuffix(from, "-0"))
		if err != nil {
			return "-ERR Invalid stream ID\r\n"
		}
		after = n
	}
	switch {
	case after < len(f.entries):
		return "*1\r\n*2\r\n" + bulk(tailed) + f.entriesAfter(after)
	case len(f.gap) > 0:
		f.entries, f.gap = append(f.entries, f.gap[0]), f.gap[1:]
		return "*-1\r\n"
	default:
		if f.onEnd != nil {
			f.onEnd()
		}
		return stopped
	}
}

func (f *fakeStream) entriesAfter(n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(f.entries)-n)
	for i, raw := range f.entries[n:] {
		b.WriteString("*2\r\n" + bulk(fmt.Sprintf("%d-0", n+i+1)) + "*2\r\n" + bulk("env") + bulk(raw))
	}
	return b.String()
}

func bulk(s string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(s), s) }

// encoded returns envelopes with the versions first to last.
func encoded(t *testing.T, first, last int) []string {
	t.Helper()
	var out []string
	for v := first; v <= last; v++ {
		raw, err := event.Encode(event.Envelope{
			ID: event.NewID(), TenantID: "acme", Aggregate: "asset", AggID: "T1",
			Version: int64(v), Type: "asset.updated", At: time.Now().UTC(),
			PayloadSchemaVersion: 1, Payload: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, string(raw))
	}
	return out
}

// tail runs Tail against the fake until it returns, and gives the versions it
// delivered and what it sent.
func (f *fakeStream) tail(ctx context.Context, t *testing.T, from string, delivered func()) (versions []int64, sent []string, err error) {
	t.Helper()
	a, err := redis.Open(t.Context(), redis.Config{Addr: enginetest.Listen(t, f.serve)})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	err = a.Tail(ctx, tailed, from, func(d query.Delta) {
		versions = append(versions, d.Version)
		if delivered != nil {
			delivered()
		}
	})
	f.mu.Lock()
	defer f.mu.Unlock()
	return versions, f.sent, err
}

func wantTailError(t *testing.T, err error, code fabriqerr.Code) {
	t.Helper()
	var fe *fabriqerr.Error
	if !errors.As(err, &fe) || fe.Code != code || fe.Op != "tail "+tailed {
		t.Errorf("Tail = %v, want code %q from the tail", err, code)
	}
}

// The same gap as in TestRedis_TailFromNowKeepsEventsBetweenPolls, without a
// real Redis.
func TestTail_KeepsEventsBetweenPolls(t *testing.T) {
	for _, tc := range []struct {
		name, from string
		older      int
		want       []int64
		sent       []string
	}{
		{"dollar, empty stream", "$", 0, []int64{1, 2}, []string{lookedUp, "0-0", "0-0", "1-0", "1-0", "2-0"}},
		{"blank, empty stream", "", 0, []int64{1, 2}, []string{lookedUp, "0-0", "0-0", "1-0", "1-0", "2-0"}},
		{"dollar, older entries", "$", 2, []int64{3, 4}, []string{lookedUp, "2-0", "2-0", "3-0", "3-0", "4-0"}},
		{"blank, older entries", "", 2, []int64{3, 4}, []string{lookedUp, "2-0", "2-0", "3-0", "3-0", "4-0"}},
		{"explicit id, no lookup", "1-0", 2, []int64{2, 3, 4}, []string{"1-0", "2-0", "2-0", "3-0", "3-0", "4-0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeStream{entries: encoded(t, 1, tc.older), gap: encoded(t, tc.older+1, tc.older+2)}
			got, sent, err := f.tail(t.Context(), t, tc.from, nil)
			wantTailError(t, err, fabriqerr.CodeInternal)
			if !slices.Equal(got, tc.want) {
				t.Errorf("delivered versions %v, want %v", got, tc.want)
			}
			if !slices.Equal(sent, tc.sent) {
				t.Errorf("sent %q, want %q", sent, tc.sent)
			}
		})
	}
}

// An entry that holds no envelope is passed over, not delivered or read again.
// The newest one matters most: no later entry moves the tail past it.
func TestTail_SkipsUnreadableEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		bad  int
		want []int64
	}{
		{"between two others", 2, []int64{1, 3}},
		{"the newest", 3, []int64{1, 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeStream{entries: encoded(t, 1, 3)}
			f.entries[tc.bad-1] = "not an envelope"
			got, sent, err := f.tail(t.Context(), t, "0-0", nil)
			wantTailError(t, err, fabriqerr.CodeInternal)
			if !slices.Equal(got, tc.want) || !slices.Equal(sent, []string{"0-0", "3-0"}) {
				t.Errorf("delivered versions %v and sent %q", got, sent)
			}
		})
	}
}

func TestTail_ReportsFailedLookup(t *testing.T) {
	f := &fakeStream{entries: encoded(t, 1, 1), lookup: func() string { return denied }}
	got, sent, err := f.tail(t.Context(), t, "$", nil)
	wantTailError(t, err, fabriqerr.CodePermissionDenied)
	if len(got) != 0 || !slices.Equal(sent, []string{lookedUp}) {
		t.Errorf("delivered versions %v and sent %q after a failed lookup", got, sent)
	}
}

// When its context ends, Tail returns the bare context error, wherever it was.
func TestTail_ReturnsContextError(t *testing.T) {
	var cancel context.CancelFunc // ends the running case's context
	for _, tc := range []struct {
		name      string
		fake      *fakeStream
		delivered func()
		sent      []string
	}{
		{"during the lookup", &fakeStream{lookup: func() string { cancel(); return stopped }}, nil, []string{lookedUp}},
		{"during a poll", &fakeStream{onEnd: func() { cancel() }}, nil, []string{lookedUp, "0-0"}},
		{"while delivering", &fakeStream{gap: encoded(t, 1, 1)}, func() { cancel() }, []string{lookedUp, "0-0", "0-0"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, end := context.WithCancel(t.Context())
			defer end()
			cancel = end
			_, sent, err := tc.fake.tail(ctx, t, "$", tc.delivered)
			if err != context.Canceled { //nolint:errorlint // the bare error is the point
				t.Errorf("Tail = %v, want context.Canceled itself", err)
			}
			if !slices.Equal(sent, tc.sent) {
				t.Errorf("sent %q, want %q", sent, tc.sent)
			}
		})
	}
}
