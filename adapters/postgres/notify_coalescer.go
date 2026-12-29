package postgres

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/xraph/grove/drivers/pgdriver"

	"github.com/xraph/fabriq/core/command"
)

// Default settings for NotifyCoalescer.
const (
	DefaultCoalescerMinWindow     = 5 * time.Millisecond
	DefaultCoalescerMaxWindow     = 50 * time.Millisecond
	DefaultCoalescerIdleThreshold = 25 * time.Millisecond
	DefaultCoalescerBurstCount    = 4
	DefaultCoalescerFlushTimeout  = 5 * time.Second
)

// ErrCoalescerClosed is returned when Notify is called after Close.
var ErrCoalescerClosed = errors.New("fabriq: notify coalescer is closed")

// NotifyFunc delivers a single coalesced notification on channel.
type NotifyFunc func(ctx context.Context, channel, payload string) error

// CoalescerStats snapshots adaptive coalescing behavior.
type CoalescerStats struct {
	Requested     int64
	Sent          int64
	Coalesced     int64
	Errors        int64
	CurrentWindow time.Duration
	Pending       bool
}

// CoalescerOption tunes NotifyCoalescer.
type CoalescerOption func(*NotifyCoalescer)

// WithCoalescerMinWindow sets the initial burst coalescing window.
func WithCoalescerMinWindow(d time.Duration) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if d > 0 {
			c.minWindow = d
			c.window = d
		}
	}
}

// WithCoalescerMaxWindow caps the adaptive burst coalescing window.
func WithCoalescerMaxWindow(d time.Duration) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if d > 0 {
			c.maxWindow = d
		}
	}
}

// WithCoalescerIdleThreshold sets how long the channel must be quiet before a
// Notify call fires immediately without coalescing delay.
func WithCoalescerIdleThreshold(d time.Duration) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if d > 0 {
			c.idleThreshold = d
		}
	}
}

// WithCoalescerBurstThreshold sets how many coalesced notifications trigger an
// adaptive doubling of the window (up to MaxWindow).
func WithCoalescerBurstThreshold(n int) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if n > 0 {
			c.burstThreshold = n
		}
	}
}

// WithCoalescerClock overrides the wall clock (for deterministic unit tests).
func WithCoalescerClock(now func() time.Time) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if now != nil {
			c.now = now
		}
	}
}

// WithCoalescerFlushTimeout bounds background timer and Close flushes.
func WithCoalescerFlushTimeout(d time.Duration) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if d > 0 {
			c.flushTimeout = d
		}
	}
}

// WithCoalescerBaseContext sets the parent context for timer-driven flushes.
func WithCoalescerBaseContext(ctx context.Context) CoalescerOption {
	return func(c *NotifyCoalescer) {
		if ctx != nil {
			c.baseCtx = ctx
		}
	}
}

// NotifyCoalescer adaptively coalesces bursts of pg_notify calls onto a single
// wakeup per window, avoiding Postgres AsyncQueueLock serialization at high TPS
// while preserving zero-delay wakeups when traffic is sparse.
//
// No background goroutine runs while idle; a single time.AfterFunc timer is
// armed only when notifications arrive inside an active burst window.
type NotifyCoalescer struct {
	channel        string
	send           NotifyFunc
	minWindow      time.Duration
	maxWindow      time.Duration
	idleThreshold  time.Duration
	burstThreshold int
	flushTimeout   time.Duration
	baseCtx        context.Context
	now            func() time.Time

	mu             sync.Mutex
	closed         bool
	sending        bool
	pending        bool
	pendingPayload string
	timer          *time.Timer
	window         time.Duration
	burstCount     int
	lastSent       time.Time

	requested int64
	sent      int64
	coalesced int64
	errs      int64
}

// NewNotifyCoalescer constructs a coalescer backed by send.
func NewNotifyCoalescer(channel string, send NotifyFunc, opts ...CoalescerOption) *NotifyCoalescer {
	c := &NotifyCoalescer{
		channel:        channel,
		send:           send,
		minWindow:      DefaultCoalescerMinWindow,
		maxWindow:      DefaultCoalescerMaxWindow,
		idleThreshold:  DefaultCoalescerIdleThreshold,
		burstThreshold: DefaultCoalescerBurstCount,
		flushTimeout:   DefaultCoalescerFlushTimeout,
		baseCtx:        context.Background(),
		now:            time.Now,
		window:         DefaultCoalescerMinWindow,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.maxWindow < c.minWindow {
		c.maxWindow = c.minWindow
	}
	if c.window < c.minWindow {
		c.window = c.minWindow
	}
	return c
}

// NewPGNotifyCoalescer constructs a coalescer that emits Postgres pg_notify on
// channel through the adapter's pool.
func NewPGNotifyCoalescer(pg *pgdriver.PgDB, channel string, opts ...CoalescerOption) *NotifyCoalescer {
	return NewNotifyCoalescer(channel, func(ctx context.Context, ch, payload string) error {
		_, err := pg.Exec(ctx, `SELECT pg_notify($1, $2)`, ch, payload)
		return err
	}, opts...)
}

// Notify fires immediately when the channel has been idle for at least
// idleThreshold; during a burst it coalesces the wakeup into the current
// adaptive window and retains the latest payload.
func (c *NotifyCoalescer) Notify(ctx context.Context, payload string) error {
	now := c.now()

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrCoalescerClosed
	}
	c.requested++

	idle := c.lastSent.IsZero() || now.Sub(c.lastSent) >= c.idleThreshold
	if idle && !c.sending && !c.pending {
		c.window = c.minWindow
		c.burstCount = 0
		c.sending = true
		c.mu.Unlock()
		return c.dispatch(ctx, payload)
	}

	c.pending = true
	c.pendingPayload = payload
	c.coalesced++
	c.burstCount++
	if c.burstCount >= c.burstThreshold {
		c.burstCount = 0
		next := c.window * 2
		if next > c.maxWindow {
			next = c.maxWindow
		}
		c.window = next
	}
	if c.timer == nil {
		delay := c.window
		c.timer = time.AfterFunc(delay, c.onTimer)
	}
	c.mu.Unlock()
	return nil
}

// Flush cancels any armed timer and delivers a pending notification immediately.
func (c *NotifyCoalescer) Flush(ctx context.Context) error {
	c.mu.Lock()
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	if !c.pending || c.sending {
		c.mu.Unlock()
		return nil
	}
	payload := c.pendingPayload
	c.pendingPayload = ""
	c.pending = false
	c.sending = true
	c.mu.Unlock()
	return c.dispatch(ctx, payload)
}

// Close marks the coalescer closed, stops its timer, and performs a final
// bounded flush if a notification is pending.
func (c *NotifyCoalescer) Close() error {
	c.mu.Lock()
	c.closed = true
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	if !c.pending || c.sending {
		c.mu.Unlock()
		return nil
	}
	payload := c.pendingPayload
	c.pendingPayload = ""
	c.pending = false
	c.sending = true
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(c.baseCtx, c.flushTimeout)
	defer cancel()
	return c.dispatch(ctx, payload)
}

// PostCommitHook adapts NotifyCoalescer to command.PostCommitHook so callers
// can coalesce outbox wakeups after a command batch commits using the last
// envelope ID. An empty change slice is a no-op.
func (c *NotifyCoalescer) PostCommitHook() command.PostCommitHook {
	return command.PostCommitFunc(func(ctx context.Context, changes []command.Change) {
		if len(changes) == 0 {
			return
		}
		_ = c.Notify(ctx, changes[len(changes)-1].Envelope.ID)
	})
}

// Stats returns a point-in-time snapshot of coalescer counters.
func (c *NotifyCoalescer) Stats() CoalescerStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return CoalescerStats{
		Requested:     c.requested,
		Sent:          c.sent,
		Coalesced:     c.coalesced,
		Errors:        c.errs,
		CurrentWindow: c.window,
		Pending:       c.pending,
	}
}

func (c *NotifyCoalescer) onTimer() {
	c.mu.Lock()
	c.timer = nil
	if c.closed || !c.pending || c.sending {
		c.mu.Unlock()
		return
	}
	payload := c.pendingPayload
	c.pendingPayload = ""
	c.pending = false
	c.sending = true
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(c.baseCtx, c.flushTimeout)
	defer cancel()
	_ = c.dispatch(ctx, payload)
}

func (c *NotifyCoalescer) dispatch(ctx context.Context, payload string) error {
	err := c.send(ctx, c.channel, payload)

	c.mu.Lock()
	c.sending = false
	if err != nil {
		c.errs++
	} else {
		c.sent++
		c.lastSent = c.now()
	}
	if !c.closed && c.pending && c.timer == nil {
		delay := c.window
		c.timer = time.AfterFunc(delay, c.onTimer)
	}
	c.mu.Unlock()
	return err
}
