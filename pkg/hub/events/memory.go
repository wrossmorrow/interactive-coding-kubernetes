package events

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// DefaultCapacity is the default ring-buffer capacity of a MemoryEventLog.
const DefaultCapacity = 1000

// ErrBadCursor is returned by Subscribe when the after-cursor does not match
// the log's cursor format (e.g. a tampered Last-Event-ID header).
var ErrBadCursor = errors.New("events: invalid cursor")

// cursorWidth zero-pads the monotonic counter so cursors sort
// lexicographically the same way they sort numerically.
const cursorWidth = 20

// MemoryEventLog is an in-process EventLog backed by a bounded ring buffer:
// zero-infra, suitable for single-replica hubs, `just dev`, and tests.
type MemoryEventLog struct {
	mu      sync.Mutex
	buf     []Event // ascending by ID
	cap     int
	counter uint64
	subs    map[chan Event]struct{}
}

// NewMemoryEventLog creates a MemoryEventLog with the given ring-buffer
// capacity (non-positive falls back to DefaultCapacity).
func NewMemoryEventLog(cap int) *MemoryEventLog {
	if cap <= 0 {
		cap = DefaultCapacity
	}
	return &MemoryEventLog{cap: cap, subs: map[chan Event]struct{}{}}
}

func formatCursor(n uint64) string { return fmt.Sprintf("%0*d", cursorWidth, n) }

func validCursor(s string) bool {
	if len(s) != cursorWidth {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Publish implements EventLog; it never blocks (slow subscribers drop).
func (l *MemoryEventLog) Publish(ctx context.Context, ev Event) (string, error) {
	l.mu.Lock()
	if ev.ID == "" {
		l.counter++
		ev.ID = formatCursor(l.counter)
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	l.buf = append(l.buf, ev)
	if over := len(l.buf) - l.cap; over > 0 {
		l.buf = l.buf[over:]
	}
	for ch := range l.subs {
		select {
		case ch <- ev:
		default:
		}
	}
	l.mu.Unlock()
	return ev.ID, nil
}

// Subscribe implements EventLog.
func (l *MemoryEventLog) Subscribe(ctx context.Context, afterCursor string) (<-chan Event, error) {
	if afterCursor != "" && !validCursor(afterCursor) {
		return nil, fmt.Errorf("%w: %q", ErrBadCursor, afterCursor)
	}
	l.mu.Lock()
	// Replay + registration under one lock so no event published in between
	// can be missed. Count the replayable events first and size the channel
	// to hold all of them, so replay never drops the tail when a reconnect
	// cursor is further back than a fixed 64-slot buffer could carry. The
	// sends below therefore never block (no lock-held deadlock) even for a
	// gap up to the full ring-buffer capacity.
	replay := 0
	if afterCursor != "" {
		for _, ev := range l.buf {
			if ev.ID > afterCursor {
				replay++
			}
		}
	}
	buf := replay
	if buf < 64 {
		buf = 64
	}
	ch := make(chan Event, buf)
	if afterCursor != "" {
		for _, ev := range l.buf {
			if ev.ID <= afterCursor {
				continue
			}
			ch <- ev // guaranteed capacity: replay events already counted
		}
	}
	l.subs[ch] = struct{}{}
	l.mu.Unlock()
	go func() {
		<-ctx.Done()
		l.mu.Lock()
		delete(l.subs, ch)
		l.mu.Unlock()
		close(ch) // safe: removed from subs under the lock, no concurrent sends
	}()
	return ch, nil
}

// List implements EventLog.
func (l *MemoryEventLog) List(ctx context.Context, f EventFilter) ([]Event, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Event
	for _, ev := range l.buf {
		if f.Type != "" && ev.Type != f.Type {
			continue
		}
		if f.Repo != "" && ev.Repo != f.Repo {
			continue
		}
		if f.SessionID != "" && ev.SessionID != f.SessionID {
			continue
		}
		if f.After != "" && ev.ID <= f.After {
			continue
		}
		out = append(out, ev)
	}
	if f.Limit > 0 && len(out) > f.Limit {
		if f.Newest {
			out = out[len(out)-f.Limit:]
		} else {
			out = out[:f.Limit]
		}
	}
	return out, nil
}

// Subscribers reports the current live subscriber count (tests/diagnostics).
func (l *MemoryEventLog) Subscribers() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.subs)
}
