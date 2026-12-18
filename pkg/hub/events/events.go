// Package events defines a storage-agnostic hub event log: publish/subscribe
// with opaque, lexicographically orderable cursors, backing GET
// /api/hub/events SSE replay via Last-Event-ID.
package events

import (
	"context"
	"encoding/json"
	"time"
)

// Event is one entry in the hub event stream. Payload holds the exact JSON
// bytes broadcast to SSE clients; the other fields are log-level envelope
// data (cursor, filtering).
type Event struct {
	ID        string          `json:"id"` // opaque cursor assigned by the log
	Type      string          `json:"type"`
	Repo      string          `json:"repo,omitempty"`
	SessionID string          `json:"session_id,omitempty"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// EventFilter narrows EventLog.List: zero fields match everything; After is
// an exclusive cursor; Limit <= 0 returns all matches (bounded by capacity).
// Newest selects the most recent Limit matches — the tail of the matching
// set, still returned in ascending ID order — instead of the oldest ones;
// it is ignored when Limit <= 0. Newest turns the read into a newest-first
// query (id DESC, reversed) so a caller only interested in the current tail
// never pages through the entire retained history.
type EventFilter struct {
	Type      string
	Repo      string
	SessionID string
	After     string
	Limit     int
	Newest    bool
}

// EventLog is a publishable, replayable event stream.
type EventLog interface {
	// Publish assigns an opaque cursor to ev (zero ev.ID is filled in),
	// fans it out non-blocking to live subscribers with drop-on-slow
	// semantics, and returns the cursor.
	Publish(ctx context.Context, ev Event) (string, error)
	// Subscribe returns a channel closed when ctx is done. afterCursor ""
	// is live-only; a valid cursor replays buffered events with ID after it
	// in ascending order without dropping any, then streams live (a cursor
	// older than the oldest buffered event replays everything buffered);
	// an unparseable cursor returns an error and the caller decides the
	// fallback. Live fan-out after replay remains drop-on-slow.
	Subscribe(ctx context.Context, afterCursor string) (<-chan Event, error)
	// List returns buffered events matching f in ascending ID order
	// (f.Newest selects the most recent Limit matches first).
	List(ctx context.Context, f EventFilter) ([]Event, error)
}
