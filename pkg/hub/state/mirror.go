package state

import (
	"context"
	"encoding/json"
	"log"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// MirroringStateStore decorates a non-blob SessionStateStore (Postgres in
// production) with a best-effort cold-archive mirror onto an object store:
// when a session's metadata makes a terminal or archive transition (status
// becomes closed, or Archived is toggled in either direction), the final
// sessions/<id>/metadata.json document is copied to the wrapped
// sessions.Store so terminal sessions stay self-describing in the object
// store. Active updates (create, daemon flushes, wake-ups, settings, fork,
// rejoin) are never mirrored: the first blob write for a session is its
// first terminal/archive transition.
//
// The mirror is fail-open: the inner state store stays authoritative and a
// blob write failure is logged and swallowed (Save/Update still report
// success).
type MirroringStateStore struct {
	inner SessionStateStore
	blobs sessions.Store
	logf  func(format string, args ...any)
}

// compile-time proof that MirroringStateStore implements the interface.
var _ SessionStateStore = (*MirroringStateStore)(nil)

// NewMirroringStateStore wraps inner with a cold-archive mirror onto blobs.
// logf receives mirror-failure reports (nil = log.Printf).
func NewMirroringStateStore(inner SessionStateStore, blobs sessions.Store, logf func(format string, args ...any)) *MirroringStateStore {
	if logf == nil {
		logf = log.Printf
	}
	return &MirroringStateStore{inner: inner, blobs: blobs, logf: logf}
}

// Get implements SessionStateStore (delegated to inner).
func (m *MirroringStateStore) Get(ctx context.Context, id string) (*sessions.Metadata, error) {
	return m.inner.Get(ctx, id)
}

// List implements SessionStateStore (delegated to inner).
func (m *MirroringStateStore) List(ctx context.Context) ([]sessions.Metadata, error) {
	return m.inner.List(ctx)
}

// Close implements SessionStateStore (delegated to inner).
func (m *MirroringStateStore) Close() error { return m.inner.Close() }

// Save implements SessionStateStore: persists through inner, then mirrors to
// the blob store when the write is a cold-archive transition. The previous
// record is read best-effort first (absent/unreadable = no previous record).
func (m *MirroringStateStore) Save(ctx context.Context, meta *sessions.Metadata) error {
	prev := m.prev(ctx, meta.SessionID)
	if err := m.inner.Save(ctx, meta); err != nil {
		return err
	}
	if coldArchiveTransition(prev, meta) {
		m.mirror(ctx, meta)
	}
	return nil
}

// Update implements SessionStateStore: delegates under inner's serialization
// lock (capturing the pre-fn record), then mirrors to the blob store when
// the committed write is a cold-archive transition. Mirror failures never
// fail the update.
func (m *MirroringStateStore) Update(ctx context.Context, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	var prev *sessions.Metadata
	out, err := m.inner.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing != nil {
			// fn usually mutates existing in place, so snapshot before it runs.
			cp := *existing
			prev = &cp
		}
		return fn(existing)
	})
	if err != nil {
		return nil, err
	}
	if out != nil && coldArchiveTransition(prev, out) {
		m.mirror(ctx, out)
	}
	return out, nil
}

// prev returns a copy of the persisted record for id, or nil when absent or
// unreadable (treated as "no previous record", never as an error).
func (m *MirroringStateStore) prev(ctx context.Context, id string) *sessions.Metadata {
	meta, err := m.inner.Get(ctx, id)
	if err != nil || meta == nil {
		return nil
	}
	return meta
}

// coldArchiveTransition reports whether next is a cold-archive transition
// from prev: status becoming closed (from any other status, or from an
// absent record) or Archived toggled (set or cleared). Active-status writes
// and no-op updates never mirror.
func coldArchiveTransition(prev, next *sessions.Metadata) bool {
	if next == nil {
		return false
	}
	prevClosed := prev != nil && prev.Status == sessions.StatusClosed
	if next.Status == sessions.StatusClosed && !prevClosed {
		return true
	}
	prevArchived := prev != nil && prev.Archived
	if next.Archived != prevArchived {
		return true
	}
	return false
}

// mirror writes the terminal metadata.json document to the blob store using
// the same serialization as BlobStateStore.Save (MarshalIndent + trailing
// newline). Fail-open: errors are logged, never returned.
func (m *MirroringStateStore) mirror(ctx context.Context, meta *sessions.Metadata) {
	cp := *meta
	cp.Running = false // transient runtime flag is never persisted
	data, err := json.MarshalIndent(&cp, "", "  ")
	if err != nil {
		m.logf("cold-archive mirror %s: marshal: %v", meta.SessionID, err)
		return
	}
	if err := m.blobs.Put(ctx, sessions.MetadataKey(meta.SessionID), append(data, '\n'), sessions.JSONContentType); err != nil {
		m.logf("cold-archive mirror %s: %v", meta.SessionID, err)
	}
}
