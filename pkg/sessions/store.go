package sessions

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
)

// ErrNotFound is returned by Store.Get when an object does not exist.
var ErrNotFound = errors.New("object not found")

// Store is the object-storage contract shared by DirStore, HTTPStore, and GCSStore.
type Store interface {
	Put(ctx context.Context, key string, data []byte, contentType string) error
	Get(ctx context.Context, key string) ([]byte, error)
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, key string) error
	Compose(ctx context.Context, dstKey string, srcKeys []string, contentType string) error
}

// Rebaser is an optional Store capability: stores that implement it can apply
// the resume rebase (swap in the rehydrated compacted base AND drop the
// shadowed at/above-base tail parts) as one operation on the backing store.
// HTTPStore implements it so the pi-sessiond rebase talks to a hub endpoint
// that performs both steps atomically under the hub's state lock: a naive
// Put-base-then-per-part-Delete sequence never works against the hub, which
// exposes no DELETE route for objects, and leaving the shadowed parts behind
// would double-append their lines on every read and let a later hub-side
// ComposeSession bake the duplicates into compacted.jsonl.gz permanently.
// Stores without the capability (DirStore/GCSStore) fall back to the explicit
// Put-then-Delete sequence in Uploader.RebaseResumedPrefix.
type Rebaser interface {
	RebaseBase(ctx context.Context, compactedKey string, gzippedBase []byte) error
}

// ComposeSession combines a session's canonical byte stream into
// sessions/<id>/compacted.jsonl.gz using Store.Compose: an existing compacted
// base is the first compose source, and only parts whose parsed byte offset
// is at/above the base's decompressed length are appended (parts below the
// base are shadowed by it — their bytes are already inside the base, and
// ReadRawJSONL applies the same filter). Folding the base in is what keeps
// the close/finalize path lossless when the only carriers of post-compaction
// tail bytes were parts already folded into a rebased base (e.g. the shadowed
// at/above-base parts RebaseResumedPrefix deletes), and makes repeated
// composes idempotent: after one compose every included part sits below the
// new base length, so a re-compose contributes nothing further.
func ComposeSession(ctx context.Context, store Store, sessionID string) error {
	if store == nil {
		return nil
	}
	var baseLen int64
	hasBase := false
	compacted, baseErr := store.Get(ctx, CompactedKey(sessionID))
	switch {
	case baseErr == nil:
		base, err := gunzipAll(compacted)
		if err != nil {
			// A corrupt base (e.g. an object PUT before the boundary-side gzip
			// validation existed) must not wedge close/finalize: the terminal
			// metadata save runs behind this compose, so a hard failure here
			// would retry forever. Fall back to a parts-only compose — with no
			// usable base length the shadow filter keeps every part, so no tail
			// bytes are skipped — and log loudly.
			log.Printf("WARNING: session %s: compacted base is unreadable (%v); falling back to parts-only compose", sessionID, err)
			hasBase = false
			baseLen = 0
		} else {
			baseLen = int64(len(base))
			hasBase = true
		}
	case !errors.Is(baseErr, ErrNotFound):
		return fmt.Errorf("read compacted base for %s: %w", sessionID, baseErr)
	}

	keys, err := store.List(ctx, PartsPrefix(sessionID))
	if err != nil {
		return fmt.Errorf("list parts for %s: %w", sessionID, err)
	}
	srcs := make([]string, 0, len(keys))
	for _, k := range keys {
		off, ok := ParsePartOffset(k)
		if !ok || off < baseLen {
			continue
		}
		srcs = append(srcs, k)
	}
	if len(srcs) == 0 {
		// The base (when present) already covers every part: the compacted
		// object is the full stream and there is nothing to fold.
		return nil
	}
	sort.Strings(srcs)
	if hasBase {
		srcs = append([]string{CompactedKey(sessionID)}, srcs...)
	}
	return store.Compose(ctx, CompactedKey(sessionID), srcs, PartContentType)
}

// unconfiguredStore is a fail-loud Store returned when a process role has no
// object store wired (e.g. --role=ingestor without a cloud bucket). Every
// method returns an explicit error instead of silently behaving like an empty
// local DirStore.
type unconfiguredStore struct {
	reason string
}

// NewUnconfiguredStore returns a Store whose operations all fail loudly with
// reason (defaulting to "object store is not configured" when empty).
func NewUnconfiguredStore(reason string) Store {
	if reason == "" {
		reason = "object store is not configured"
	}
	return &unconfiguredStore{reason: reason}
}

func (u *unconfiguredStore) err() error {
	return errors.New(u.reason)
}

func (u *unconfiguredStore) Put(context.Context, string, []byte, string) error { return u.err() }
func (u *unconfiguredStore) Get(context.Context, string) ([]byte, error)       { return nil, u.err() }
func (u *unconfiguredStore) List(context.Context, string) ([]string, error)    { return nil, u.err() }
func (u *unconfiguredStore) Delete(context.Context, string) error              { return u.err() }
func (u *unconfiguredStore) Compose(context.Context, string, []string, string) error {
	return u.err()
}
