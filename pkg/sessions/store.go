package sessions

import (
	"context"
	"errors"
	"fmt"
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

// ComposeSession combines all ordered parts/part-*.jsonl.gz objects for
// sessionID into sessions/<id>/compacted.jsonl.gz using Store.Compose.
// Because parts are immutable and offset-ordered, calling ComposeSession again
// after additional pause/rejoin cycles idempotently re-composes the full stream.
func ComposeSession(ctx context.Context, store Store, sessionID string) error {
	if store == nil {
		return nil
	}
	keys, err := store.List(ctx, PartsPrefix(sessionID))
	if err != nil {
		return fmt.Errorf("list parts for %s: %w", sessionID, err)
	}
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, ok := ParsePartOffset(k); ok {
			parts = append(parts, k)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	sort.Strings(parts)
	return store.Compose(ctx, CompactedKey(sessionID), parts, PartContentType)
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
