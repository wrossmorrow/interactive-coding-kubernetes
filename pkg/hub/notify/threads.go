package notify

import (
	"context"
	"sync"
	"time"
)

// ThreadStore persists the session/PR → Slack-thread mapping so a session's
// event sequence (created → needs-attention → resumed → closed) threads into
// one root message, and the mapping survives notifier restarts when backed
// by Postgres (state.NewPostgresNotifyThreadStore, issue #505). The plain
// (channel, thread_ts) values keep the interface implementable outside this
// package (pkg/hub/state satisfies it structurally without importing notify).
//
// Implementations must be safe for concurrent use. Entries older than the
// configured TTL are treated as absent (a fresh root is opened); pruning of
// expired rows/entries is an implementation detail. Errors never carry the
// webhook URL: the notifier treats a store failure as "no mapping" (fail
// open — a duplicate root is better than a silent notifier).
type ThreadStore interface {
	// Lookup returns the stored (channel, thread_ts) reference for key when
	// one exists and is within its TTL. ok=false with a nil error means no
	// (or expired) entry.
	Lookup(ctx context.Context, key string) (channel, threadTS string, ok bool, err error)
	// Put upserts the reference for key, (re)starting its TTL.
	Put(ctx context.Context, key, channel, threadTS string) error
}

// maxThreadKeys bounds the in-memory store so a long-lived hub cannot leak
// keys (same pattern as the dedup map).
const maxThreadKeys = 4096

// memoryThreadStore is the per-replica fallback ThreadStore: an in-memory
// map with a TTL. Known limitation (documented for issue #505): without
// Postgres the mapping is per-replica and per-process — a replica change or
// hub restart may re-root a conversation with a fresh root message.
type memoryThreadStore struct {
	mu  sync.Mutex
	ttl time.Duration
	now func() time.Time
	m   map[string]memoryThread
}

type memoryThread struct {
	channel  string
	threadTS string
	at       time.Time
}

func newMemoryThreadStore(ttl time.Duration, now func() time.Time) *memoryThreadStore {
	return &memoryThreadStore{ttl: ttl, now: now, m: map[string]memoryThread{}}
}

func (s *memoryThreadStore) Lookup(_ context.Context, key string) (string, string, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.m[key]
	if !ok {
		return "", "", false, nil
	}
	if s.now().Sub(e.at) >= s.ttl {
		delete(s.m, key)
		return "", "", false, nil
	}
	return e.channel, e.threadTS, true, nil
}

func (s *memoryThreadStore) Put(_ context.Context, key, channel, threadTS string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.m) > maxThreadKeys {
		now := s.now()
		for k, e := range s.m {
			if now.Sub(e.at) >= s.ttl {
				delete(s.m, k)
			}
		}
	}
	s.m[key] = memoryThread{channel: channel, threadTS: threadTS, at: s.now()}
	return nil
}
