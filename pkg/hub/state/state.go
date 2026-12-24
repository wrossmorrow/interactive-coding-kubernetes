// Package state implements the session-hub session-metadata state layer: a
// SessionStateStore interface and a BlobStateStore implementation that wraps a
// sessions.Store with the in-memory metadata index, the load→mutate→save
// serialization lock, and the lazy hydration sweep used by the hub's metadata
// readers and writers. The hub owns all persistence; daemons never write the
// store directly.
package state

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// SessionStateStore is the hub's session-metadata state layer: indexed,
// copy-returning reads and writes over a sessions.Store blob backend.
type SessionStateStore interface {
	// Get returns a copy of the session metadata for id, served from the
	// in-memory index when present and otherwise read through from the
	// store (with a concurrent-write re-check of the index) and installed
	// write-through. It returns sessions.ErrNotFound when the session does
	// not exist. Callers may freely mutate the returned copy.
	Get(ctx context.Context, id string) (*sessions.Metadata, error)
	// List returns the persisted metadata for every indexed session. The
	// index is hydrated lazily on first use; concurrent callers wait for
	// the in-flight sweep (bounded by ctx). It returns an error when the
	// index could not be read, so callers can surface a 5xx (or skip their
	// sweep) instead of an empty UI; the next call retries. No ordering is
	// guaranteed.
	List(ctx context.Context) ([]sessions.Metadata, error)
	// Save persists meta and writes it through to the index. The transient
	// Running flag is forced off (it is never persisted) and the caller's
	// pointer is not mutated: callers set meta.Running themselves after
	// saving, for broadcasts and responses.
	Save(ctx context.Context, meta *sessions.Metadata) error
	// Update atomically loads the metadata for id (or nil when absent),
	// runs fn under that session's serialization lock (sharded by session
	// id, issue #948: Updates on different sessions never block on each
	// other), and saves the metadata fn returns when it is non-nil:
	//   - sessions.ErrNotFound on load → fn(nil);
	//   - any other load error → returned without calling fn;
	//   - an fn error → returned without saving (or writing);
	//   - fn returning (nil, nil) → no save, Update returns (nil, nil).
	// fn may perform raw sessions.Store writes while running (the archive
	// path requires this), but must not call back into the same
	// SessionStateStore: the lock is non-reentrant.
	Update(ctx context.Context, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error)
	// Close releases any resources held by the store. BlobStateStore runs no
	// goroutines; Close is a no-op returning nil.
	Close() error
}

// IndexDropper is an optional SessionStateStore capability used by tests to
// simulate an out-of-band store deletion: the object is removed from the
// store and from the in-memory index, exactly as a session deleted outside
// the hub process would present. Production code never calls it.
type IndexDropper interface {
	DropFromIndex(id string)
}

// compile-time proof that BlobStateStore implements the interface.
var _ SessionStateStore = (*BlobStateStore)(nil)
var _ IndexDropper = (*BlobStateStore)(nil)

// defaultHydrationCooldown suppresses a new hydration sweep for this long
// after a failed one, so a degraded store fails fast (5xx / skipped sweep)
// instead of re-sweeping on every list request.
const defaultHydrationCooldown = 10 * time.Second

// ErrIndexUnavailable is returned by List when the in-memory index could not
// be read or hydrated (store failure, cooldown after a failed sweep, or a
// cancelled context).
var ErrIndexUnavailable = errors.New("metadata index unavailable")

// Option configures a BlobStateStore.
type Option func(*BlobStateStore)

// WithHydrationCooldown overrides the post-failure hydration cooldown
// (production keeps the 10s default; tests inject a short window).
func WithHydrationCooldown(d time.Duration) Option {
	return func(b *BlobStateStore) { b.cooldown = d }
}

// BlobStateStore is a SessionStateStore backed by a sessions.Store with an
// in-memory index of persisted session metadata, hydrated lazily on first
// list so UI loads do not pay one store Get per session. Index values are
// handed out as (shallow) copies so callers cannot overwrite scalar fields
// of a cached entry; nested maps (ModelConfig etc.) are shared with the
// index, which is safe because no caller mutates them. The index is written
// by hydration and Save write-through only: store changes made outside this
// hub process are not visible until restart (acceptable for the
// single-replica deployment).
type BlobStateStore struct {
	store sessions.Store

	// updateMu guards updateLocks, the per-session serialization locks of
	// Update (issue #948). Update holds its session's lock across the
	// load → fn → save sequence, so a fenced upload on one session (the
	// stale-generation fence runs its network store writes under the lock)
	// can no longer stall Updates on every other session — the serialization
	// is per-session, mirroring PostgresStateStore's per-id advisory lock.
	// The lock is never taken by Get/Save/List (they are serialized through
	// the index lock alone), mirroring the former metaMu/indexMu split in
	// the hub Server. Entries are created on first use and retained for the
	// process lifetime (one mutex per session ever Updated, like the index
	// map itself).
	updateMu    sync.Mutex
	updateLocks map[string]*sync.Mutex

	indexMu    sync.RWMutex
	index      map[string]sessions.Metadata
	indexReady bool
	sweeping   chan struct{}
	retryAfter time.Time
	cooldown   time.Duration
}

// NewBlobStateStore creates a BlobStateStore over store.
func NewBlobStateStore(store sessions.Store, opts ...Option) *BlobStateStore {
	b := &BlobStateStore{
		store:       store,
		index:       map[string]sessions.Metadata{},
		updateLocks: map[string]*sync.Mutex{},
		cooldown:    defaultHydrationCooldown,
	}
	for _, opt := range opts {
		opt(b)
	}
	return b
}

// Close is a no-op: BlobStateStore runs no goroutines.
func (b *BlobStateStore) Close() error { return nil }

// Get implements SessionStateStore.
func (b *BlobStateStore) Get(ctx context.Context, id string) (*sessions.Metadata, error) {
	// Serve from the in-memory index when present; a single session read
	// never forces a full store hydration.
	b.indexMu.RLock()
	if meta, ok := b.index[id]; ok {
		cp := meta
		b.indexMu.RUnlock()
		return &cp, nil
	}
	b.indexMu.RUnlock()

	data, err := b.store.Get(ctx, sessions.MetadataKey(id))
	if err != nil {
		return nil, err
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}
	if meta.SessionID == "" {
		meta.SessionID = id
	}
	// A concurrent write-through may have installed a newer value for this
	// id after our store read; prefer it over the stale copy.
	b.indexMu.Lock()
	if cur, ok := b.index[id]; ok {
		cp := cur
		b.indexMu.Unlock()
		return &cp, nil
	}
	b.index[id] = meta
	b.indexMu.Unlock()
	return &meta, nil
}

// Save implements SessionStateStore.
func (b *BlobStateStore) Save(ctx context.Context, meta *sessions.Metadata) error {
	cp := *meta
	cp.Running = false // transient runtime flag is never persisted
	data, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	if err := b.store.Put(ctx, sessions.MetadataKey(meta.SessionID), append(data, '\n'), sessions.JSONContentType); err != nil {
		return err
	}
	// Write-through: the index tracks exactly what the store now holds, so
	// list handlers never re-read what this hub just wrote.
	b.indexMu.Lock()
	b.index[meta.SessionID] = cp
	b.indexMu.Unlock()
	return nil
}

// Update implements SessionStateStore.
func (b *BlobStateStore) Update(ctx context.Context, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	// Hold this session's serialization lock across load → fn → save so
	// concurrent Update callers for the same session (and the check-then-act
	// sequences built on them) are ordered. fn may perform raw store writes
	// under this lock. Updates for different sessions take different locks
	// and never block on each other (issue #948).
	b.updateMu.Lock()
	mu := b.updateLocks[id]
	if mu == nil {
		mu = &sync.Mutex{}
		b.updateLocks[id] = mu
	}
	b.updateMu.Unlock()
	mu.Lock()
	defer mu.Unlock()
	existing, err := b.Get(ctx, id)
	if err != nil {
		if !errors.Is(err, sessions.ErrNotFound) {
			return nil, err
		}
		existing = nil
	}
	out, err := fn(existing)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if err := b.Save(ctx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// List implements SessionStateStore.
func (b *BlobStateStore) List(ctx context.Context) ([]sessions.Metadata, error) {
	b.indexMu.Lock()
	var done chan struct{}
	start := false
	if !b.indexReady {
		switch {
		case b.sweeping != nil:
			// A hydration is in flight: wait for it below.
			done = b.sweeping
		case time.Now().After(b.retryAfter):
			b.sweeping = make(chan struct{})
			done = b.sweeping
			start = true
		default:
			// Within the cooldown after a failed hydration: fail fast
			// (5xx / skipped sweep) instead of re-sweeping a degraded
			// store on every request.
		}
	}
	b.indexMu.Unlock()

	if start {
		b.hydrate()
		close(done)
		b.indexMu.Lock()
		b.sweeping = nil
		b.indexMu.Unlock()
	} else if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	b.indexMu.Lock()
	defer b.indexMu.Unlock()
	if !b.indexReady {
		return nil, ErrIndexUnavailable
	}
	out := make([]sessions.Metadata, 0, len(b.index))
	for _, m := range b.index {
		out = append(out, m)
	}
	return out, nil
}

// DropFromIndex removes id from the in-memory index (see IndexDropper).
func (b *BlobStateStore) DropFromIndex(id string) {
	b.indexMu.Lock()
	delete(b.index, id)
	b.indexMu.Unlock()
}

// sessionIDFromMetadataKey derives the session id from a
// "sessions/<id>/metadata.json" store key.
func sessionIDFromMetadataKey(key string) string {
	return strings.TrimSuffix(strings.TrimPrefix(key, "sessions/"), "/metadata.json")
}

// hydrate (re)builds the in-memory metadata index by listing sessions/ and
// fetching every */metadata.json object concurrently with a bounded worker
// pool. It runs on its own bounded context (not the caller's request ctx, so
// a client disconnect cannot abort the sweep) and merges its results into
// the existing index under the lock: entries installed by concurrent
// write-throughs since the sweep started survive, because they reflect newer
// hub writes. If any store read fails, the index is left unloaded so the
// next list re-hydrates and retries the misses (suppressed for the
// cooldown).
func (b *BlobStateStore) hydrate() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	keys, listErr := b.store.List(ctx, "sessions/")
	if listErr != nil {
		log.Printf("metadata index hydrate list sessions: %v", listErr)
	}
	var failedGets int32
	cache := make(map[string]sessions.Metadata)
	if listErr == nil {
		cache = make(map[string]sessions.Metadata, len(keys))
		jobs := make(chan string, len(keys))
		for _, k := range keys {
			if strings.HasSuffix(k, "/metadata.json") {
				jobs <- k
			}
		}
		close(jobs)
		var wg sync.WaitGroup
		var cacheMu sync.Mutex
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for k := range jobs {
					data, err := b.store.Get(ctx, k)
					if err != nil {
						// A key that vanished between List and Get (eventual
						// consistency, out-of-band deletion) is not a store
						// failure that should block the index from loading.
						// All Store implementations report this as
						// sessions.ErrNotFound (never fs.ErrNotExist).
						if !errors.Is(err, sessions.ErrNotFound) {
							atomic.AddInt32(&failedGets, 1)
						}
						continue
					}
					var m sessions.Metadata
					if err := json.Unmarshal(data, &m); err != nil {
						continue
					}
					if m.SessionID == "" {
						m.SessionID = sessionIDFromMetadataKey(k)
					}
					cacheMu.Lock()
					cache[m.SessionID] = m
					cacheMu.Unlock()
				}
			}()
		}
		wg.Wait()
	}
	b.indexMu.Lock()
	if listErr == nil {
		for id, m := range cache {
			if _, ok := b.index[id]; !ok {
				b.index[id] = m
			}
		}
	}
	if listErr == nil && failedGets == 0 {
		b.indexReady = true
	} else {
		// A failed sweep must not become a retry storm: callers fail
		// fast (5xx / skipped sweep) until the cooldown expires.
		b.retryAfter = time.Now().Add(b.cooldown)
	}
	b.indexMu.Unlock()
}
