package state

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// memStore is an in-memory sessions.Store for exercising the state layer in
// isolation (no hub Server involved).
type memStore struct {
	objects map[string][]byte
	listErr error
	getErr  map[string]error
}

func newMemStore() *memStore {
	return &memStore{objects: map[string][]byte{}, getErr: map[string]error{}}
}

func (m *memStore) Put(_ context.Context, key string, data []byte, _ string) error {
	cp := make([]byte, len(data))
	copy(cp, data)
	m.objects[key] = cp
	return nil
}

func (m *memStore) Get(_ context.Context, key string) ([]byte, error) {
	if err, ok := m.getErr[key]; ok && err != nil {
		return nil, err
	}
	data, ok := m.objects[key]
	if !ok {
		return nil, sessions.ErrNotFound
	}
	return data, nil
}

func (m *memStore) List(_ context.Context, prefix string) ([]string, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func (m *memStore) Delete(_ context.Context, key string) error {
	delete(m.objects, key)
	return nil
}

func (m *memStore) Compose(_ context.Context, dstKey string, srcKeys []string, _ string) error {
	var out []byte
	for _, k := range srcKeys {
		out = append(out, m.objects[k]...)
	}
	m.objects[dstKey] = out
	return nil
}

func seed(t *testing.T, store sessions.Store, m sessions.Metadata) {
	t.Helper()
	b, err := json.MarshalIndent(&m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func TestGetReturnsCopyAndErrNotFound(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	seed(t, store, sessions.Metadata{SessionID: "sess-a", SessionName: "a", Status: sessions.StatusActive})
	b := NewBlobStateStore(store)

	meta, err := b.Get(context.Background(), "sess-a")
	if err != nil {
		t.Fatal(err)
	}
	if meta.SessionName != "a" {
		t.Fatalf("SessionName = %q, want a", meta.SessionName)
	}
	// A second Get returns an independent copy: mutating it cannot corrupt
	// the index.
	meta.SessionName = "mutated"
	again, err := b.Get(context.Background(), "sess-a")
	if err != nil || again.SessionName != "a" {
		t.Fatalf("second Get = %+v, %v; Get must return copies", again, err)
	}

	if _, err := b.Get(context.Background(), "missing"); !errors.Is(err, sessions.ErrNotFound) {
		t.Fatalf("Get(missing) err = %v, want sessions.ErrNotFound", err)
	}
}

func TestSaveForcesRunningOffAndDoesNotMutateCaller(t *testing.T) {
	t.Parallel()
	store := newMemStore()
	b := NewBlobStateStore(store)

	meta := &sessions.Metadata{SessionID: "sess-a", SessionName: "a", Status: sessions.StatusActive, Running: true}
	if err := b.Save(context.Background(), meta); err != nil {
		t.Fatal(err)
	}
	if !meta.Running {
		t.Fatal("Save mutated the caller's pointer: Running was cleared")
	}
	raw, err := store.Get(context.Background(), sessions.MetadataKey("sess-a"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(string(raw), "}\n") {
		t.Fatalf("stored metadata does not end with '}\n': %q", string(raw)[len(raw)-4:])
	}
	var stored sessions.Metadata
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Running {
		t.Fatal("stored metadata has running=true; the transient flag must never persist")
	}
}

func TestUpdateSemantics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("fn error aborts without saving", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		seed(t, store, sessions.Metadata{SessionID: "sess-a", Status: sessions.StatusActive})
		b := NewBlobStateStore(store)
		sentinel := errors.New("guard rejected")
		out, err := b.Update(ctx, "sess-a", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			existing.Status = sessions.StatusClosed
			return nil, sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("Update err = %v, want the fn error", err)
		}
		if out != nil {
			t.Fatalf("Update out = %+v, want nil on fn error", out)
		}
		// The store must still hold the pre-update record.
		raw, gerr := store.Get(ctx, sessions.MetadataKey("sess-a"))
		if gerr != nil {
			t.Fatal(gerr)
		}
		var stored sessions.Metadata
		if err := json.Unmarshal(raw, &stored); err != nil {
			t.Fatal(err)
		}
		if stored.Status != sessions.StatusActive {
			t.Fatalf("stored status = %q, want the fn error to leave the record untouched", stored.Status)
		}
	})

	t.Run("absent id passes nil to fn", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		b := NewBlobStateStore(store)
		var sawExisting *sessions.Metadata
		sawCall := false
		out, err := b.Update(ctx, "sess-new", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			sawCall = true
			sawExisting = existing
			m := sessions.Metadata{SessionID: "sess-new", Status: sessions.StatusActive}
			return &m, nil
		})
		if !sawCall {
			t.Fatal("fn was not called for an absent id")
		}
		if sawExisting != nil {
			t.Fatalf("fn existing = %+v, want nil for an absent id (ErrNotFound)", sawExisting)
		}
		if err != nil || out == nil || out.SessionID != "sess-new" {
			t.Fatalf("Update = %+v, %v; want the metadata fn produced", out, err)
		}
	})

	t.Run("non-ErrNotFound Get error propagates without calling fn", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		store.getErr[sessions.MetadataKey("sess-a")] = errors.New("transient store error")
		b := NewBlobStateStore(store)
		fnCalled := false
		out, err := b.Update(ctx, "sess-a", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			fnCalled = true
			return existing, nil
		})
		if err == nil || strings.Contains(err.Error(), "not found") {
			t.Fatalf("Update err = %v, want the propagated store error", err)
		}
		if fnCalled || out != nil {
			t.Fatal("fn must not run (and nothing must save) when the load fails")
		}
	})

	t.Run("fn returning (nil, nil) does not save", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		seed(t, store, sessions.Metadata{SessionID: "sess-a", Status: sessions.StatusPaused})
		b := NewBlobStateStore(store)
		out, err := b.Update(ctx, "sess-a", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			return nil, nil
		})
		if err != nil || out != nil {
			t.Fatalf("Update = %+v, %v; want (nil, nil)", out, err)
		}
		// The index was not written through: the cached entry is still the
		// seeded one.
		meta, gerr := b.Get(ctx, "sess-a")
		if gerr != nil || meta.Status != sessions.StatusPaused {
			t.Fatalf("Get = %+v, %v; want the untouched seeded record", meta, gerr)
		}
	})
}

func TestListUnavailableVersusLoaded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("failed list leaves the index unavailable", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		seed(t, store, sessions.Metadata{SessionID: "sess-a", Status: sessions.StatusActive})
		store.getErr[sessions.MetadataKey("sess-a")] = errors.New("transient store error")
		b := NewBlobStateStore(store, WithHydrationCooldown(50*time.Millisecond))

		if metas, err := b.List(ctx); err == nil || metas != nil {
			t.Fatalf("List = %+v, %v; want an error while a metadata Get fails", metas, err)
		}
		// Within the cooldown: fail fast without re-sweeping.
		if _, err := b.List(ctx); !errors.Is(err, ErrIndexUnavailable) {
			t.Fatalf("List during cooldown err = %v, want ErrIndexUnavailable", err)
		}
		// After the cooldown with the store recovered: the index loads.
		delete(store.getErr, sessions.MetadataKey("sess-a"))
		deadline := time.Now().Add(5 * time.Second)
		for {
			metas, err := b.List(ctx)
			if err == nil && len(metas) == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("List after recovery = %+v, %v; want 1 session", metas, err)
			}
			time.Sleep(2 * time.Millisecond)
		}
	})

	t.Run("loaded index serves without ordering guarantee", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		for _, id := range []string{"sess-a", "sess-b", "sess-c"} {
			seed(t, store, sessions.Metadata{SessionID: id, Status: sessions.StatusActive})
		}
		b := NewBlobStateStore(store)
		metas, err := b.List(ctx)
		if err != nil || len(metas) != 3 {
			t.Fatalf("List = %d sessions, %v; want 3", len(metas), err)
		}
		seen := map[string]bool{}
		for _, m := range metas {
			seen[m.SessionID] = true
		}
		for _, id := range []string{"sess-a", "sess-b", "sess-c"} {
			if !seen[id] {
				t.Fatalf("List missing %s: %+v", id, metas)
			}
		}
	})

	t.Run("list error while the store List fails", func(t *testing.T) {
		t.Parallel()
		store := newMemStore()
		store.listErr = errors.New("list boom")
		b := NewBlobStateStore(store, WithHydrationCooldown(time.Millisecond))
		if metas, err := b.List(ctx); err == nil || metas != nil {
			t.Fatalf("List = %+v, %v; want an error while store List fails", metas, err)
		}
	})
}

func TestDropFromIndexSimulatesOutOfBandDeletion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := newMemStore()
	seed(t, store, sessions.Metadata{SessionID: "sess-a", Status: sessions.StatusActive})
	b := NewBlobStateStore(store)
	if _, err := b.List(ctx); err != nil { // hydrate the index
		t.Fatal(err)
	}
	if err := store.Delete(ctx, sessions.MetadataKey("sess-a")); err != nil {
		t.Fatal(err)
	}
	var dropper IndexDropper = b
	dropper.DropFromIndex("sess-a")
	if metas, err := b.List(ctx); err != nil || len(metas) != 0 {
		t.Fatalf("List = %+v, %v; want the dropped entry gone", metas, err)
	}
	if _, err := b.Get(ctx, "sess-a"); !errors.Is(err, sessions.ErrNotFound) {
		t.Fatalf("Get after drop err = %v, want sessions.ErrNotFound", err)
	}
}

func TestCloseIsNoOp(t *testing.T) {
	t.Parallel()
	b := NewBlobStateStore(newMemStore())
	if err := b.Close(); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
}

// blockingPutStore wraps a sessions.Store and blocks the first Put of
// blockKey until release is closed, signaling entry via entered. It lets a
// test hold a slow store write inside an Update closure open while it
// attempts concurrent Updates.
type blockingPutStore struct {
	sessions.Store
	blockKey string
	entered  chan struct{}
	release  chan struct{}
	once     sync.Once
}

func (b *blockingPutStore) Put(ctx context.Context, key string, data []byte, contentType string) error {
	if key == b.blockKey {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return b.Store.Put(ctx, key, data, contentType)
}

// TestUpdateShardsLockBySession covers issue #948: the Update serialization
// lock is per-session, so a slow store.Put inside one session's Update (e.g.
// a fenced large-object upload running under the lock) must not block a
// concurrent Update on a different session, while a second Update on the
// SAME session still waits (the same-session atomicity the
// stale-generation fence and the rebase/compose serialization rely on).
func TestUpdateShardsLockBySession(t *testing.T) {
	t.Parallel()
	base := newMemStore()
	seed(t, base, sessions.Metadata{SessionID: "sess-a", Status: sessions.StatusActive})
	seed(t, base, sessions.Metadata{SessionID: "sess-b", Status: sessions.StatusActive})
	gated := &blockingPutStore{
		Store:    base,
		blockKey: sessions.MetadataKey("sess-a"),
		entered:  make(chan struct{}),
		release:  make(chan struct{}),
	}
	b := NewBlobStateStore(gated)

	// An Update on sess-a whose save (the blocked Put) stalls mid-closure.
	aDone := make(chan error, 1)
	go func() {
		_, err := b.Update(context.Background(), "sess-a", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			return existing, nil // non-nil return triggers the Save → blocked Put
		})
		aDone <- err
	}()
	select {
	case <-gated.entered:
	case err := <-aDone:
		t.Fatalf("sess-a Update finished before its save blocked: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("sess-a Update never reached its store Put")
	}

	// A concurrent Update on a different session must not wait behind the
	// blocked Put.
	bDone := make(chan error, 1)
	go func() {
		_, err := b.Update(context.Background(), "sess-b", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			return existing, nil
		})
		bDone <- err
	}()
	select {
	case err := <-bDone:
		if err != nil {
			t.Fatalf("sess-b Update while the sess-a save is blocked: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sess-b Update blocked behind a slow Put on sess-a; the Update lock is not sharded per session")
	}

	// Same-session serialization is preserved: a second Update on sess-a
	// still waits for the in-flight one.
	aDone2 := make(chan error, 1)
	go func() {
		_, err := b.Update(context.Background(), "sess-a", func(existing *sessions.Metadata) (*sessions.Metadata, error) {
			return existing, nil
		})
		aDone2 <- err
	}()
	select {
	case <-aDone2:
		t.Fatal("same-session Update committed while the first sess-a Update was still in flight")
	case <-time.After(250 * time.Millisecond):
	}

	close(gated.release)
	if err := <-aDone; err != nil {
		t.Fatalf("sess-a Update: %v", err)
	}
	if err := <-aDone2; err != nil {
		t.Fatalf("second sess-a Update: %v", err)
	}
}
