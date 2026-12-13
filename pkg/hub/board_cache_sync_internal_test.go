package hub

import (
	"context"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// gatedSinceStore blocks the FIRST LoadBoardCacheSince caller inside the
// load until the test releases it, letting every later caller pass straight
// through. It deterministically reproduces the concurrent-caller
// interleaving of refreshUnclaimedRepos (per-sweep PollOnce + board_updated
// peer-sync catch-up): caller X computes an earlier mark and parks inside
// the store, caller Y computes a strictly later mark and completes, and the
// test then releases X so its earlier mark is stored last.
type gatedSinceStore struct {
	state.BoardCacheStore
	gate    chan struct{}
	entered chan struct{}
	release chan struct{}
}

func newGatedSinceStore(base state.BoardCacheStore) *gatedSinceStore {
	return &gatedSinceStore{
		BoardCacheStore: base,
		gate:            make(chan struct{}, 1),
		entered:         make(chan struct{}),
		release:         make(chan struct{}),
	}
}

func (s *gatedSinceStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*state.BoardCacheSnapshot, error) {
	select {
	case s.gate <- struct{}{}:
		// First caller: claim the gate, signal entry, and block until
		// released. Later callers find the gate taken and pass through.
		close(s.entered)
		<-s.release
	default:
	}
	return s.BoardCacheStore.LoadBoardCacheSince(ctx, since)
}

// TestRefreshUnclaimedReposWatermarkMonotonic guards the high-water mark
// against the concurrent-caller race: refreshUnclaimedRepos has two callers
// (the PollOnce sweep and the peer-sync catch-up loop), and if an out-of-
// order store leaves the caller with the EARLIER mark storing last, the
// watermark regresses — every later refresh then re-decodes the overlap
// window until the marks re-converge, and monotonicity-dependent callers
// break silently. The mark must only ever advance.
func TestRefreshUnclaimedReposWatermarkMonotonic(t *testing.T) {
	t.Parallel()
	store := newGatedSinceStore(state.NewMemoryBoardCacheStore())
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
	ctx := context.Background()

	// Caller X enters the load first and parks inside the store; its mark
	// (captured before the store call) is strictly earlier than any mark
	// computed after this point.
	doneX := make(chan struct{})
	go func() {
		defer close(doneX)
		w.refreshUnclaimedRepos(ctx, nil)
	}()
	<-store.entered

	// Caller Y (peer-sync catch-up) computes its strictly later mark and
	// runs to completion while X is still inside the store.
	w.refreshUnclaimedRepos(ctx, nil)
	w.mu.Lock()
	afterY := w.boardWatermark
	w.mu.Unlock()
	if afterY.IsZero() {
		t.Fatal("watermark did not advance after the completed caller")
	}

	// Release X: its earlier mark must not regress the watermark.
	close(store.release)
	<-doneX
	w.mu.Lock()
	final := w.boardWatermark
	w.mu.Unlock()
	if final.Before(afterY) {
		t.Fatalf("watermark regressed: %v after the out-of-order store, want monotonic (>= %v)", final, afterY)
	}
}
