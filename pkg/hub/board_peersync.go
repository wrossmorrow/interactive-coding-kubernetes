package hub

import (
	"context"
	"log"
	"sync"
)

// ---------- Multi-replica peer-sync catch-up ----------
//
// With hub.replicas > 1 (shared BoardCacheStore + hub_events
// LISTEN/NOTIFY), GET /api/board serves strictly from the handling
// replica's in-memory TaskWatcher maps. A replica that takes a GitHub
// webhook (HandleGitHubWebhookEvent) or finishes a poll sweep writes
// through to the shared store and publishes board_updated, but its peers
// forward that event to browsers without refreshing their own in-memory
// board cache — their only cross-replica refresh is the per-sweep
// refreshUnclaimedRepos once per --board-interval tick. Until then,
// round-robin requests waffle between the fresh (webhook-handling) replica
// and the stale peer.
//
// StartPeerSync closes the gap: each board_updated event triggers an
// incremental catch-up of this replica's in-memory board cache from the
// shared store, so the peer converges within milliseconds instead of up to
// a full poll interval.

// StartPeerSync subscribes to the hub event log and, on each board_updated
// event, triggers an incremental catch-up of this replica's in-memory board
// cache from the shared BoardCacheStore. It works with both the memory and
// the Postgres event log and returns a stop function. No-op (nil-safe
// stop) when the watcher has no hub or no board cache.
//
// Coalescing: at most one catch-up runs at a time; events arriving while
// one is in-flight set a pending flag that re-runs the catch-up exactly
// once when it finishes. The catch-up body runs on its own goroutine, so
// the subscribe loop never blocks on the store.
//
// Change-gated re-publish (loop safety): the catch-up applies the shared
// store's delta and re-publishes board_updated ONLY when this replica's
// in-memory board actually changed, so browsers connected to THIS
// replica's SSE stream refresh (board_updated is the UI's only board
// refresh trigger). An unconditional re-publish would ping-pong forever
// (the event log fans a publish back out to all subscribers, including
// the publisher); a change-gated one terminates: the origin replica and
// any already-converged peer apply the echo as a no-op —
// applyBoardSnapshotLocked dedupes via jsonDeepEqual and reports
// changed==false — leaving at most one echo per convergence. The catch-up
// still never marks any sweep changed and never writes through to the
// store.
//
// Missed notifications: live fan-out is drop-on-slow, so a lagging
// subscriber can miss events; the per-sweep refreshUnclaimedRepos
// backstop (once per --board-interval tick in PollOnce) still bounds
// staleness. Fail-open: a Subscribe error is logged and the peer sync
// stays off — the sweep backstop keeps working.
func (w *TaskWatcher) StartPeerSync(ctx context.Context) func() {
	if w == nil || w.hub == nil || w.boardCache == nil {
		return func() {}
	}
	pctx, cancel := context.WithCancel(ctx)
	ch, err := w.hub.EventLog().Subscribe(pctx, "")
	if err != nil {
		cancel()
		log.Printf("board peersync: subscribe failed: %v", err)
		return func() {}
	}
	var mu sync.Mutex
	running, pending := false, false
	go func() {
		for {
			select {
			case <-pctx.Done():
				return
			case ev, ok := <-ch:
				if !ok {
					return
				}
				if ev.Type != "board_updated" {
					continue
				}
				mu.Lock()
				if running {
					// A catch-up is in flight: request exactly one re-run
					// when it finishes instead of starting a concurrent one.
					pending = true
					mu.Unlock()
					continue
				}
				running = true
				mu.Unlock()
				go w.peerSyncCatchUpLoop(pctx, &mu, &running, &pending)
			}
		}
	}()
	return func() { cancel() }
}

// peerSyncCatchUpLoop applies the shared store's delta to this replica's
// in-memory board cache, draining the pending flag: events arriving during
// a catch-up collapse into a single queued re-run. The body is the existing
// watermarked incremental path (hydrateBoardCache is an idempotent one-shot;
// refreshUnclaimedRepos reads LoadBoardCacheSince(watermark -
// boardCacheClockOverlap)), so steady-state cost is O(changed rows) and no
// per-request store read is added to handleBoard.
func (w *TaskWatcher) peerSyncCatchUpLoop(ctx context.Context, mu *sync.Mutex, running, pending *bool) {
	for {
		// Change-gated re-publish (loop safety, see StartPeerSync): apply the
		// shared store's delta and, only when this replica's board actually
		// changed, re-publish board_updated so browsers on this replica's
		// SSE stream refetch /api/board. No sweep marking, no write-through:
		// an unchanged catch-up (including echoes of this rebroadcast) stays
		// silent.
		changed := w.hydrateBoardCache(ctx)
		if w.refreshUnclaimedRepos(ctx, nil) {
			changed = true
		}
		if changed && w.hub != nil {
			w.hub.broadcastBoardUpdate()
		}
		mu.Lock()
		again := *pending
		*pending = false
		if !again {
			*running = false
		}
		mu.Unlock()
		if !again {
			return
		}
	}
}
