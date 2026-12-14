package hub

import (
	"context"
	"log"
)

// BoardPollLeaderLock is an optional sticky cross-replica claim used by
// TaskWatcher that pins board polling to a single leader replica. Unlike
// WakeupTickLock (claim → sweep → release, every tick), the board lock is
// held for the watcher's lifetime: the leader re-confirms it every tick
// (TryClaim on a held claim is idempotent and doubles as a liveness check),
// and followers skip all GitHub fetch work, staying fresh via the shared
// board cache instead. A nil lock on the watcher is a no-op that is always
// the leader, preserving single-replica and LocalSpawner/`just dev`
// behavior.
type BoardPollLeaderLock interface {
	// TryClaim attempts a non-blocking claim of board-poll leadership.
	// Holder-idempotent: when the caller already holds the claim, the
	// implementation returns the same release func with claimed=true and
	// acts as a liveness check — a subsequent call reports claimed=false
	// once leadership is lost (e.g. the pinned connection behind a Postgres
	// advisory lock died — the bounded liveness round trip fails — and
	// Postgres auto-released the lock). claimed=false with
	// a nil error means a peer holds the claim (or leadership was lost):
	// the caller should skip its GitHub work. A non-nil error reports a
	// claim failure; callers decide the fallback (TaskWatcher fails open:
	// keep polling — a duplicate poller only burns rate limit, while a
	// stuck follower never refreshes the board).
	TryClaim(ctx context.Context) (release func(), claimed bool, err error)
}

// WithBoardPollLeaderLock sets the optional sticky cross-replica claim that
// pins board polling to a single leader replica. Nil keeps the watcher the
// always-leader single-replica default.
func WithBoardPollLeaderLock(l BoardPollLeaderLock) TaskWatcherOption {
	return func(w *TaskWatcher) { w.boardLeaderLock = l }
}

// SetBoardPollLeaderLock installs the optional sticky cross-replica claim
// (see BoardPollLeaderLock). Nil keeps the watcher on its single-replica
// no-op default.
func (w *TaskWatcher) SetBoardPollLeaderLock(l BoardPollLeaderLock) {
	w.boardLeaderLock = l
}

// ensureBoardLeader reports whether this replica may run the GitHub fetch
// work of a board sweep this tick. With no lock configured the watcher is
// always the leader (single-replica default). Otherwise the claim is
// sticky: the first successful TryClaim is held across ticks, and every
// subsequent tick re-confirms it — a holder-idempotent TryClaim that
// doubles as the liveness check. Leadership loss (claimed=false from a held
// claim) drops the claim and stops polling until a later tick re-acquires
// it; claim errors fail open (keep polling, log once per failure streak).
func (w *TaskWatcher) ensureBoardLeader(ctx context.Context) bool {
	w.mu.Lock()
	lock := w.boardLeaderLock
	w.mu.Unlock()
	if lock == nil {
		return true
	}
	w.mu.Lock()
	held := w.boardLeaderRelease
	w.mu.Unlock()
	if held != nil {
		rel, claimed, err := lock.TryClaim(ctx)
		if err != nil {
			// Liveness/claim check errored: fail open — keep polling as
			// leader (a duplicate poller only burns rate limit; dropping a
			// live leader would leave the board refresh-less). Log once per
			// contiguous failure streak.
			w.mu.Lock()
			first := !w.boardLeaderErrLogged
			w.boardLeaderErrLogged = true
			w.mu.Unlock()
			if first {
				log.Printf("board poll: leader liveness check failed (fail-open, still polling): %v", err)
			}
			return true
		}
		if !claimed {
			// Leadership is gone: the liveness probe on the pinned connection
			// failed (the backend died and Postgres auto-released the advisory
			// lock) or a peer legitimately holds the claim. Drop the stale
			// claim and stop polling until a later tick re-acquires — avoiding
			// a second poller until the lock is genuinely free.
			held()
			w.mu.Lock()
			w.boardLeaderRelease = nil
			w.mu.Unlock()
			log.Printf("board poll: lost board-poll leadership; skipping GitHub fetches until re-elected")
			return false
		}
		w.mu.Lock()
		w.boardLeaderRelease = rel
		w.boardLeaderErrLogged = false
		w.mu.Unlock()
		return true
	}
	rel, claimed, err := lock.TryClaim(ctx)
	if err != nil {
		// Fail open: poll anyway when the lock itself errors. Log once per
		// contiguous failure streak.
		w.mu.Lock()
		first := !w.boardLeaderErrLogged
		w.boardLeaderErrLogged = true
		w.mu.Unlock()
		if first {
			log.Printf("board poll: board-poll leader lock error (fail-open, polling anyway): %v", err)
		}
		return true
	}
	if !claimed {
		// A peer replica holds the claim: this replica is a follower.
		return false
	}
	w.mu.Lock()
	w.boardLeaderRelease = rel
	w.boardLeaderErrLogged = false
	w.mu.Unlock()
	log.Printf("board poll: acquired board-poll leader claim; this replica runs the GitHub sweep")
	return true
}
