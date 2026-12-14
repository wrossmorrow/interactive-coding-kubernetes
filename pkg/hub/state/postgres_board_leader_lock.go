package state

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
)

// boardPollLeaderLockKey is the fixed session-level advisory lock key for
// the sticky board-poll leader claim. It is deliberately distinct from
// wakeTickLockKey: the wake sweep and the board poll can each have exactly
// one replica at a time, and the two claims must never block each other. A
// single small constant cannot practically collide with the 64-bit
// hashtextextended keys used by updateSessionTx's per-session transaction
// advisory locks, and even a collision would only add harmless
// serialization (never incorrectness).
const boardPollLeaderLockKey int64 = 2

const (
	boardPollTryLockSQL = `SELECT pg_try_advisory_lock($1)`
	boardPollUnlockSQL  = `SELECT pg_advisory_unlock($1)`
)

// PostgresBoardPollLeaderLock is the Postgres implementation of the hub
// package's BoardPollLeaderLock: a sticky cross-replica claim that pins
// board polling to a single leader replica. It rides the connection pool of
// an existing PostgresStateStore built from the same --database-url (same
// package: the private pool is reused directly, the same pattern as
// NewPostgresBoardCacheStore / NewPostgresWakeupTickLock).
//
// Mechanism (mirrors PostgresWakeupTickLock, with one difference): pin one
// pgxpool connection, take pg_try_advisory_lock on a fixed key
// (session-level, non-blocking), and keep the pinned connection for the
// holder's lifetime — the board lock is STICKY, not per-tick. If the holder
// dies the pinned connection closes and Postgres auto-releases the lock, so
// a peer's next TryClaim acquires it — self-healing, no lease table.
//
// Liveness: a TryClaim call from the current holder is idempotent and acts
// as a liveness check — a pgconn-level closed-check on the pinned
// connection (no round trip). If the connection died, the advisory lock has
// already been auto-released by Postgres, so TryClaim reports
// claimed=false (leadership gone) instead of attempting a fresh claim; the
// caller returns to follower mode and may re-claim on a later tick.
type PostgresBoardPollLeaderLock struct {
	pool *pgxpool.Pool

	// mu guards the held-claim state. TaskWatcher polls TryClaim from one
	// goroutine, but the release callback and potential future callers make
	// the mutex cheap insurance.
	mu      sync.Mutex
	held    *pgxpool.Conn // pinned connection of the current holder (nil = not holding)
	release func()        // idempotent release of the held claim
}

// NewPostgresBoardPollLeaderLock builds a board-poll leader lock sharing the
// pool of the given PostgresStateStore (same package: the private pool field
// is read directly). The returned lock does not own the pool.
func NewPostgresBoardPollLeaderLock(s *PostgresStateStore) *PostgresBoardPollLeaderLock {
	return &PostgresBoardPollLeaderLock{pool: s.pool}
}

// tryBoardPollLock issues the claim statement through the narrow querier
// surface (same discipline as tryWakeTickLock): one non-blocking
// session-level pg_try_advisory_lock bound to the fixed leader key.
func tryBoardPollLock(ctx context.Context, q wakeLockQuerier) (bool, error) {
	var claimed bool
	if err := q.QueryRow(ctx, boardPollTryLockSQL, boardPollLeaderLockKey).Scan(&claimed); err != nil {
		return false, err
	}
	return claimed, nil
}

// TryClaim implements BoardPollLeaderLock. Three cases:
//
//   - This instance already holds a LIVE claim: the call is
//     holder-idempotent and returns the same release func with
//     claimed=true — it is also the liveness check (a closed pinned
//     connection means Postgres auto-released the lock).
//   - This instance does not hold a claim: pin a pool connection and
//     attempt the non-blocking advisory lock. claimed=false (nil error)
//     means a peer holds the claim.
//   - Pin or query errors are returned to the caller, which decides the
//     fallback (TaskWatcher fails open: keep polling).
//
// On success the returned release function must be called to unlock and
// give the connection back to the pool (idempotent).
func (l *PostgresBoardPollLeaderLock) TryClaim(ctx context.Context) (func(), bool, error) {
	l.mu.Lock()
	if l.held != nil {
		if l.held.Conn().IsClosed() {
			// The pinned connection is gone: Postgres already auto-released
			// the session-level advisory lock when it closed, so leadership
			// is genuinely lost. Drop the stale state and report a follower
			// outcome (no fresh claim here — the caller returns to follower
			// mode and re-claims on a later tick).
			l.held = nil
			l.release = nil
			l.mu.Unlock()
			return nil, false, nil
		}
		rel := l.release
		l.mu.Unlock()
		return rel, true, nil
	}
	l.mu.Unlock()

	conn, err := l.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("state: board poll leader lock acquire: %w", err)
	}
	claimed, err := tryBoardPollLock(ctx, conn)
	if err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("state: board poll leader lock: %w", err)
	}
	if !claimed {
		conn.Release()
		return nil, false, nil
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			l.mu.Lock()
			if l.held == conn {
				l.held = nil
				l.release = nil
			}
			l.mu.Unlock()
			// Best-effort unlock: the lock is also released automatically
			// when the pinned connection is returned and eventually closes,
			// so a failure here cannot leak the claim.
			_, _ = conn.Exec(context.WithoutCancel(ctx), boardPollUnlockSQL, boardPollLeaderLockKey)
			conn.Release()
		})
	}
	l.mu.Lock()
	l.held = conn
	l.release = release
	l.mu.Unlock()
	return release, true, nil
}

// LeaderAlive reports whether this lock instance currently holds a live
// board-poll leader claim: a pinned connection that is still open (and thus
// still holds the session-level advisory lock). A false result means
// leadership was never held or was lost when the pinned connection died.
func (l *PostgresBoardPollLeaderLock) LeaderAlive() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held != nil && !l.held.Conn().IsClosed()
}
