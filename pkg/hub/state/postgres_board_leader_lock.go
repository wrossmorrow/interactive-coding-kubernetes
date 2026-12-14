package state

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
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
	// boardPollLivenessSQL is the bounded round-trip probe sent on the
	// pinned connection of a held claim: a pgconn-level closed-check alone
	// can never observe a silently dead backend (pgconn flips IsClosed() only
	// when its own status field changes, and nothing touches the pinned
	// connection in steady state), so leadership liveness needs a real
	// round trip to detect Postgres restarts/failovers/backend kills that
	// silently released the session-level advisory lock.
	boardPollLivenessSQL = `SELECT 1`
	// boardPollLivenessTimeout bounds the liveness round trip so a half-open
	// connection costs one failed probe per tick instead of hanging.
	boardPollLivenessTimeout = 3 * time.Second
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
// as a liveness check — a bounded SELECT 1 round trip on the pinned
// connection (3s timeout), preceded by the cheap pgconn closed-check. Any
// probe failure (closed connection, dead or unreachable backend, timeout)
// means the session-level advisory lock is gone — Postgres auto-released it
// when the backend died — so TryClaim reports claimed=false (leadership
// gone) instead of attempting a fresh claim; the caller returns to follower
// mode and may re-claim on a later tick. A silently dead backend (restart,
// failover, pg_terminate_backend, idle reaping) that a closed-check alone
// could never observe is thereby converted into at most one failed liveness
// probe per poll interval.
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

// boardPollConnAlive runs the bounded liveness round trip on the pinned
// connection of a held claim. Any error — including the pgconn error a
// silently dead backend surfaces on read, or a context deadline — means the
// session is gone and Postgres has released the advisory lock, so the caller
// must treat it as leadership lost. The probe context is detached from the
// caller's ctx (a cancelled tick ctx must not read as leadership loss) and
// bounded by the caller-supplied timeout (boardPollLivenessTimeout in
// production; short in tests).
func boardPollConnAlive(ctx context.Context, q wakeLockQuerier, timeout time.Duration) bool {
	probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	var one int
	if err := q.QueryRow(probeCtx, boardPollLivenessSQL).Scan(&one); err != nil {
		return false
	}
	return one == 1
}

// TryClaim implements BoardPollLeaderLock. Three cases:
//
//   - This instance already holds a LIVE claim: the call is
//     holder-idempotent and returns the same release func with
//     claimed=true — it is also the liveness check (a bounded SELECT 1
//     round trip on the pinned connection; any probe failure means the
//     backend died and Postgres auto-released the lock).
//   - This instance does not hold a claim: pin a pool connection and
//     attempt the non-blocking advisory lock. claimed=false (nil error)
//     means a peer holds the claim.
//   - Pin or query errors are returned to the caller, which decides the
//     fallback (TaskWatcher fails open: keep polling).
//
// On success the returned release function must be called to unlock and
// give the connection back to the pool (idempotent).
// boardPollUnlock runs the advisory-unlock round trip on the pinned
// connection of a held claim through the narrow executor surface
// (backfillExecutor: *pgxpool.Conn satisfies it via its embedded *pgx.Conn).
// Like the liveness probe, it is detached from the caller's ctx (a cancelled
// release must not skip the unlock) and BOUNDED: without a deadline a
// black-holed pinned backend (alive-but-wedged, stuck syscall) would park
// the release — and with it the single board-poll goroutine — forever, and
// no replica could then claim the advisory lock. Bounding it lets the Exec
// fail fast; conn.Release() then destroys the failed conn, severing the
// session so Postgres releases the lock server-side, and the next tick
// re-claims.
func boardPollUnlock(ctx context.Context, e boardPollExecer) {
	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), boardPollLivenessTimeout)
	defer cancel()
	_, _ = e.Exec(unlockCtx, boardPollUnlockSQL, boardPollLeaderLockKey)
}

// boardPollExecer is the narrow Exec surface boardPollUnlock needs; the
// pinned *pgxpool.Conn satisfies it via its embedded *pgx.Conn.
type boardPollExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

func (l *PostgresBoardPollLeaderLock) TryClaim(ctx context.Context) (func(), bool, error) {
	l.mu.Lock()
	if l.held != nil {
		conn, rel := l.held, l.release
		// Bounded round-trip liveness probe (the closed-check alone cannot
		// observe a silently dead backend): the closed-check is a cheap
		// short-circuit, and boardPollConnAlive does the real round trip.
		alive := !conn.Conn().IsClosed() && boardPollConnAlive(ctx, conn, boardPollLivenessTimeout)
		if !alive {
			// The pinned connection is closed or the probe failed: Postgres
			// released the session-level advisory lock (connection close or
			// backend death), so leadership is genuinely lost. Drop the stale
			// state and report a follower outcome (no fresh claim here — the
			// caller returns to follower mode and re-claims on a later tick;
			// the release func it already holds still returns the connection
			// to the pool best-effort).
			l.held = nil
			l.release = nil
			l.mu.Unlock()
			return nil, false, nil
		}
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
			// Best-effort unlock (bounded, see boardPollUnlock): the lock
			// is also released automatically when the pinned connection is
			// returned and eventually closes (or destroyed on release after
			// a failed unlock), so a failure here cannot leak the claim.
			boardPollUnlock(ctx, conn)
			conn.Release()
		})
	}
	l.mu.Lock()
	l.held = conn
	l.release = release
	l.mu.Unlock()
	return release, true, nil
}

// LeaderAlive reports whether this lock instance currently holds a board-poll
// leader claim whose pinned connection is locally still open (and thus, as
// far as this replica knows, still holds the session-level advisory lock).
// This is a cheap local closed-check with no round trip; the authoritative
// detection of a silently dead backend lives in TryClaim's bounded liveness
// probe. A false result means leadership was never held or was lost when the
// pinned connection closed.
func (l *PostgresBoardPollLeaderLock) LeaderAlive() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.held != nil && !l.held.Conn().IsClosed()
}
