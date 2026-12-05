package state

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// wakeTickLockKey is the fixed session-level advisory lock key for the
// per-tick wake sweep claim. A single small constant cannot practically
// collide with the 64-bit hashtextextended keys used by updateSessionTx's
// per-session transaction advisory locks, and even a collision would only
// add harmless serialization (never incorrectness).
const wakeTickLockKey int64 = 1

const (
	wakeTryLockSQL = `SELECT pg_try_advisory_lock($1)`
	wakeUnlockSQL  = `SELECT pg_advisory_unlock($1)`
)

// PostgresWakeupTickLock is the Postgres implementation of the hub package's
// WakeupTickLock: a cross-replica per-tick claim for the WakeWatcher sweep.
// It rides the connection pool of an existing PostgresStateStore built from
// the same --database-url (same package: the private pool is reused directly,
// the same pattern as NewPostgresBoardCacheStore).
//
// Mechanism: pin one pgxpool connection, take pg_try_advisory_lock on a
// fixed key (session-level, non-blocking), and hand the caller a release
// function that runs pg_advisory_unlock and returns the connection. If the
// holder dies mid-sweep the pinned connection closes and Postgres
// auto-releases the lock — self-healing, no lease table or stale-lease
// cleanup needed. A transaction-scoped pg_try_advisory_xact_lock is
// deliberately NOT used: a sweep can run minutes (per-session timeout x N
// sessions) and a long-open transaction would pin an MVCC snapshot.
type PostgresWakeupTickLock struct {
	pool *pgxpool.Pool
}

// NewPostgresWakeupTickLock builds a tick lock sharing the pool of the given
// PostgresStateStore (same package: the private pool field is read directly).
// The returned lock does not own the pool.
func NewPostgresWakeupTickLock(s *PostgresStateStore) *PostgresWakeupTickLock {
	return &PostgresWakeupTickLock{pool: s.pool}
}

// wakeLockQuerier is the narrow QueryRow surface tryWakeTickLock needs;
// both *pgxpool.Pool and *pgxpool.Conn satisfy it, and tests exercise the
// SQL/args discipline without a live database (same pattern as rowRower in
// postgres.go).
type wakeLockQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func tryWakeTickLock(ctx context.Context, q wakeLockQuerier) (bool, error) {
	var claimed bool
	if err := q.QueryRow(ctx, wakeTryLockSQL, wakeTickLockKey).Scan(&claimed); err != nil {
		return false, err
	}
	return claimed, nil
}

// TryClaim implements WakeupTickLock: pins a pool connection and attempts
// the non-blocking advisory lock. On success the returned release function
// must be called to unlock and give the connection back to the pool (it is
// idempotent). claimed=false means a peer holds the claim. A pin or query
// error is returned to the caller, which decides the fallback.
func (l *PostgresWakeupTickLock) TryClaim(ctx context.Context) (func(), bool, error) {
	conn, err := l.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("state: wakeup tick lock acquire: %w", err)
	}
	claimed, err := tryWakeTickLock(ctx, conn)
	if err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("state: wakeup tick lock: %w", err)
	}
	if !claimed {
		conn.Release()
		return nil, false, nil
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			// Best-effort unlock: the lock is also released automatically when
			// the pinned connection is returned and eventually closes, so a
			// failure here cannot leak the claim.
			_, _ = conn.Exec(context.WithoutCancel(ctx), wakeUnlockSQL, wakeTickLockKey)
			conn.Release()
		})
	}
	return release, true, nil
}
