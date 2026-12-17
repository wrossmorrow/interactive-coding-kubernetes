package state

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// notifyThreadQuerier is the read half of the shared pool surface (both
// *pgxpool.Pool and *pgxpool.Conn satisfy it; tests inject a fake).
type notifyThreadQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// notifyThreadExecer is the write half of the shared pool surface.
type notifyThreadExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// PostgresNotifyThreadStore is the Postgres implementation of the notifier's
// notify.ThreadStore contract (issue #505; pkg/hub pins the compile-time
// match): the notify_threads table created by migrations/007_notify_threads.sql.
// It rides the connection pool of an existing PostgresStateStore built from
// the same --database-url (same package: the private pool is reused directly
// — no pgxpool.New, no second pool). Persistence gives Slack thread
// continuity across hub restarts and replica changes (the in-memory fallback
// in pkg/hub/notify is per-replica). The (channel, thread_ts) signatures are
// deliberately plain strings: this package must not import pkg/hub/notify.
type PostgresNotifyThreadStore struct {
	pool *pgxpool.Pool
	ttl  time.Duration
}

// NewPostgresNotifyThreadStore builds a thread store sharing the pool of the
// given PostgresStateStore (same package: the private pool field is read
// directly). ttl <= 0 falls back to the notifier's 7-day default: mappings
// older than the TTL are treated as absent (a fresh Slack root is opened),
// which bounds the table's live footprint without a pruner. The returned
// store does not own the pool and has no Close (the pool is shared with the
// state store).
func NewPostgresNotifyThreadStore(s *PostgresStateStore, ttl time.Duration) *PostgresNotifyThreadStore {
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	}
	return &PostgresNotifyThreadStore{pool: s.pool, ttl: ttl}
}

// notifyThreadLookupSQL selects a live (unexpired) mapping for the key; the
// cutoff is computed by the caller so tests do not depend on the database
// clock agreeing with the hub's.
const notifyThreadLookupSQL = `SELECT channel, thread_ts FROM notify_threads WHERE thread_key = $1 AND updated_at >= $2`

// Lookup implements notify.ThreadStore: an expired or absent row scans as
// ok=false with a nil error (the notifier opens a fresh root).
func (s *PostgresNotifyThreadStore) Lookup(ctx context.Context, key string) (string, string, bool, error) {
	return lookupNotifyThread(ctx, s.pool, key, time.Now().Add(-s.ttl))
}

func lookupNotifyThread(ctx context.Context, q notifyThreadQuerier, key string, cutoff time.Time) (string, string, bool, error) {
	var channel, ts string
	err := q.QueryRow(ctx, notifyThreadLookupSQL, key, cutoff).Scan(&channel, &ts)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return channel, ts, true, nil
}

// notifyThreadByThreadSQL is the reverse lookup (issue #532): an inbound
// Slack thread reply arrives as (channel, thread_ts) and must resolve to the
// correlated key. Same TTL-cutoff pattern as the forward lookup: the cutoff
// is computed by the caller (never the DB clock). Served by the
// (channel, thread_ts) index from migrations/008_notify_threads_reverse_idx.sql.
// The ORDER BY is deliberate (issue #553): when several keys map to the same
// thread (issue:/pr: planner-thread aliases duplicate the session key's
// forward mapping by design), a non-"#" session key wins deterministically
// (lexicographic smallest within each class), so slackbot.forwardThreadReply
// never resolves a planner-thread reply to a "#" key it would drop. Mirror of
// memoryThreadStore.LookupByThread.
const notifyThreadByThreadSQL = `SELECT thread_key FROM notify_threads WHERE channel = $1 AND thread_ts = $2 AND updated_at >= $3
ORDER BY (thread_key LIKE '%#%'), thread_key
LIMIT 1`

// LookupByThread implements the notify.ThreadStore reverse lookup: an
// expired or absent row scans as ok=false with a nil error.
func (s *PostgresNotifyThreadStore) LookupByThread(ctx context.Context, channel, threadTS string) (string, bool, error) {
	return lookupNotifyThreadByThread(ctx, s.pool, channel, threadTS, time.Now().Add(-s.ttl))
}

func lookupNotifyThreadByThread(ctx context.Context, q notifyThreadQuerier, channel, threadTS string, cutoff time.Time) (string, bool, error) {
	var key string
	err := q.QueryRow(ctx, notifyThreadByThreadSQL, channel, threadTS, cutoff).Scan(&key)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return key, true, nil
}

// notifyThreadRowsQuerier is the multi-row read half of the pool surface
// (*pgxpool.Pool and *pgxpool.Conn satisfy it); used by LookupAllByThread.
type notifyThreadRowsQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// notifyThreadAllByThreadSQL is the issue #593 variant of the reverse
// lookup: every live (unexpired) key mapped to (channel, thread_ts),
// newest-first by updated_at (ties broken lexicographically by thread_key
// for determinism, matching the memory store and the ThreadStore contract).
// Target consumers (!solve/!fix/!create in
// pkg/hub/slackbot) resolve the newest pr:/issue:/repo#N-shaped alias on a
// /plan thread, where the plain LookupByThread deliberately returns the
// session key. Same caller-computed TTL cutoff (never the DB clock) and the
// same (channel, thread_ts) index from migrations/008_notify_threads_reverse_idx.sql.
const notifyThreadAllByThreadSQL = `SELECT thread_key FROM notify_threads WHERE channel = $1 AND thread_ts = $2 AND updated_at >= $3
ORDER BY updated_at DESC, thread_key`

// LookupAllByThread implements notify.ThreadStore's issue #593 reverse
// lookup: an expired or absent thread yields an empty slice with a nil
// error; real errors surface to the caller (which fails open).
func (s *PostgresNotifyThreadStore) LookupAllByThread(ctx context.Context, channel, threadTS string) ([]string, error) {
	return lookupNotifyThreadsByThread(ctx, s.pool, channel, threadTS, time.Now().Add(-s.ttl))
}

func lookupNotifyThreadsByThread(ctx context.Context, q notifyThreadRowsQuerier, channel, threadTS string, cutoff time.Time) ([]string, error) {
	rows, err := q.Query(ctx, notifyThreadAllByThreadSQL, channel, threadTS, cutoff)
	if err != nil {
		return nil, err
	}
	keys, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	if keys == nil {
		keys = []string{}
	}
	return keys, nil
}

// notifyThreadUpsertSQL is the trivially-keyed upsert: one row per
// correlation key, last-write-wins on (channel, thread_ts), updated_at
// bumped so the row's TTL restarts with every re-root.
const notifyThreadUpsertSQL = `INSERT INTO notify_threads (thread_key, channel, thread_ts, updated_at)
VALUES ($1, $2, $3, now())
ON CONFLICT (thread_key) DO UPDATE SET
	channel    = EXCLUDED.channel,
	thread_ts  = EXCLUDED.thread_ts,
	updated_at = now()`

// Put implements notify.ThreadStore.
func (s *PostgresNotifyThreadStore) Put(ctx context.Context, key, channel, threadTS string) error {
	return upsertNotifyThread(ctx, s.pool, key, channel, threadTS)
}

func upsertNotifyThread(ctx context.Context, ex notifyThreadExecer, key, channel, threadTS string) error {
	_, err := ex.Exec(ctx, notifyThreadUpsertSQL, key, channel, threadTS)
	return err
}
