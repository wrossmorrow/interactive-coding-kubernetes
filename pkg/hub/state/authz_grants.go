// authz_grants.go holds the persisted positive-authz-grant store (issue
// #721): a small (user, repo) -> permission table plus an in-memory
// fallback, so a cold hub restart during a GitHub rate-limit window can
// serve recently confirmed positive grants (within their stale-grace
// window) instead of failing every repo-scoped lookup closed. Negative
// results are never persisted, and definitive denials delete the row so
// revocations converge. Records carry no pkg/hub types (Permission is the
// GitHub permission string decoded by the hub); implementations must be
// safe for concurrent use.
package state

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// AuthzGrant is one persisted positive permission grant for a
// (username, owner/repo) pair. Permission is the GitHub collaborator
// permission string ("read"/"triage"/"write"/"maintain"/"admin"); the hub
// maps it to its own permission levels. StaleUntil is the end of the
// bounded stale-grace window: a rate-limited live lookup may serve the
// grant only while now is before it; beyond that the hub must fail closed.
// Every successful live confirmation refreshes both fields.
type AuthzGrant struct {
	Username   string    `json:"username"`
	Owner      string    `json:"owner"`
	Repo       string    `json:"repo"`
	Permission string    `json:"permission"`
	StaleUntil time.Time `json:"stale_until"`
}

// AuthzGrantStore is the persistence seam behind GitHubRepoAuthorizer's
// stale-grace behavior (issue #721): positive grants only. There is no
// List method: lookups are keyed exactly, and stale rows are harmless
// (the hub checks StaleUntil before serving) — Postgres table growth is
// bounded by the distinct (user, repo) pairs the hub actually resolves.
type AuthzGrantStore interface {
	// LookupAuthzGrant returns the persisted grant for the key; ok is
	// false (nil error) when no row exists. The caller decides staleness
	// from the returned StaleUntil.
	LookupAuthzGrant(ctx context.Context, username, owner, repo string) (AuthzGrant, bool, error)
	// SaveAuthzGrant upserts the grant (last-write-wins on Permission and
	// StaleUntil).
	SaveAuthzGrant(ctx context.Context, grant AuthzGrant) error
	// DeleteAuthzGrant removes the grant (definitive-denial eviction);
	// deleting an absent row is a no-op.
	DeleteAuthzGrant(ctx context.Context, username, owner, repo string) error
	// Close releases any resources the store owns itself; the Postgres
	// implementation's Close is a no-op because its pool is shared with
	// the PostgresStateStore.
	Close() error
}

// compile-time proofs.
var _ AuthzGrantStore = (*MemoryAuthzGrantStore)(nil)
var _ AuthzGrantStore = (*PostgresAuthzGrantStore)(nil)

// maxAuthzGrantMemoryEntries bounds the memory fallback so a long-lived
// hub resolving many distinct (user, repo) pairs cannot grow it without
// limit; over the cap the map is hard-cleared (safe: the store is only an
// optimization — a cleared grant just means the next restart cannot serve
// it under a rate limit).
const maxAuthzGrantMemoryEntries = 4096

// MemoryAuthzGrantStore is the in-memory AuthzGrantStore: the fallback for
// no-Postgres runs (DirStore / LocalSpawner / tests) and the unit under
// test for the hub's persisted-grant paths. Expired grants (StaleUntil at
// or before now) are dropped lazily on lookup and on save. The zero value
// is ready to use.
type MemoryAuthzGrantStore struct {
	mu     sync.Mutex
	byKey  map[string]AuthzGrant
	closed bool
}

// NewMemoryAuthzGrantStore creates an empty in-memory grant store.
func NewMemoryAuthzGrantStore() *MemoryAuthzGrantStore { return &MemoryAuthzGrantStore{} }

func authzGrantKey(username, owner, repo string) string {
	return username + "|" + owner + "/" + repo
}

// LookupAuthzGrant implements AuthzGrantStore: an expired row is dropped
// and reported as absent.
func (m *MemoryAuthzGrantStore) LookupAuthzGrant(_ context.Context, username, owner, repo string) (AuthzGrant, bool, error) {
	key := authzGrantKey(username, owner, repo)
	m.mu.Lock()
	defer m.mu.Unlock()
	g, ok := m.byKey[key]
	if !ok {
		return AuthzGrant{}, false, nil
	}
	if !time.Now().Before(g.StaleUntil) {
		delete(m.byKey, key)
		return AuthzGrant{}, false, nil
	}
	return g, true, nil
}

// SaveAuthzGrant implements AuthzGrantStore: last-write-wins upsert plus a
// lazy sweep of expired rows; over the cap the map is hard-cleared before
// the insert (see maxAuthzGrantMemoryEntries).
func (m *MemoryAuthzGrantStore) SaveAuthzGrant(_ context.Context, grant AuthzGrant) error {
	if grant.Username == "" || grant.Owner == "" || grant.Repo == "" {
		return errors.New("state: SaveAuthzGrant requires username, owner, and repo")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.byKey == nil {
		m.byKey = map[string]AuthzGrant{}
	}
	now := time.Now()
	for k, g := range m.byKey {
		if !now.Before(g.StaleUntil) {
			delete(m.byKey, k)
		}
	}
	if len(m.byKey) >= maxAuthzGrantMemoryEntries {
		clear(m.byKey)
	}
	m.byKey[authzGrantKey(grant.Username, grant.Owner, grant.Repo)] = grant
	return nil
}

// DeleteAuthzGrant implements AuthzGrantStore (absent row = no-op).
func (m *MemoryAuthzGrantStore) DeleteAuthzGrant(_ context.Context, username, owner, repo string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.byKey, authzGrantKey(username, owner, repo))
	return nil
}

// Close implements AuthzGrantStore: no-op (an in-memory store owns nothing
// that needs releasing).
func (m *MemoryAuthzGrantStore) Close() error { return nil }

// PostgresAuthzGrantStore is the Postgres implementation of AuthzGrantStore:
// the authz_grants table created by migrations/010_authz_grants.sql. It
// rides the connection pool of an existing PostgresStateStore built from the
// same --database-url (same package: the private pool is reused directly —
// no pgxpool.New, no second pool). Close is a deliberate no-op: the pool is
// shared with the state store and closed with it.
type PostgresAuthzGrantStore struct {
	pool *PostgresStateStore
}

// NewPostgresAuthzGrantStore builds a grant store sharing the pool of the
// given PostgresStateStore (same package: the private pool field is read
// directly). The returned store does not own the pool.
func NewPostgresAuthzGrantStore(s *PostgresStateStore) *PostgresAuthzGrantStore {
	return &PostgresAuthzGrantStore{pool: s}
}

// Close implements AuthzGrantStore: no-op (the pgxpool.Pool is shared with
// the PostgresStateStore that owns it and must never be closed here).
func (s *PostgresAuthzGrantStore) Close() error { return nil }

// authzGrantExecer is the write half of the shared pool surface (both
// *pgxpool.Pool and *pgxpool.Conn satisfy it; tests inject a fake), the
// same pattern as notifyThreadExecer.
type authzGrantExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// authzGrantQuerier is the read half of the shared pool surface;
// *pgxpool.Pool satisfies it.
type authzGrantQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// authzGrantUpsertSQL is the last-write-wins upsert on the (username,
// owner, repo) primary key.
const authzGrantUpsertSQL = `INSERT INTO authz_grants (username, owner, repo, permission, stale_until)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (username, owner, repo) DO UPDATE SET
	permission  = EXCLUDED.permission,
	stale_until = EXCLUDED.stale_until`

// authzGrantLookupSQL selects the grant row for the key. Staleness is the
// caller's decision (it compares StaleUntil against its own clock), so an
// expired row is returned here and filtered by the consumer.
const authzGrantLookupSQL = `SELECT permission, stale_until FROM authz_grants
WHERE username = $1 AND owner = $2 AND repo = $3`

// authzGrantDeleteSQL removes the grant row (definitive-denial eviction).
const authzGrantDeleteSQL = `DELETE FROM authz_grants WHERE username = $1 AND owner = $2 AND repo = $3`

// LookupAuthzGrant implements AuthzGrantStore: an absent (or expired — the
// caller filters by StaleUntil) row scans as ok=false with a nil error.
func (s *PostgresAuthzGrantStore) LookupAuthzGrant(ctx context.Context, username, owner, repo string) (AuthzGrant, bool, error) {
	return lookupAuthzGrant(ctx, s.pool.pool, username, owner, repo)
}
func lookupAuthzGrant(ctx context.Context, q authzGrantQuerier, username, owner, repo string) (AuthzGrant, bool, error) {
	var g AuthzGrant
	var perm string
	err := q.QueryRow(ctx, authzGrantLookupSQL, username, owner, repo).Scan(&perm, &g.StaleUntil)
	if errors.Is(err, pgx.ErrNoRows) {
		return AuthzGrant{}, false, nil
	}
	if err != nil {
		return AuthzGrant{}, false, err
	}
	g.Username, g.Owner, g.Repo, g.Permission = username, owner, repo, perm
	return g, true, nil
}

// SaveAuthzGrant implements AuthzGrantStore: guarded upsert on the primary
// key.
func (s *PostgresAuthzGrantStore) SaveAuthzGrant(ctx context.Context, grant AuthzGrant) error {
	return saveAuthzGrant(ctx, s.pool.pool, grant)
}

func saveAuthzGrant(ctx context.Context, e authzGrantExecer, grant AuthzGrant) error {
	if grant.Username == "" || grant.Owner == "" || grant.Repo == "" {
		return errors.New("state: SaveAuthzGrant requires username, owner, and repo")
	}
	_, err := e.Exec(ctx, authzGrantUpsertSQL, grant.Username, grant.Owner, grant.Repo, grant.Permission, grant.StaleUntil)
	return err
}

// DeleteAuthzGrant implements AuthzGrantStore (absent row = no-op).
func (s *PostgresAuthzGrantStore) DeleteAuthzGrant(ctx context.Context, username, owner, repo string) error {
	return deleteAuthzGrant(ctx, s.pool.pool, username, owner, repo)
}

func deleteAuthzGrant(ctx context.Context, e authzGrantExecer, username, owner, repo string) error {
	_, err := e.Exec(ctx, authzGrantDeleteSQL, username, owner, repo)
	return err
}
