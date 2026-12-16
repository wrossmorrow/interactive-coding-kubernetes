package state

import (
	"context"
	"embed"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// PostgresStateStore is a SessionStateStore backed by a standard Postgres
// database (no extensions, no vendor-specific features): session metadata is
// the JSONB source of truth in sessions.metadata, with indexed projection
// columns (session_kind, status, repo, issue_number, pr_number, archived,
// started_at, updated_at, ended_at) derived from the metadata on every write
// so board-style queries can run over the indexes. updated_at (column) is set
// to now() by the store on every successful upsert, independent of the JSONB
// updated_at string (the one-time backfill is the exception: it binds the
// imported metadata's own timestamp), so (archived, updated_at DESC) is a
// reliable recency index. Schema is created/updated by the embedded
// migrations in migrations/*.sql applied at construction.
type PostgresStateStore struct {
	pool *pgxpool.Pool
}

// compile-time proof that PostgresStateStore implements SessionStateStore.
var _ SessionStateStore = (*PostgresStateStore)(nil)

// NewPostgresStateStore opens a pgx connection pool for connString (a
// standard postgres:// URL or pgconn key=value string), pings to fail fast,
// and applies any unapplied embedded migrations. Safe to call repeatedly
// against the same database: migrations are idempotent and tracked in
// schema_migrations.
func NewPostgresStateStore(ctx context.Context, connString string) (*PostgresStateStore, error) {
	pool, err := pgxpool.New(ctx, connString)
	if err != nil {
		return nil, fmt.Errorf("state: parse postgres config: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("state: connect postgres: %w", err)
	}
	if err := runMigrations(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return &PostgresStateStore{pool: pool}, nil
}

// Close closes the underlying connection pool.
func (s *PostgresStateStore) Close() error {
	s.pool.Close()
	return nil
}

// Get implements SessionStateStore: returns sessions.ErrNotFound when the
// session row does not exist.
func (s *PostgresStateStore) Get(ctx context.Context, id string) (*sessions.Metadata, error) {
	var doc []byte
	err := s.pool.QueryRow(ctx, `SELECT metadata FROM sessions WHERE session_id = $1`, id).Scan(&doc)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, sessions.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	meta, err := decodeMetadata(doc)
	if err != nil {
		return nil, err
	}
	if meta.SessionID == "" {
		meta.SessionID = id
	}
	return meta, nil
}

// Save implements SessionStateStore: a plain upsert of meta (no
// read-modify-write). The transient Running flag is forced off (never
// persisted) and the caller's pointer is not mutated. meta.SessionID must be
// set (see mergeHubMetadata for the caller-side derivation precedent).
func (s *PostgresStateStore) Save(ctx context.Context, meta *sessions.Metadata) error {
	if meta == nil {
		return errors.New("state: Save requires non-nil metadata")
	}
	return upsertMetadata(ctx, s.pool, meta)
}

// Update implements SessionStateStore: atomic read-modify-write in one
// transaction. A transaction-scoped advisory lock keyed on id serializes
// concurrent Updates of the same session (including the absent-row create
// path, which FOR UPDATE alone cannot lock); the existing row is then
// selected FOR UPDATE (fn receives nil when absent), fn's non-nil result is
// upserted under the row lock, a nil result is a no-op returning (nil, nil),
// and an fn error aborts with no write.
func (s *PostgresStateStore) Update(ctx context.Context, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	return updateSessionTx(ctx, tx, id, fn)
}

// updateSessionTx performs the Update read-modify-write on tx: it first
// takes a transaction-scoped advisory lock keyed on id, then selects the
// existing row FOR UPDATE (fn receives nil when absent), upserts fn's
// non-nil result under the row lock, and commits the transaction before
// returning. A nil fn result is a no-op (rollback releases the locks, no
// write); an fn error aborts with no write.
func updateSessionTx(ctx context.Context, tx pgx.Tx, id string, fn func(existing *sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	// The advisory lock is held until commit/rollback and serializes every
	// Update of the same id across transactions. FOR UPDATE alone locks zero
	// rows for an absent session, so two concurrent create-Updates on the
	// same id would both run fn(nil) and last-writer-wins via the upsert;
	// with the advisory lock, the second transaction's SELECT (read
	// committed) sees the row the first committed. Hash collisions only cause
	// extra serialization across different ids (never incorrectness). The
	// key is hashed in Go and passed as int64: no text parameter, so no
	// Postgres string-encoding edge cases (issue #527: NUL bytes in text
	// parameters are rejected with SQLSTATE 22021).
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(id)); err != nil {
		return nil, fmt.Errorf("state: advisory lock session %s: %w", id, err)
	}
	// Transitional double-lock: also hold the pre-#530 hashtextextended
	// lock so mixed-version hub replicas keep mutually excluding during a
	// rolling upgrade (see advisoryLockKey doc).
	if err := legacyAdvisoryLockTx(ctx, tx, id); err != nil {
		return nil, fmt.Errorf("state: advisory lock session %s (legacy key): %w", id, err)
	}
	var doc []byte
	err := tx.QueryRow(ctx, `SELECT metadata FROM sessions WHERE session_id = $1 FOR UPDATE`, id).Scan(&doc)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// Absent row: fn decides whether to create it.
	case err != nil:
		return nil, err
	default:
		var existing sessions.Metadata
		if err := json.Unmarshal(doc, &existing); err != nil {
			return nil, fmt.Errorf("state: decode session %s: %w", id, err)
		}
		if existing.SessionID == "" {
			existing.SessionID = id
		}
		out, err := fn(&existing)
		if err != nil {
			return nil, err
		}
		if out == nil {
			return nil, nil
		}
		if err := enforceSessionID(out, id); err != nil {
			return nil, err
		}
		if err := upsertMetadataTx(ctx, tx, out); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("state: commit update %s: %w", id, err)
		}
		return out, nil
	}
	out, err := fn(nil)
	if err != nil {
		return nil, err
	}
	if out == nil {
		return nil, nil
	}
	if err := enforceSessionID(out, id); err != nil {
		return nil, err
	}
	if err := upsertMetadataTx(ctx, tx, out); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("state: commit update %s: %w", id, err)
	}
	return out, nil
}

// List implements SessionStateStore: returns the metadata of every session,
// ordered updated_at DESC (matching the recency index). The landed interface
// has no filter parameters, so no WHERE clause is built; the indexed
// projection columns are populated for the filter/sort queries wired in the
// hub layer.
func (s *PostgresStateStore) List(ctx context.Context) ([]sessions.Metadata, error) {
	rows, err := s.pool.Query(ctx, `SELECT metadata FROM sessions ORDER BY updated_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []sessions.Metadata{}
	for rows.Next() {
		var doc []byte
		if err := rows.Scan(&doc); err != nil {
			return nil, err
		}
		meta, err := decodeMetadata(doc)
		if err != nil {
			return nil, err
		}
		out = append(out, *meta)
	}
	return out, rows.Err()
}

// sessionColumns is the indexed projection of a sessions.Metadata row. The
// JSONB document remains the source of truth; columns are query projections
// derived on every write.
type sessionColumns struct {
	sessionID   string
	sessionKind *string
	status      *string
	repo        *string
	issueNumber *int
	prNumber    *int
	archived    bool
	startedAt   *time.Time
	endedAt     *time.Time
	// updatedAt is populated only by the backfill path (updated_at column
	// fallback chain in backfillFromStore); the regular upsert writes now().
	updatedAt *time.Time
	metadata  []byte
}

// deriveColumns projects meta onto the indexed columns. Empty strings become
// NULL, zero issue/pr numbers become NULL (Metadata uses 0/"" for unset), and
// StartedAt/EndedAt (RFC3339 strings written by the hub, e.g.
// time.Now().UTC().Format(time.RFC3339)) parse to timestamptz with empty →
// NULL. updated_at is deliberately not derived here: the regular upsert
// always writes now(), and the backfill derives it via its own fallback
// chain (UpdatedAt → StartedAt → import time).
func deriveColumns(meta *sessions.Metadata) (*sessionColumns, error) {
	if meta == nil {
		return nil, errors.New("state: nil metadata")
	}
	if meta.SessionID == "" {
		return nil, errors.New("state: metadata has empty session_id")
	}
	// The transient Running flag is never persisted (SessionStateStore.Save
	// contract): force it off on a copy so the caller's pointer is untouched.
	doc := *meta
	doc.Running = false
	data, err := json.Marshal(&doc)
	if err != nil {
		return nil, fmt.Errorf("state: marshal metadata: %w", err)
	}
	c := &sessionColumns{
		sessionID: doc.SessionID,
		archived:  doc.Archived,
		metadata:  data,
	}
	if doc.SessionKind != "" {
		c.sessionKind = &[]string{string(doc.SessionKind)}[0]
	}
	if doc.Status != "" {
		c.status = &[]string{string(doc.Status)}[0]
	}
	if doc.Repo != "" {
		c.repo = &doc.Repo
	}
	if doc.IssueNumber != 0 {
		c.issueNumber = &doc.IssueNumber
	}
	if doc.PRNumber != 0 {
		c.prNumber = &doc.PRNumber
	}
	if doc.StartedAt != "" {
		t, err := time.Parse(time.RFC3339, doc.StartedAt)
		if err != nil {
			return nil, fmt.Errorf("state: parse started_at %q: %w", doc.StartedAt, err)
		}
		c.startedAt = &t
	}
	if doc.EndedAt != "" {
		t, err := time.Parse(time.RFC3339, doc.EndedAt)
		if err != nil {
			return nil, fmt.Errorf("state: parse ended_at %q: %w", doc.EndedAt, err)
		}
		c.endedAt = &t
	}
	return c, nil
}

// upsertSQL writes every projection column plus the JSONB document; the
// updated_at column is always now() on insert and on conflict, independent of
// the JSONB string.
const upsertSQL = `INSERT INTO sessions (
	session_id, session_kind, status, repo, issue_number, pr_number,
	archived, started_at, updated_at, ended_at, metadata
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, now(), $9, $10)
ON CONFLICT (session_id) DO UPDATE SET
	session_kind = EXCLUDED.session_kind,
	status       = EXCLUDED.status,
	repo         = EXCLUDED.repo,
	issue_number = EXCLUDED.issue_number,
	pr_number    = EXCLUDED.pr_number,
	archived     = EXCLUDED.archived,
	started_at   = EXCLUDED.started_at,
	updated_at   = now(),
	ended_at     = EXCLUDED.ended_at,
	metadata     = EXCLUDED.metadata`

func upsertArgs(c *sessionColumns) []any {
	return []any{
		c.sessionID, c.sessionKind, c.status, c.repo, c.issueNumber, c.prNumber,
		c.archived, c.startedAt, c.endedAt, c.metadata,
	}
}

// backfillArgs serves the backfillInsertSQL placeholder list (updated_at is
// $9 here, unlike the upsert's now()). Only the backfill populates c.updatedAt.
func backfillArgs(c *sessionColumns) []any {
	return []any{
		c.sessionID, c.sessionKind, c.status, c.repo, c.issueNumber, c.prNumber,
		c.archived, c.startedAt, c.updatedAt, c.endedAt, c.metadata,
	}
}

func upsertMetadata(ctx context.Context, pool *pgxpool.Pool, meta *sessions.Metadata) error {
	c, err := deriveColumns(meta)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, upsertSQL, upsertArgs(c)...)
	return err
}

func upsertMetadataTx(ctx context.Context, tx pgx.Tx, meta *sessions.Metadata) error {
	c, err := deriveColumns(meta)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, upsertSQL, upsertArgs(c)...)
	return err
}

// rowRower is the narrow QueryRow surface IsEmpty needs; *pgxpool.Pool
// satisfies it, and tests exercise the EXISTS inversion without a live
// database.
type rowRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// tableEmpty evaluates the EXISTS(SELECT 1 FROM sessions) probe and inverts
// it: SQL says "a row exists", Go reports "the table is empty". Keeping the
// inversion here (rather than inlined in IsEmpty) lets unit tests pin the
// direction of the negation.
func tableEmpty(ctx context.Context, p rowRower) (bool, error) {
	var exists bool
	if err := p.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM sessions)`).Scan(&exists); err != nil {
		return false, err
	}
	return !exists, nil
}

// IsEmpty reports whether the sessions table holds no rows: the "empty
// table" trigger for the one-time backfill at startup.
func (s *PostgresStateStore) IsEmpty(ctx context.Context) (bool, error) {
	return tableEmpty(ctx, s.pool)
}

// backfillInsertSQL imports a session row without ever touching an existing
// one: re-running the backfill is a no-op for already-imported ids
// (ON CONFLICT DO NOTHING; the upsert's DO UPDATE is deliberately not used
// here so a stale table row is never overwritten by the object store).
// Unlike the regular upsert, updated_at is a bound parameter ($9): the
// backfill stamps imported history with the metadata's own timestamp (see
// backfillFromStore), not the cutover wall clock.
const backfillInsertSQL = `INSERT INTO sessions (
	session_id, session_kind, status, repo, issue_number, pr_number,
	archived, started_at, updated_at, ended_at, metadata
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
ON CONFLICT (session_id) DO NOTHING`

// backfillExecutor is the narrow SQL surface the backfill insert needs;
// *pgxpool.Pool satisfies it, and tests exercise the scan/insert discipline
// against an in-memory fake without a live database.
type backfillExecutor interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// BackfillFromStore performs the one-time idempotent import of existing
// sessions/*/metadata.json objects from store into the sessions table: each
// parsed object is inserted with ON CONFLICT (session_id) DO NOTHING, so
// existing rows are never overwritten and re-running the routine is a no-op
// for already-imported ids. The updated_at column of an imported row carries
// the metadata's own timestamp (UpdatedAt → StartedAt → import time), not the
// import wall clock, so historical sessions keep a truthful recency order.
// Unparseable or id-less objects are skipped (one bad object must not wedge
// the import). Returns the number of rows actually imported.
func (s *PostgresStateStore) BackfillFromStore(ctx context.Context, store sessions.Store) (int, error) {
	return backfillFromStore(ctx, s.pool, store)
}

func backfillFromStore(ctx context.Context, ex backfillExecutor, store sessions.Store) (int, error) {
	keys, err := store.List(ctx, "sessions/")
	if err != nil {
		return 0, fmt.Errorf("state: backfill list sessions/: %w", err)
	}
	imported := 0
	for _, key := range keys {
		if !strings.HasSuffix(key, "/metadata.json") {
			continue
		}
		data, err := store.Get(ctx, key)
		if err != nil {
			if errors.Is(err, sessions.ErrNotFound) {
				continue // vanished between List and Get
			}
			return imported, fmt.Errorf("state: backfill get %s: %w", key, err)
		}
		var meta sessions.Metadata
		if err := json.Unmarshal(data, &meta); err != nil {
			log.Printf("state: backfill skip %s: bad metadata json: %v", key, err)
			continue
		}
		if meta.SessionID == "" {
			meta.SessionID = sessionIDFromMetadataKey(key)
		}
		c, err := deriveColumns(&meta)
		if err != nil {
			log.Printf("state: backfill skip %s: %v", key, err)
			continue
		}
		// updated_at column fallback chain: the metadata's own RFC3339
		// UpdatedAt when set and parseable, else its parsed StartedAt (an
		// unparseable StartedAt is already skipped by deriveColumns above),
		// else import time. Never NULL: List orders by updated_at DESC with no
		// NULLS clause and Postgres sorts NULLs first, which would
		// mis-order imported rows the same way now() would.
		updatedAt := time.Now()
		if c.startedAt != nil {
			updatedAt = *c.startedAt
		}
		if meta.UpdatedAt != "" {
			if t, err := time.Parse(time.RFC3339, meta.UpdatedAt); err == nil {
				updatedAt = t
			}
		}
		c.updatedAt = &updatedAt
		tag, err := ex.Exec(ctx, backfillInsertSQL, backfillArgs(c)...)
		if err != nil {
			return imported, fmt.Errorf("state: backfill insert %s: %w", meta.SessionID, err)
		}
		if tag.RowsAffected() == 1 {
			imported++
		}
	}
	return imported, nil
}

func decodeMetadata(doc []byte) (*sessions.Metadata, error) {
	var meta sessions.Metadata
	if err := json.Unmarshal(doc, &meta); err != nil {
		return nil, fmt.Errorf("state: decode metadata JSONB: %w", err)
	}
	return &meta, nil
}

// enforceSessionID applies the same SessionID discipline as the ingest path
// (see mergeHubMetadata): set when empty, error on mismatch, so an Update
// callback cannot redirect the write to a different row.
func enforceSessionID(meta *sessions.Metadata, id string) error {
	if meta == nil {
		return errors.New("state: Update returned nil metadata alongside a write intent")
	}
	switch {
	case meta.SessionID == "":
		meta.SessionID = id
	case meta.SessionID != id:
		return fmt.Errorf("state: Update result session_id %q does not match %q", meta.SessionID, id)
	}
	return nil
}

// migration is one embedded migration file, versioned by the leading integer
// of its file name.
type migration struct {
	version int
	name    string
	sql     string
}

// parseMigrations lists the embedded migration files in version order.
func parseMigrations(fsys embed.FS) ([]migration, error) {
	names, err := fsys.ReadDir("migrations")
	if err != nil {
		return nil, fmt.Errorf("state: read embedded migrations: %w", err)
	}
	var out []migration
	for _, n := range names {
		if n.IsDir() || !strings.HasSuffix(n.Name(), ".sql") {
			continue
		}
		dot := strings.IndexByte(n.Name(), '_')
		if dot <= 0 {
			return nil, fmt.Errorf("state: migration %q: file name must start with an integer version", n.Name())
		}
		version, err := strconv.Atoi(n.Name()[:dot])
		if err != nil {
			return nil, fmt.Errorf("state: migration %q: bad version %q: %w", n.Name(), n.Name()[:dot], err)
		}
		body, err := fsys.ReadFile("migrations/" + n.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, migration{version: version, name: n.Name(), sql: string(body)})
	}
	for i := 1; i < len(out); i++ {
		if out[i-1].version >= out[i].version {
			return nil, fmt.Errorf("state: duplicate or out-of-order migration versions at %q", out[i].name)
		}
	}
	return out, nil
}

// migrationLockKey is the fixed store-level advisory-lock key that
// serializes the migration check-then-apply across concurrent hub replicas
// (hashed with advisoryLockKey, same pattern as the per-session lock in
// updateSessionTx).
const migrationLockKey = "k8s-agents:state:migrations"

// advisoryLockKey derives a stable int64 advisory-lock key from the given
// key components. Each component is fed to fnv-1a length-prefixed, so
// distinct tuples always map to distinct hash inputs even when components
// contain NUL bytes or one component ends where the next begins — and the
// key itself is an int64, never a text parameter, so Postgres string
// encoding cannot reject it (issue #527). Collisions between different
// tuples are possible (64-bit hash) but only cause extra serialization of
// unrelated keys, never incorrectness.
//
// Rolling-upgrade transition: the lock-key domain changed from Postgres
// hashtextextended to this Go-side FNV-1a. To keep old and new hub
// replicas mutually excluding while both versions are live, every
// session/migration lock transaction also takes the pre-#530
// hashtextextended lock alongside this int64 lock (see
// legacyAdvisoryLockTx), so mixed-version replicas still serialize on the
// old key domain during the rollout. Deployment locks need no legacy
// double-lock: the old NUL-joined key was always rejected by Postgres
// (issue #527), so pre-#530 replicas never held the deployment lock.
// legacyAdvisoryLockTx can be dropped in a release after this one.
func advisoryLockKey(parts ...string) int64 {
	h := fnv.New64a()
	var lenBuf [8]byte
	for _, p := range parts {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(p)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(p))
	}
	return int64(h.Sum64())
}

// legacyAdvisoryLockTx takes the pre-#530 advisory lock — Postgres
// hashtextextended over the raw text key — so that during a rolling
// upgrade new and old hub replicas mutually exclude on the old key domain
// as well as the new one (transitional double-lock; see advisoryLockKey
// doc). Keys containing NUL bytes are skipped: the old code path rejected
// them with SQLSTATE 22021 too (issue #527), so pre-#530 replicas never
// held a lock for them and there is no exclusion to preserve.
func legacyAdvisoryLockTx(ctx context.Context, tx pgx.Tx, key string) error {
	if strings.ContainsRune(key, 0) {
		return nil
	}
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, key)
	return err
}

// runMigrations applies every unapplied embedded migration in version order.
// The whole check-then-apply runs inside a single transaction that first
// takes a transaction-scoped advisory lock (see applyMigrationsTx), so two
// replicas booting simultaneously cannot both observe the same migration as
// unapplied: the second blocks on the lock until the first commits, then
// re-reads schema_migrations and no-ops. The tracking table itself is
// created before the lock transaction (CREATE TABLE IF NOT EXISTS is safe
// against concurrent boots).
func runMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	migrations, err := parseMigrations(migrationFS)
	if err != nil {
		return err
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
	version    INT PRIMARY KEY,
	applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
)`); err != nil {
		return fmt.Errorf("state: create schema_migrations: %w", err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after Commit
	if err := applyMigrationsTx(ctx, tx, migrations); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("state: commit migrations: %w", err)
	}
	return nil
}

// applyMigrationsTx performs the entire check-then-apply on tx: its first
// statement is pg_advisory_xact_lock on the fixed store-level key, so a
// lock failure aborts before any DDL and before schema_migrations is read.
// Under the lock it reads schema_migrations and applies every unapplied
// migration in version order (DDL + INSERT INTO schema_migrations per
// migration; all DDL is idempotent and Postgres DDL is transactional). The
// lock is released on the caller's commit/rollback — no explicit unlock, and
// an abort (e.g. a unique violation from a racing replica) rolls the whole
// transaction back cleanly.
func applyMigrationsTx(ctx context.Context, tx pgx.Tx, migrations []migration) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, advisoryLockKey(migrationLockKey)); err != nil {
		return fmt.Errorf("state: advisory lock migrations: %w", err)
	}
	// Transitional double-lock: also hold the pre-#530 hashtextextended
	// lock so mixed-version hub replicas keep mutually excluding during a
	// rolling upgrade (see advisoryLockKey doc).
	if err := legacyAdvisoryLockTx(ctx, tx, migrationLockKey); err != nil {
		return fmt.Errorf("state: advisory lock migrations (legacy key): %w", err)
	}
	applied := map[int]bool{}
	rows, err := tx.Query(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return fmt.Errorf("state: read schema_migrations: %w", err)
	}
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			rows.Close()
			return err
		}
		applied[v] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, m := range migrations {
		if applied[m.version] {
			continue
		}
		if _, err := tx.Exec(ctx, m.sql); err != nil {
			return fmt.Errorf("state: apply migration %s: %w", m.name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, m.version); err != nil {
			return fmt.Errorf("state: record migration %s: %w", m.name, err)
		}
	}
	return nil
}
