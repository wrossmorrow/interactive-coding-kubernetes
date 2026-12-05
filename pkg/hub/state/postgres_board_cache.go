package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PostgresBoardCacheStore is the Postgres implementation of BoardCacheStore:
// the repos / issues / pull_requests tables created by
// migrations/002_board_cache.sql. It rides the connection pool of an
// existing PostgresStateStore built from the same --database-url (same
// package: the private pool is reused directly — no pgxpool.New, no second
// pool, no DSN parsing of its own). Close is a deliberate no-op: the pool is
// shared with the state store and closed with it.
//
// Known limits (intentional):
//   - The interface has no Delete: pruneUnreferencedLocked evicts in memory
//     only, and upsert-only DB rows are harmless (a stale row re-hydrated
//     after restart is revalidated via its ETag on the next poll).
//   - next_poll_at / last_polled_at are written but not yet used to schedule
//     the sweep.
//   - Payload columns (repos.tags / repos.automerge_policy / issues.data /
//     pull_requests.data) are opaque JSONB owned by the hub; the state
//     package must not import pkg/hub and never inspects their contents.
type PostgresBoardCacheStore struct {
	pool *pgxpool.Pool
}

// compile-time proof that PostgresBoardCacheStore implements BoardCacheStore.
var _ BoardCacheStore = (*PostgresBoardCacheStore)(nil)

// NewPostgresBoardCacheStore builds a board cache store sharing the pool of
// the given PostgresStateStore (same package: the private pool field is read
// directly). The returned store does not own the pool.
func NewPostgresBoardCacheStore(s *PostgresStateStore) *PostgresBoardCacheStore {
	return &PostgresBoardCacheStore{pool: s.pool}
}

// Close implements BoardCacheStore: no-op. The pgxpool.Pool is shared with
// the PostgresStateStore that owns it and must never be closed here.
func (s *PostgresBoardCacheStore) Close() error { return nil }

// boardCacheExecer is the narrow SQL surface the upserts need; *pgxpool.Pool
// satisfies it, and tests exercise the SQL/args discipline without a live
// database (same pattern as backfillExecutor in postgres.go).
type boardCacheExecer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// boardCacheQuerier is the narrow SQL surface LoadBoardCache needs;
// *pgxpool.Pool satisfies it.
type boardCacheQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// defaultBoardForge is the forge label persisted when a record leaves Forge
// empty (matches the repos.forge column default and hub.boardCacheForge).
const defaultBoardForge = "github"

const boardUpsertRepoSQL = `INSERT INTO repos (
	repo, forge, etags, tags, automerge_policy,
	not_found_until, rate_limited_until, next_poll_at, last_polled_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8, now()), $9)
ON CONFLICT (repo) DO UPDATE SET
	forge             = EXCLUDED.forge,
	etags             = EXCLUDED.etags,
	tags              = EXCLUDED.tags,
	automerge_policy  = EXCLUDED.automerge_policy,
	not_found_until   = EXCLUDED.not_found_until,
	rate_limited_until = EXCLUDED.rate_limited_until,
	next_poll_at      = EXCLUDED.next_poll_at,
	last_polled_at    = EXCLUDED.last_polled_at`

const boardUpsertIssueSQL = `INSERT INTO issues (
	repo, number, state, title, etag, data, updated_at, closed_at, fetched_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, COALESCE($9, now()))
ON CONFLICT (repo, number) DO UPDATE SET
	state      = EXCLUDED.state,
	title      = EXCLUDED.title,
	etag       = EXCLUDED.etag,
	data       = EXCLUDED.data,
	updated_at = EXCLUDED.updated_at,
	closed_at  = EXCLUDED.closed_at,
	fetched_at = EXCLUDED.fetched_at`

const boardUpsertPRSQL = `INSERT INTO pull_requests (
	repo, number, state, merged, head_sha, merge_commit_sha,
	release_tag, release_resolved, etags, data, fetched_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, COALESCE($11, now()))
ON CONFLICT (repo, number) DO UPDATE SET
	state            = EXCLUDED.state,
	merged           = EXCLUDED.merged,
	head_sha         = EXCLUDED.head_sha,
	merge_commit_sha = EXCLUDED.merge_commit_sha,
	release_tag      = EXCLUDED.release_tag,
	release_resolved = EXCLUDED.release_resolved,
	etags            = EXCLUDED.etags,
	data             = EXCLUDED.data,
	fetched_at       = EXCLUDED.fetched_at`

// boardETagsJSON marshals a per-kind ETag map for a NOT NULL JSONB column;
// an empty map persists as '{}' (the column default). json.Marshal of a
// map[string]string cannot fail.
func boardETagsJSON(m map[string]string) []byte {
	if len(m) == 0 {
		return []byte("{}")
	}
	b, err := json.Marshal(m)
	if err != nil {
		return []byte("{}")
	}
	return b
}

// boardJSONArray normalizes an empty tag list to the '[]' column default.
func boardJSONArray(b []byte) []byte {
	if len(b) == 0 {
		return []byte("[]")
	}
	return b
}

// boardJSONPayload normalizes an opaque hub payload for a NOT NULL JSONB
// column: absent data persists as JSON 'null' (a valid jsonb value) rather
// than violating the NOT NULL constraint; the hub decodes it back to nil.
func boardJSONPayload(b []byte) []byte {
	if len(b) == 0 {
		return []byte("null")
	}
	return b
}

// boardNullTime maps a zero deadline to SQL NULL (nullable TIMESTAMPTZ
// columns) and passes non-zero times through for pgx to encode.
func boardNullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t
}

// UpsertRepo implements BoardCacheStore: last-write-wins upsert keyed on
// repos.repo. An empty Forge persists as 'github'.
func (s *PostgresBoardCacheStore) UpsertRepo(ctx context.Context, rec RepoCacheRecord) error {
	return upsertRepoCache(ctx, s.pool, rec)
}

// UpsertIssue implements BoardCacheStore: last-write-wins upsert keyed on
// (repo, number).
func (s *PostgresBoardCacheStore) UpsertIssue(ctx context.Context, rec IssueCacheRecord) error {
	return upsertIssueCache(ctx, s.pool, rec)
}

// UpsertPR implements BoardCacheStore: last-write-wins upsert keyed on
// (repo, number), including the release_tag / release_resolved projections.
func (s *PostgresBoardCacheStore) UpsertPR(ctx context.Context, rec PRCacheRecord) error {
	return upsertPRCache(ctx, s.pool, rec)
}

func upsertRepoCache(ctx context.Context, ex boardCacheExecer, rec RepoCacheRecord) error {
	if rec.Repo == "" {
		return errors.New("state: UpsertRepo requires a repo key")
	}
	forge := rec.Forge
	if forge == "" {
		forge = defaultBoardForge
	}
	_, err := ex.Exec(ctx, boardUpsertRepoSQL,
		rec.Repo, forge, boardETagsJSON(rec.ETags), boardJSONArray(rec.Tags), rec.AutomergePolicy,
		boardNullTime(rec.NotFoundUntil), boardNullTime(rec.RateLimitedUntil),
		boardNullTime(rec.NextPollAt), boardNullTime(rec.LastPolledAt),
	)
	return err
}

func upsertIssueCache(ctx context.Context, ex boardCacheExecer, rec IssueCacheRecord) error {
	if rec.Repo == "" {
		return errors.New("state: UpsertIssue requires a repo key")
	}
	_, err := ex.Exec(ctx, boardUpsertIssueSQL,
		rec.Repo, rec.Number, rec.State, rec.Title, rec.ETag, boardJSONPayload(rec.Data),
		boardNullTime(rec.UpdatedAt), boardNullTime(rec.ClosedAt), boardNullTime(rec.FetchedAt),
	)
	return err
}

func upsertPRCache(ctx context.Context, ex boardCacheExecer, rec PRCacheRecord) error {
	if rec.Repo == "" {
		return errors.New("state: UpsertPR requires a repo key")
	}
	_, err := ex.Exec(ctx, boardUpsertPRSQL,
		rec.Repo, rec.Number, rec.State, rec.Merged, rec.HeadSHA, rec.MergeCommitSHA,
		rec.ReleaseTag, rec.ReleaseResolved, boardETagsJSON(rec.ETags), boardJSONPayload(rec.Data),
		boardNullTime(rec.FetchedAt),
	)
	return err
}

// LoadBoardCache implements BoardCacheStore: selects every row from the
// three board-cache tables into one snapshot.
func (s *PostgresBoardCacheStore) LoadBoardCache(ctx context.Context) (*BoardCacheSnapshot, error) {
	return loadBoardCache(ctx, s.pool)
}

func loadBoardCache(ctx context.Context, q boardCacheQuerier) (*BoardCacheSnapshot, error) {
	snap := &BoardCacheSnapshot{}
	if err := loadRepoCacheRows(ctx, q, &snap.Repos); err != nil {
		return nil, fmt.Errorf("state: board cache load repos: %w", err)
	}
	if err := loadIssueCacheRows(ctx, q, &snap.Issues); err != nil {
		return nil, fmt.Errorf("state: board cache load issues: %w", err)
	}
	if err := loadPRCacheRows(ctx, q, &snap.PRs); err != nil {
		return nil, fmt.Errorf("state: board cache load pull_requests: %w", err)
	}
	return snap, nil
}

const boardLoadReposSQL = `SELECT repo, forge, etags, tags, automerge_policy,
	not_found_until, rate_limited_until, next_poll_at, last_polled_at
FROM repos ORDER BY repo`

const boardLoadIssuesSQL = `SELECT repo, number, state, title, etag, data,
	updated_at, closed_at, fetched_at
FROM issues ORDER BY repo, number`

const boardLoadPRsSQL = `SELECT repo, number, state, merged, head_sha, merge_commit_sha,
	release_tag, release_resolved, etags, data, fetched_at
FROM pull_requests ORDER BY repo, number`

func loadRepoCacheRows(ctx context.Context, q boardCacheQuerier, out *[]RepoCacheRecord) error {
	rows, err := q.Query(ctx, boardLoadReposSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			rec                   RepoCacheRecord
			etags                 []byte
			policy                []byte
			notFound, rateLimited *time.Time
			lastPolled            *time.Time
		)
		if err := rows.Scan(&rec.Repo, &rec.Forge, &etags, &rec.Tags, &policy,
			&notFound, &rateLimited, &rec.NextPollAt, &lastPolled); err != nil {
			return err
		}
		rec.AutomergePolicy = policy
		if notFound != nil {
			rec.NotFoundUntil = *notFound
		}
		if rateLimited != nil {
			rec.RateLimitedUntil = *rateLimited
		}
		if lastPolled != nil {
			rec.LastPolledAt = *lastPolled
		}
		if len(etags) > 0 {
			if err := json.Unmarshal(etags, &rec.ETags); err != nil {
				return fmt.Errorf("decode etags for %s: %w", rec.Repo, err)
			}
		}
		*out = append(*out, rec)
	}
	return rows.Err()
}

func loadIssueCacheRows(ctx context.Context, q boardCacheQuerier, out *[]IssueCacheRecord) error {
	rows, err := q.Query(ctx, boardLoadIssuesSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			rec       IssueCacheRecord
			updatedAt *time.Time
			closedAt  *time.Time
		)
		if err := rows.Scan(&rec.Repo, &rec.Number, &rec.State, &rec.Title, &rec.ETag,
			&rec.Data, &updatedAt, &closedAt, &rec.FetchedAt); err != nil {
			return err
		}
		if updatedAt != nil {
			rec.UpdatedAt = *updatedAt
		}
		if closedAt != nil {
			rec.ClosedAt = *closedAt
		}
		*out = append(*out, rec)
	}
	return rows.Err()
}

func loadPRCacheRows(ctx context.Context, q boardCacheQuerier, out *[]PRCacheRecord) error {
	rows, err := q.Query(ctx, boardLoadPRsSQL)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			rec   PRCacheRecord
			etags []byte
		)
		if err := rows.Scan(&rec.Repo, &rec.Number, &rec.State, &rec.Merged, &rec.HeadSHA,
			&rec.MergeCommitSHA, &rec.ReleaseTag, &rec.ReleaseResolved, &etags, &rec.Data,
			&rec.FetchedAt); err != nil {
			return err
		}
		if len(etags) > 0 {
			if err := json.Unmarshal(etags, &rec.ETags); err != nil {
				return fmt.Errorf("decode etags for %s#%d: %w", rec.Repo, rec.Number, err)
			}
		}
		*out = append(*out, rec)
	}
	return rows.Err()
}
