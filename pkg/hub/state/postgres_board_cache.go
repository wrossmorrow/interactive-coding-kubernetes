package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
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
//     only. Unbounded table growth is bounded the other way: a repo row that
//     stops being re-registered falls out of ClaimDueRepo's registered_at
//     freshness window (migration 003) and is never polled again.
//   - next_poll_at / last_polled_at drive horizontal peer work claiming
//     (RegisterRepos/ClaimDueRepo, FOR UPDATE SKIP LOCKED): the cache
//     upserts only write them on insert, so a write-through never clobbers
//     an in-flight claim schedule. registered_at is the exception —
//     RegisterRepos refreshes it on conflict every sweep (it is the
//     liveness signal, not a schedule).
//   - changed_at (migration 003) is bumped by every upsert and powers
//     LoadBoardCacheSince's high-water incremental refresh; the claim
//     schedule UPDATE deliberately does not touch it (not a payload change).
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

// The claim schedule columns (next_poll_at / last_polled_at), the
// rate-limit deadline, and registered_at are written on insert only: the
// conflict branch deliberately omits them so a routine cache write-through
// never clobbers the schedule owned by ClaimDueRepo, never clears a peer
// replica's active rate-limit backoff (a non-rate-limited replica sends a
// zero value; the deadline is raised monotonically via ExtendRepoRateLimit
// only), and never rewinds the registration timestamp owned by RegisterRepos.
// changed_at is a payload-change signal (LoadBoardCacheSince high-water) and
// is bumped on both insert (column default) and conflict.
//
// ETag preservation (#444): payload columns are last-write-wins, but ETag
// columns are merge-preserving — the conflict branch merges instead of
// replacing, so a write-through from a writer that holds no (or only part
// of) the ETags (e.g. a webhook delivery on a replica that does not poll
// the repo) can never erase ETags another writer persisted.
const boardUpsertRepoSQL = `INSERT INTO repos (
	repo, forge, etags, tags, automerge_policy,
	not_found_until, rate_limited_until, next_poll_at, last_polled_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8, now()), $9)
ON CONFLICT (repo) DO UPDATE SET
	forge             = EXCLUDED.forge,
	etags             = repos.etags || EXCLUDED.etags,
	tags              = EXCLUDED.tags,
	automerge_policy  = EXCLUDED.automerge_policy,
	not_found_until   = EXCLUDED.not_found_until,
	changed_at        = now()`

const boardUpsertIssueSQL = `INSERT INTO issues (
	repo, number, state, title, etag, data, updated_at, closed_at, fetched_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, COALESCE($9, now()))
ON CONFLICT (repo, number) DO UPDATE SET
	state      = EXCLUDED.state,
	title      = EXCLUDED.title,
	-- An ETag-less write-through must not erase the persisted ETag
	-- (#444): the incoming ETag wins only when non-empty.
	etag       = COALESCE(NULLIF(EXCLUDED.etag, ''), issues.etag),
	data       = EXCLUDED.data,
	updated_at = EXCLUDED.updated_at,
	closed_at  = EXCLUDED.closed_at,
	fetched_at = EXCLUDED.fetched_at,
	changed_at = now()`

// boardUpsertPRSQL is the last-write-wins upsert variant; the UpdatePR path
// (below) uses the keyed statements instead so the hub's watermark merge can
// run between a locked read and a locked write.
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
	-- Kind-level JSONB merge (#444): existing kinds fill gaps an
	-- ETag-less (or partial) write-through leaves, and the incoming
	-- writer's fresh ETag wins where both hold a kind.
	etags            = pull_requests.etags || EXCLUDED.etags,
	data             = EXCLUDED.data,
	fetched_at       = EXCLUDED.fetched_at,
	changed_at       = now()`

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

// ExtendRepoRateLimit implements BoardCacheStore: the single-repo form of
// ExtendRepoRateLimits (same batched guarded upsert, one repo). Monotonically
// raises the repo's rate-limit deadline (GREATEST keeps the later value, so a
// stale or zero incoming value cannot lower an existing deadline). A zero
// until is a no-op; an empty repo key is rejected. A repo row that does not
// exist yet is created with only the deadline set — the same guarded-row
// fallback as MemoryBoardCacheStore — so the deadline can never be silently
// dropped.
func (s *PostgresBoardCacheStore) ExtendRepoRateLimit(ctx context.Context, repo string, until time.Time) error {
	return extendRepoRateLimits(ctx, s.pool, []string{repo}, until)
}

// ExtendRepoRateLimits implements BoardCacheStore: the batched form of
// ExtendRepoRateLimit — one statement for the whole repo set instead of one
// per repo.
func (s *PostgresBoardCacheStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	return extendRepoRateLimits(ctx, s.pool, repos, until)
}

func extendRepoRateLimits(ctx context.Context, ex boardCacheExecer, repos []string, until time.Time) error {
	if until.IsZero() {
		return nil
	}
	seen := make(map[string]bool, len(repos))
	clean := make([]string, 0, len(repos))
	for _, r := range repos {
		r = strings.TrimSpace(r)
		if r == "" || seen[r] {
			continue
		}
		seen[r] = true
		clean = append(clean, r)
	}
	if len(clean) == 0 {
		if len(repos) > 0 {
			return errors.New("state: ExtendRepoRateLimits requires at least one repo key")
		}
		return nil
	}
	_, err := ex.Exec(ctx, boardExtendRateLimitsSQL, clean, until)
	return err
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

// boardPRForUpdateSQL is the keyed single-row fetch under FOR UPDATE: the
// read half of UpdatePR's transaction (the lock serializes concurrent
// UpdatePR/UpsertPR writers on the same row).
const boardPRForUpdateSQL = `SELECT repo, number, state, merged, head_sha, merge_commit_sha,
	release_tag, release_resolved, etags, data, fetched_at
FROM pull_requests WHERE repo = $1 AND number = $2 FOR UPDATE`

// boardInsertPRNoConflictSQL is UpdatePR's insert path: the row's missing-
// row candidate insert. ON CONFLICT DO NOTHING (not DO UPDATE) so a row
// created concurrently is never clobbered by mutate(nil)'s output — the
// transaction re-reads under FOR UPDATE and re-applies mutate instead.
const boardInsertPRNoConflictSQL = `INSERT INTO pull_requests (
	repo, number, state, merged, head_sha, merge_commit_sha,
	release_tag, release_resolved, etags, data, fetched_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, COALESCE($11, now()))
ON CONFLICT (repo, number) DO NOTHING`

// boardUpdatePRRowSQL is UpdatePR's write half: the mutate result over the
// row locked by boardPRForUpdateSQL (the ETag merge already happened in Go
// against the stored row's kinds).
const boardUpdatePRRowSQL = `UPDATE pull_requests SET
	state = $3, merged = $4, head_sha = $5, merge_commit_sha = $6,
	release_tag = $7, release_resolved = $8, etags = $9, data = $10,
	fetched_at = COALESCE($11, now()), changed_at = now()
WHERE repo = $1 AND number = $2`

// UpdatePR implements BoardCacheStore: one transaction that applies mutate
// to the stored row under FOR UPDATE (see the interface doc for the race it
// closes). A missing row takes a guarded INSERT; a row created concurrently
// with the miss is re-read under the lock and mutate is re-applied to it.
func (s *PostgresBoardCacheStore) UpdatePR(ctx context.Context, repo string, number int, mutate func(*PRCacheRecord) PRCacheRecord) error {
	return updatePRCache(ctx, s.pool, repo, number, mutate)
}

func updatePRCache(ctx context.Context, st boardCacheTxStarter, repo string, number int, mutate func(*PRCacheRecord) PRCacheRecord) error {
	if repo == "" {
		return errors.New("state: UpdatePR requires a repo key")
	}
	if mutate == nil {
		return errors.New("state: UpdatePR requires a mutate func")
	}
	tx, err := st.Begin(ctx)
	if err != nil {
		return err
	}
	if err := updatePRCacheTx(ctx, tx, repo, number, mutate); err != nil {
		_ = tx.Rollback(ctx)
		return err
	}
	return tx.Commit(ctx)
}

func updatePRCacheTx(ctx context.Context, tx pgx.Tx, repo string, number int, mutate func(*PRCacheRecord) PRCacheRecord) error {
	existing, found, err := selectPRForUpdate(ctx, tx, repo, number)
	if err != nil {
		return err
	}
	if found {
		return updatePRCacheRow(ctx, tx, repo, number, mergePRETags(existing, mutate(&existing)))
	}
	tag, err := tx.Exec(ctx, boardInsertPRNoConflictSQL, prCacheRowArgs(repo, number, mutate(nil))...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	// The insert lost a race: another writer created the row between our
	// miss and our INSERT. Lock it and apply mutate to the *stored* record
	// so a concurrent (possibly newer) watermark survives.
	existing, found, err = selectPRForUpdate(ctx, tx, repo, number)
	if err != nil {
		return err
	}
	if !found {
		return errors.New("state: UpdatePR: PR row vanished between statements")
	}
	return updatePRCacheRow(ctx, tx, repo, number, mergePRETags(existing, mutate(&existing)))
}

func selectPRForUpdate(ctx context.Context, tx pgx.Tx, repo string, number int) (PRCacheRecord, bool, error) {
	rec, err := scanPRCacheRow(tx.QueryRow(ctx, boardPRForUpdateSQL, repo, number))
	if errors.Is(err, pgx.ErrNoRows) {
		return PRCacheRecord{}, false, nil
	}
	if err != nil {
		return PRCacheRecord{}, false, err
	}
	return rec, true, nil
}

// mergePRETags applies UpsertPR's ETag-preserving merge to a mutate result
// over the stored row: stored kinds an ETag-less result omits survive, an
// incoming kind wins.
func mergePRETags(existing, rec PRCacheRecord) PRCacheRecord {
	rec.ETags = mergeStringMaps(existing.ETags, rec.ETags)
	return rec
}

func prCacheRowArgs(repo string, number int, rec PRCacheRecord) []any {
	return []any{
		repo, number, rec.State, rec.Merged, rec.HeadSHA, rec.MergeCommitSHA,
		rec.ReleaseTag, rec.ReleaseResolved, boardETagsJSON(rec.ETags), boardJSONPayload(rec.Data),
		boardNullTime(rec.FetchedAt),
	}
}

func updatePRCacheRow(ctx context.Context, tx pgx.Tx, repo string, number int, rec PRCacheRecord) error {
	_, err := tx.Exec(ctx, boardUpdatePRRowSQL, prCacheRowArgs(repo, number, rec)...)
	return err
}

// scanPRCacheRow scans one pull_requests row (shared by the snapshot load).
func scanPRCacheRow(row pgx.Row) (PRCacheRecord, error) {
	var (
		rec   PRCacheRecord
		etags []byte
	)
	if err := row.Scan(&rec.Repo, &rec.Number, &rec.State, &rec.Merged, &rec.HeadSHA,
		&rec.MergeCommitSHA, &rec.ReleaseTag, &rec.ReleaseResolved, &etags, &rec.Data,
		&rec.FetchedAt); err != nil {
		return rec, err
	}
	if len(etags) > 0 {
		if err := json.Unmarshal(etags, &rec.ETags); err != nil {
			return rec, fmt.Errorf("decode etags for %s#%d: %w", rec.Repo, rec.Number, err)
		}
	}
	return rec, nil
}

// boardRegisterReposBatch bounds the placeholders per RegisterRepos statement
// (the repo list is a small union of session + configured repos, but batching
// keeps the statement well-formed regardless).
const boardRegisterReposBatch = 200

// RegisterRepos implements BoardCacheStore: idempotent batched upsert that
// refreshes registered_at for every repo (INSERT ... ON CONFLICT (repo) DO
// UPDATE SET registered_at = now()). New rows default to next_poll_at = now()
// (column default), i.e. immediately claimable; the refresh never touches the
// claim schedule or payloads, and deliberately leaves changed_at alone (a
// registration is not a payload change, so an incremental LoadBoardCacheSince
// stays empty in steady state).
func (s *PostgresBoardCacheStore) RegisterRepos(ctx context.Context, repos []string) error {
	return registerBoardRepos(ctx, s.pool, repos)
}

func registerBoardRepos(ctx context.Context, ex boardCacheExecer, repos []string) error {
	seen := make(map[string]bool, len(repos))
	clean := make([]string, 0, len(repos))
	for _, r := range repos {
		r = strings.TrimSpace(r)
		if r == "" || seen[r] {
			continue
		}
		seen[r] = true
		clean = append(clean, r)
	}
	for i := 0; i < len(clean); i += boardRegisterReposBatch {
		end := min(i+boardRegisterReposBatch, len(clean))
		chunk := clean[i:end]
		tuples := make([]string, len(chunk))
		args := make([]any, len(chunk))
		for j, r := range chunk {
			tuples[j] = "($" + strconv.Itoa(j+1) + ", now())"
			args[j] = r
		}
		sql := "INSERT INTO repos (repo, registered_at) VALUES " + strings.Join(tuples, ", ") + " ON CONFLICT (repo) DO UPDATE SET registered_at = now()"
		if _, err := ex.Exec(ctx, sql, args...); err != nil {
			return err
		}
	}
	return nil
}

// boardClaimDueRepoSQL selects one due repo under FOR UPDATE SKIP LOCKED so
// concurrent replicas each claim distinct rows; the deterministic tie-break
// (next_poll_at, then repo name) matches MemoryBoardCacheStore.ClaimDueRepo.
// The registered_at freshness window ($2 = now - 2*interval, see
// boardClaimCutoff) drops rows no replica has re-registered recently: those
// repos left every repoSet and must not be GitHub-polled forever. NULL
// registered_at (a row that never went through RegisterRepos) stays exempt.
const boardClaimDueRepoSQL = `SELECT repo FROM repos
WHERE next_poll_at <= $1 AND (rate_limited_until IS NULL OR rate_limited_until <= $1)
	AND (registered_at IS NULL OR registered_at > $2)
ORDER BY next_poll_at ASC, repo ASC
LIMIT 1 FOR UPDATE SKIP LOCKED`

const boardClaimRepoUpdateSQL = `UPDATE repos SET next_poll_at = $2, last_polled_at = $1 WHERE repo = $3`

// boardExtendRateLimitsSQL raises the rate-limit deadline monotonically:
// GREATEST(COALESCE(repos.rate_limited_until, $2), $2) keeps the later of the
// stored deadline and the incoming one (a NULL column collapses to the
// incoming value), so a stale or zero incoming deadline can never lower —
// let alone clear — a peer replica's active backoff. The deadline still
// expires naturally: every reader compares it against now.
//
// It is an upsert, not a bare UPDATE: when a repo row does not exist the
// INSERT branch creates a row with the deadline set, mirroring
// MemoryBoardCacheStore.ExtendRepoRateLimit, which creates a guarded row for
// the same call. A plain UPDATE would match 0 rows and silently drop the
// cross-replica backoff. The inserted row defaults next_poll_at to now()
// (immediately claimable) but is guarded by rate_limited_until, exactly like
// the memory row with its zero (due-now) schedule.
//
// It is batched over $1 (a text[] repo set) via unnest so the 429 path costs
// ONE statement for every known repo, not one per repo: a rate-limit storm
// (a 429 from each concurrent fetch path, each fanning out to the full repo
// set) would otherwise amplify into 2N sequential Postgres writes per event.
// In the conflict branch the unqualified rate_limited_until refers to the
// existing row, so GREATEST keeps the later of stored and incoming deadline
// per repo; EXCLUDED is never read.
const boardExtendRateLimitsSQL = `INSERT INTO repos (repo, rate_limited_until)
SELECT r, $2 FROM unnest($1::text[]) AS r
ON CONFLICT (repo) DO UPDATE SET
	rate_limited_until = GREATEST(COALESCE(repos.rate_limited_until, $2), $2)`

// boardCacheTxStarter is the narrow SQL surface ClaimDueRepo needs; both
// *pgxpool.Pool and test fakes satisfy it.
type boardCacheTxStarter interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// ClaimDueRepo implements BoardCacheStore: one short transaction — SELECT
// ... FOR UPDATE SKIP LOCKED, then UPDATE the schedule — so each due repo is
// claimed by exactly one replica per interval. pgx.ErrNoRows maps to
// ("", false, nil).
func (s *PostgresBoardCacheStore) ClaimDueRepo(ctx context.Context, now time.Time, pollInterval time.Duration) (string, bool, error) {
	return claimDueRepo(ctx, s.pool, now, pollInterval)
}

func claimDueRepo(ctx context.Context, st boardCacheTxStarter, now time.Time, pollInterval time.Duration) (string, bool, error) {
	tx, err := st.Begin(ctx)
	if err != nil {
		return "", false, err
	}
	repo, ok, err := claimDueRepoTx(ctx, tx, now, pollInterval)
	if err != nil {
		_ = tx.Rollback(ctx)
		return "", false, err
	}
	if !ok {
		_ = tx.Rollback(ctx)
		return "", false, nil
	}
	if err := tx.Commit(ctx); err != nil {
		return "", false, err
	}
	return repo, true, nil
}

func claimDueRepoTx(ctx context.Context, tx pgx.Tx, now time.Time, pollInterval time.Duration) (string, bool, error) {
	var repo string
	err := tx.QueryRow(ctx, boardClaimDueRepoSQL, now, boardClaimCutoff(now, pollInterval)).Scan(&repo)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if _, err := tx.Exec(ctx, boardClaimRepoUpdateSQL, now, now.Add(pollInterval), repo); err != nil {
		return "", false, err
	}
	return repo, true, nil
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
// three board-cache tables into one snapshot (the one-shot warm-hydration
// load).
func (s *PostgresBoardCacheStore) LoadBoardCache(ctx context.Context) (*BoardCacheSnapshot, error) {
	return loadBoardCacheSince(ctx, s.pool, time.Time{})
}

// LoadBoardCacheSince implements BoardCacheStore: like LoadBoardCache but
// limited to rows whose changed_at is newer than since (a zero since returns
// everything). The per-sweep cross-replica refresh passes its high-water
// mark, so steady-state cost is O(changed rows), not O(total history).
func (s *PostgresBoardCacheStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*BoardCacheSnapshot, error) {
	return loadBoardCacheSince(ctx, s.pool, since)
}

func loadBoardCache(ctx context.Context, q boardCacheQuerier) (*BoardCacheSnapshot, error) {
	return loadBoardCacheSince(ctx, q, time.Time{})
}

func loadBoardCacheSince(ctx context.Context, q boardCacheQuerier, since time.Time) (*BoardCacheSnapshot, error) {
	snap := &BoardCacheSnapshot{}
	if err := loadRepoCacheRows(ctx, q, since, &snap.Repos); err != nil {
		return nil, fmt.Errorf("state: board cache load repos: %w", err)
	}
	if err := loadIssueCacheRows(ctx, q, since, &snap.Issues); err != nil {
		return nil, fmt.Errorf("state: board cache load issues: %w", err)
	}
	if err := loadPRCacheRows(ctx, q, since, &snap.PRs); err != nil {
		return nil, fmt.Errorf("state: board cache load pull_requests: %w", err)
	}
	return snap, nil
}

// boardSinceClause renders the high-water WHERE clause for the load queries:
// no clause (and no args) for a zero since (full load), otherwise
// "WHERE changed_at > $1".
func boardSinceClause(since time.Time) (string, []any) {
	if since.IsZero() {
		return "", nil
	}
	return " WHERE changed_at > $1", []any{since}
}

const (
	boardLoadReposSQL = `SELECT repo, forge, etags, tags, automerge_policy,
	not_found_until, rate_limited_until, next_poll_at, last_polled_at, changed_at
FROM repos`

	boardLoadIssuesSQL = `SELECT repo, number, state, title, etag, data,
	updated_at, closed_at, fetched_at
FROM issues`

	boardLoadPRsSQL = `SELECT repo, number, state, merged, head_sha, merge_commit_sha,
	release_tag, release_resolved, etags, data, fetched_at
FROM pull_requests`
)

func loadRepoCacheRows(ctx context.Context, q boardCacheQuerier, since time.Time, out *[]RepoCacheRecord) error {
	clause, args := boardSinceClause(since)
	rows, err := q.Query(ctx, boardLoadReposSQL+clause+" ORDER BY repo", args...)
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
			changedAt             *time.Time
		)
		if err := rows.Scan(&rec.Repo, &rec.Forge, &etags, &rec.Tags, &policy,
			&notFound, &rateLimited, &rec.NextPollAt, &lastPolled, &changedAt); err != nil {
			return err
		}
		rec.AutomergePolicy = policy
		if changedAt != nil {
			rec.ChangedAt = *changedAt
		}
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

func loadIssueCacheRows(ctx context.Context, q boardCacheQuerier, since time.Time, out *[]IssueCacheRecord) error {
	clause, args := boardSinceClause(since)
	rows, err := q.Query(ctx, boardLoadIssuesSQL+clause+" ORDER BY repo, number", args...)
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

func loadPRCacheRows(ctx context.Context, q boardCacheQuerier, since time.Time, out *[]PRCacheRecord) error {
	clause, args := boardSinceClause(since)
	rows, err := q.Query(ctx, boardLoadPRsSQL+clause+" ORDER BY repo, number", args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		rec, err := scanPRCacheRow(rows)
		if err != nil {
			return err
		}
		*out = append(*out, rec)
	}
	return rows.Err()
}
