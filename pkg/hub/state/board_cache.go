package state

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"time"
)

// BoardCacheStore is the forge-agnostic persistence seam for the board poll
// cache (TaskWatcher): a snapshot load for warm hydration on hub restart plus
// per-record last-write-wins upserts for write-through, and the horizontal
// peer work-claiming pair (RegisterRepos/ClaimDueRepo) that splits board
// sweeps across replicas. Records carry no forge-specific names and no
// pkg/hub types; opaque JSON payloads are decoded by the hub. Implementations
// must be safe for concurrent use. There is no delete method: stale store rows
// are harmless (worst case a re-fetch or a 304). Close releases any resources
// the store owns itself; the Postgres implementation's Close is a no-op
// because its pool is shared with the PostgresStateStore.
type BoardCacheStore interface {
	LoadBoardCache(ctx context.Context) (*BoardCacheSnapshot, error)
	UpsertRepo(ctx context.Context, rec RepoCacheRecord) error
	UpsertIssue(ctx context.Context, rec IssueCacheRecord) error
	UpsertPR(ctx context.Context, rec PRCacheRecord) error
	// RegisterRepos idempotently registers discovered repos for work
	// claiming. Newly inserted rows are immediately claimable (their
	// next-poll deadline defaults to now); existing rows keep their current
	// schedule (the upsert never touches the claim columns).
	RegisterRepos(ctx context.Context, repos []string) error
	// ClaimDueRepo atomically selects one due repo — nextPollAt <= now and no
	// active rate limit — and advances its schedule: lastPolledAt = now,
	// nextPollAt = now + pollInterval. ok is false (nil error) when no repo
	// is due. Each repo is therefore claimed by exactly one concurrent caller
	// per interval (Postgres: SELECT ... FOR UPDATE SKIP LOCKED; memory: the
	// identical in-process selection under the store mutex).
	ClaimDueRepo(ctx context.Context, now time.Time, pollInterval time.Duration) (repo string, ok bool, err error)
	// ExtendRepoRateLimit monotonically raises a repo's rate-limit deadline:
	// the stored deadline becomes the later of its current value and until.
	// Routine write-through upserts must never carry the deadline (a replica
	// that is not rate-limited would send a zero value and clear a peer's
	// active backoff), so rate-limited replicas persist theirs exclusively
	// through this method. A stale or zero until cannot lower an existing
	// deadline; the deadline still expires naturally because every consumer
	// compares it against now. A repo row that does not exist yet is created
	// with only the deadline set (a guarded, rate-limit-blocked row), so the
	// deadline is never silently dropped.
	ExtendRepoRateLimit(ctx context.Context, repo string, until time.Time) error
	Close() error
}

// BoardCacheSnapshot is the full board cache returned by LoadBoardCache: one
// slice per record kind.
type BoardCacheSnapshot struct {
	Repos  []RepoCacheRecord
	Issues []IssueCacheRecord
	PRs    []PRCacheRecord
}

// RepoCacheRecord is the persisted per-repo watcher cache: per-kind ETags
// (the watcher's "tags" and "policy" keys; the watcher deliberately does not
// persist an "open_issues" ETag because the record carries no payload column
// for the open-issue list and a payload-less ETag would 304 the first
// post-restart fetch), the JSON tag list,
// the JSON automerge policy (nil/empty = absent), and the
// negative-cache/rate-limit/poll deadlines. Zero time = unset. Empty Forge
// means "github".
type RepoCacheRecord struct {
	Repo             string            `json:"repo"`
	Forge            string            `json:"forge,omitempty"`
	ETags            map[string]string `json:"etags,omitempty"`
	Tags             []byte            `json:"tags,omitempty"`
	AutomergePolicy  []byte            `json:"automerge_policy,omitempty"`
	NotFoundUntil    time.Time         `json:"not_found_until,omitempty"`
	RateLimitedUntil time.Time         `json:"rate_limited_until,omitempty"`
	NextPollAt       time.Time         `json:"next_poll_at,omitempty"`
	LastPolledAt     time.Time         `json:"last_polled_at,omitempty"`
}

// IssueCacheRecord is the persisted per-issue watcher cache. Data is the
// cached issue's JSON (decode target hub.IssueInfo); the remaining fields
// are forge-agnostic projections.
type IssueCacheRecord struct {
	Repo      string    `json:"repo"`
	Forge     string    `json:"forge,omitempty"`
	Number    int       `json:"number"`
	State     string    `json:"state,omitempty"`
	Title     string    `json:"title,omitempty"`
	ETag      string    `json:"etag,omitempty"`
	Data      []byte    `json:"data,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
	ClosedAt  time.Time `json:"closed_at,omitempty"`
	FetchedAt time.Time `json:"fetched_at,omitempty"`
}

// PRCacheRecord is the persisted per-PR watcher cache. Data is a hub-owned
// opaque JSON envelope for the PR's watcher cache bundle (the PullInfo plus
// files, reviews, checks by head SHA, and runs by merge SHA) so one record
// round-trips the whole PR cache; the flat fields are forge-agnostic
// projections. ReleaseResolved marks a completed (possibly negative) release
// crawl.
type PRCacheRecord struct {
	Repo            string            `json:"repo"`
	Forge           string            `json:"forge,omitempty"`
	Number          int               `json:"number"`
	State           string            `json:"state,omitempty"`
	Merged          bool              `json:"merged,omitempty"`
	HeadSHA         string            `json:"head_sha,omitempty"`
	MergeCommitSHA  string            `json:"merge_commit_sha,omitempty"`
	ReleaseTag      string            `json:"release_tag,omitempty"`
	ReleaseResolved bool              `json:"release_resolved,omitempty"`
	ETags           map[string]string `json:"etags,omitempty"`
	Data            []byte            `json:"data,omitempty"`
	FetchedAt       time.Time         `json:"fetched_at,omitempty"`
}

// compile-time proof that MemoryBoardCacheStore implements the interface.
var _ BoardCacheStore = (*MemoryBoardCacheStore)(nil)

// MemoryBoardCacheStore is the in-memory BoardCacheStore: mutex-guarded
// maps keyed per repo / (repo, number), last-write-wins upserts, and
// copy-on-return reads. The zero value is ready to use.
type MemoryBoardCacheStore struct {
	mu     sync.Mutex
	repos  map[string]RepoCacheRecord
	issues map[string]IssueCacheRecord
	prs    map[string]PRCacheRecord
}

// NewMemoryBoardCacheStore creates an empty in-memory board cache store.
func NewMemoryBoardCacheStore() *MemoryBoardCacheStore { return &MemoryBoardCacheStore{} }

// Close implements BoardCacheStore: no-op (an in-memory store owns nothing
// that needs releasing).
func (m *MemoryBoardCacheStore) Close() error { return nil }

func repoKey(repo string) string         { return repo }
func issueKey(repo string, n int) string { return repo + "#" + strconv.Itoa(n) }
func prKey(repo string, n int) string    { return repo + "#" + strconv.Itoa(n) }

func cloneStringMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func (r RepoCacheRecord) clone() RepoCacheRecord {
	r.ETags = cloneStringMap(r.ETags)
	r.Tags = cloneBytes(r.Tags)
	r.AutomergePolicy = cloneBytes(r.AutomergePolicy)
	return r
}

func (r IssueCacheRecord) clone() IssueCacheRecord {
	r.Data = cloneBytes(r.Data)
	return r
}

func (r PRCacheRecord) clone() PRCacheRecord {
	r.ETags = cloneStringMap(r.ETags)
	r.Data = cloneBytes(r.Data)
	return r
}

// UpsertRepo implements BoardCacheStore (last-write-wins). The claim
// schedule columns (NextPollAt/LastPolledAt) and the rate-limit deadline
// (RateLimitedUntil) are protected on an existing row: an existing row keeps
// its schedule and its deadline regardless of the incoming record, mirroring
// the Postgres upsert which writes them on insert only — a routine
// write-through from a non-rate-limited replica must never clear a peer's
// active backoff (use ExtendRepoRateLimit to raise the deadline). A new row
// takes the incoming schedule (zero = due now) and deadline.
func (m *MemoryBoardCacheStore) UpsertRepo(_ context.Context, rec RepoCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repos == nil {
		m.repos = map[string]RepoCacheRecord{}
	}
	key := repoKey(rec.Repo)
	if old, ok := m.repos[key]; ok {
		rec.NextPollAt = old.NextPollAt
		rec.LastPolledAt = old.LastPolledAt
		rec.RateLimitedUntil = old.RateLimitedUntil
	}
	m.repos[key] = rec.clone()
	return nil
}

// ExtendRepoRateLimit implements BoardCacheStore: monotonically raise the
// repo's rate-limit deadline to the later of the stored value and until. A
// zero until is a no-op; an older-or-equal until leaves the row untouched.
// A repo row that does not exist yet is created with only the deadline set
// (zero NextPollAt = due now, still guarded by the deadline).
func (m *MemoryBoardCacheStore) ExtendRepoRateLimit(_ context.Context, repo string, until time.Time) error {
	if until.IsZero() {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repos == nil {
		m.repos = map[string]RepoCacheRecord{}
	}
	key := repoKey(repo)
	rec, ok := m.repos[key]
	if ok && !until.After(rec.RateLimitedUntil) {
		return nil
	}
	if !ok {
		rec = RepoCacheRecord{Repo: repo}
	}
	rec.RateLimitedUntil = until
	m.repos[key] = rec.clone()
	return nil
}

// RegisterRepos implements BoardCacheStore: idempotent registration (an
// already-known repo keeps its existing row and schedule). New rows are
// immediately due (NextPollAt = now).
func (m *MemoryBoardCacheStore) RegisterRepos(_ context.Context, repos []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repos == nil {
		m.repos = map[string]RepoCacheRecord{}
	}
	now := time.Now()
	for _, r := range repos {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		key := repoKey(r)
		if _, ok := m.repos[key]; ok {
			continue
		}
		m.repos[key] = RepoCacheRecord{Repo: r, NextPollAt: now}
	}
	return nil
}

// ClaimDueRepo implements BoardCacheStore: among rows with nextPollAt <= now
// (zero = due) and no active rate limit, pick the earliest nextPollAt
// (deterministic tie-break on repo name), advance nextPollAt = now +
// pollInterval, stamp lastPolledAt = now, and return the repo. ok is false
// when nothing is due.
func (m *MemoryBoardCacheStore) ClaimDueRepo(_ context.Context, now time.Time, pollInterval time.Duration) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var best string
	var bestAt time.Time
	for name, rec := range m.repos {
		if !rec.NextPollAt.IsZero() && rec.NextPollAt.After(now) {
			continue
		}
		if !rec.RateLimitedUntil.IsZero() && rec.RateLimitedUntil.After(now) {
			continue
		}
		if best == "" || rec.NextPollAt.Before(bestAt) || (rec.NextPollAt.Equal(bestAt) && name < best) {
			best, bestAt = name, rec.NextPollAt
		}
	}
	if best == "" {
		return "", false, nil
	}
	rec := m.repos[best]
	rec.LastPolledAt = now
	rec.NextPollAt = now.Add(pollInterval)
	m.repos[best] = rec
	return best, true, nil
}

// UpsertIssue implements BoardCacheStore (last-write-wins).
func (m *MemoryBoardCacheStore) UpsertIssue(_ context.Context, rec IssueCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.issues == nil {
		m.issues = map[string]IssueCacheRecord{}
	}
	m.issues[issueKey(rec.Repo, rec.Number)] = rec.clone()
	return nil
}

// UpsertPR implements BoardCacheStore (last-write-wins).
func (m *MemoryBoardCacheStore) UpsertPR(_ context.Context, rec PRCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.prs == nil {
		m.prs = map[string]PRCacheRecord{}
	}
	m.prs[prKey(rec.Repo, rec.Number)] = rec.clone()
	return nil
}

// LoadBoardCache implements BoardCacheStore, returning a deep copy of the
// stored snapshot so callers may freely mutate it.
func (m *MemoryBoardCacheStore) LoadBoardCache(_ context.Context) (*BoardCacheSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := &BoardCacheSnapshot{
		Repos:  make([]RepoCacheRecord, 0, len(m.repos)),
		Issues: make([]IssueCacheRecord, 0, len(m.issues)),
		PRs:    make([]PRCacheRecord, 0, len(m.prs)),
	}
	for _, rec := range m.repos {
		snap.Repos = append(snap.Repos, rec.clone())
	}
	for _, rec := range m.issues {
		snap.Issues = append(snap.Issues, rec.clone())
	}
	for _, rec := range m.prs {
		snap.PRs = append(snap.PRs, rec.clone())
	}
	return snap, nil
}
