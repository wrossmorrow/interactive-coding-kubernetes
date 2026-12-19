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
// per-record upserts for write-through, and the horizontal
// peer work-claiming pair (RegisterRepos/ClaimDueRepo) that splits board
// sweeps across replicas. Upserts are payload last-write-wins but
// ETag-preserving: a record that carries no ETags (or only some kinds) must
// never erase ETags another writer persisted for the same row (Postgres:
// JSONB merge with || / COALESCE; memory: merge incoming over existing).
// A webhook write-through landing on a replica that does not poll the repo
// routinely carries payloads without ETags, and erasing on write would
// force every post-restart hydration into an unconditional cold-fetch
// sweep (#444). Records carry no forge-specific names and no
// pkg/hub types; opaque JSON payloads are decoded by the hub. Implementations
// must be safe for concurrent use. There is no delete method: stale store rows
// are harmless (worst case a re-fetch or a 304), and a repo row that stops
// being re-registered falls out of ClaimDueRepo's freshness window instead.
// Close releases any resources the store owns itself; the Postgres
// implementation's Close is a no-op because its pool is shared with the
// PostgresStateStore.
type BoardCacheStore interface {
	LoadBoardCache(ctx context.Context) (*BoardCacheSnapshot, error)
	// LoadBoardCacheSince is the incremental variant of LoadBoardCache: it
	// returns only records whose payload changed after since (a zero since
	// returns everything, matching LoadBoardCache). The per-sweep
	// cross-replica refresh uses a high-water mark so steady-state cost is
	// O(changed rows), not O(total history).
	LoadBoardCacheSince(ctx context.Context, since time.Time) (*BoardCacheSnapshot, error)
	UpsertRepo(ctx context.Context, rec RepoCacheRecord) error
	UpsertIssue(ctx context.Context, rec IssueCacheRecord) error
	UpsertPR(ctx context.Context, rec PRCacheRecord) error
	// UpdatePR atomically read-modify-writes the PR row keyed by (repo,
	// number): mutate receives the stored record (nil when no row exists)
	// and returns the record to persist, all under one row lock — Postgres
	// runs one transaction (SELECT ... FOR UPDATE, then UPDATE; guarded
	// INSERT for a missing row), the memory store holds its mutex. It exists
	// for the hub's notification-watermark merge (issue #518): because the
	// read and the write happen in the same critical section, a peer replica
	// can never slip a write between them and have the result silently
	// overwritten (the LoadPR + UpsertPR read-modify-write this replaces
	// left that exact cross-replica race). mutate must be a pure function of
	// the stored record. The ETag-preserving merge of UpsertPR still applies
	// (stored kinds survive an ETag-less write-through; an incoming kind
	// wins), and the store keys the row by (repo, number) regardless of the
	// keys carried on mutate's return value.
	UpdatePR(ctx context.Context, repo string, number int, mutate func(existing *PRCacheRecord) PRCacheRecord) error
	// RegisterRepos idempotently registers discovered repos for work
	// claiming, refreshing each repo's registration timestamp (the
	// ClaimDueRepo freshness window). Newly inserted rows are immediately
	// claimable (their next-poll deadline defaults to now); existing rows
	// keep their current schedule (the refresh never touches the claim
	// columns or payloads). A repo that stops being registered falls out of
	// the claim window after 2 poll intervals and is never polled again.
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
	// ExtendRepoRateLimits is the batched form of ExtendRepoRateLimit: one
	// statement per call for the whole repo set (Postgres: a single
	// unnest-based guarded upsert) instead of one round-trip per repo. It
	// matters on the 429 path, where every rate-limit event fans out to all
	// known repos: N repos cost 1 statement, not N, so a rate-limit storm
	// does not amplify into sequential Postgres writes. Empty keys are
	// skipped; the same monotonic and create-guarded-row semantics as
	// ExtendRepoRateLimit apply to each repo.
	ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error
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
	// RegisteredAt is when the repo was last registered via RegisterRepos.
	// ClaimDueRepo only claims rows registered within the last 2 poll
	// intervals; a zero RegisteredAt (a row that never went through
	// RegisterRepos, e.g. seeded directly) is exempt from the freshness
	// window and stays claimable.
	RegisteredAt time.Time `json:"registered_at,omitempty"`
	// ChangedAt is the store-assigned payload-change timestamp for the row
	// (memory store: upsert time; Postgres: the changed_at column). It is
	// provenance only — never read from or written to an incoming upsert —
	// and is populated on loads so consumers can age-check the row against
	// their own newer local state (see the repo-row stale guard in
	// hub.applyBoardSnapshotLocked). Zero = unknown (a row never upserted
	// through the store), which consumers treat as "apply".
	ChangedAt time.Time `json:"changed_at,omitempty"`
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

// boardClaimStaleWindow is the registration-freshness fallback for callers
// that pass a non-positive poll interval to ClaimDueRepo (degenerate config:
// the 2-interval window would be zero, expiring every registration the
// instant it is written). A day keeps the freshness guarantee meaningful
// without stalling any real sweep.
const boardClaimStaleWindow = 24 * time.Hour

// boardClaimCutoff returns the registration-freshness cutoff shared by both
// BoardCacheStore implementations: a registered row is claimable only when
// its RegisteredAt is after this cutoff (now minus 2 poll intervals, or
// boardClaimStaleWindow for a non-positive interval). Rows with a zero
// RegisteredAt are exempt (never registered through RegisterRepos).
func boardClaimCutoff(now time.Time, pollInterval time.Duration) time.Time {
	window := 2 * pollInterval
	if window <= 0 {
		window = boardClaimStaleWindow
	}
	return now.Add(-window)
}

// MemoryBoardCacheStore is the in-memory BoardCacheStore: mutex-guarded
// maps keyed per repo / (repo, number), last-write-wins upserts with
// ETag-preserving merge (see BoardCacheStore), and copy-on-return reads.
// The zero value is ready to use.
type MemoryBoardCacheStore struct {
	mu     sync.Mutex
	repos  map[string]RepoCacheRecord
	issues map[string]IssueCacheRecord
	prs    map[string]PRCacheRecord
	// changedAt tracks the last payload-change timestamp per key, powering
	// LoadBoardCacheSince's high-water filter (the in-process analogue of the
	// Postgres changed_at columns).
	repoChangedAt map[string]time.Time
	issueChanged  map[string]time.Time
	prChanged     map[string]time.Time
	// clock, when set, replaces time.Now for the store-assigned timestamps
	// (RegisteredAt in RegisterRepos, the changedAt stamps). nil = time.Now.
	// Immutable after construction for production; tests inject a fake clock
	// to make registration-freshness timing deterministic.
	clock func() time.Time
}

// SetClock installs a clock replacement for the store-assigned timestamps
// (RegisteredAt in RegisterRepos and the changedAt stamps). A nil fn restores
// the default (time.Now). The zero value is ready to use without it.
func (m *MemoryBoardCacheStore) SetClock(fn func() time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.clock = fn
}

// now returns the current time from the injected clock, falling back to
// time.Now when no clock is set (the default). Callers must hold m.mu.
func (m *MemoryBoardCacheStore) now() time.Time {
	if m.clock != nil {
		return m.clock()
	}
	return time.Now()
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

// mergeStringMaps merges two per-kind ETag maps with incoming winning over
// existing per key — the in-memory analogue of the Postgres JSONB merge
// (existing.etags || EXCLUDED.etags): kinds an ETag-less (or partial)
// write-through omits survive, and the incoming writer's fresh ETag wins
// where both hold a kind. Returns nil when both inputs are empty, keeping
// "no ETags" records map-free.
func mergeStringMaps(existing, incoming map[string]string) map[string]string {
	if len(existing) == 0 && len(incoming) == 0 {
		return nil
	}
	out := make(map[string]string, len(existing)+len(incoming))
	for k, v := range existing {
		out[k] = v
	}
	for k, v := range incoming {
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

// UpsertRepo implements BoardCacheStore (last-write-wins payload,
// ETag-preserving merge). The claim
// schedule columns (NextPollAt/LastPolledAt) and the rate-limit deadline
// (RateLimitedUntil) are protected on an existing row: an existing row keeps
// its schedule and its deadline regardless of the incoming record, mirroring
// the Postgres upsert which writes them on insert only — a routine
// write-through from a non-rate-limited replica must never clear a peer's
// active backoff (use ExtendRepoRateLimit to raise the deadline). ETags are
// merged kind-wise (existing kinds survive an ETag-less write-through; an
// incoming kind wins), mirroring repos.etags || EXCLUDED.etags. A new row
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
		rec.RegisteredAt = old.RegisteredAt
		rec.ETags = mergeStringMaps(old.ETags, rec.ETags)
	}
	m.repos[key] = rec.clone()
	if m.repoChangedAt == nil {
		m.repoChangedAt = map[string]time.Time{}
	}
	m.repoChangedAt[key] = m.now()
	return nil
}

// ExtendRepoRateLimit implements BoardCacheStore: monotonically raise the
// repo's rate-limit deadline to the later of the stored value and until. A
// zero until is a no-op; an older-or-equal until leaves the row untouched.
// A repo row that does not exist yet is created with only the deadline set
// (zero NextPollAt = due now, still guarded by the deadline).
func (m *MemoryBoardCacheStore) ExtendRepoRateLimit(_ context.Context, repo string, until time.Time) error {
	if repo == "" {
		return nil
	}
	return m.extendRepoRateLimitsLocked([]string{repo}, until)
}

// ExtendRepoRateLimits implements BoardCacheStore: the batched form of
// ExtendRepoRateLimit — every repo gets the same monotonic, guarded-row
// deadline extension under one lock acquisition. Empty keys are skipped.
func (m *MemoryBoardCacheStore) ExtendRepoRateLimits(_ context.Context, repos []string, until time.Time) error {
	return m.extendRepoRateLimitsLocked(repos, until)
}

func (m *MemoryBoardCacheStore) extendRepoRateLimitsLocked(repos []string, until time.Time) error {
	if until.IsZero() {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repos == nil {
		m.repos = map[string]RepoCacheRecord{}
	}
	for _, repo := range repos {
		if repo == "" {
			continue
		}
		key := repoKey(repo)
		rec, ok := m.repos[key]
		if ok && !until.After(rec.RateLimitedUntil) {
			continue
		}
		if !ok {
			rec = RepoCacheRecord{Repo: repo}
		}
		rec.RateLimitedUntil = until
		m.repos[key] = rec.clone()
	}
	return nil
}

// RegisterRepos implements BoardCacheStore: idempotent registration that
// refreshes the registration timestamp of every repo (an already-known repo
// keeps its row, payloads, and claim schedule). New rows are immediately due
// (NextPollAt = now). Refreshing RegisteredAt on every sweep is what keeps a
// configured repo claimable while letting a repo that dropped out of every
// replica's repo set expire from ClaimDueRepo after 2 intervals.
func (m *MemoryBoardCacheStore) RegisterRepos(_ context.Context, repos []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.repos == nil {
		m.repos = map[string]RepoCacheRecord{}
	}
	now := m.now()
	for _, r := range repos {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		key := repoKey(r)
		if old, ok := m.repos[key]; ok {
			old.RegisteredAt = now
			m.repos[key] = old
			continue
		}
		m.repos[key] = RepoCacheRecord{Repo: r, NextPollAt: now, RegisteredAt: now}
	}
	return nil
}

// ClaimDueRepo implements BoardCacheStore: among rows with nextPollAt <= now
// (zero = due), no active rate limit, and a registration inside the freshness
// window (see boardClaimCutoff), pick the earliest nextPollAt (deterministic
// tie-break on repo name), advance nextPollAt = now + pollInterval, stamp
// lastPolledAt = now, and return the repo. ok is false when nothing is due.
// Rows that dropped out of every replica's registered repo set fail the
// freshness check and are never claimed again.
func (m *MemoryBoardCacheStore) ClaimDueRepo(_ context.Context, now time.Time, pollInterval time.Duration) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cutoff := boardClaimCutoff(now, pollInterval)
	var best string
	var bestAt time.Time
	for name, rec := range m.repos {
		if !rec.NextPollAt.IsZero() && rec.NextPollAt.After(now) {
			continue
		}
		if !rec.RateLimitedUntil.IsZero() && rec.RateLimitedUntil.After(now) {
			continue
		}
		if !rec.RegisteredAt.IsZero() && rec.RegisteredAt.Before(cutoff) {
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

// UpsertIssue implements BoardCacheStore (last-write-wins payload,
// ETag-preserving): an incoming empty ETag keeps the stored one, a non-empty
// incoming ETag wins — the scalar analogue of
// COALESCE(NULLIF(EXCLUDED.etag, ”), issues.etag).
func (m *MemoryBoardCacheStore) UpsertIssue(_ context.Context, rec IssueCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.issues == nil {
		m.issues = map[string]IssueCacheRecord{}
	}
	key := issueKey(rec.Repo, rec.Number)
	if old, ok := m.issues[key]; ok && rec.ETag == "" {
		rec.ETag = old.ETag
	}
	m.issues[key] = rec.clone()
	if m.issueChanged == nil {
		m.issueChanged = map[string]time.Time{}
	}
	m.issueChanged[key] = m.now()
	return nil
}

// UpsertPR implements BoardCacheStore (last-write-wins payload,
// ETag-preserving merge): mirrors pull_requests.etags || EXCLUDED.etags —
// stored kinds survive an ETag-less write-through, an incoming kind wins.
func (m *MemoryBoardCacheStore) UpsertPR(_ context.Context, rec PRCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.prs == nil {
		m.prs = map[string]PRCacheRecord{}
	}
	key := prKey(rec.Repo, rec.Number)
	if old, ok := m.prs[key]; ok {
		rec.ETags = mergeStringMaps(old.ETags, rec.ETags)
	}
	m.prs[key] = rec.clone()
	if m.prChanged == nil {
		m.prChanged = map[string]time.Time{}
	}
	m.prChanged[key] = m.now()
	return nil
}

// UpdatePR implements BoardCacheStore: the read-modify-write of the stored
// PR row happens entirely under the store mutex, so a concurrent upsert
// (same replica or another in-process caller) can never interleave between
// mutate's read and the write. A missing row calls mutate(nil). The ETag
// merge of UpsertPR applies to an existing row (stored kinds survive an
// ETag-less mutate result; an incoming kind wins).
func (m *MemoryBoardCacheStore) UpdatePR(_ context.Context, repo string, number int, mutate func(*PRCacheRecord) PRCacheRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := prKey(repo, number)
	var existing *PRCacheRecord
	if old, ok := m.prs[key]; ok {
		e := old.clone()
		existing = &e
	}
	rec := mutate(existing)
	if existing != nil {
		rec.ETags = mergeStringMaps(existing.ETags, rec.ETags)
	}
	if m.prs == nil {
		m.prs = map[string]PRCacheRecord{}
	}
	m.prs[key] = rec.clone()
	if m.prChanged == nil {
		m.prChanged = map[string]time.Time{}
	}
	m.prChanged[key] = m.now()
	return nil
}

// LoadBoardCache implements BoardCacheStore, returning a deep copy of the
// stored snapshot so callers may freely mutate it.
func (m *MemoryBoardCacheStore) LoadBoardCache(_ context.Context) (*BoardCacheSnapshot, error) {
	return m.loadBoardCacheSince(time.Time{})
}

// LoadBoardCacheSince implements BoardCacheStore: like LoadBoardCache but
// limited to records whose payload changed after since (zero since =
// everything).
func (m *MemoryBoardCacheStore) LoadBoardCacheSince(_ context.Context, since time.Time) (*BoardCacheSnapshot, error) {
	return m.loadBoardCacheSince(since)
}

func (m *MemoryBoardCacheStore) loadBoardCacheSince(since time.Time) (*BoardCacheSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	snap := &BoardCacheSnapshot{
		Repos:  make([]RepoCacheRecord, 0, len(m.repos)),
		Issues: make([]IssueCacheRecord, 0, len(m.issues)),
		PRs:    make([]PRCacheRecord, 0, len(m.prs)),
	}
	for key, rec := range m.repos {
		if since.IsZero() || m.repoChangedAt[key].After(since) {
			rec = rec.clone()
			rec.ChangedAt = m.repoChangedAt[key]
			snap.Repos = append(snap.Repos, rec)
		}
	}
	for key, rec := range m.issues {
		if m.issueChanged[key].After(since) {
			snap.Issues = append(snap.Issues, rec.clone())
		}
	}
	for key, rec := range m.prs {
		if m.prChanged[key].After(since) {
			snap.PRs = append(snap.PRs, rec.clone())
		}
	}
	return snap, nil
}
