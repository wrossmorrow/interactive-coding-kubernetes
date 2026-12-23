package hub

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// sweepState holds the per-sweep dedup maps and changed flag, guarded by mu.
type sweepState struct {
	mu         sync.Mutex
	polledRuns map[string]bool
	changed    bool
}

// claimRuns reports true exactly once per repo#<merge-sha> per sweep.
func (s *sweepState) claimRuns(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.polledRuns[key] {
		return false
	}
	s.polledRuns[key] = true
	return true
}

func (s *sweepState) markChanged() {
	s.mu.Lock()
	s.changed = true
	s.mu.Unlock()
}

func (s *sweepState) changedNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.changed
}

// ---------- per-sweep GitHub API stats ----------

// boardSweepLogRateLowFraction edge-triggers the low-rate-limit stats line
// when X-RateLimit-Remaining drops to or below this fraction of
// X-RateLimit-Limit.
const boardSweepLogRateLowFraction = 10

// boardSweepLogRateLowFallback is the absolute X-RateLimit-Remaining
// threshold used when X-RateLimit-Limit is not reported.
const boardSweepLogRateLowFallback = 100

// sweepStats collects per-sweep GitHub API statistics for the board sweep:
// fresh (HTTP 2xx with body) fetches, 304 ETag revalidations, 404s (real
// responses plus notFoundCache short-circuit hits), FetchCompare calls, and
// the lowest X-RateLimit-Remaining observed. Guarded by mu: the sweep fans
// out on the board-poll worker pool, and the HTTP layer reports into the
// same instance through the context.
type sweepStats struct {
	mu             sync.Mutex
	fresh          int // HTTP 2xx responses with a body; each extra pagination page counts separately
	notModified    int // 304 ETag revalidations (zero rate-limit cost)
	notFound       int // real HTTP 404 responses
	notFoundCached int // notFoundCache short-circuit hits (no network cost)
	compares       int // FetchCompare calls issued during the sweep
	minRemaining   int // lowest X-RateLimit-Remaining seen (-1 = none observed)
	limit          int // X-RateLimit-Limit (-1 = not reported)
}

// recordCall counts one BoardFetcher call outcome derived from the
// (value, newETag, notModified, err) contract: a notModified result is a 304
// revalidation, an errHTTPNotFound result is a real 404, and any other
// successful call is a fresh fetch.
func (s *sweepStats) recordCall(err error, notModified bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case notModified:
		s.notModified++
	case errors.Is(err, errHTTPNotFound):
		s.notFound++
	case err == nil:
		s.fresh++
	}
}

// observeStatus counts one HTTP response whose status is known (used for
// extra 2xx pagination pages beyond the first of a fetch — 304/404 outcomes
// are counted solely via recordCall — and for 404s that get remapped before
// reaching the caller, e.g. ErrAutomergePolicyAbsent).
func (s *sweepStats) observeStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case status == http.StatusNotModified:
		s.notModified++
	case status == http.StatusNotFound:
		s.notFound++
	case status >= 200 && status < 300:
		s.fresh++
	}
}

// observeHeaders tracks X-RateLimit-Remaining (lowest seen) and
// X-RateLimit-Limit. Missing or unparseable values are tolerated.
func (s *sweepStats) observeHeaders(h http.Header) {
	if h == nil {
		return
	}
	rem, remErr := strconv.Atoi(strings.TrimSpace(h.Get("X-RateLimit-Remaining")))
	lim, limErr := strconv.Atoi(strings.TrimSpace(h.Get("X-RateLimit-Limit")))
	s.mu.Lock()
	defer s.mu.Unlock()
	if remErr == nil && rem >= 0 && (s.minRemaining < 0 || rem < s.minRemaining) {
		s.minRemaining = rem
	}
	if limErr == nil && lim > 0 && s.limit < 0 {
		s.limit = lim
	}
}

func (s *sweepStats) addNotFoundCached() {
	s.mu.Lock()
	s.notFoundCached++
	s.mu.Unlock()
}

func (s *sweepStats) addCompare() {
	s.mu.Lock()
	s.compares++
	s.mu.Unlock()
}

func (s *sweepStats) snapshot() (fresh, notModified, notFound, notFoundCached, compares, minRemaining, limit int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fresh, s.notModified, s.notFound, s.notFoundCached, s.compares, s.minRemaining, s.limit
}

// boardSweepStatsKey carries the per-sweep stats collector through the
// context so both the fetcher call sites and GitHubBoardFetcher's HTTP layer
// can report into it without changing the BoardFetcher interface.
type boardSweepStatsKey struct{}

func withBoardSweepStats(ctx context.Context, s *sweepStats) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, boardSweepStatsKey{}, s)
}

func boardSweepStatsFrom(ctx context.Context) *sweepStats {
	s, _ := ctx.Value(boardSweepStatsKey{}).(*sweepStats)
	return s
}

// statsBoardFetcher wraps a BoardFetcher and records per-call outcomes into
// the per-sweep stats collector carried on the context (see
// withBoardSweepStats), keeping the BoardFetcher interface unchanged. The
// HTTP-level fetcher (GitHubBoardFetcher) additionally reports rate-limit
// headers and extra pagination pages through the same collector.
type statsBoardFetcher struct{ inner BoardFetcher }

func recordCallResult(ctx context.Context, err error, notModified bool) {
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.recordCall(err, notModified)
	}
}

func (f *statsBoardFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*PullInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchPull(ctx, repo, pr, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]PullFileDetail, string, bool, error) {
	v, e, nm, err := f.inner.FetchPullFiles(ctx, repo, pr, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]PullReview, string, bool, error) {
	v, e, nm, err := f.inner.FetchReviews(ctx, repo, pr, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchIssue(ctx context.Context, repo string, issue int, etag string) (*IssueInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchIssue(ctx, repo, issue, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchOpenIssues(ctx context.Context, repo string, etag string) ([]IssueInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchOpenIssues(ctx, repo, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]CheckRunInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchCheckRuns(ctx, repo, sha, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]ActionsRunInfo, string, bool, error) {
	v, e, nm, err := f.inner.FetchActionsRuns(ctx, repo, sha, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*AutomergePolicy, string, bool, error) {
	v, e, nm, err := f.inner.FetchAutomergePolicy(ctx, repo, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchTags(ctx context.Context, repo string, etag string) ([]BoardRelease, string, bool, error) {
	v, e, nm, err := f.inner.FetchTags(ctx, repo, etag)
	recordCallResult(ctx, err, nm)
	return v, e, nm, err
}

func (f *statsBoardFetcher) FetchCompare(ctx context.Context, repo string, base string, head string) (int, error) {
	v, err := f.inner.FetchCompare(ctx, repo, base, head)
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.addCompare()
	}
	return v, err
}

func (f *statsBoardFetcher) FetchCompareCommits(ctx context.Context, repo string, base string, head string) ([]string, bool, error) {
	v, truncated, err := f.inner.FetchCompareCommits(ctx, repo, base, head)
	if s := boardSweepStatsFrom(ctx); s != nil {
		s.addCompare()
	}
	return v, truncated, err
}

// boardRateLimitLogSlack suppresses re-logging when the deadline only moves
// by a trivial amount — e.g. a relative Retry-After deadline recomputed a
// moment later by a concurrent request in the same sweep. A genuine rate
// limit extension moves the reset by far more than this.
const boardRateLimitLogSlack = 30 * time.Second

// logFetchError logs one per-call board fetch error line, except for GitHub
// rate-limit responses: those extend the sweep-skip deadline instead of
// logging per call. The deadline is logged edge-triggered (when first set,
// and when extended by more than boardRateLimitLogSlack), matching the
// maybeLogSweepStats style — never on each skipped tick.
func (w *TaskWatcher) logFetchError(ctx context.Context, format string, args ...any) {
	if len(args) > 0 {
		var rl *errGitHubRateLimited
		if err, ok := args[len(args)-1].(error); ok && errors.As(err, &rl) {
			w.mu.Lock()
			extended := w.rateLimitedUntil.IsZero() || rl.Reset.After(w.rateLimitedUntil.Add(boardRateLimitLogSlack))
			// moved: this event actually advanced the in-memory deadline. The
			// concurrent 429s of one sweep (pre-pool loop + card workers) share
			// the deadline, so only the first event (and any later extension)
			// persists; repeats are no-ops the monotonic store would swallow.
			moved := w.rateLimitedUntil.IsZero() || rl.Reset.After(w.rateLimitedUntil)
			if rl.Reset.After(w.rateLimitedUntil) {
				w.rateLimitedUntil = rl.Reset
			}
			deadline := w.rateLimitedUntil
			store := w.boardCache
			// Persist the extended deadline onto every repo row we know of, so
			// a warm-hydrated hub can skip sweeps across a restart. One batched
			// statement for the whole repo set — never a per-repo upsert: the
			// routine payload upsert contributes nothing to the deadline (its
			// conflict branch deliberately omits rate_limited_until, insert-only)
			// and its stale in-memory payload/ETag values could last-write-win
			// over a peer's fresher store writes mid-storm.
			seen := map[string]bool{}
			repoKeysLocked(w.tagsData, seen)
			repoKeysLocked(w.openIssuesData, seen)
			repoKeysLocked(w.policyData, seen)
			repos := make([]string, 0, len(seen))
			for r := range seen {
				repos = append(repos, r)
			}
			// Persist only when this event advanced the deadline, or a repo not
			// yet covered by the last persisted batch has appeared (a concurrent
			// fetch may have discovered new repos after the first 429 of the
			// sweep). The concurrent 429s of one storm otherwise share a single
			// batched statement instead of each re-running the persistence loop.
			persist := moved
			if !persist {
				for r := range seen {
					if !w.rateLimitDeadlineRepos[r] {
						persist = true
						break
					}
				}
			}
			if persist {
				w.rateLimitDeadlineRepos = seen
			}
			w.mu.Unlock()
			if persist && len(repos) > 0 && deadline.After(time.Now()) && store != nil {
				// Raise the deadline monotonically (GREATEST) instead of relying
				// on the write-through upsert: routine upserts from non-rate-limited
				// replicas must never clear a peer's active deadline, and this
				// replica's own upserts carry a zero value once the in-memory
				// backoff lapses.
				if err := store.ExtendRepoRateLimits(ctx, repos, deadline); err != nil {
					log.Printf("board poll: persist rate-limit deadline for %d repos: %v", len(repos), err)
					// Transient store failure: un-mark the failing repos so a
					// later 429 event in the same storm (moved=false, same
					// deadline) retries the batched persistence instead of the
					// optimistic marks silencing it for the rest of the storm.
					w.mu.Lock()
					for _, r := range repos {
						delete(w.rateLimitDeadlineRepos, r)
					}
					w.mu.Unlock()
				}
			}
			if extended {
				log.Printf("board poll: GitHub rate limited, skipping sweeps until %s", rl.Reset.Format(time.RFC3339))
			}
			return
		}
	}
	log.Printf(format, args...)
}

// retryRateLimitDeadlinePersist retries the batched deadline persistence for
// repos dropped from rateLimitDeadlineRepos after a transient
// ExtendRepoRateLimits failure. Called from the rate-limit skip path of
// PollOnce: if the storm emits no further 429 before the deadline lapses, the
// skipped ticks themselves re-drive the write-through so the deadline still
// lands in the store for restart hydration, instead of retrying only on a
// later 429 event. No-op when no store is configured or every known repo is
// already marked persisted; on a further failure the repos stay un-marked so
// the next skipped tick retries again.
func (w *TaskWatcher) retryRateLimitDeadlinePersist(ctx context.Context) {
	store := w.boardCache
	if store == nil {
		return
	}
	w.mu.Lock()
	deadline := w.rateLimitedUntil
	if !deadline.After(time.Now()) {
		w.mu.Unlock()
		return
	}
	seen := map[string]bool{}
	repoKeysLocked(w.tagsData, seen)
	repoKeysLocked(w.openIssuesData, seen)
	repoKeysLocked(w.policyData, seen)
	repos := make([]string, 0, len(seen))
	pending := false
	for r := range seen {
		repos = append(repos, r)
		if !w.rateLimitDeadlineRepos[r] {
			pending = true
		}
	}
	if !pending || len(repos) == 0 {
		w.mu.Unlock()
		return
	}
	w.mu.Unlock()
	if err := store.ExtendRepoRateLimits(ctx, repos, deadline); err != nil {
		log.Printf("board poll: retry persist rate-limit deadline for %d repos: %v", len(repos), err)
		return
	}
	w.mu.Lock()
	if w.rateLimitDeadlineRepos == nil {
		// The deadline may have been hydrated from a store record without any
		// 429 event having assigned the set yet.
		w.rateLimitDeadlineRepos = map[string]bool{}
	}
	for _, r := range repos {
		w.rateLimitDeadlineRepos[r] = true
	}
	w.mu.Unlock()
}

// repoKeysLocked adds every repo key of m to out. Caller must hold w.mu.
func repoKeysLocked[V any](m map[string]V, out map[string]bool) {
	for r := range m {
		out[r] = true
	}
}

// maybeLogSweepStats logs one compact per-sweep GitHub API stats line. It is
// emitted when the sweep ran non-trivially (fresh fetches, compare calls,
// real 404s, or board data changed), or when rate-limit headroom crossed
// below the low threshold — edge-triggered and re-armed once remaining
// recovers above it, so a sustained-low state does not log every interval.
func (w *TaskWatcher) maybeLogSweepStats(s *sweepStats, changed bool, dur time.Duration) {
	if s == nil {
		return
	}
	fresh, notMod, nf, nfCached, cmp, minRem, lim := s.snapshot()
	trivial := fresh > 0 || cmp > 0 || nf > 0 || changed
	w.mu.Lock()
	edge := false
	if minRem >= 0 {
		threshold := boardSweepLogRateLowFallback
		if lim > 0 {
			threshold = lim / boardSweepLogRateLowFraction
		}
		if minRem <= threshold {
			if !w.sweepRateLowLogged {
				w.sweepRateLowLogged = true
				edge = true
			}
		} else {
			w.sweepRateLowLogged = false
		}
	}
	w.mu.Unlock()
	if !trivial && !edge {
		return
	}
	rt := "-"
	if minRem >= 0 {
		rt = strconv.Itoa(minRem)
		if lim > 0 {
			rt = fmt.Sprintf("%d/%d", minRem, lim)
		}
	}
	log.Printf("board sweep: f=%d 304=%d nf=%d cmp=%d rt=%s dur=%s",
		fresh, notMod, nf+nfCached, cmp, rt, dur.Round(10*time.Millisecond))
}
