package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- The TaskWatcher ----------

// defaultBoardPollWorkers is the default cap on concurrent per-card fetches
// within one board sweep.
const defaultBoardPollWorkers = 8

// defaultNotFoundCacheTTL is the default negative-cache TTL for HTTP 404s on
// per-repo open-issue fetches.
const defaultNotFoundCacheTTL = 15 * time.Minute

// TaskWatcher polls read-only GitHub data for the board, bounded to live or
// recent (<= maxAge) cards, and caches ETags in memory per key.
type TaskWatcher struct {
	hub      *Server
	fetcher  BoardFetcher
	interval time.Duration
	maxAge   time.Duration

	boardPollWorkers int
	notFoundTTL      time.Duration

	// nowFn supplies the watcher's notion of "now" for the claim deadline in
	// claimDueRepos. Defaults to time.Now (NewTaskWatcher); tests inject a fake
	// clock via WithClock. A nil value also falls back to time.Now.
	nowFn func() time.Time

	mu        sync.Mutex
	etags     map[string]string
	terminal  map[string]bool
	prData    map[string]*PullInfo
	filesData map[string][]PullFileDetail
	// unparsedFiles holds the RAW persisted files section of shared-store
	// rows this replica applied but could not decode (#906 review), keyed by
	// repo#pr. "Present but unparseable" is treated as distinct from
	// "absent": upsertPRCacheErr re-emits the raw section verbatim on
	// write-through while the in-memory files are empty, so a merged-delivery
	// webhook or release-invalidation flush cannot erase a peer's
	// unreadable-but-maybe-parseable-elsewhere files payload from the shared
	// row (merged cards are never re-polled, so nothing would re-fetch it).
	// Pruned on the key once a parseable files section applies, on the
	// key's own write-through with parsed files, and by
	// pruneUnreferencedLocked. Guarded by mu.
	unparsedFiles map[string]json.RawMessage
	reviewsData   map[string][]PullReview
	issueData     map[string]*IssueInfo
	checksData    map[string][]CheckRunInfo
	runsData      map[string][]ActionsRunInfo
	runsFetched   map[string]bool
	// emptyRunsStreak counts consecutive sweeps in which a merged card's
	// push-run set was definitively fetched but vacuously empty. A vacuous
	// terminal is only accepted after emptyRunsTerminalSweeps such sweeps.
	emptyRunsStreak map[string]int
	policyData      map[string]*AutomergePolicy
	openIssuesData  map[string][]IssueInfo
	notFoundCache   map[string]time.Time
	tagsData        map[string][]BoardRelease
	tagsFetched     map[string]bool
	// repoLocalAt records when this replica last wrote through its current
	// repo-row payload (tags/automerge policy/ETags) for a repo (every
	// upsertRepoCache call). The Repos loop of applyBoardSnapshotLocked uses
	// it to age-check a shared store row's changed_at stamp: a row stamped
	// at or before the local write is older than this replica's own state
	// and never overwrites it. Zero/missing = the replica never fetched or
	// wrote the repo locally, so any store row applies. Guarded by mu.
	repoLocalAt map[string]time.Time
	// repoAppliedAt records the changed_at high-water mark of the newest
	// repo-row STORE RECORD already applied from the shared store for a
	// repo (every applied row in applyBoardSnapshotLocked's Repos loop).
	// snapshot loads happen outside w.mu, so two apply sources can hand
	// the loop a v1 row after v2 already applied; a store row whose
	// changed_at is not strictly newer than this mark regresses
	// tags/policy/ETags and is skipped — the same closed-under-apply pattern
	// as repoLocalAt. Zero/missing = no store row applied yet for the repo.
	// Guarded by mu.
	repoAppliedAt map[string]time.Time
	releaseData   map[string]*BoardRelease
	releaseDone   map[string]bool
	// releaseInvalidatedPending accumulates repo→PR numbers whose release
	// projections were cleared by tag-set changes — both the local fetchTags
	// path and the shared-store applies (applyBoardSnapshotLocked's Repos
	// loop, #445). The lock-releasing callers (flushReleaseInvalidation, via
	// fetchTags / hydrateBoardCache) flush it through
	// upsertPRCacheErr — the cleared rows must reach the store or a peer's
	// stale resolved=true row survives and warm hydration resurrects it on
	// restart. A failed write-through re-queues the entry (and keeps its skip
	// key) so the next flush retries. Guarded by mu.
	releaseInvalidatedPending map[string][]int
	// releaseInvalidatedKeys holds the repo#PR keys whose invalidation
	// write-through has not landed yet (flush-scoped, #445 review): no
	// applyBoardSnapshotLocked PRs loop may re-apply a release projection
	// for them (a lagging peer's stale resolved=true row — not stale by the
	// payload updated_at guard — would resurrect exactly the state the
	// invalidation cleared, and flushReleaseInvalidation would re-persist it
	// cluster-wide), including CONCURRENT applies whose snapshots loaded
	// before the flush lands. Keys are pruned at the END of
	// flushReleaseInvalidation once the write-through SUCCEEDS (unless a
	// fresh invalidation re-queued them or the write failed), not per apply;
	// the post-invalidation resolution re-marks releaseDone on the sweep
	// after that. Guarded by mu.
	releaseInvalidatedKeys map[string]bool
	// releaseFast holds the per-repo compare(prevTag...newTag) fast-path
	// state (#720): one compare per newly added tag resolves every
	// unreleased PR whose merge commit appears in the range, instead of
	// re-crawling the tag list per PR. Rebuilt on every additive tag-set
	// change by fetchTags and cleared on any other change or an explicit
	// release resync. Guarded by mu.
	releaseFast map[string]*releaseFastPath
	// releaseFastGen is the per-repo monotonic generation counter for the
	// fast-path state (#720 review): bumped on every releaseFast deletion
	// (fetchTags, applyBoardSnapshotLocked's foreign tag-set change, and
	// ReleaseResync). resolveFastPathTags captures the generation in its
	// request and publishes the built ranges only when the generation is
	// unchanged when the network compares return, so a build for a
	// superseded tag set (a newer additive change landed while its compares
	// were in flight) is dropped instead of clobbering the newer fast path.
	// Guarded by mu.
	releaseFastGen map[string]uint64
	// releaseResyncOnStart, when set, clears every cached release chip
	// (in-memory + shared board-cache rows) once on the first PollOnce after
	// hydration (--board-release-resync, #720) so the first sweep re-resolves
	// from scratch. Guarded by mu.
	releaseResyncOnStart bool
	// releaseProbeBudget counts remaining FetchCompare calls for release
	// resolution on the current tag set, per repo. Missing key = default
	// budget; sized per tag-set change by resolveReleases from actual need
	// (unresolved merged PRs × per-PR probe count — every resolution crawls
	// the tag list oldest-first, worst case nTags compares; see
	// ensureReleaseProbeBudget).
	releaseProbeBudget map[string]int
	// sweepRateLowLogged edge-triggers the low-rate-limit board sweep stats
	// line: true once X-RateLimit-Remaining has been logged as low and the
	// trigger has not yet re-armed (remaining recovered above the threshold).
	sweepRateLowLogged bool
	// rateLimitedUntil skips board sweeps entirely until the GitHub
	// rate-limit reset deadline observed from a 403/429 response (max of all
	// observed deadlines; zero = not rate limited).
	rateLimitedUntil time.Time
	// repoRateLimits records the per-repo persisted rate-limit deadlines
	// (repos.rate_limited_until rows) applied from store snapshots, active
	// (future) deadlines only, max per repo. Unlike the live poller's global
	// rateLimitedUntil it carries repo attribution, so GET /api/board can
	// report the deadline for the visible (or repo=-filtered) repos only
	// (issue #722). Populated by applyBoardSnapshotLocked; guard with mu.
	repoRateLimits map[string]time.Time
	// rateLimitDeadlineRepos is the repo set whose rows already carry the
	// persisted rate-limit deadline (last ExtendRepoRateLimits batch). The 429
	// path persists only when the deadline moved or a repo not yet in this set
	// appears, so the concurrent 429s of one storm sweep share a single
	// batched statement instead of each re-running the persistence loop. Repos
	// removed from the set when their batched persist fails, so a later 429 in
	// the same storm (or a rate-limit-skipped tick, see
	// retryRateLimitDeadlinePersist) retries the persistence.
	// Guarded by mu.
	rateLimitDeadlineRepos map[string]bool
	// boardCache is the forge-agnostic board-cache persistence seam: warm
	// hydration on the first sweep and fail-open write-through on cache
	// changes (see hydrateBoardCache / upsertRepoCache / upsertIssueCache /
	// upsertPRCache).
	boardCache state.BoardCacheStore
	// hydrated guards the one-shot board-cache hydration.
	hydrated bool
	// webhookBroadcastDelay is the trailing-edge coalescing window for
	// webhook-originated board_updated broadcasts: repeated triggers within
	// the window (a CI push delivering N check_run + N workflow_run events,
	// for example) collapse to one SSE notification after the last trigger.
	// 0 = broadcast every trigger immediately. Immutable after construction
	// (set by NewTaskWatcher / WithWebhookBroadcastDebounce).
	webhookBroadcastDelay time.Duration
	// webhookBroadcastTimer is the armed coalescing timer for the pending
	// webhook broadcast (nil = none pending). Guarded by mu.
	webhookBroadcastTimer *time.Timer
	// webhookRefRunning marks repos with an in-flight tag-push rebuild and
	// webhookRefQueued records a single pending re-run requested while the
	// job runs, so a K-tag push collapses to at most one running + one
	// queued rebuild per repo instead of K concurrent hub-wide rebuilds.
	// Guarded by mu.
	webhookRefRunning map[string]bool
	webhookRefQueued  map[string]bool
	// prNotified tracks the per-PR notification watermarks (issue #518): the
	// lifecycle events already announced for each PR. The marks mirror
	// prCacheEnvelope.Notified (persisted by upsertPRCacheErr on every
	// write-through) and merge max-wise from peer rows in
	// applyBoardSnapshotLocked. The webhook/poll emit paths flip a watermark
	// under mu in the same critical section that detects the transition, so
	// the second observer of the same transition (poll for a webhook-
	// announced event or vice versa) stays silent. Guarded by mu.
	prNotified map[string]prNotifyMark
	// pendingTaskMerges accumulates repo#prNumber keys whose merged-PR task
	// done transition (markTaskDoneForPR, issue #768) hit a transient
	// TaskStore error on the observation that saw the merge: the cached
	// Merged=true record suppresses every later webhook/poll re-detection
	// (prMergedFired needs the flip; the first-seen self-heal needs
	// prev == nil), and a PR-keyed task has no issue-close compensation
	// path, so a one-off store blip would otherwise strand the task in
	// solving/in_review forever. Populated by webhookPullRequest/fetchPR
	// when markTaskDoneForPR reports a transient failure, and rebuilt from
	// the hydrated board cache at hydrate time (requeueHydratedTaskMerges —
	// the set is process-local, but the merged PR record and watermark that
	// suppress re-detection are persisted, so a restart between the failure
	// and the retry would otherwise strand the row); re-attempted by
	// retryPendingTaskMerges on each PollOnce and cleared when the retry
	// settles. Guarded by mu.
	pendingTaskMerges map[string]bool
}

// TaskWatcherOption configures a TaskWatcher.
type TaskWatcherOption func(*TaskWatcher)

// WithBoardPollWorkers sets the max number of concurrent per-card fetches in
// one board sweep. n <= 0 falls back to defaultBoardPollWorkers.
func WithBoardPollWorkers(n int) TaskWatcherOption {
	return func(w *TaskWatcher) { w.boardPollWorkers = n }
}

// WithNotFoundCacheTTL sets the negative-cache TTL for HTTP 404s on per-repo
// open-issue fetches. d <= 0 disables the cache entirely.
func WithNotFoundCacheTTL(d time.Duration) TaskWatcherOption {
	return func(w *TaskWatcher) { w.notFoundTTL = d }
}

// WithBoardCache sets the board-cache persistence seam used for warm
// hydration and write-through. nil restores the default in-memory store.
func WithBoardCache(store state.BoardCacheStore) TaskWatcherOption {
	return func(w *TaskWatcher) { w.boardCache = store }
}

// WithClock replaces the watcher's clock (used for the claim deadline in
// claimDueRepos). A nil fn restores the default (time.Now). Tests inject a
// fake clock so registration-freshness timing is deterministic instead of
// wall-clock dependent.
func WithClock(fn func() time.Time) TaskWatcherOption {
	return func(w *TaskWatcher) { w.nowFn = fn }
}

// WithReleaseResyncOnStart marks the watcher for a one-shot release-chip
// resync on its first sweep after warm hydration (--board-release-resync):
// every cached chip and unreleased marker is cleared in-memory and through
// the shared board-cache store, so the first sweep re-resolves all release
// chips from scratch (issue #720). Routine tag polling never drops resolved
// chips; only this explicit trigger (or ReleaseResync) does.
func WithReleaseResyncOnStart() TaskWatcherOption {
	return func(w *TaskWatcher) { w.releaseResyncOnStart = true }
}

// WithWebhookBroadcastDebounce sets the trailing-edge coalescing window for
// webhook-originated board_updated broadcasts: an event burst produces one
// SSE notification per window instead of one per delivery. d <= 0 disables
// coalescing (every trigger broadcasts immediately).
func WithWebhookBroadcastDebounce(d time.Duration) TaskWatcherOption {
	return func(w *TaskWatcher) { w.webhookBroadcastDelay = d }
}

// NewTaskWatcher creates a board poller. interval<=0 disables Start.
func NewTaskWatcher(hub *Server, fetcher BoardFetcher, interval time.Duration, opts ...TaskWatcherOption) *TaskWatcher {
	// Wrap the fetcher so per-call outcomes feed the per-sweep stats collector
	// (see statsBoardFetcher) without changing the BoardFetcher interface.
	var wrapped BoardFetcher
	if fetcher != nil {
		wrapped = &statsBoardFetcher{inner: fetcher}
	}
	w := &TaskWatcher{
		hub:                hub,
		fetcher:            wrapped,
		interval:           interval,
		nowFn:              time.Now,
		maxAge:             14 * 24 * time.Hour,
		boardPollWorkers:   defaultBoardPollWorkers,
		notFoundTTL:        defaultNotFoundCacheTTL,
		etags:              map[string]string{},
		terminal:           map[string]bool{},
		prData:             map[string]*PullInfo{},
		filesData:          map[string][]PullFileDetail{},
		unparsedFiles:      map[string]json.RawMessage{},
		reviewsData:        map[string][]PullReview{},
		issueData:          map[string]*IssueInfo{},
		checksData:         map[string][]CheckRunInfo{},
		runsData:           map[string][]ActionsRunInfo{},
		runsFetched:        map[string]bool{},
		prNotified:         map[string]prNotifyMark{},
		pendingTaskMerges:  map[string]bool{},
		emptyRunsStreak:    map[string]int{},
		policyData:         map[string]*AutomergePolicy{},
		openIssuesData:     map[string][]IssueInfo{},
		notFoundCache:      map[string]time.Time{},
		tagsData:           map[string][]BoardRelease{},
		tagsFetched:        map[string]bool{},
		repoLocalAt:        map[string]time.Time{},
		repoAppliedAt:      map[string]time.Time{},
		releaseData:        map[string]*BoardRelease{},
		releaseDone:        map[string]bool{},
		releaseProbeBudget: map[string]int{},
		releaseFast:        map[string]*releaseFastPath{},
		releaseFastGen:     map[string]uint64{},

		releaseInvalidatedPending: map[string][]int{},
		releaseInvalidatedKeys:    map[string]bool{},
		// Production default: coalesce webhook-driven board_updated bursts on
		// a ~1s trailing edge (see broadcastWebhookUpdate).
		webhookBroadcastDelay: defaultWebhookBroadcastDebounce,
		webhookRefRunning:     map[string]bool{},
		webhookRefQueued:      map[string]bool{},
	}
	for _, opt := range opts {
		opt(w)
	}
	if w.boardCache == nil {
		w.boardCache = state.NewMemoryBoardCacheStore()
	}
	if w.boardPollWorkers <= 0 {
		w.boardPollWorkers = defaultBoardPollWorkers
	}
	if w.nowFn == nil {
		w.nowFn = time.Now
	}
	return w
}

// clockedNow returns the watcher's current time, falling back to time.Now
// when no clock was configured (the default).
func (w *TaskWatcher) clockedNow() time.Time {
	if w.nowFn == nil {
		return time.Now()
	}
	return w.nowFn()
}

// Start launches the periodic board poller loop and returns a stop function.
func (w *TaskWatcher) Start(ctx context.Context) func() {
	if w == nil || w.fetcher == nil || w.interval <= 0 {
		return func() {}
	}
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Initial sweep immediately, so the board has GitHub data right away
		// rather than after a full --board-interval.
		select {
		case <-wctx.Done():
			return
		default:
			w.PollOnce(wctx)
		}
		t := time.NewTicker(w.interval)
		defer t.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-t.C:
				w.PollOnce(wctx)
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// boardViews builds fresh card state from normalized sessions with the
// watcher-cached GitHub data merged in. After session-backed cards are
// built & stitched, zero-session backlog cards are synthesized for any cached
// open issue (repo, number) not already present on a card, so open issues
// with no session yet still appear on the board.
func (w *TaskWatcher) boardViews(normalized []sessions.Metadata) []*taskCard {
	w.mu.Lock()
	prSnapshot := make(map[string]*PullInfo, len(w.prData))
	for k, v := range w.prData {
		prSnapshot[k] = v
	}
	w.mu.Unlock()
	cards := buildCards(normalized, func(repo string, pr int) *PullInfo {
		return prSnapshot[fmt.Sprintf("%s#%d", repo, pr)]
	})
	for _, c := range cards {
		w.applyCache(c)
	}
	w.mu.Lock()
	openSnapshot := make(map[string][]IssueInfo, len(w.openIssuesData))
	for k, v := range w.openIssuesData {
		openSnapshot[k] = v
	}
	w.mu.Unlock()
	present := make(map[string]bool, len(cards))
	for _, c := range cards {
		if c != nil && c.issueNumber > 0 {
			present[fmt.Sprintf("%s#%d", c.repo, c.issueNumber)] = true
		}
	}
	for repo, issues := range openSnapshot {
		for _, iss := range issues {
			if iss.Number <= 0 {
				continue
			}
			if present[fmt.Sprintf("%s#%d", repo, iss.Number)] {
				continue
			}
			iss := iss
			cards = append(cards, &taskCard{
				repo:        repo,
				issueNumber: iss.Number,
				sessions:    []sessions.Metadata{},
				issue:       &iss,
			})
		}
	}
	w.applyBlockedBy(cards, openSnapshot)
	return cards
}

// applyBlockedBy computes each card's blockedBy list from its issue's
// DependsOn set cross-referenced against the repo's cached open-issue list:
// a dependency only blocks while it is still open. Self-references are
// excluded. Fail-open: when the repo's open-issue list is unknown/empty,
// blockedBy stays empty — missing data never blocks a card.
func (w *TaskWatcher) applyBlockedBy(cards []*taskCard, openSnapshot map[string][]IssueInfo) {
	for _, c := range cards {
		if c == nil || c.issue == nil || len(c.issue.DependsOn) == 0 {
			continue
		}
		open := openSnapshot[c.repo]
		if len(open) == 0 {
			continue // unknown open-issue list: fail open
		}
		for _, dep := range c.issue.DependsOn {
			if dep <= 0 || dep == c.issueNumber {
				continue // no self-blocking
			}
			for i := range open {
				if open[i].Number == dep {
					c.blockedBy = append(c.blockedBy, dep)
					break
				}
			}
		}
	}
}

// BoardCards builds the JSON board view for a normalized session list,
// merging in cached GitHub data.
func (w *TaskWatcher) BoardCards(normalized []sessions.Metadata) []BoardCard {
	return boardViewFromCards(w.boardViews(normalized))
}

// applyCache merges the watcher-cached GitHub data into c.
func (w *TaskWatcher) applyCache(c *taskCard) {
	w.mu.Lock()
	pr := w.prData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	files := w.filesData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	reviews := w.reviewsData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	issue := w.issueData[fmt.Sprintf("%s#%d", c.repo, c.issueNumber)]
	policy := w.policyData[c.repo]
	if issue == nil && c.issueNumber > 0 {
		// Fall back to the cached open-issue list: a backlog-to-active
		// transition (e.g. Solve clicked on a zero-session card) must not
		// blank the issue title/labels/URL until the next PollOnce tick.
		for i := range w.openIssuesData[c.repo] {
			if w.openIssuesData[c.repo][i].Number == c.issueNumber {
				iss := w.openIssuesData[c.repo][i]
				issue = &iss
				break
			}
		}
	}
	w.mu.Unlock()
	if c.prNumber > 0 && pr != nil {
		c.pr = pr
		c.prFiles = files
		c.prReviews = reviews
		w.mu.Lock()
		// Checks always reflect the PR head-commit CI — the automerge
		// prerequisite — for open AND merged PRs (Option A). The
		// merge-commit push runs feed only BoardCard.MainBuild.
		if pr.HeadSHA != "" {
			c.checks = w.checksData[fmt.Sprintf("%s#%s", c.repo, pr.HeadSHA)]
		}
		if pr.Merged && pr.MergeCommitSHA != "" {
			runs := w.runsData[fmt.Sprintf("%s#%s", c.repo, pr.MergeCommitSHA)]
			c.mainBuild = aggregatePushRuns(runs)
		}
		w.mu.Unlock()
	}
	if c.issueNumber > 0 && issue != nil {
		c.issue = issue
	}
	if policy != nil {
		c.policy = policy
	}
	w.mu.Lock()
	rel := w.releaseData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	w.mu.Unlock()
	if rel != nil {
		c.release = rel
	}
}

// boardTagsExposureCap bounds the per-repo tag list exposed by TagsByRepo
// (the board payload's "tags" field): the fetcher caches up to 10 pages of
// 100 tags per repo, so the cap keeps the JSON payload bounded for
// tag-heavy repos. The newest boardTagsExposureCap tags (newest-first as
// cached) are exposed.
const boardTagsExposureCap = 50

// TagsByRepo returns copies of each repo's cached tag list (newest-first,
// semver-normalized by fetchTags), truncated to boardTagsExposureCap.
// Returned slices are independent of the cache — mutating them must not
// touch tagsData. Repos with an empty or absent list are skipped so the
// payload's "tags" field stays omitted via omitempty.
func (w *TaskWatcher) TagsByRepo() map[string][]BoardRelease {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := map[string][]BoardRelease{}
	for repo, tags := range w.tagsData {
		if len(tags) == 0 {
			continue
		}
		if len(tags) > boardTagsExposureCap {
			tags = tags[:boardTagsExposureCap]
		}
		cp := make([]BoardRelease, len(tags))
		copy(cp, tags)
		out[repo] = cp
	}
	return out
}

// RateLimitedUntil returns the watcher's effective GitHub API rate-limit
// deadline (issue #722): the max reset observed from 403/429 responses,
// re-imported from the store's rate_limited_until rows on hydration. The
// zero time means no active rate limit; an already-past deadline reports
// zero so callers never surface a stale window. Guarded by mu.
func (w *TaskWatcher) RateLimitedUntil() time.Time {
	if w == nil {
		return time.Time{}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.rateLimitedUntil.After(time.Now()) {
		return time.Time{}
	}
	return w.rateLimitedUntil
}

// RepoRateLimits returns a copy of the per-repo active rate-limit deadlines
// applied from store snapshots (issue #722): only repos whose persisted
// rate_limited_until row is still in the future, keyed by repo. The live
// poller path cannot attribute 429s per repo, so this map is fed exclusively
// by applyBoardSnapshotLocked — on the --role=web read path it backs the
// board payload's rate_limited_until with the max across visible repos.
// Returns an empty (non-nil) map when nothing is rate limited.
func (w *TaskWatcher) RepoRateLimits() map[string]time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	now := time.Now()
	out := make(map[string]time.Time, len(w.repoRateLimits))
	for repo, until := range w.repoRateLimits {
		if until.After(now) {
			out[repo] = until
		}
	}
	return out
}

// PollOnce performs one conditional-ETag sweep across all eligible cards.
func (w *TaskWatcher) PollOnce(ctx context.Context) {
	if w == nil {
		return
	}
	w.hydrateBoardCache(ctx)
	w.maybeReleaseResyncOnStart(ctx)
	// Re-attempt merged-PR task-done transitions left pending by a transient
	// TaskStore error (#769 review). Task-store work, not a GitHub fetch, so
	// it runs even on a rate-limit-skipped or metadata-unavailable tick —
	// the very ticks a stranded task would least likely get another chance.
	w.retryPendingTaskMerges(ctx)
	if w.fetcher == nil {
		return
	}
	w.mu.Lock()
	rateLimited := time.Now().Before(w.rateLimitedUntil)
	w.mu.Unlock()
	if rateLimited {
		// GitHub rate limit not yet reset: skip the whole sweep (fetches,
		// release resolution, broadcast). The deadline was already logged
		// edge-triggered when set; do not log again on skipped ticks.
		// Re-drive deadline persistence dropped by a transient
		// ExtendRepoRateLimits failure: the storm may never emit another 429
		// before the deadline lapses, so the skipped ticks retry the
		// write-through themselves (cheap no-op once every known repo is
		// marked persisted).
		w.retryRateLimitDeadlinePersist(ctx)
		return
	}
	metas := w.hub.listSessionMetas(ctx)
	if metas == nil {
		log.Printf("board poll: metadata index unavailable, skipping sweep")
		return
	}
	normalized := w.hub.normalizeSessions(ctx, metas)
	start := time.Now()
	stats := &sweepStats{minRemaining: -1, limit: -1}
	ctx = withBoardSweepStats(ctx, stats)
	sweep := &sweepState{
		polledRuns: map[string]bool{},
	}
	// Refresh the per-repo open-issue caches: once per unique repo (the
	// union of repos seen in normalized sessions and, when configured, the
	// repo list) so zero-session backlog cards can be synthesized below.
	repoSet := map[string]bool{}
	for _, m := range normalized {
		if strings.TrimSpace(m.Repo) != "" {
			repoSet[m.Repo] = true
		}
	}
	if w.hub != nil && w.hub.githubAppTokenProvider != nil {
		if repos, err := w.hub.cachedRepos(ctx); err == nil {
			for _, r := range repos {
				if strings.TrimSpace(r) != "" {
					repoSet[r] = true
				}
			}
		}
	}
	// Horizontal peer claiming: register the discovered repos in the shared
	// board cache store and atomically claim the due ones, so each repo is
	// polled by exactly one replica per interval (Postgres: FOR UPDATE SKIP
	// LOCKED; memory store: the identical in-process selection). Only claimed
	// repos do per-repo GitHub work this tick; non-claimed repos keep serving
	// their last cached data through applyCache/boardViews.
	claimed := w.claimDueRepos(ctx, repoSet)
	// Fetch the automerge policy per claimed repo here, before any card worker
	// starts: every claimed card's repo is a member of claimed, so policyData
	// is fresh for all in-pool fetchPullFiles gating, and fetchPolicy never
	// runs concurrently with other fetchers (no stale repo-row
	// write-through, no in-sweep policy/files race).
	for repo := range claimed {
		if w.fetchOpenIssues(ctx, repo) {
			sweep.markChanged()
		}
		if w.fetchTags(ctx, repo) {
			sweep.markChanged()
		}
		if w.fetchPolicy(ctx, repo) {
			sweep.markChanged()
		}
	}
	cards := w.boardViews(normalized)
	// Collect eligible cards; per-sweep dedup of policy/runs happens inside
	// the worker pool (guarded by the sweep mutex).
	eligible := make([]*taskCard, 0, len(cards))
	for _, c := range cards {
		if c == nil || len(c.sessions) == 0 {
			continue
		}
		// Skip cards whose sessions are all archived: archived sessions are
		// hidden from the default board view and need no GitHub polling.
		anyLive := false
		for _, m := range c.sessions {
			if !m.Archived {
				anyLive = true
				break
			}
		}
		if !anyLive {
			continue
		}
		// Only claimed repos are polled this tick (see claimDueRepos); an
		// unclaimed card keeps its last cached data.
		if !claimed[c.repo] {
			continue
		}
		w.mu.Lock()
		prKey := w.prData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
		tKey := terminalKeyFor(c, prKey)
		terminal := w.terminal[tKey]
		if !terminal && prKey != nil && prKey.Merged && prKey.MergeCommitSHA != "" {
			runsKey := fmt.Sprintf("%s#%s", c.repo, prKey.MergeCommitSHA)
			mainBuild := aggregatePushRuns(w.runsData[runsKey])
			if mainBuild != nil && cardTerminal(prKey, mainBuild, w.runsFetched[runsKey]) {
				w.terminal[tKey] = true
				terminal = true
			}
		}
		w.mu.Unlock()
		if terminal {
			continue
		}
		if !c.pollEligible() {
			continue
		}
		eligible = append(eligible, c)
	}
	workers := w.boardPollWorkers
	if workers > len(eligible) {
		workers = len(eligible)
	}
	if workers > 0 {
		jobs := make(chan *taskCard)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for c := range jobs {
					if w.pollCard(ctx, c, sweep) {
						sweep.markChanged()
					}
					w.postPollTerminalCheck(c)
				}
			}()
		}
		for _, c := range eligible {
			jobs <- c
		}
		close(jobs)
		wg.Wait()
	}
	// Release resolution is driven per repo, independent of card
	// poll-eligibility: tag fetching above already runs per claimed repo for
	// every known repo, and resolution must too. Otherwise merged cards that
	// are never polled (all sessions closed/archived, or newest session older
	// than the 14-day window — e.g. every card after a hub restart, since
	// the release cache is in-memory only) would lose their release chips.
	// Unclaimed repos are skipped: their replica owns the sweep this tick.
	claimedCards := make([]*taskCard, 0, len(claimed))
	for _, c := range cards {
		if c != nil && claimed[c.repo] {
			claimedCards = append(claimedCards, c)
		}
	}
	w.resolveReleases(ctx, claimedCards, sweep)
	// Evict cache entries orphaned by head-SHA rotation, winning-PR swaps,
	// or vanished cards. Runs after the worker pool has joined and
	// resolveReleases completed, so no fetch is in flight. Must not mark
	// the sweep changed or broadcast: the rendered board for every current
	// card is byte-identical before and after the eviction.
	w.mu.Lock()
	w.pruneUnreferencedLocked(cards)
	w.mu.Unlock()
	changed := sweep.changedNow()
	if changed {
		w.hub.broadcastBoardUpdate()
	}
	w.maybeLogSweepStats(stats, changed, time.Since(start))
}

// postPollTerminalCheck runs the terminal-acceptance check for one card after
// pollCard, updating the terminal/emptyRunsStreak bookkeeping under w.mu.
func (w *TaskWatcher) postPollTerminalCheck(c *taskCard) {
	w.mu.Lock()
	pr := w.prData[fmt.Sprintf("%s#%d", c.repo, c.prNumber)]
	mergeSHA := ""
	if pr != nil && pr.Merged {
		mergeSHA = pr.MergeCommitSHA
	}
	var mainBuild *ActionsRunInfo
	runsKnown := false
	runsKey := ""
	if pr != nil && mergeSHA != "" {
		runsKey = fmt.Sprintf("%s#%s", c.repo, mergeSHA)
		runsKnown = w.runsFetched[runsKey]
		mainBuild = aggregatePushRuns(w.runsData[runsKey])
	}
	if cardTerminal(pr, mainBuild, runsKnown) {
		if mainBuild == nil && runsKey != "" {
			// Vacuous-terminal path: accept it only after the same empty
			// set has been seen for emptyRunsTerminalSweeps consecutive
			// sweeps, so late-registered runs are not missed.
			w.emptyRunsStreak[runsKey]++
			if w.emptyRunsStreak[runsKey] < emptyRunsTerminalSweeps {
				w.mu.Unlock()
				return
			}
		}
		w.terminal[terminalKeyFor(c, pr)] = true
	} else if runsKey != "" {
		delete(w.emptyRunsStreak, runsKey)
	}
	w.mu.Unlock()
}

// pollCard refreshes all read-only data for a card. changed reports whether
// any fresh data was seen. The sweep dedup maps dedupe fetches across cards
// within one sweep.
func (w *TaskWatcher) pollCard(ctx context.Context, c *taskCard, sweep *sweepState) bool {
	changed := false
	repo := c.repo

	// The automerge policy for this repo was already fetched in the
	// pre-pool per-repo loop of PollOnce.
	var pr *PullInfo
	if c.prNumber > 0 {
		if w.fetchPR(ctx, repo, c.prNumber) {
			changed = true
		}
		w.mu.Lock()
		pr = w.prData[fmt.Sprintf("%s#%d", repo, c.prNumber)]
		policy := w.policyData[repo]
		w.mu.Unlock()
		if policy != nil {
			if w.fetchPullFiles(ctx, repo, c.prNumber) {
				changed = true
			}
		}
		if pr != nil && !pr.Merged && pr.State == "open" {
			// Review state only matters while the PR is still open; merged and
			// closed cards show "PR merged"/"PR closed" instead.
			if w.fetchPRReviews(ctx, repo, c.prNumber) {
				changed = true
			}
		}
		if pr != nil {
			if pr.Merged && pr.MergeCommitSHA != "" {
				runsKey := repo + "#" + pr.MergeCommitSHA
				if sweep.claimRuns(runsKey) {
					if w.fetchActionsRuns(ctx, repo, pr.MergeCommitSHA) {
						changed = true
						w.upsertPRCache(ctx, repo, c.prNumber)
					}
				}
			}
			// Checks always track the PR head-commit CI (Option A) — the
			// automerge prerequisite — for open and merged PRs alike.
			if pr.HeadSHA != "" {
				if w.fetchCheckRuns(ctx, repo, pr.HeadSHA) {
					changed = true
					w.upsertPRCache(ctx, repo, c.prNumber)
				}
			}
		}
		// Release resolution is NOT done here: it is driven per repo by
		// resolveReleases (after the worker pool) so that merged cards
		// outside the poll-eligibility window — e.g. after a hub restart —
		// still resolve their release chip.
	}
	if c.issueNumber > 0 {
		if w.fetchIssue(ctx, repo, c.issueNumber) {
			changed = true
		}
	} else if pr != nil {
		// PR-only card: the stitched issue is only discovered once the PR
		// is known, so fetch it immediately on this same sweep rather than
		// waiting for the next tick.
		if n := stitchIssueNumber(pr); n > 0 {
			if w.fetchIssue(ctx, repo, n) {
				changed = true
			}
		}
	}
	return changed
}

func (w *TaskWatcher) fetchPolicy(ctx context.Context, repo string) bool {
	w.mu.Lock()
	etag := w.etags["policy:"+repo]
	w.mu.Unlock()
	policy, newETag, notModified, err := w.fetcher.FetchAutomergePolicy(ctx, repo, etag)
	if err != nil {
		if err == ErrAutomergePolicyAbsent {
			w.mu.Lock()
			hadEtag := w.etags["policy:"+repo] != ""
			delete(w.etags, "policy:"+repo)
			delete(w.policyData, repo)
			w.mu.Unlock()
			if hadEtag {
				// A previously cached policy went absent: clear the row.
				w.upsertRepoCache(ctx, repo)
			}
			return false
		}
		w.logFetchError(ctx, "board poll %s policy: %v", repo, err)
		return false
	}
	if notModified || policy == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getPolicy(repo), policy)
	w.mu.Lock()
	if newETag != "" {
		w.etags["policy:"+repo] = newETag
	}
	w.policyData[repo] = policy
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertRepoCache(ctx, repo)
	}
	return changed
}

func (w *TaskWatcher) getPolicy(repo string) *AutomergePolicy {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.policyData[repo]
}

func (w *TaskWatcher) fetchPR(ctx context.Context, repo string, pr int) bool {
	key := "pr:" + repo + "#" + strconv.Itoa(pr)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	info, newETag, notModified, err := w.fetcher.FetchPull(ctx, repo, pr, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#%d pull: %v", repo, pr, err)
		return false
	}
	if notModified || info == nil {
		return false
	}
	w.mu.Lock()
	dataKey := fmt.Sprintf("%s#%d", repo, pr)
	prev := w.prData[dataKey]
	changed := !jsonDeepEqual(prev, info)
	w.prData[dataKey] = info
	if newETag != "" {
		w.etags[key] = newETag
	}
	// Poll-path lifecycle transitions (issue #511, watermark-gated per
	// #518): the webhook ingest path detects pr_merged/pr_opened
	// old-vs-new, but a webhook miss (hub restart, GitHub delivery failure)
	// must not swallow the notification, so the poll detects the same
	// transitions against the shared cache. Emission flips the persisted
	// notification watermark under mu in the same critical section, so a
	// webhook that lands first (announcing the same transition and setting
	// the watermark) leaves the poll a clean no-op and vice versa. A
	// first-seen record (prev == nil) is deliberately excluded from pr_opened
	// (prOpenTransition requires prev != nil): without a Postgres board
	// cache every tracked PR is first-seen on a cold boot, and notifying
	// would re-post "PR opened" for all of them on every hub restart. Real
	// opens are covered by the webhook "opened" action, which emits whenever
	// the Opened watermark is unset — so the poll-wins race (the sweep
	// caching a just-opened PR seconds before its "opened" delivery lands)
	// still notifies exactly once, from the webhook.
	mark := w.prNotified[dataKey]
	var mergedEvent, openedEvent *PRLifecycleEvent
	taskReview := false
	taskMerged := false
	switch {
	case prMergedTransition(prev, info):
		if !mark.Merged {
			mark.Merged = true
			w.prNotified[dataKey] = mark
			ev := prLifecycleEvent(repo, pr, info, "merged", "")
			mergedEvent = &ev
		}
		// Task lifecycle (issue #768): the merged flip advances the task to
		// done. Not gated on the notification watermark (that gates the
		// notifier only): the CAS guard inside markTaskDoneForPR keeps the
		// webhook+poll double-detection a no-op, and a lost "closed" webhook
		// still leaves this backstop to complete the transition.
		taskMerged = true
	case prOpenTransition(prev, info):
		// prOpenTransition only fires on the draft → ready flip, so the
		// action matches the webhook path's "ready_for_review": identical
		// action strings across paths let the notifier's shared dedup key
		// collapse a webhook + poll double-detection into a single post.
		// Watermark-gated on the dedicated Ready mark (not Opened): a draft
		// PR's "opened" webhook sets only Opened, so a lost ready_for_review
		// delivery leaves this backstop free to fire exactly once. A ready →
		// draft → ready re-flip (or a flip re-observed from a hydrated peer
		// mark) stays silent — the webhook path gates the same flip on the
		// same Ready watermark.
		if !mark.Ready {
			mark.Ready = true
			w.prNotified[dataKey] = mark
			ev := prLifecycleEvent(repo, pr, info, "ready_for_review", "")
			openedEvent = &ev
		}
		// Task lifecycle (issue #729): the same draft → ready flip means the
		// task's work is up for review. Not gated on the Ready watermark
		// (that gates notification only): a webhook that already announced
		// the open leaves this a CAS no-op inside
		// markTaskInReviewForPR, and vice versa.
		taskReview = true
	}
	// Self-heal backstop for the task lifecycle (issue #729): the flip above
	// is the only transition the poll observes, so an "opened" webhook that
	// was lost (or dropped by the webhook stale-cache guard) would leave the
	// task in solving forever — a first-seen open non-draft PR is
	// indistinguishable from settled state for notification purposes, but
	// the CAS-guarded task signal is idempotent and side-effect-free, so
	// firing it opportunistically on a first-seen observation lets the
	// transition self-heal without any restart notification storm.
	if !taskReview && prev == nil && prReadyForReviewObservation(info) {
		taskReview = true
	}
	// The same self-heal for the merged signal (issue #768): a first-seen
	// merged PR (a lost merged webhook, or a merge that landed between
	// sweeps before first observation) never hits prMergedTransition, which
	// requires an observed false → true flip. Notifications stay silent on
	// first-seen records by design, but markTaskDoneForPR is CAS-guarded and
	// side-effect free, so it can self-heal here. Cost note: PRs with no
	// stitch branch and no PR-keyed row run resolveTaskForPR's session-scan
	// fallback once per restart-observed merge — accepted for that backstop.
	if !taskMerged && prev == nil && info.Merged {
		taskMerged = true
	}
	w.mu.Unlock()
	if taskReview && w.hub != nil {
		w.hub.markTaskInReviewForPR(ctx, repo, pr, info)
	}
	if taskMerged && w.hub != nil {
		// A transient TaskStore failure leaves the key pending: the cached
		// Merged record above suppresses every later re-detection, so only
		// the pending retry (next PollOnce) can settle it (#769 review).
		w.setPendingTaskMerge(repo, pr, !w.hub.markTaskDoneForPR(ctx, repo, pr, info))
	}
	if changed || newETag != "" {
		w.upsertPRCache(ctx, repo, pr)
	}
	if mergedEvent != nil {
		w.publishPREvent("pr_merged", *mergedEvent)
	} else if openedEvent != nil {
		w.publishPREvent("pr_opened", *openedEvent)
	}
	return changed
}

func (w *TaskWatcher) getPull(repo string, pr int) *PullInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.prData[fmt.Sprintf("%s#%d", repo, pr)]
}

// setPendingTaskMerge records (pending == true) or clears (pending == false)
// the pending merged-PR retry key for repo#pr (see pendingTaskMerges).
func (w *TaskWatcher) setPendingTaskMerge(repo string, pr int, pending bool) {
	key := fmt.Sprintf("%s#%d", repo, pr)
	w.mu.Lock()
	if pending {
		if w.pendingTaskMerges == nil {
			w.pendingTaskMerges = map[string]bool{}
		}
		w.pendingTaskMerges[key] = true
	} else {
		delete(w.pendingTaskMerges, key)
	}
	w.mu.Unlock()
}

// dropPendingTaskMergeKey clears the pending retry key given as a raw key
// string (the malformed-key prune inside retryPendingTaskMerges, where no
// repo/pr pair can be reconstructed).
func (w *TaskWatcher) dropPendingTaskMergeKey(key string) {
	w.mu.Lock()
	delete(w.pendingTaskMerges, key)
	w.mu.Unlock()
}

// retryPendingTaskMerges re-attempts the task-done transition for every
// merged PR whose markTaskDoneForPR observation hit a transient TaskStore
// error (#769 review). A key stays pending until markTaskDoneForPR reaches
// a definitive outcome — transition applied, task already terminal, or no
// task owns the PR — and a task-less retry settles too, which doubles as
// the prune for keys whose PR record has since aged out of the cache.
// Each retry passes the still-merged cached PullInfo when one exists so
// the stitch/session resolution has its usual inputs. Hydrated Merged PR
// records re-enter the set at hydrate time (requeueHydratedTaskMerges),
// so a restart between a transient failure and this retry cannot strand
// the pair either.
func (w *TaskWatcher) retryPendingTaskMerges(ctx context.Context) {
	if w == nil || w.hub == nil {
		return
	}
	w.mu.Lock()
	if len(w.pendingTaskMerges) == 0 {
		w.mu.Unlock()
		return
	}
	keys := make([]string, 0, len(w.pendingTaskMerges))
	for k := range w.pendingTaskMerges {
		keys = append(keys, k)
	}
	w.mu.Unlock()
	for _, key := range keys {
		sep := strings.LastIndex(key, "#")
		pr := 0
		if sep > 0 && sep < len(key)-1 {
			if n, err := strconv.Atoi(key[sep+1:]); err == nil && n > 0 {
				pr = n
			}
		}
		if pr <= 0 {
			w.dropPendingTaskMergeKey(key)
			continue
		}
		repo := key[:sep]
		w.mu.Lock()
		var info *PullInfo
		if p := w.prData[key]; p != nil && p.Merged {
			info = p
		}
		w.mu.Unlock()
		if !w.hub.markTaskDoneForPR(ctx, repo, pr, info) {
			continue // still transient: keep pending for the next sweep
		}
		w.setPendingTaskMerge(repo, pr, false)
	}
}

func (w *TaskWatcher) fetchPullFiles(ctx context.Context, repo string, pr int) bool {
	key := "files:" + repo + "#" + strconv.Itoa(pr)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	paths, newETag, notModified, err := w.fetcher.FetchPullFiles(ctx, repo, pr, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#%d files: %v", repo, pr, err)
		return false
	}
	if notModified || paths == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getFiles(repo, pr), paths)
	w.mu.Lock()
	w.filesData[fmt.Sprintf("%s#%d", repo, pr)] = paths
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertPRCache(ctx, repo, pr)
	}
	return changed
}

func (w *TaskWatcher) getFiles(repo string, pr int) []PullFileDetail {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.filesData[fmt.Sprintf("%s#%d", repo, pr)]
}

// getReviews returns the watcher-cached review list for repo#pr (nil when
// never fetched). Callers must NOT hold w.mu.
func (w *TaskWatcher) getReviews(repo string, pr int) []PullReview {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reviewsData[fmt.Sprintf("%s#%d", repo, pr)]
}

func (w *TaskWatcher) fetchPRReviews(ctx context.Context, repo string, pr int) bool {
	key := "pr-reviews:" + repo + "#" + strconv.Itoa(pr)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	reviews, newETag, notModified, err := w.fetcher.FetchReviews(ctx, repo, pr, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#%d reviews: %v", repo, pr, err)
		return false
	}
	if notModified || reviews == nil {
		return false
	}
	w.mu.Lock()
	dataKey := fmt.Sprintf("%s#%d", repo, pr)
	prevReviews := w.reviewsData[dataKey]
	changed := !jsonDeepEqual(prevReviews, reviews)
	prevPR := w.prData[dataKey]
	// Poll-path pr_review transition (issue #511, watermark-gated per
	// #518): a first-seen review list (no watermark record yet) seeds the
	// watermark SILENTLY — on a cold boot without a Postgres board cache
	// every tracked PR's reviews are first-seen, and deriving "unreviewed"
	// → "approved" would re-post "PR approved" for every pre-existing
	// approved PR on every hub restart. Once the watermark exists (a
	// webhook "opened" delivery, a prior review emission, or a peer's
	// merged row), a review list flipping the derived state emits gated on
	// the persisted LastReviewID watermark: a review list the poll fetches
	// seconds before the webhook's review delivery (the poll-wins race)
	// notifies exactly once, from the poll, because the webhook's
	// re-delivery of the same review lands behind the watermark the
	// emission set.
	mark, seen := w.prNotified[dataKey]
	var reviewEvent *PRLifecycleEvent
	if !seen {
		w.prNotified[dataKey] = prNotifyMark{ReviewState: deriveReviewState(reviews), LastReviewID: maxReviewID(reviews)}
	} else if ev, driverID := reviewTransitionEvent(repo, pr, prevPR, prevReviews, reviews, nil, ""); ev != nil && driverID > mark.LastReviewID {
		mark.ReviewState = deriveReviewState(reviews)
		mark.LastReviewID = driverID
		w.prNotified[dataKey] = mark
		reviewEvent = ev
	}
	w.reviewsData[dataKey] = reviews
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertPRCache(ctx, repo, pr)
	}
	if reviewEvent != nil {
		w.publishPREvent("pr_review", *reviewEvent)
	}
	return changed
}

// deriveReviewState maps the PR's review list to a single board state: the
// latest review by ID wins, skipping PENDING (not yet submitted) and DISMISSED
// (no longer counts). No qualifying review maps to "unreviewed".
func deriveReviewState(reviews []PullReview) string {
	var latest *PullReview
	for i := range reviews {
		r := &reviews[i]
		if r.State == "PENDING" || r.State == "DISMISSED" {
			continue
		}
		if latest == nil || r.ID > latest.ID {
			latest = r
		}
	}
	if latest == nil {
		return "unreviewed"
	}
	switch latest.State {
	case "APPROVED":
		return "approved"
	case "CHANGES_REQUESTED":
		return "changes_requested"
	case "COMMENTED":
		return "commented"
	default:
		return "unreviewed"
	}
}

func (w *TaskWatcher) fetchIssue(ctx context.Context, repo string, issue int) bool {
	key := "issue:" + repo + "#" + strconv.Itoa(issue)
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	info, newETag, notModified, err := w.fetcher.FetchIssue(ctx, repo, issue, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#issue-%d: %v", repo, issue, err)
		return false
	}
	if notModified || info == nil {
		return false
	}
	prev := w.getIssue(repo, issue)
	changed := !jsonDeepEqual(prev, info)
	// Open → closed flip detection for the task lifecycle signal
	// (issue #728): prev is the cached state before this sweep's overwrite,
	// so the transition fires exactly once per observed close even when a
	// webhook delivery raced this sweep.
	taskClose := issueClosedTransition(prev, info)
	w.mu.Lock()
	w.issueData[fmt.Sprintf("%s#%d", repo, issue)] = info
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertIssueCache(ctx, repo, issue)
	}
	if taskClose && w.hub != nil {
		// The close reason rides along for the #733 auto-unblock gate: only
		// state_reason == completed closes satisfy dependents.
		w.hub.markTaskDoneForIssue(ctx, repo, issue, info.StateReason)
	}
	return changed
}

func (w *TaskWatcher) getIssue(repo string, issue int) *IssueInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.issueData[fmt.Sprintf("%s#%d", repo, issue)]
}

func (w *TaskWatcher) fetchCheckRuns(ctx context.Context, repo string, sha string) bool {
	key := "checks:" + repo + "#" + sha
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	runs, newETag, notModified, err := w.fetcher.FetchCheckRuns(ctx, repo, sha, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#sha-%s: %v", repo, sha, err)
		return false
	}
	if notModified || runs == nil {
		return false
	}
	changed := !jsonDeepEqual(w.getChecks(repo, sha), runs)
	w.mu.Lock()
	w.checksData[fmt.Sprintf("%s#%s", repo, sha)] = runs
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	return changed
}

func (w *TaskWatcher) getChecks(repo string, sha string) []CheckRunInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.checksData[fmt.Sprintf("%s#%s", repo, sha)]
}

func (w *TaskWatcher) fetchActionsRuns(ctx context.Context, repo string, sha string) bool {
	// Issue #796: when the JobStore holds run rows for this commit, it is the
	// authoritative run set — skip the FetchActionsRuns REST poll entirely
	// (quota-preserving). Webhook write-through entries already cached for the
	// key are merged rather than clobbered; commits with no JobStore coverage
	// fall through to the REST poller unchanged.
	if runs, ok := w.jobStoreActionsRuns(ctx, repo, sha); ok {
		key2 := fmt.Sprintf("%s#%s", repo, sha)
		w.mu.Lock()
		merged := mergeBoardRuns(w.runsData[key2], runs)
		changed := !jsonDeepEqual(w.runsData[key2], merged)
		w.runsData[key2] = merged
		w.runsFetched[key2] = true
		w.mu.Unlock()
		return changed
	}
	key := "runs:" + repo + "#" + sha
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	runs, newETag, notModified, err := w.fetcher.FetchActionsRuns(ctx, repo, sha, etag)
	if err != nil {
		w.logFetchError(ctx, "board poll %s#runs-%s: %v", repo, sha, err)
		return false
	}
	key2 := fmt.Sprintf("%s#%s", repo, sha)
	if notModified {
		// Stored data is unchanged and remains definitive. A 304 answering
		// the etag we sent proves the stored — possibly empty — run set is
		// unchanged and definitive, so mark the set fetched even if the
		// payload was not (re)materialized on this replica (warm hydration
		// restores the etag; an empty hydrated set may not be in runsData).
		w.mu.Lock()
		if _, seen := w.runsData[key2]; seen || etag != "" {
			w.runsFetched[key2] = true
		}
		w.mu.Unlock()
		return false
	}
	if runs == nil {
		// No runs visible (never fetched / not yet present): not a definitive
		// answer, so don't mark the set as fetched.
		return false
	}
	w.mu.Lock()
	changed := !jsonDeepEqual(w.runsData[key2], runs)
	w.runsData[key2] = runs
	w.runsFetched[key2] = true
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	return changed
}

func (w *TaskWatcher) getRuns(repo string, sha string) []ActionsRunInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.runsData[fmt.Sprintf("%s#%s", repo, sha)]
}

// fetchOpenIssues refreshes the per-repo open-issue cache. changed reports
// whether the cached slice changed (or was first populated).
func (w *TaskWatcher) fetchOpenIssues(ctx context.Context, repo string) bool {
	key := "open_issues:" + repo
	if w.notFoundTTL > 0 {
		w.mu.Lock()
		exp, cached := w.notFoundCache[repo]
		w.mu.Unlock()
		if cached && time.Now().Before(exp) {
			// Short-circuit hit: counts toward the sweep stats nf counter
			// (no network cost, so not a real 404).
			if s := boardSweepStatsFrom(ctx); s != nil {
				s.addNotFoundCached()
			}
			return false
		}
	}
	w.mu.Lock()
	etag := w.etags[key]
	w.mu.Unlock()
	issues, newETag, notModified, err := w.fetcher.FetchOpenIssues(ctx, repo, etag)
	if err != nil {
		if errors.Is(err, errHTTPNotFound) && w.notFoundTTL > 0 {
			w.mu.Lock()
			w.notFoundCache[repo] = time.Now().Add(w.notFoundTTL)
			w.pruneNotFoundCacheLocked(time.Now())
			w.mu.Unlock()
			w.upsertRepoCache(ctx, repo)
			log.Printf("board poll %s open issues: repo 404; negative-cached for %s", repo, w.notFoundTTL)
			return false
		}
		w.mu.Lock()
		delete(w.notFoundCache, repo)
		w.mu.Unlock()
		w.logFetchError(ctx, "board poll %s open issues: %v", repo, err)
		return false
	}
	w.mu.Lock()
	delete(w.notFoundCache, repo)
	w.pruneNotFoundCacheLocked(time.Now())
	w.mu.Unlock()
	if notModified {
		return false
	}
	if issues == nil {
		issues = []IssueInfo{}
	}
	w.mu.Lock()
	changed := !jsonDeepEqual(w.openIssuesData[repo], issues)
	w.openIssuesData[repo] = issues
	if newETag != "" {
		w.etags[key] = newETag
	}
	w.mu.Unlock()
	if changed || newETag != "" {
		w.upsertRepoCache(ctx, repo)
	}
	return changed
}
