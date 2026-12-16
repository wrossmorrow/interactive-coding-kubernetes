package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// boardCacheForge is the forge label the GitHub-only watcher writes; empty
// on read means the same thing (pre-label records).
const boardCacheForge = "github"

// boardCacheClockOverlap is the safety margin subtracted from the
// high-water mark before it is passed to LoadBoardCacheSince. The mark is
// the hub pod's clock; every store upsert stamps changed_at with the DB
// clock (now()). If the app clock leads the DB clock by more than the load
// query's latency, a peer's upsert committing after a load's snapshot but
// numerically before the captured mark would be invisible to that load and
// fail changed_at > mark for every later load — stranded stale until the
// row changes again. Re-reading the overlap window is cheap and idempotent:
// applyBoardSnapshotLocked dedupes via jsonDeepEqual and only real payload
// diffs count as changes.
const boardCacheClockOverlap = 2 * time.Second

// prNotifyMark is the per-PR notification watermark (issue #518): which PR
// lifecycle events have already been announced (or were observed without
// ever being announced, via the silent first-seed). Persisted on
// prCacheEnvelope.Notified so every replica observes the same watermarks,
// and mirrored in-memory on TaskWatcher.prNotified (upsertPRCacheErr
// rebuilds the envelope from the in-memory maps on every write-through, so
// without the in-memory mirror the watermarks would be dropped). Store rows
// merge into the in-memory marks MAX-WISE (mergeNotifyMark): a stale or
// older peer envelope can never un-mark a sent notification.
type prNotifyMark struct {
	Opened bool `json:"opened,omitempty"`
	// Ready marks the draft → ready ("ready_for_review") transition, kept
	// distinct from Opened (the initial open announcement) so the poll
	// backstop still fires when a draft PR's "opened" webhook arrived but
	// its ready_for_review delivery was lost.
	Ready        bool   `json:"ready,omitempty"`
	Merged       bool   `json:"merged,omitempty"`
	ReviewState  string `json:"review_state,omitempty"`
	LastReviewID int64  `json:"last_review_id,omitempty"`
}

// mergeNotifyMark merges the incoming (store/peer) watermark into the local
// one max-wise: booleans OR, review watermark wins by LastReviewID. An
// older/stale envelope carrying cleared watermarks can never un-mark a
// notification the local replica already sent.
func mergeNotifyMark(cur, incoming prNotifyMark) prNotifyMark {
	out := prNotifyMark{
		Opened:       cur.Opened || incoming.Opened,
		Ready:        cur.Ready || incoming.Ready,
		Merged:       cur.Merged || incoming.Merged,
		ReviewState:  cur.ReviewState,
		LastReviewID: cur.LastReviewID,
	}
	if incoming.LastReviewID > cur.LastReviewID {
		out.LastReviewID = incoming.LastReviewID
		out.ReviewState = incoming.ReviewState
	}
	return out
}

// prCacheEnvelope is the hub-owned opaque JSON shape of PRCacheRecord.Data:
// the PR's whole watcher cache bundle in one record (unknown fields tolerated
// on decode; the shape is hub-internal).
type prCacheEnvelope struct {
	Pull    *PullInfo        `json:"pull,omitempty"`
	Files   []string         `json:"files,omitempty"`
	Reviews []PullReview     `json:"reviews,omitempty"`
	Checks  []CheckRunInfo   `json:"checks,omitempty"`
	Runs    []ActionsRunInfo `json:"runs,omitempty"`
	// RunsKnown records that the push-run set was definitively fetched,
	// including a definitively empty set. JSON omitempty drops an empty
	// (even non-nil) Runs slice, so without this flag a receiving replica
	// hydrating a merged PR's row cannot tell "definitively zero runs"
	// apart from "never fetched".
	RunsKnown bool `json:"runs_known,omitempty"`
	// Notified is the PR's persisted notification watermark (issue #518):
	// the lifecycle events announced for this PR (or silently observed at
	// first sight), so any replica observing the transition first emits it
	// exactly once. Zero value = nothing announced or observed yet.
	Notified prNotifyMark `json:"notified,omitempty"`
}

// parseCacheTime parses an ISO-8601 timestamp for a cache-record projection;
// an empty or unparseable value maps to the zero time (= unset).
func parseCacheTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}
	}
	return t
}

// forgeIsGitHub reports whether a record's forge label selects it for
// hydration by the (GitHub-only) watcher: "github" or empty (unset).
func forgeIsGitHub(forge string) bool { return forge == "" || forge == boardCacheForge }

// hydrateBoardCache seeds the in-memory board cache from boardCache exactly
// once, at the top of the first PollOnce (the per-sweep cross-replica
// re-read of unclaimed repos lives in refreshUnclaimedRepos). Fail-open: a
// LoadBoardCache error
// is logged and the sweep proceeds with today's empty-cache behavior.
// Hydration never marks the sweep changed — the same sweep's fetches drive
// change detection. Hydration imports payload records only: stored ETags
// belong to other processes' auth tokens and are never imported (see
// applyBoardSnapshotLocked's token-scoped ETag note), so the first sweep
// after hydration cold-fetches rather than burning 200s on dead ETags.
// Returns whether any applied payload record differed from the in-memory
// state: the first-PollOnce caller ignores it (sweep change detection is
// fetch-driven), while the peer-sync catch-up uses it to gate its
// board_updated rebroadcast.
func (w *TaskWatcher) hydrateBoardCache(ctx context.Context) bool {
	w.mu.Lock()
	if w.hydrated {
		w.mu.Unlock()
		return false
	}
	w.hydrated = true
	store := w.boardCache
	w.mu.Unlock()
	if store == nil {
		return false
	}
	// Capture the high-water mark BEFORE the query (same as
	// refreshUnclaimedRepos): a row written concurrently with the load is
	// guaranteed changed_at > mark (within the app/DB clock skew), so the
	// first incremental refresh re-reads it even though the hydration
	// snapshot was already taken without it — its LoadBoardCacheSince call
	// subtracts boardCacheClockOverlap so writes near the mark (or stamped
	// slightly before it by a lagging DB clock) are re-read too. A failed
	// load leaves the mark zero, so every later refresh falls back to a
	// full load until one succeeds.
	mark := time.Now()
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		log.Printf("board poll: load board cache failed (cold start): %v", err)
		return false
	}
	w.mu.Lock()
	if w.boardWatermark.IsZero() {
		w.boardWatermark = mark
	}
	changed := w.applyBoardSnapshotLocked(snap, nil)
	w.mu.Unlock()
	w.flushReleaseInvalidation(ctx)
	return changed
}

// refreshUnclaimedRepos re-reads the shared board cache store and applies
// its records for every repo NOT in skip. This is the cross-replica refresh
// path: a peer's webhook write-through (or its claim sweep) is the only way
// this replica's in-memory board view for a repo it never fetches stays
// fresh. All current callers pass nil: claimed repos are applied too, so a
// peer's webhook write to a repo this replica just claimed is not dropped —
// the stale-record guards and merge semantics in applyBoardSnapshotLocked
// keep a peer's older record from regressing this replica's newer in-memory
// state (see the skip parameter's contract below and the PollOnce call
// site). The read is incremental (LoadBoardCacheSince with
// the boardWatermark high-water mark): only rows changed since the previous
// refresh are decoded and compared, so steady-state cost is O(delta) instead
// of a full-table reload per sweep. Fail-open: a load error is logged and
// the sweep proceeds on the current in-memory data without advancing the
// mark (the next refresh re-reads the same window). Returns whether any
// applied payload record differed from the in-memory state (ETag-only
// changes do not count), so the caller can mark the sweep changed and
// broadcast.
func (w *TaskWatcher) refreshUnclaimedRepos(ctx context.Context, skip map[string]bool) bool {
	w.mu.Lock()
	store := w.boardCache
	watermark := w.boardWatermark
	w.mu.Unlock()
	if store == nil {
		return false
	}
	// Capture the mark BEFORE the query: rows changed after it are picked
	// up by the next refresh, rows changed before it were covered by this
	// one (changed_at > previous watermark). No gap between sweeps within
	// one clock domain. The query subtracts boardCacheClockOverlap: the
	// mark is app-clock while changed_at is the DB clock, so without the
	// margin a peer upsert whose changed_at lands numerically before the
	// mark (DB clock behind app clock) would be skipped by every future
	// load. The re-read overlap window is idempotent.
	mark := time.Now()
	snap, err := store.LoadBoardCacheSince(ctx, watermark.Add(-boardCacheClockOverlap))
	if err != nil {
		log.Printf("board poll: refresh board cache failed: %v", err)
		return false
	}
	w.mu.Lock()
	// Only ever advance the mark: refreshUnclaimedRepos has concurrent
	// callers (the per-sweep PollOnce path and the board_updated peer-sync
	// catch-up), and out-of-order stores — caller A computing a later mark,
	// caller B an earlier one storing last — would regress the high-water
	// mark, making every later refresh re-decode the overlap window until
	// the marks re-converge (and silently breaking any future caller that
	// relies on monotonicity). No row is lost either way: the query window
	// only grows and applyBoardSnapshotLocked is idempotent.
	if mark.After(w.boardWatermark) {
		w.boardWatermark = mark
	}
	changed := w.applyBoardSnapshotLocked(snap, skip)
	w.mu.Unlock()
	w.flushReleaseInvalidation(ctx)
	return changed
}

// applyBoardSnapshotLocked applies a loaded snapshot to the in-memory board
// cache, skipping records whose repo is in skip (nil skips nothing). The
// caller must hold w.mu. Returns whether any applied payload record
// (tags, policy, issue info, PR pull/files/reviews/checks/runs, release
// chip) differed from the current in-memory state; ETag-only changes do not
// count. On one-shot hydration the result is deliberately ignored: the same
// sweep's fetches drive change detection.
//
// Token-scoped ETags (#454): w.etags is strictly process-local — ETags are
// NEVER imported from the shared store, here or on warm hydration. GitHub's
// REST API incorporates the auth token into the weak ETags (W/"…") it
// mints, so an ETag stored by replica A (or by a pre-restart process) is
// rejected — 200 instead of 304 — when replayed under a different token;
// importing peers' ETags destroyed each replica's warm 304 set and burned
// the rate limit on cross-token 304→200 bounces. The write-through paths
// (upsertRepoCache/upsertIssueCache/upsertPRCacheErr) still persist the
// local process's ETags, so the store keeps ETag-preserving upsert
// semantics; this apply path simply never reads them back.
//
// Stale-record guard (multi-replica write-through, #265): a webhook POST
// landing on a replica that does not poll the repo upserts the payload's
// GitHub state to the store stamped changed_at = now(), so the shared store
// can hold older state (older updated_at/submitted_at) under a newer
// changed_at. A store record strictly older than the receiver's in-memory
// entry — by updated_at for issues/PRs, by submitted_at per review ID —
// never overwrites it: the receiver's own still-valid state must not be
// regressed by an older record (a merged card flipping back to "open"
// forever, since merged PRs change no more on GitHub). Merge evidence stays
// exempt, mirroring the
// board_webhooks.go stale guards: a late merged delivery on a stale record
// still lands on the newer cached PR.
//
// Checks and runs merge instead of wholesale-replacing (see
// mergeBoardChecks/mergeBoardRuns): check_run and workflow_run webhooks do
// not bump pull.updated_at, so the envelope-level stale guard above never
// fires for them — a peer's envelope (or its own older webhook state) can
// lack checks/runs this replica received, and replacing would silently drop
// them from the board. Like reviews, the checks/runs merges apply even to a
// stale envelope: they are self-guarded (max Id per name / newest CreatedAt
// per workflow key), so a stale record carrying checks/runs this replica
// never saw still lands, and they can never regress newer cached state.
// Reviews merge per ID with the same guard (a cached dismissed or strictly
// newer review wins).
//
// Repo-row freshness guard (#441 review): unlike issues/PRs, the repos row
// carries no payload-level version (updated_at) to compare — it is
// last-write-wins across replicas — so a peer whose fetch predates a
// GitHub-side change could overwrite this replica's fresher tags and
// automerge policy. Guard it with the row's
// store-assigned changed_at stamp instead (RepoCacheRecord.ChangedAt):
// a row stamped at or before this replica's last local repo-row write
// (repoLocalAt, stamped by upsertRepoCache) is older than the local state
// and never applies. In-sweep this matters less (the claimed repo's
// fetchTags/fetchPolicy repair runs right after the refresh), but the
// StartPeerSync catch-up runs outside any sweep, so the guard is the only
// protection there. Rows with a zero changed_at (never upserted through the
// store) and repos this replica never fetched/wrote locally always apply.
// The changed_at stamp is the store's DB clock while repoLocalAt is the
// app clock; the comparison assumes the bounded skew that LoadBoardCacheSince's
// boardCacheClockOverlap margin already tolerates.
//
// Applied-row high-water mark (#441 review follow-up): repoLocalAt only
// covers this replica's OWN write-throughs, so it does not order two store
// rows against each other. refreshUnclaimedRepos loads outside w.mu, so
// with two concurrent callers (the PollOnce sweep and the peer-sync
// catch-up) one can load v1 of a repo row while another loads v2 (a commit
// landing between the two loads); if v1's apply lands after v2's, tags/
// policy regress to v1 with no payload-level guard behind them
// (unlike issues/PRs' updated_at or checks/runs' max-Id/CreatedAt merges).
// Track the newest applied store row's changed_at per repo (repoAppliedAt,
// set in this loop under w.mu) and skip store rows not strictly newer than
// it — closed under the apply path itself, so out-of-order applies can
// never regress in-memory repo state. Rows with a zero changed_at (never
// upserted through the store) always apply and do not move the mark.
//
// Two-way release projections + tag-set invalidation (#445): the shared
// store is the cross-replica source of truth, so the PR loop's release
// projections apply BOTH directions — an applied row that says "no chip" or
// "unresolved" also clears this replica's in-memory chip/releaseDone (gated
// on a non-stale envelope, so a genuinely older record cannot clobber newer
// local state). And the Repos loop applies fetchTags' tag-change invalidation
// semantics to store rows: an applied tag set that differs from the cached one
// invalidates the repo's release state (prefix-additive keeps chips, anything
// else drops chips + releaseDone) BEFORE the snapshot's PR rows apply, and
// the affected keys accumulate in releaseInvalidatedKeys +
// releaseInvalidatedPending for the lock-releasing callers to write through
// (flushReleaseInvalidation) — a peer's stale resolved=true row must not
// survive in the store, or warm hydration resurrects it on restart.
//
// releaseInvalidatedKeys is FLUSH-scoped, not apply-scoped (#445 review):
// a lagging peer whose stale resolved=true webhook write-through is not
// newer by the payload updated_at guard (the webhook never changed the PR
// payload) would resurrect the exact state the invalidation just cleared in
// memory, and the flush would re-persist it cluster-wide with a fresh
// changed_at — so the PRs loop skips the release projections of every key
// in releaseInvalidatedKeys. Both refreshUnclaimedRepos callers run
// concurrently (the PollOnce sweep and the peer-sync catch-up), and a
// concurrent apply whose snapshot loaded before the flush lands would
// otherwise resurrect the stale row between the apply unlock and
// flushReleaseInvalidation; the keep set therefore survives across applies
// and is only pruned at the END of flushReleaseInvalidation (once the
// cleared state is persisted), so a post-invalidation resolution can
// re-apply on the next sweep after the flush drains.
func (w *TaskWatcher) applyBoardSnapshotLocked(snap *state.BoardCacheSnapshot, skip map[string]bool) bool {
	changed := false
	now := time.Now()
	for _, rec := range snap.Repos {
		if skip[rec.Repo] || !forgeIsGitHub(rec.Forge) {
			continue
		}
		// Repo-row stale guards (see the doc comments): skip a store row
		// stamped at or before this replica's last local repo-row write
		// (repoLocalAt) or at or before the newest store row already applied
		// for the repo (repoAppliedAt) — either stamp being newer means the
		// row is older than state this replica already holds (its own
		// write-through or a concurrent caller's newer apply), and applying
		// it would regress the in-memory tags/policy.
		if local := w.repoLocalAt[rec.Repo]; !rec.ChangedAt.IsZero() && !local.IsZero() && !rec.ChangedAt.After(local) {
			continue
		}
		if applied := w.repoAppliedAt[rec.Repo]; !rec.ChangedAt.IsZero() && !applied.IsZero() && !rec.ChangedAt.After(applied) {
			continue
		}
		// rec.ETags is deliberately not imported (token-scoped per process,
		// #454): the payload guards below protect the columns; the ETags stay
		// process-local.
		if len(rec.Tags) > 0 {
			var tags []BoardRelease
			if json.Unmarshal(rec.Tags, &tags) == nil {
				prev := w.tagsData[rec.Repo]
				if !jsonDeepEqual(prev, tags) {
					changed = true
					// An applied row whose tag set differs carries the same
					// invalidation semantics as the local fetchTags path (#445):
					// capture prev before overwriting and invalidate BEFORE the
					// snapshot's Issues/PRs loops apply the row payloads. The
					// affected keys are also recorded in
					// releaseInvalidatedKeys, which the PRs loop honors: a peer
					// row in the same snapshot cannot resurrect the invalidated
					// state even when its payload is not stale by the
					// updated_at guard (a lagging replica's stale webhook
					// write-through). Without it a replica holding
					// releaseDone/chip state for the old tag set would re-persist it
					// on its next write-through, stranding released PRs in
					// UNRELEASED. On warm hydration this is a no-op (the release
					// maps start empty), so freshly hydrated chips survive.
					if affected := w.invalidateReleaseCacheForRepoLocked(rec.Repo, prev, tags); len(affected) > 0 {
						for _, pr := range affected {
							w.releaseInvalidatedPending[rec.Repo] = append(w.releaseInvalidatedPending[rec.Repo], pr)
							w.releaseInvalidatedKeys[fmt.Sprintf("%s#%d", rec.Repo, pr)] = true
						}
					}
				}
				w.tagsData[rec.Repo] = tags
				w.tagsFetched[rec.Repo] = true
			}
		}
		if len(rec.AutomergePolicy) > 0 {
			var pol AutomergePolicy
			if json.Unmarshal(rec.AutomergePolicy, &pol) == nil {
				if !jsonDeepEqual(w.policyData[rec.Repo], &pol) {
					changed = true
				}
				w.policyData[rec.Repo] = &pol
			}
		}
		if rec.NotFoundUntil.After(now) {
			w.notFoundCache[rec.Repo] = rec.NotFoundUntil
		}
		if rec.RateLimitedUntil.After(now) && rec.RateLimitedUntil.After(w.rateLimitedUntil) {
			w.rateLimitedUntil = rec.RateLimitedUntil
		}
		// Advance the applied-row high-water mark only for stamped rows: an
		// unstamped row (zero changed_at) has no ordering claim and must not
		// pin the mark backwards or forwards.
		if !rec.ChangedAt.IsZero() && rec.ChangedAt.After(w.repoAppliedAt[rec.Repo]) {
			w.repoAppliedAt[rec.Repo] = rec.ChangedAt
		}
	}
	for _, rec := range snap.Issues {
		if skip[rec.Repo] || !forgeIsGitHub(rec.Forge) || len(rec.Data) == 0 {
			continue
		}
		var info IssueInfo
		if json.Unmarshal(rec.Data, &info) != nil {
			continue
		}
		key := fmt.Sprintf("%s#%d", rec.Repo, rec.Number)
		if cached := w.issueData[key]; cached != nil {
			// Stale-record guard: a store record strictly older than the
			// in-memory issue (older updated_at, both known) must not regress
			// it. rec.ETag is never imported (token-scoped, #454).
			if cachedAt := parseCacheTime(cached.UpdatedAt); !cachedAt.IsZero() {
				if recordAt := parseCacheTime(info.UpdatedAt); !recordAt.IsZero() && cachedAt.After(recordAt) {
					continue
				}
			}
		}
		if !jsonDeepEqual(w.issueData[key], &info) {
			changed = true
		}
		w.issueData[key] = &info
	}
	for _, rec := range snap.PRs {
		if skip[rec.Repo] || !forgeIsGitHub(rec.Forge) {
			continue
		}
		key := fmt.Sprintf("%s#%d", rec.Repo, rec.Number)
		var env prCacheEnvelope
		var haveEnv bool
		if len(rec.Data) > 0 {
			haveEnv = json.Unmarshal(rec.Data, &env) == nil
		}
		// Notification-watermark merge (issue #518): a store row merges into the
		// in-memory marks MAX-WISE, so a stale or older peer envelope with
		// cleared watermarks can never un-mark a notification this replica
		// already sent. The restore path deliberately emits nothing (issue
		// #518): the webhook/poll paths own emission and rows carry the
		// winner's watermarks, so applying this snapshot is always silent.
		if haveEnv && (env.Notified != (prNotifyMark{}) || w.prNotified[key] != (prNotifyMark{})) {
			w.prNotified[key] = mergeNotifyMark(w.prNotified[key], env.Notified)
		}
		// Stale-record guard: a store record strictly older than the
		// in-memory PR (older updated_at, both known) must not regress it.
		// rec.ETags is never imported (token-scoped, #454). Merge evidence is
		// exempt (mirrors the webhookPullRequest stale guard): a late merged
		// delivery on a stale record still lands on the newer cached PR,
		// carrying only the merge fields over.
		stale := false
		if haveEnv && env.Pull != nil {
			if cached := w.prData[key]; cached != nil {
				cachedAt := parseCacheTime(cached.UpdatedAt)
				recordAt := parseCacheTime(env.Pull.UpdatedAt)
				if !cachedAt.IsZero() && !recordAt.IsZero() && cachedAt.After(recordAt) {
					stale = true
					if env.Pull.Merged && !cached.Merged {
						cached.Merged = true
						cached.State = "closed"
						if cached.MergeCommitSHA == "" {
							cached.MergeCommitSHA = env.Pull.MergeCommitSHA
						}
						if cached.MergedAt == "" {
							cached.MergedAt = env.Pull.MergedAt
						}
						changed = true
					}
				}
			}
		}
		if haveEnv {
			if env.Pull != nil && !stale {
				if !jsonDeepEqual(w.prData[key], env.Pull) {
					changed = true
				}
				w.prData[key] = env.Pull
			}
			if !stale && len(env.Files) > 0 {
				if !jsonDeepEqual(w.filesData[key], env.Files) {
					changed = true
				}
				w.filesData[key] = env.Files
			}
			if len(env.Reviews) > 0 {
				// Reviews merge per ID with the stale guard (a cached
				// dismissed or strictly newer review wins) even for a stale
				// record: the record may carry review IDs the in-memory list
				// never saw, while its older same-ID reviews must not regress.
				prevReviews := w.reviewsData[key]
				merged := mergeBoardReviews(prevReviews, env.Reviews)
				if !jsonDeepEqual(prevReviews, merged) {
					changed = true
				}
				w.reviewsData[key] = merged
			}
			// Checks and runs merge even for a stale envelope, like reviews
			// above: the merges are self-guarded (max Id per name / newest
			// CreatedAt per workflow key), so gating them behind the envelope
			// stale guard would drop a stale record's checks/runs this replica
			// never saw — check_run/workflow_run deliveries never bump
			// pull.updated_at, which is exactly the gap these merges exist
			// for. The stale guards inside the merges keep newer cached state
			// from ever regressing.
			if env.Pull != nil && env.Pull.HeadSHA != "" && len(env.Checks) > 0 {
				ck := rec.Repo + "#" + env.Pull.HeadSHA
				// Merge by name (max ID wins), never wholesale-replace: a
				// check_run webhook never bumps pull.updated_at, so a peer's
				// record can carry neither this replica's just-received
				// checks nor newer same-name state, and replacing would drop
				// entries from the board.
				merged := mergeBoardChecks(w.checksData[ck], env.Checks)
				if !jsonDeepEqual(w.checksData[ck], merged) {
					changed = true
				}
				w.checksData[ck] = merged
			}
			if env.Pull != nil && env.Pull.Merged && env.Pull.MergeCommitSHA != "" && (len(env.Runs) > 0 || env.RunsKnown) {
				// Hydrate the run set's definitiveness regardless of whether
				// the payload is empty: a definitively empty set (RunsKnown)
				// must restore runsFetched, or the vacuous-terminal streak on
				// this replica could never advance on 304-only sweeps.
				// Runs merge by workflow key (newest CreatedAt wins), never
				// wholesale-replace, for the same reason as checks above.
				rk := rec.Repo + "#" + env.Pull.MergeCommitSHA
				merged := mergeBoardRuns(w.runsData[rk], env.Runs)
				if !jsonDeepEqual(w.runsData[rk], merged) {
					changed = true
				}
				w.runsData[rk] = merged
				if !stale {
					// runsFetched stays gated on a non-stale envelope: its
					// definitiveness signal describes the peer's OLDER fetch
					// (and, on a stale record, possibly an older merge SHA), so
					// the vacuous-terminal streak on this replica must only
					// advance on evidence about its own current state.
					w.runsFetched[rk] = true
				}
			}
		}
		// Two-way release projections (#445): the store row is the cross-replica
		// source of truth for the release state, so an applied row that says
		// "no chip" or "unresolved" must CLEAR this replica's in-memory chip /
		// releaseDone too — otherwise upsertPRCache re-persists the stale
		// projection over the shared store (the stranding sequence: replica B
		// holds releaseDone=true from before a peer's invalidation, applies the
		// peer's cleared rows one-way, and its next write-through resurrects
		// resolved=true over Postgres, stranding the released PR in UNRELEASED
		// for every replica).
		//
		// Keys still pending an invalidation write-through
		// (releaseInvalidatedKeys, flush-scoped) skip the projections
		// entirely: their in-memory state was cleared by the invalidation,
		// and a peer row carrying a stale resolved projection is not stale by
		// the updated_at guard (invalidation write-throughs preserve the PR
		// payload, so their updated_at ties with the cached record) —
		// re-applying it here would resurrect the cleared state and
		// flushReleaseInvalidation would re-persist it cluster-wide with a
		// fresh changed_at. The flush-scoped keep set also covers CONCURRENT
		// applies: a second applyBoardSnapshotLocked whose snapshot loaded
		// before this invalidation's flush lands (both refreshUnclaimedRepos
		// callers are explicitly concurrent) must skip the key until the
		// flush has drained it. The genuine resolution re-marks the
		// projection on the sweep after the flush.
		if w.releaseInvalidatedKeys[key] {
			continue
		}
		if rec.ReleaseTag != "" {
			if existing := w.releaseData[key]; existing == nil ||
				existing.Tag != rec.ReleaseTag || existing.Name != rec.ReleaseTag {
				changed = true
			}
			w.releaseData[key] = &BoardRelease{Tag: rec.ReleaseTag, Name: rec.ReleaseTag}
			w.releaseDone[key] = true
		} else if rec.ReleaseResolved {
			// Resolved-unreleased: the peer cached an exhausted crawl with no
			// chip. Chip-setting behavior stays ungated (merge-evidence-style
			// carries must not regress); the delete IS a clear direction, so it
			// is stale-gated like the others below.
			w.releaseDone[key] = true
			if !stale && w.releaseData[key] != nil {
				delete(w.releaseData, key)
				changed = true
			}
		} else if !stale {
			// The store says unresolved: no chip is possible either. Apply the
			// clear only for a non-stale envelope (see the stale-record guard
			// above): invalidation write-throughs preserve the PR payload, so
			// their updated_at ties with the cached record and they are never
			// stale, but a genuinely older peer record must not clobber this
			// replica's newer chip/resolution. changed is marked only when a
			// clear actually removed in-memory state — the peersync re-broadcast
			// is change-gated (no ping-pong), and re-apply stays idempotent.
			cleared := false
			if w.releaseDone[key] {
				delete(w.releaseDone, key)
				cleared = true
			}
			if w.releaseData[key] != nil {
				delete(w.releaseData, key)
				cleared = true
			}
			if cleared {
				changed = true
			}
		}
	}
	return changed
}

// flushReleaseInvalidation writes the release projections cleared by an
// applied shared store snapshot (releaseInvalidatedPending) through to the
// store via upsertPRCache, exactly like fetchTags' write-back after its own
// invalidation. The pending keys were also skipped by the PRs loop of every
// apply while they stayed in releaseInvalidatedKeys (the flush-scoped skip
// set), so the in-memory projections for them are the cleared state
// upsertPRCache writes — a peer's stale resolved projection can never be
// re-applied and re-persisted here. The skip-set entries for the drained
// keys are pruned only HERE, after the write-throughs land: a concurrent
// apply that raced this flush must keep skipping them until the cleared
// state is durable, and later applies must be able to re-apply genuine
// resolutions once the flush is done. A key re-added to
// releaseInvalidatedPending while this flush was writing (a fresh tag-set
// invalidation on a concurrently loaded snapshot) stays in the skip set for
// its own flush.
//
// KNOWN RESIDUAL WINDOW (deliberate trade-off, #445 review): the skip set is
// time-boxed and only closes the INTRA-flush window. Pruning the keys of a
// SUCCESSFULLY written-through entry re-opens the resurrection window one
// step later for rows that arrive AFTER the flush lands: a lagging peer whose
// stale resolved=true in-memory projection is re-persisted by an unrelated
// webhook write-through (board_webhooks.go / taskwatcher.go call
// upsertPRCache, which always re-persists the peer's
// ReleaseTag/ReleaseDone) can land in the store after this prune and be
// re-applied by the next refreshUnclaimedRepos — the updated_at stale guard
// cannot tell it apart (the invalidation write-throughs preserve the PR
// payload, so the timestamps tie), releaseData/releaseDone come back, and
// releaseDone blocks re-resolution until the next tag-set change. Fully
// closing this needs a fencing token (e.g. an invalidation generation/epoch
// stored with the PR row and checked on apply), not a skip set; the skip set
// is pruned here anyway because keeping it indefinitely would permanently
// block genuine post-invalidation resolutions, which the regression test
// below requires. Entries whose write-through FAILED are never pruned (see
// below) — that case is not this residual window.
//
// Fail-open retry (#445 review): a write-through whose store UpsertPR fails
// (transient Postgres/network error) keeps both the pending entry and the
// skip key — the cleared row never reached the store, so pruning would drop
// the only guard against the stale resolved=true row being re-applied on the
// next full load (warm hydration on any replica restart). The entry is
// re-queued for the next flush to retry.
//
// Must be called WITHOUT w.mu held (upsertPRCache takes it).
func (w *TaskWatcher) flushReleaseInvalidation(ctx context.Context) {
	w.mu.Lock()
	store := w.boardCache
	pending := w.releaseInvalidatedPending
	w.releaseInvalidatedPending = map[string][]int{}
	w.mu.Unlock()
	if store == nil || len(pending) == 0 {
		return
	}
	repos := make([]string, 0, len(pending))
	for repo := range pending {
		repos = append(repos, repo)
	}
	sort.Strings(repos)
	failed := map[string]map[int]bool{}
	for _, repo := range repos {
		for _, pr := range pending[repo] {
			if err := w.upsertPRCacheErr(ctx, repo, pr); err != nil {
				log.Printf("board poll: persist PR cache %s#%d: %v", repo, pr, err)
				if failed[repo] == nil {
					failed[repo] = map[int]bool{}
				}
				failed[repo][pr] = true
			}
		}
	}
	w.mu.Lock()
	for repo, prs := range pending {
		for _, pr := range prs {
			repended := false
			for _, p := range w.releaseInvalidatedPending[repo] {
				if p == pr {
					repended = true
					break
				}
			}
			if repended {
				continue
			}
			if failed[repo][pr] {
				// The clear was not persisted: re-queue for the next flush and
				// KEEP the skip key so a concurrent apply (or a hydration load
				// of this replica's own store window) cannot resurrect the
				// stale resolved projection in the meantime.
				w.releaseInvalidatedPending[repo] = append(w.releaseInvalidatedPending[repo], pr)
				continue
			}
			// Prune trade-off (see the KNOWN RESIDUAL WINDOW note above):
			// after this delete, a lagging peer's stale resolved=true row
			// arriving in the store post-flush can be re-applied by the next
			// refresh — indistinguishable by the updated_at guard. A fencing
			// token would be needed to close that window; pruning anyway is
			// required so genuine post-invalidation resolutions re-apply.
			delete(w.releaseInvalidatedKeys, fmt.Sprintf("%s#%d", repo, pr))
		}
	}
	w.mu.Unlock()
}

// mergeBoardReviews merges a store record's reviews into the current
// in-memory list, replacing per review ID: an incoming review with the same
// ID replaces the cached one unless the cached review is dismissed or
// strictly newer by submitted_at (both timestamps known) — mirroring the
// webhookReview stale guard — so a record written from a peer's stale
// webhook payload cannot regress newer in-memory review state. New IDs are
// appended and the list stays sorted by ID. The inputs are not mutated.
func mergeBoardReviews(cur, incoming []PullReview) []PullReview {
	out := make([]PullReview, 0, len(cur)+len(incoming))
	out = append(out, cur...)
	appended := false
	for _, r := range incoming {
		idx := -1
		for i := range out {
			if out[i].ID == r.ID {
				idx = i
				break
			}
		}
		if idx >= 0 {
			cached := out[idx]
			if strings.EqualFold(strings.TrimSpace(cached.State), "DISMISSED") {
				continue
			}
			cachedAt := parseCacheTime(cached.SubmittedAt)
			payloadAt := parseCacheTime(r.SubmittedAt)
			if !cachedAt.IsZero() && !payloadAt.IsZero() && cachedAt.After(payloadAt) {
				continue
			}
			out[idx] = r
			continue
		}
		out = append(out, r)
		appended = true
	}
	if appended {
		sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	}
	return out
}

// mergeBoardChecks merges a store record's checks into the current in-memory
// list, replacing per check name: an incoming check with the same name
// replaces the cached one unless the cached run has a higher Id — mirroring
// the webhookCheckRun stale guard — so a peer's stale record cannot drop or
// regress this replica's newer check-run state (check_run webhooks do not
// bump pull.updated_at, so the envelope stale guard in
// applyBoardSnapshotLocked never fires for them). New names are appended;
// the inputs are not mutated.
func mergeBoardChecks(cur, incoming []CheckRunInfo) []CheckRunInfo {
	out := make([]CheckRunInfo, 0, len(cur)+len(incoming))
	out = append(out, cur...)
	for _, r := range incoming {
		idx := -1
		for i := range out {
			if out[i].Name == r.Name {
				idx = i
				break
			}
		}
		if idx >= 0 {
			if out[idx].Id > r.Id {
				// Stale entry: the cached run for this name is newer.
				continue
			}
			out[idx] = r
			continue
		}
		out = append(out, r)
	}
	return out
}

// mergeBoardRuns merges a store record's runs into the current in-memory
// list, replacing per workflow key (workflowKey: path, falling back to name):
// an incoming run with the same workflow key replaces the cached one unless
// the cached run is the same age or newer by CreatedAt — mirroring the
// webhookWorkflowRun stale guard — so a peer's stale record cannot drop or
// regress this replica's newer run state (workflow_run webhooks do not bump
// pull.updated_at, so the envelope stale guard never fires for them). New
// workflow keys are appended; the inputs are not mutated.
func mergeBoardRuns(cur, incoming []ActionsRunInfo) []ActionsRunInfo {
	out := make([]ActionsRunInfo, 0, len(cur)+len(incoming))
	out = append(out, cur...)
	for _, r := range incoming {
		k := workflowKey(r)
		idx := -1
		for i := range out {
			if workflowKey(out[i]) == k {
				idx = i
				break
			}
		}
		if idx >= 0 {
			if out[idx].CreatedAt >= r.CreatedAt {
				// Same workflow, no newer payload: superseded/stale entry.
				continue
			}
			out[idx] = r
			continue
		}
		out = append(out, r)
	}
	return out
}

// upsertRepoCache writes through the repo's current watcher cache row: the
// record is built under w.mu, the store is invoked outside the lock, and
// errors are logged and swallowed (fail-open — persist failures never fail
// or block the sweep). Every call stamps repoLocalAt[repo]: the local
// tags/policy/ETags correspond to this moment, which is the clock anchor the
// repo-row stale guard in applyBoardSnapshotLocked compares a shared store
// row's changed_at against.
func (w *TaskWatcher) upsertRepoCache(ctx context.Context, repo string) {
	w.mu.Lock()
	store := w.boardCache
	if store == nil {
		w.mu.Unlock()
		return
	}
	now := time.Now()
	w.repoLocalAt[repo] = now
	rec := state.RepoCacheRecord{Repo: repo, Forge: boardCacheForge, ETags: map[string]string{}}
	// The open-issues ETag is deliberately not persisted: the repos row stores
	// no payload column for the open-issue list, so a hydrated ETag without
	// its payload would 304 the first post-restart sweep and leave
	// openIssuesData empty (backlog cards vanish). Persisting no ETag means
	// every startup re-fetches the open-issue list in full.
	for _, kind := range []string{"tags", "policy"} {
		if v, ok := w.etags[kind+":"+repo]; ok {
			rec.ETags[kind] = v
		}
	}
	if exp, ok := w.notFoundCache[repo]; ok {
		rec.NotFoundUntil = exp
	}
	if w.rateLimitedUntil.After(now) {
		rec.RateLimitedUntil = w.rateLimitedUntil
	}
	if len(w.tagsData[repo]) > 0 {
		if b, err := json.Marshal(w.tagsData[repo]); err == nil {
			rec.Tags = b
		}
		rec.LastPolledAt = now
		if w.interval > 0 {
			rec.NextPollAt = now.Add(w.interval)
		}
	}
	if p := w.policyData[repo]; p != nil {
		if b, err := json.Marshal(p); err == nil {
			rec.AutomergePolicy = b
		}
	}
	w.mu.Unlock()
	if err := store.UpsertRepo(ctx, rec); err != nil {
		log.Printf("board poll: persist repo cache %s: %v", repo, err)
	}
}

// upsertIssueCache writes through the issue's current watcher cache row
// (fail-open, like upsertRepoCache).
func (w *TaskWatcher) upsertIssueCache(ctx context.Context, repo string, issue int) {
	w.mu.Lock()
	store := w.boardCache
	if store == nil {
		w.mu.Unlock()
		return
	}
	rec := state.IssueCacheRecord{Repo: repo, Forge: boardCacheForge, Number: issue, FetchedAt: time.Now()}
	if info := w.issueData[fmt.Sprintf("%s#%d", repo, issue)]; info != nil {
		if b, err := json.Marshal(info); err == nil {
			rec.Data = b
		}
		rec.State = info.State
		rec.Title = info.Title
		rec.UpdatedAt = parseCacheTime(info.UpdatedAt)
		rec.ClosedAt = parseCacheTime(info.ClosedAt)
	}
	if v, ok := w.etags["issue:"+repo+"#"+strconv.Itoa(issue)]; ok {
		rec.ETag = v
	}
	w.mu.Unlock()
	if err := store.UpsertIssue(ctx, rec); err != nil {
		log.Printf("board poll: persist issue cache %s#%d: %v", repo, issue, err)
	}
}

// upsertPRCache writes through the PR's current watcher cache row: the whole
// bundle envelope, the per-kind ETags, and the release projections
// (fail-open). Callers that must know whether the write landed (the
// invalidation flush) use upsertPRCacheErr instead.
func (w *TaskWatcher) upsertPRCache(ctx context.Context, repo string, pr int) {
	if err := w.upsertPRCacheErr(ctx, repo, pr); err != nil {
		log.Printf("board poll: persist PR cache %s#%d: %v", repo, pr, err)
	}
}

// upsertPRCacheErr is upsertPRCache reporting the store error instead of
// only logging it: a nil return means the cleared/current projections are
// durable (or there is no store at all).
func (w *TaskWatcher) upsertPRCacheErr(ctx context.Context, repo string, pr int) error {
	w.mu.Lock()
	store := w.boardCache
	if store == nil {
		w.mu.Unlock()
		return nil
	}
	key := fmt.Sprintf("%s#%d", repo, pr)
	rec := state.PRCacheRecord{Repo: repo, Forge: boardCacheForge, Number: pr, FetchedAt: time.Now(), ETags: map[string]string{}}
	var env prCacheEnvelope
	if info := w.prData[key]; info != nil {
		env.Pull = info
		rec.State = info.State
		rec.Merged = info.Merged
		rec.HeadSHA = info.HeadSHA
		rec.MergeCommitSHA = info.MergeCommitSHA
	}
	// Persist the notification watermark (issue #518) alongside the
	// in-memory mirror: the envelope is rebuilt from the in-memory maps on
	// every write-through, so without this the watermarks would be dropped
	// on each flush. The stored row's watermark is merged back max-wise
	// atomically below (store-side UpdatePR) before the row is written.
	env.Notified = w.prNotified[key]
	env.Files = w.filesData[key]
	env.Reviews = w.reviewsData[key]
	if env.Pull != nil && env.Pull.HeadSHA != "" {
		if v, ok := w.etags["checks:"+repo+"#"+env.Pull.HeadSHA]; ok {
			rec.ETags["checks"] = v
		}
		env.Checks = w.checksData[repo+"#"+env.Pull.HeadSHA]
	}
	if env.Pull != nil && env.Pull.Merged && env.Pull.MergeCommitSHA != "" {
		rk := repo + "#" + env.Pull.MergeCommitSHA
		if v, ok := w.etags["runs:"+rk]; ok {
			rec.ETags["runs"] = v
		}
		env.Runs = w.runsData[rk]
		// Persist the definitiveness signal (including for a definitively
		// empty set, whose JSON serialization omitempty drops) so warm
		// hydration can restore runsFetched on a fresh replica.
		env.RunsKnown = w.runsFetched[rk]
	}
	for _, kind := range []string{"pr", "files", "pr-reviews"} {
		if v, ok := w.etags[kind+":"+key]; ok {
			rec.ETags[kind] = v
		}
	}
	if rel := w.releaseData[key]; rel != nil {
		rec.ReleaseTag = rel.Tag
	}
	rec.ReleaseResolved = w.releaseDone[key]
	if b, err := json.Marshal(env); err == nil {
		rec.Data = b
	}
	w.mu.Unlock()
	// Watermark merge (issue #518): the read/apply side merges watermarks
	// max-wise (applyBoardSnapshotLocked), so the write side must too. A
	// replica whose peer catch-up (peer-sync is drop-on-slow) has not
	// applied a peer's newer row yet would otherwise persist its older (or
	// zero) mark verbatim and silently regress the shared row; the next
	// restart would hydrate the regressed mark and could re-notify.
	// UpdatePR performs the merge atomically at the store: mutate runs
	// between a locked read of the stored row and the write, under one row
	// lock (Postgres transaction; memory-store mutex), so no other replica
	// (or writer on this replica) can slip a newer mark in between and have
	// it overwritten — the application-level LoadPR + UpsertPR
	// read-modify-write this replaces left exactly that cross-replica race.
	// Fail-open as before: a store error persists nothing (the watermark is
	// repaired by the next catch-up), and an undecodable stored envelope is
	// written verbatim rather than stalling the sweep.
	var storedMark prNotifyMark
	if err := store.UpdatePR(ctx, repo, pr, func(existing *state.PRCacheRecord) state.PRCacheRecord {
		// Re-read the *current* in-memory mark: env.Notified is the snapshot
		// from above, and a concurrent webhook/poll on this replica may have
		// advanced w.prNotified[key] since (e.g. fetchPRReviews flipping
		// Opened or a new LastReviewID). Taking w.mu inside the store's
		// critical section is safe: no code path holds w.mu across a store
		// call, so store-lock → watcher-lock is the only ordering in play.
		w.mu.Lock()
		current := w.prNotified[key]
		w.mu.Unlock()
		merged := current
		if existing != nil && len(existing.Data) > 0 {
			var seen prCacheEnvelope
			if json.Unmarshal(existing.Data, &seen) == nil {
				if seen.Notified != (prNotifyMark{}) {
					storedMark = seen.Notified
				}
				merged = mergeNotifyMark(seen.Notified, current)
			}
		}
		if merged == env.Notified {
			return rec
		}
		mergedEnv := env
		mergedEnv.Notified = merged
		b, err := json.Marshal(mergedEnv)
		if err != nil {
			return rec
		}
		out := rec
		out.Data = b
		return out
	}); err != nil {
		return err
	}
	// Follow the in-memory mirror to the stored watermark: the peer's newer
	// mark (learned just now) must not be re-notified by this replica, and
	// the next write-through must not persist a regressed envelope.
	if storedMark != (prNotifyMark{}) {
		w.mu.Lock()
		w.prNotified[key] = mergeNotifyMark(w.prNotified[key], storedMark)
		w.mu.Unlock()
	}
	return nil
}

// claimDueRepos registers the discovered repos with the shared board cache
// store and atomically claims the due ones for this sweep. With a single
// watcher every discovered repo is due on the first tick (sweep coverage is
// identical to pre-claim behavior); with N replicas each repo is claimed by
// exactly one replica per poll interval, so the total GitHub API load stays
// roughly constant as replicas scale. A register or claim error fails open:
// every discovered repo is claimed, so a broken store degrades to duplicated
// sweeps rather than a stalled board.
func (w *TaskWatcher) claimDueRepos(ctx context.Context, repoSet map[string]bool) map[string]bool {
	claimed := make(map[string]bool, len(repoSet))
	store := w.boardCache
	if store == nil {
		for r := range repoSet {
			claimed[r] = true
		}
		return claimed
	}
	repos := make([]string, 0, len(repoSet))
	for r := range repoSet {
		repos = append(repos, r)
	}
	sort.Strings(repos)
	claimFailed := false
	if err := store.RegisterRepos(ctx, repos); err != nil {
		log.Printf("board poll: register repos: %v", err)
		// Fail open on a registration failure too: if the schedule rows were
		// never inserted, the claim loop below may find nothing due and every
		// repo would be skipped — a silently stalled sweep. Duplicated sweeps
		// are the safe degradation.
		claimFailed = true
	}
	// The claim deadline must be taken AFTER registration: a freshly
	// registered row's next-poll deadline defaults to the registration
	// time, and an earlier claim "now" would find nothing due.
	now := time.Now()
	for {
		repo, ok, err := store.ClaimDueRepo(ctx, now, w.interval)
		if err != nil {
			log.Printf("board poll: claim due repo: %v", err)
			claimFailed = true
			break
		}
		if !ok {
			break
		}
		if claimed[repo] {
			// pollInterval <= 0 leaves the row due again immediately; claim
			// each repo at most once per sweep so the loop still terminates.
			break
		}
		claimed[repo] = true
	}
	if claimFailed {
		// Fail open on a register/claim error (partial or empty claim set):
		// sweep every discovered repo rather than stall the board.
		for r := range repoSet {
			claimed[r] = true
		}
	}
	return claimed
}

// pruneUnreferencedLocked evicts cache entries no longer referenced by any
// card in this sweep's board (cards includes synthesized zero-session
// backlog cards): per-item etags, files/reviews/checks/runs data, the
// companion run flags, and the prData/issueData/releaseData/releaseDone
// caches themselves. Cards don't carry SHAs, so head/merge SHAs are
// resolved through prData before it is pruned. Caller must hold w.mu.
//
// Terminal (merged) cards stop being polled but remain in cards, so their
// pr/checks/runs entries stay live and merged-card chips keep rendering.
// All evicted maps are pure re-fetchable cache data, so eviction is
// correctness-safe: the worst observable effect is a fresh fetch instead of
// a 304, and a re-referenced SHA/PR repopulates on the next poll of an
// eligible card. The notification watermarks (prNotified) are deliberately
// NOT pruned: they are not re-fetchable like the maps above, and eviction
// would let the next write-through persist a zero watermark over the store
// row on re-add. Per-repo etags (policy:, open_issues:, tags:) have no
// per-item referent and are left untouched.
func (w *TaskWatcher) pruneUnreferencedLocked(cards []*taskCard) {
	livePRs := make(map[string]bool, len(cards))
	liveIssues := make(map[string]bool)
	liveHeadSHAs := make(map[string]bool)
	liveMergeSHAs := make(map[string]bool)
	for _, c := range cards {
		if c == nil {
			continue
		}
		if c.prNumber > 0 {
			prKey := fmt.Sprintf("%s#%d", c.repo, c.prNumber)
			livePRs[prKey] = true
			if pr := w.prData[prKey]; pr != nil {
				if pr.HeadSHA != "" {
					liveHeadSHAs[fmt.Sprintf("%s#%s", c.repo, pr.HeadSHA)] = true
				}
				if pr.Merged && pr.MergeCommitSHA != "" {
					liveMergeSHAs[fmt.Sprintf("%s#%s", c.repo, pr.MergeCommitSHA)] = true
				}
			}
		}
		if c.issueNumber > 0 {
			liveIssues[fmt.Sprintf("%s#%d", c.repo, c.issueNumber)] = true
		}
	}
	for key := range w.filesData {
		if !livePRs[key] {
			delete(w.filesData, key)
		}
	}
	for key := range w.reviewsData {
		if !livePRs[key] {
			delete(w.reviewsData, key)
		}
	}
	// prNotified is deliberately NOT pruned: it is the only record that a
	// lifecycle event was announced (not re-fetchable like the maps above),
	// and eviction lets the next write-through persist a zero watermark
	// over the store row when the card re-appears (fetchPR sees prev == nil,
	// changed == true, and rebuilds the envelope from the evicted mark).
	// The marks are a few bytes per PR ever seen; nothing re-populates them
	// from GitHub.
	for key := range w.checksData {
		if !liveHeadSHAs[key] {
			delete(w.checksData, key)
		}
	}
	for key := range w.runsData {
		if !liveMergeSHAs[key] {
			delete(w.runsData, key)
		}
	}
	// Companion run flags go in the same sweep: a later re-referenced merge
	// SHA must not inherit a stale "definitively fetched" flag whose data no
	// longer exists (postPollTerminalCheck reads runsFetched alongside
	// runsData).
	for key := range w.runsFetched {
		if !liveMergeSHAs[key] {
			delete(w.runsFetched, key)
		}
	}
	for key := range w.emptyRunsStreak {
		if !liveMergeSHAs[key] {
			delete(w.emptyRunsStreak, key)
		}
	}
	// The per-PR/per-issue caches themselves: prData/issueData feed
	// applyCache/resolveReleases for on-board cards only, and the release
	// maps are keyed by the same repo#PR keys, so entries whose card
	// vanished are stale weight. prData is pruned here only after
	// liveHeadSHAs/liveMergeSHAs were derived from it in the loop above.
	for key := range w.prData {
		if !livePRs[key] {
			delete(w.prData, key)
		}
	}
	for key := range w.issueData {
		if !liveIssues[key] {
			delete(w.issueData, key)
		}
	}
	for key := range w.releaseData {
		if !livePRs[key] {
			delete(w.releaseData, key)
		}
	}
	for key := range w.releaseDone {
		if !livePRs[key] {
			delete(w.releaseDone, key)
		}
	}
	for key := range w.etags {
		i := strings.IndexByte(key, ':')
		if i < 0 {
			continue
		}
		prefix, ref := key[:i+1], key[i+1:]
		var live bool
		switch prefix {
		case "pr:", "files:", "pr-reviews:":
			live = livePRs[ref]
		case "checks:":
			live = liveHeadSHAs[ref]
		case "runs:":
			live = liveMergeSHAs[ref]
		case "issue:":
			live = liveIssues[ref]
		default:
			// Per-repo prefixes (policy:, open_issues:, tags:) are
			// not per-item caches; leave them untouched.
			continue
		}
		if !live {
			delete(w.etags, key)
		}
	}
}

// pruneNotFoundCacheLocked drops expired negative-cache entries. Caller must
// hold w.mu.
func (w *TaskWatcher) pruneNotFoundCacheLocked(now time.Time) {
	for repo, exp := range w.notFoundCache {
		if !now.Before(exp) {
			delete(w.notFoundCache, repo)
		}
	}
}

func jsonDeepEqual(a, b any) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	aj, err := json.Marshal(a)
	if err != nil {
		return false
	}
	bj, err := json.Marshal(b)
	if err != nil {
		return false
	}
	return string(aj) == string(bj)
}
