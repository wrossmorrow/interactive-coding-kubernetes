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
	Files   cachedPullFiles  `json:"files,omitempty"`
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

// cachedPullFiles is the persisted form of prCacheEnvelope.Files. New rows
// hold the compact []PullFileDetail records; rows written by older hub
// versions hold plain []string path lists. Decoding tolerates both shapes:
// a legacy []string payload decodes to filename-only records flagged
// NoCounts, so line comparisons fall back to the raw PR sums. The raw patch
// text is never part of either shape. A files section in some OTHER shape
// (mixed-version rollout drift, future schema) is tolerated too: the
// whole-envelope decode fails, but decodePREnvelope's per-section fallback
// keeps every other section of the record (issue #903).
type cachedPullFiles []PullFileDetail

// decodePREnvelope decodes a PRCacheRecord.Data envelope with a
// per-section fallback (issue #903). The fast path is a plain whole-envelope
// decode; when any section's persisted shape does not fit this binary's
// types — e.g. a mixed-version rollout where a newer or older peer wrote a
// files section this decoder cannot parse — it re-decodes section by
// section, so one unreadable section drops only itself instead of the
// record's whole hydration (Pull payload, reviews, checks/runs, and
// notification watermarks still recover). The second return reports whether
// the payload was an envelope at all: a completely undecodable record
// returns false. Note: replicas running a PRE-#900 binary decode with the
// plain whole-envelope path only (no fallback exists there); such readers
// fail open during the rollout window and self-heal once the rollout
// completes and the row is rewritten by a current-version replica. The
// self-heal is only as safe as the WRITE side: a replica that cannot parse
// a section must not erase it from the shared row on write-through (the
// row-locked mutate callback in upsertPRCacheErr preserves every stored
// section the local write is missing, for exactly that).
func decodePREnvelope(b []byte) (prCacheEnvelope, bool) {
	env, ok, _ := decodePREnvelopeDetailed(b)
	return env, ok
}

// decodePREnvelopeDetailed is decodePREnvelope plus the RAW persisted
// values of the sections whose per-section decode failed, keyed by section
// name (populated only on the per-section fallback path; nil on the fast
// path or for a fully undecodable payload). Callers that must not silently
// drop unreadable-but-present data (the per-section preservation on the
// write-through side) re-emit the raw value verbatim instead of persisting
// an envelope without the section.
func decodePREnvelopeDetailed(b []byte) (prCacheEnvelope, bool, map[string]json.RawMessage) {
	var env prCacheEnvelope
	if json.Unmarshal(b, &env) == nil {
		return env, true, nil
	}
	var sections map[string]json.RawMessage
	if json.Unmarshal(b, &sections) != nil {
		return prCacheEnvelope{}, false, nil
	}
	var out prCacheEnvelope
	failed := map[string]json.RawMessage{}
	decodeEnvelopeSection(sections, "pull", &out.Pull, failed)
	decodeEnvelopeSection(sections, "files", &out.Files, failed)
	decodeEnvelopeSection(sections, "reviews", &out.Reviews, failed)
	decodeEnvelopeSection(sections, "checks", &out.Checks, failed)
	decodeEnvelopeSection(sections, "runs", &out.Runs, failed)
	decodeEnvelopeSection(sections, "runs_known", &out.RunsKnown, failed)
	decodeEnvelopeSection(sections, "notified", &out.Notified, failed)
	return out, true, failed
}

// decodeEnvelopeSection decodes one section's raw value into dst, keeping
// the section all-or-nothing (#906 review): encoding/json does NOT roll
// back dst on failure, so decoding into dst directly would commit a
// partially-decoded value — a truncated *PullInfo holding every field
// decoded before the bad one, a slice keeping all elements with zero values
// at the failing positions (phantom zero-Id checks/reviews), a value struct
// keeping fields decoded so far. Instead the section is decoded into a
// throwaway of T and committed to *dst only on success: an unreadable
// section keeps its zero value and never costs its sibling sections. When
// failed is non-nil, a failing section's raw persisted value is recorded
// under key so callers can preserve it.
func decodeEnvelopeSection[T any](sections map[string]json.RawMessage, key string, dst *T, failed map[string]json.RawMessage) {
	raw, ok := sections[key]
	if !ok {
		return
	}
	var tmp T
	if err := json.Unmarshal(raw, &tmp); err == nil {
		*dst = tmp
		return
	}
	if failed != nil {
		failed[key] = raw
	}
}

func (c *cachedPullFiles) UnmarshalJSON(b []byte) error {
	var details []PullFileDetail
	if err := json.Unmarshal(b, &details); err == nil {
		*c = cachedPullFiles(details)
		return nil
	}
	var legacy []string
	if err := json.Unmarshal(b, &legacy); err != nil {
		return err
	}
	out := make(cachedPullFiles, 0, len(legacy))
	for _, p := range legacy {
		out = append(out, PullFileDetail{Filename: p, NoCounts: true})
	}
	*c = cachedPullFiles(out)
	return nil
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
// once, at the top of the first PollOnce (issue #521: the single writer's
// in-memory cache is authoritative and the store is its write-through
// output, so hydration restores this writer's OWN prior rows after a
// restart — there is no cross-replica re-read). Fail-open: a
// LoadBoardCache error is logged and the sweep proceeds with today's
// empty-cache behavior. Hydration never marks the sweep changed — the same
// sweep's fetches drive change detection. Hydration imports payload records
// only: stored ETags belong to other processes' auth tokens and are never
// imported (see applyBoardSnapshotLocked's token-scoped ETag note), so the
// first sweep after hydration cold-fetches rather than burning 200s on dead
// ETags. Returns whether any applied payload record differed from the
// in-memory state. After applying the snapshot, every restored Merged PR is
// re-enqueued into pendingTaskMerges (requeueHydratedTaskMerges): the retry
// set is process-local, while both halves of the merge evidence it compensates
// for are persisted.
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
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		log.Printf("board poll: load board cache failed (cold start): %v", err)
		return false
	}
	w.mu.Lock()
	changed := w.applyBoardSnapshotLocked(snap)
	w.mu.Unlock()
	w.requeueHydratedTaskMerges()
	w.flushReleaseInvalidation(ctx)
	return changed
}

// requeueHydratedTaskMerges enqueues the pending task-merge retry key for
// every hydrated cached PR recorded Merged (#769 review follow-up). The
// pendingTaskMerges retry set is process-local, but both halves of the
// evidence that suppress merge re-detection are persisted to the shared
// board cache and restored by hydrateBoardCache: the Merged PR record and
// the merged notification watermark. A hub restart between a transient
// markTaskDoneForPR failure and the next PollOnce therefore empties the set
// while every re-detection path stays silent (the webhook path sees the
// restored watermark already fired, the poll path sees prev != nil with no
// flip), and a PR-keyed row — which has no issue-close compensation path —
// would strand in solving/in_review forever. Re-enqueueing the hydrated
// Merged pairs at hydrate time also covers anything else that persisted
// Merged without a settled done transition; the retry's CAS / "already
// terminal -> settle" arms make the redundant re-fire harmless, and keys
// with no task owner settle and prune on the first sweep (resolveTaskForPR
// resolves the bot/issue-<N> stitch from the cached PR without a session
// scan). No-op when no task store is wired (retryPendingTaskMerges would
// not drain the set anyway).
func (w *TaskWatcher) requeueHydratedTaskMerges() {
	if w == nil || w.hub == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for key, info := range w.prData {
		if info != nil && info.Merged {
			if w.pendingTaskMerges == nil {
				w.pendingTaskMerges = map[string]bool{}
			}
			w.pendingTaskMerges[key] = true
		}
	}
}

// applyBoardSnapshotLocked applies a loaded snapshot to the in-memory board
// cache. The caller must hold w.mu. Returns whether any applied payload
// record (tags, policy, issue info, PR pull/files/reviews/checks/runs,
// release chip) differed from the current in-memory state; ETag-only
// changes do not count. Callers: the one-shot warm hydration (issue #521:
// the single writer restores its own write-through rows after a restart;
// its result deliberately does not mark the sweep changed) and the
// store-backed web reader's throwaway view decode (board_store_reader.go).
//
// The stale-record guards and merge semantics below stay because the
// store is shared OUTPUT: a webhook write-through can land newer than a
// poll row (or a pre-restart row), and the guards/merges keep an older
// record from regressing the newer in-memory state during hydration or
// decode.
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
// fetchTags/fetchPolicy repair runs right after the reload), so the guard
// primarily protects the out-of-sweep apply paths. Rows with a zero
// changed_at (never upserted through the store) and repos this replica never
// fetched/wrote locally always apply. The changed_at stamp is the store's DB
// clock while repoLocalAt is the app clock; the comparison assumes bounded
// clock skew between them.
//
// Applied-row high-water mark (#441 review follow-up): repoLocalAt only
// covers this replica's OWN write-throughs, so it does not order two store
// rows against each other. Snapshot loads happen outside w.mu, so an apply
// source can hand the loop v1 of a repo row after a newer v2 has applied (a
// commit landing between the two loads); if v1's apply lands after v2's,
// tags/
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
// a lagging writer whose stale resolved=true webhook write-through is not
// newer by the payload updated_at guard (the webhook never changed the PR
// payload) would resurrect the exact state the invalidation just cleared in
// memory, and the flush would re-persist it cluster-wide with a fresh
// changed_at — so the PRs loop skips the release projections of every key
// in releaseInvalidatedKeys. Apply sources can overlap (a snapshot loaded
// before the flush lands), and such an apply would otherwise resurrect the
// stale row between the apply unlock and flushReleaseInvalidation; the keep
// set therefore survives across applies
// and is only pruned at the END of flushReleaseInvalidation (once the
// cleared state is persisted), so a post-invalidation resolution can
// re-apply on the next sweep after the flush drains.
func (w *TaskWatcher) applyBoardSnapshotLocked(snap *state.BoardCacheSnapshot) bool {
	changed := false
	now := time.Now()
	for _, rec := range snap.Repos {
		if !forgeIsGitHub(rec.Forge) {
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
					// A foreign tag-set change invalidates the local
					// compare(newTag) fast-path state (#720): the ranges were
					// fetched against the old tag set and the replica does not
					// re-run fetchTags, so the per-PR crawl re-resolves until
					// the next local sweep rebuilds it.
					delete(w.releaseFast, rec.Repo)
					// Bump the fast-path generation too (#720 review): an
					// in-flight resolveFastPathTags build captured against the
					// old generation must not publish over this state.
					w.bumpReleaseFastGenLocked(rec.Repo)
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
					if affected := w.invalidateReleaseCacheForRepoLocked(rec.Repo); len(affected) > 0 {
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
		if rec.RateLimitedUntil.After(now) {
			if w.rateLimitedUntil.Before(rec.RateLimitedUntil) {
				w.rateLimitedUntil = rec.RateLimitedUntil
			}
			// Per-repo attribution for the store-backed read path (issue
			// #722): keep the max active deadline per repo so GET /api/board
			// can narrow rate_limited_until by repo= / visible repos.
			if w.repoRateLimits == nil {
				w.repoRateLimits = map[string]time.Time{}
			}
			if cur, ok := w.repoRateLimits[rec.Repo]; !ok || rec.RateLimitedUntil.After(cur) {
				w.repoRateLimits[rec.Repo] = rec.RateLimitedUntil
			}
		}
		// Advance the applied-row high-water mark only for stamped rows: an
		// unstamped row (zero changed_at) has no ordering claim and must not
		// pin the mark backwards or forwards.
		if !rec.ChangedAt.IsZero() && rec.ChangedAt.After(w.repoAppliedAt[rec.Repo]) {
			w.repoAppliedAt[rec.Repo] = rec.ChangedAt
		}
	}
	for _, rec := range snap.Issues {
		if !forgeIsGitHub(rec.Forge) || len(rec.Data) == 0 {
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
		if !forgeIsGitHub(rec.Forge) {
			continue
		}
		key := fmt.Sprintf("%s#%d", rec.Repo, rec.Number)
		var env prCacheEnvelope
		var haveEnv bool
		if len(rec.Data) > 0 {
			env, haveEnv = decodePREnvelope(rec.Data)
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
		// fresh changed_at. The flush-scoped keep set also covers overlapping
		// applies: a second applyBoardSnapshotLocked whose snapshot loaded
		// before this invalidation's flush lands must skip the key until the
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
// re-applied by the next store reload — the updated_at stale guard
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

// runStageRank orders workflow run statuses for progression comparison:
// queued (0) < in_progress (1) < completed (2); any other status ranks as
// queued.
func runStageRank(status string) int {
	switch status {
	case "in_progress":
		return 1
	case "completed":
		return 2
	default:
		return 0
	}
}

// boardRunProgresses reports whether an incoming run r should replace a
// cached run c for the same workflow key. Beyond the plain CreatedAt stale
// guard it allows same-run status progression along
// queued < in_progress < completed, so a completed update (e.g. from the
// JobStore, whose CreatedAt clock differs from GitHub's created_at) supersedes
// a cached queued/in_progress entry instead of being dropped by an identical
// or skewed timestamp. A completed cached run is never regressed: an
// out-of-order queued/in_progress delivery (or a completed delivery lacking a
// conclusion the cached run has) is discarded. A same-run re-run delivery
// (same RunID, strictly higher Attempt — GitHub's "Re-run jobs" reuses the
// run record and increments run_attempt) supersedes the cached attempt,
// including a cached completed verdict, ahead of the CreatedAt/stage-rank
// logic below; a lower-attempt delivery of
// the same run record (same RunID, strictly lower Attempt — GitHub's
// at-least-once webhook redelivery of an older attempt mid-re-run) never
// progresses either. Same-run equal-attempt equal/earlier-stage
// deliveries never replace the cached entry. Once both runs are completed, a
// strictly newer payload (e.g. a re-run whose Postgres CreatedAt postdates
// the first attempt) may still supersede the cached verdict. Distinct runs
// supersede only on strictly newer CreatedAt.
func boardRunProgresses(c, r ActionsRunInfo) bool {
	if c.RunID != 0 && c.RunID == r.RunID {
		if r.Attempt > c.Attempt {
			// A re-run of the same run record: GitHub reuses the run id
			// (and html_url/created_at) and increments the attempt, so a
			// strictly-higher attempt supersedes the cached attempt even
			// while the cached verdict is completed — ahead of the
			// completed-never-regresses rule below, which would otherwise
			// pin the stale verdict for the whole duration of the re-run.
			return true
		}
		if r.Attempt < c.Attempt {
			// Late or redelivered older-attempt payload of the same run
			// record: never progresses the newer attempt's state, whatever
			// the stage rank or clock skew says.
			return false
		}
	}
	sameRun := c.CreatedAt == r.CreatedAt || (c.HTMLURL != "" && c.HTMLURL == r.HTMLURL)
	if !sameRun && c.CreatedAt >= r.CreatedAt {
		// Distinct run, no newer payload: superseded/stale entry.
		return false
	}
	if c.Status == "completed" && r.Status != "completed" {
		// Out-of-order delivery: never regress a completed run.
		return false
	}
	if c.Status == "completed" {
		// Both completed: the cached verdict wins for an equal/older
		// delivery (or one carrying no conclusion); a strictly newer
		// payload (e.g. a re-run) supersedes, and an empty cached
		// conclusion is filled from whatever arrives.
		if c.Conclusion == "" {
			return r.Conclusion != ""
		}
		return r.Conclusion != "" && r.CreatedAt > c.CreatedAt
	}
	if runStageRank(r.Status) > runStageRank(c.Status) {
		return true
	}
	// Equal or earlier stage: only a strictly newer distinct run replaces.
	// A same-run lower-stage delivery (e.g. a peer projecting the JobStore
	// queued row whose Postgres CreatedAt postdates GitHub's created_at)
	// must not regress this replica's cached entry.
	return !sameRun && r.CreatedAt > c.CreatedAt
}

// mergeBoardRuns merges a store record's runs into the current in-memory
// list, replacing per workflow key (workflowKey: path, falling back to name):
// an incoming run with the same workflow key replaces the cached one when it
// is not stale and progresses the run state (see boardRunProgresses) — so a
// peer's stale record cannot drop or regress this replica's newer run state
// (workflow_run webhooks do not bump pull.updated_at, so the envelope stale
// guard never fires for them), while same-run status progressions (e.g.
// cached queued/in_progress advanced to completed by a JobStore row with a
// skewed CreatedAt) are honored. New workflow keys are appended; the inputs
// are not mutated.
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
			if !boardRunProgresses(out[idx], r) {
				// Same workflow, stale or non-progressing payload: superseded.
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
	// Per-section preservation (#906 review, generalized for #908): a
	// write-through of this row must not erase ANY stored envelope section
	// the local write is missing when this replica holds no data of its own
	// for it — not just files. The decision lives entirely in the store-side
	// mutate callback below (the single source of truth under the row lock),
	// not in watcher state: the stored row is consulted at write time, so a
	// peer's repair — or unreadable-but-present raw the peer wrote — is
	// honored no matter which write path fires (merged-delivery webhook,
	// release-invalidation flush) or whether this replica ever applied a
	// snapshot for the key.
	w.mu.Unlock()
	// Watermark merge (issue #518): the read/apply side merges watermarks
	// max-wise (applyBoardSnapshotLocked), so the write side must too. A
	// writer that has not applied a peer's newer row yet would otherwise
	// persist its older (or zero) mark verbatim and silently regress the
	// shared row; the next restart would hydrate the regressed mark and
	// could re-notify.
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
		// carry: the stored row's sections this write-through is missing,
		// re-marshaled (parseable) or re-emitted verbatim (unreadable) —
		// single source of truth under the row lock (#906 review,
		// generalized in #908). Local parsed data always wins per section;
		// missingSections pins the per-section emptiness semantics.
		var carry map[string]json.RawMessage
		if existing != nil && len(existing.Data) > 0 {
			seen, ok, failed := decodePREnvelopeDetailed(existing.Data)
			if ok {
				if seen.Notified != (prNotifyMark{}) {
					storedMark = seen.Notified
				}
				merged = mergeNotifyMark(seen.Notified, current)
				carry = missingSections(env, merged, seen, failed)
				// Flat-projection carry (#909 review): when this replica holds
				// no local prData for the key, rec's flat columns
				// (State/Merged/HeadSHA/MergeCommitSHA) are zero and
				// boardUpdatePRRowSQL persists them unconditionally, so a
				// prData-less write-through (webhook before first poll, aged-
				// out terminal PR) would blank the columns the task backfill
				// reads (decodeBackfillPR: rec.Merged -> merged->done status
				// mapping) until some replica next polls the PR — which may
				// never happen for a terminal PR. Project the stored pull's
				// flat fields onto the written row under the same row lock.
				if env.Pull == nil && seen.Pull != nil {
					rec.State = seen.Pull.State
					rec.Merged = seen.Pull.Merged
					rec.HeadSHA = seen.Pull.HeadSHA
					rec.MergeCommitSHA = seen.Pull.MergeCommitSHA
					// Release-projection carry (#911): a zero-state (prData-less)
					// write-through for an unpolled-but-released key must NOT
					// blank the row's ReleaseTag/ReleaseResolved either —
					// applyBoardSnapshotLocked reads a resolved=false row as a
					// two-way clear (#445), so the blanked chip/resolution would
					// propagate cluster-wide until the next resolution poll
					// re-resolves the tag, worst for exactly the released/terminal
					// PRs least likely to be re-polled. The two resolved=false
					// cases are distinguishable here: a release-invalidation
					// write-through runs while its key is queued in the flush-
					// scoped skip set (releaseInvalidatedKeys — fetchTags queues
					// it before flushReleaseInvalidation drains it, and entries
					// are pruned only after the write lands), so carry the
					// stored release projections ONLY when the key is not
					// invalidation-pending: an invalidation flush still persists
					// the deliberate resolved=false chip clear, and an
					// unrelated zero-state write leaves the projections intact.
					// Re-read under w.mu: this callback runs under only the
					// store-row lock, and every other access to the skip set
					// is w.mu-guarded (same reasoning as the prNotified
					// re-read after this callback).
					w.mu.Lock()
					invalidationPending := w.releaseInvalidatedKeys[key]
					w.mu.Unlock()
					if !invalidationPending {
						rec.ReleaseTag = existing.ReleaseTag
						rec.ReleaseResolved = existing.ReleaseResolved
					}
				}
			}
		}
		// withRawSections is a no-op when carry is empty (nothing stored to
		// preserve, or the local write holds every stored section) or the
		// envelope bytes do not parse as an object.
		if merged == env.Notified {
			out := rec
			out.Data = withRawSections(rec.Data, carry)
			return out
		}
		mergedEnv := env
		mergedEnv.Notified = merged
		b, err := json.Marshal(mergedEnv)
		if err != nil {
			return rec
		}
		out := rec
		out.Data = withRawSections(b, carry)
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

// missingSections returns the stored envelope's sections a local write-
// through is missing, as raw JSON values ready to re-enter the written
// envelope: a stored section this binary can parse is re-marshaled, one it
// cannot is recorded verbatim from the decode's failed map (#906 review,
// generalized in #908 so a peer-written shape in ANY section — reviews,
// checks, runs, runs_known, notified, pull, not just files — survives a
// files-less write-through instead of being silently dropped).
//
// Emptiness semantics (pinned for #908): a section is preserved exactly
// when the local envelope's value for it is its zero value (nil slice or
// pointer, false bool, zero notified mark). In this watcher the per-key
// caches are additive — filesData/reviewsData/checksData/runsData are only
// populated by applying fetch or peer-snapshot results, runsFetched is
// monotonic true, and notified marks merge max-wise — so a zero local
// section means "this write never had that section", never "this write
// legitimately clears it". No clearing transition exists today; if one is
// ever added it must be represented distinguishably (e.g. an explicit
// tombstone in the envelope) rather than by a zero value. Local parsed
// data always wins per section: when the local envelope holds a value, the
// stored section is dropped even if it was unreadable-but-present (the
// unreadable bytes cannot be merged, and a fresh parsed write may be the
// only copy of the section in a terminal PR's row).
//
// pull preservation matters (#908 evaluation): webhook write-through paths
// can fire for a key this replica holds no prData for (an event for a PR it
// never polled or whose card vanished), and without carrying the stored
// pull that write would drop the only copy of the Pull payload alongside
// the sections above. On the same prData-less path the caller
// (upsertPRCacheErr's store mutate callback) also projects the stored
// pull's flat fields (State/Merged/HeadSHA/MergeCommitSHA) — and, unless
// the key is invalidation-pending in the flush-scoped skip set,
// ReleaseTag/ReleaseResolved — onto the written record, so the row's
// flat columns are not blanked until the next poll-driven write-through
// (see the comments there for the #911 invalidation-vs-zero-state
// distinction).
//
// SHA-scoped sections are gated: checks/runs/runs_known are keyed under
// the pull's head/merge SHA everywhere else, so they are carried only when
// the stored and local pulls provably agree on those SHAs (or no local pull
// exists, in which case attribution follows the carried stored pull). A
// push between the sweep's fetchPR write-through and fetchCheckRuns would
// otherwise re-attribute a stored row's old-head CI to the new head on
// every hydrating replica.
func missingSections(env prCacheEnvelope, merged prNotifyMark, seen prCacheEnvelope, failed map[string]json.RawMessage) map[string]json.RawMessage {
	var carry map[string]json.RawMessage
	stash := func(key string, localEmpty, storedPresent bool, storedValue any) {
		if !localEmpty {
			return // local parsed data always wins per section
		}
		var raw json.RawMessage
		if storedPresent {
			if b, err := json.Marshal(storedValue); err == nil {
				raw = b
			}
		}
		if raw == nil {
			if r, bad := failed[key]; bad && len(r) > 0 {
				raw = r
			}
		}
		if raw != nil {
			if carry == nil {
				carry = map[string]json.RawMessage{}
			}
			carry[key] = raw
		}
	}
	stash("pull", env.Pull == nil, seen.Pull != nil, seen.Pull)
	stash("files", len(env.Files) == 0, len(seen.Files) > 0, seen.Files)
	stash("reviews", len(env.Reviews) == 0, len(seen.Reviews) > 0, seen.Reviews)
	// checks/runs/runs_known are SHA-scoped everywhere else (checksData is
	// keyed repo#headSHA, runsData repo#mergeSHA), so carrying them blind
	// would misattribute a stored row's old-head sections to a freshly
	// fetched head after a push: the sweep writes through the new head's
	// pull before fetchCheckRuns repopulates the SHA-keyed maps, and every
	// hydrating replica would then key the carried old-head sections under
	// the NEW head. Carry them only when the SHAs are provably equal, or
	// when no local pull exists (attribution follows the carried pull);
	// drop them otherwise — including when seen.Pull is absent and env.Pull
	// is present, since the stored sections' SHA scope is unverifiable.
	// Pull/files/reviews/notified are PR-scoped and carry unconditionally.
	carrySHAs := env.Pull == nil || (seen.Pull != nil &&
		env.Pull.HeadSHA == seen.Pull.HeadSHA &&
		env.Pull.MergeCommitSHA == seen.Pull.MergeCommitSHA)
	if carrySHAs {
		stash("checks", len(env.Checks) == 0, len(seen.Checks) > 0, seen.Checks)
		stash("runs", len(env.Runs) == 0, len(seen.Runs) > 0, seen.Runs)
		stash("runs_known", !env.RunsKnown, seen.RunsKnown, seen.RunsKnown)
	}
	// notified: the write-through's effective watermark is the max-wise
	// merge above, so a parseable stored mark already lands in the written
	// envelope with no carry; the stash only closes the unreadable-mark
	// hole (raw bytes that cannot be merged), where dropping them would
	// risk re-notifying lifecycle events for a terminal, never-re-polled PR.
	stash("notified", merged == (prNotifyMark{}), seen.Notified != (prNotifyMark{}), seen.Notified)
	return carry
}

// withRawSections re-emits carried sections into a marshaled envelope's
// JSON, so a write-through never drops the only copy of a stored section's
// payload (store-side per-section preservation, #906 review / #908).
// A no-op when carry is empty, the envelope bytes are empty, or the
// envelope does not parse as a JSON object (then the envelope is persisted
// as-is).
func withRawSections(envData []byte, carry map[string]json.RawMessage) []byte {
	if len(carry) == 0 || len(envData) == 0 {
		return envData
	}
	var sections map[string]json.RawMessage
	if json.Unmarshal(envData, &sections) != nil {
		return envData
	}
	for k, v := range carry {
		sections[k] = v
	}
	if b, err := json.Marshal(sections); err == nil {
		return b
	}
	return envData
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
	// time, and an earlier claim "now" would find nothing due. It comes from
	// the watcher's (injectable) clock so tests can make the
	// registration-freshness comparison deterministic.
	now := w.clockedNow()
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
