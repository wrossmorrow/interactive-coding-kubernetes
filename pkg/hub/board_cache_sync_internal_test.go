package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// reloadFromStore re-reads the shared board cache store and applies the
// snapshot to w through the production decode path (applyBoardSnapshotLocked
// + flushReleaseInvalidation). It replaces the deleted cross-replica
// refreshUnclaimedRepos re-read (issue #521): the propagation tests below
// drive the snapshot-apply machinery that survives as the warm-hydration and
// web-reader decode paths, so they exercise the same guards/merges it did.
func reloadFromStore(t *testing.T, w *TaskWatcher) bool {
	t.Helper()
	ctx := context.Background()
	w.mu.Lock()
	store := w.boardCache
	w.mu.Unlock()
	if store == nil {
		return false
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("reload store: %v", err)
	}
	w.mu.Lock()
	changed := w.applyBoardSnapshotLocked(snap)
	w.mu.Unlock()
	w.flushReleaseInvalidation(ctx)
	return changed
}

// mustMarshalJSON is a test helper: marshals v or fails the test.
func mustMarshalJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

// TestApplyBoardSnapshotRepoRowStaleGuard pins the repo-row freshness
// guard (#441 review): the repos row is last-write-wins across replicas and
// carries no payload-level version, so applyBoardSnapshotLocked age-checks
// its store-assigned changed_at stamp against the replica's last local
// repo-row write (repoLocalAt). A row stamped at or before that write is
// older than the local state and must never overwrite the local tags or
// automerge policy — even outside a sweep, where no other writer does the
// no fetchTags/fetchPolicy repair path. ETags are never imported from the
// store at all (#454): they are token-scoped per process.
func TestApplyBoardSnapshotRepoRowStaleGuard(t *testing.T) {
	t.Parallel()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(state.NewMemoryBoardCacheStore()))
	ctx := context.Background()

	// Local state for o/r as if this replica fetched and wrote through it:
	// upsertRepoCache stamps repoLocalAt at "now".
	localPolicy := &AutomergePolicy{BlockedPaths: []string{"keep"}}
	w.mu.Lock()
	w.tagsData["o/r"] = []BoardRelease{{Tag: "v9.9.9"}}
	w.policyData["o/r"] = localPolicy
	w.etags["tags:o/r"] = `W/"local-tags"`
	w.etags["policy:o/r"] = `W/"local-policy"`
	w.mu.Unlock()
	w.upsertRepoCache(ctx, "o/r")

	w.mu.Lock()
	local := w.repoLocalAt["o/r"]
	w.mu.Unlock()
	if local.IsZero() {
		t.Fatal("upsertRepoCache did not stamp repoLocalAt")
	}

	// A peer's row stamped BEFORE the local write (an out-of-order upsert or
	// a lagging fetch) must be skipped wholesale.
	staleTags := mustMarshalJSON(t, []BoardRelease{{Tag: "v1.0.0"}})
	stalePolicy := mustMarshalJSON(t, &AutomergePolicy{})
	stale := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:            "o/r",
		Forge:           boardCacheForge,
		ETags:           map[string]string{"tags": `W/"stale-tags"`, "policy": `W/"stale-policy"`},
		Tags:            staleTags,
		AutomergePolicy: stalePolicy,
		ChangedAt:       local.Add(-time.Hour),
	}}}
	if w.applyBoardSnapshotLocked(stale) {
		t.Error("stale repo row reported a change; it must be skipped")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v9.9.9" {
		t.Errorf("stale row overwrote local tags: %+v, want v9.9.9", got)
	}
	if p := w.policyData["o/r"]; p == nil || len(p.BlockedPaths) != 1 || p.BlockedPaths[0] != "keep" {
		t.Errorf("stale row overwrote local policy: %+v", p)
	}
	if w.etags["tags:o/r"] != `W/"local-tags"` || w.etags["policy:o/r"] != `W/"local-policy"` {
		t.Errorf("stale row overwrote local ETags: tags=%q policy=%q", w.etags["tags:o/r"], w.etags["policy:o/r"])
	}
	w.mu.Unlock()

	// The guard is scoped to the repo row only: issue records for the same
	// repo still flow through with their own stale-record guards.
	issueSnap := &state.BoardCacheSnapshot{Issues: []state.IssueCacheRecord{{
		Repo: "o/r", Forge: boardCacheForge, Number: 1,
		Data: mustMarshalJSON(t, &IssueInfo{Number: 1, State: "open"}),
	}}}
	if !w.applyBoardSnapshotLocked(issueSnap) {
		t.Error("issue record must apply despite the stale repo row guard")
	}
	w.mu.Lock()
	if w.issueData["o/r#1"] == nil {
		t.Error("issue record not applied")
	}
	w.mu.Unlock()

	// A row stamped AFTER the local write applies normally.
	fresh := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:            "o/r",
		Forge:           boardCacheForge,
		ETags:           map[string]string{"tags": `W/"fresh-tags"`},
		Tags:            staleTags,
		AutomergePolicy: stalePolicy,
		ChangedAt:       local.Add(time.Minute),
	}}}
	if !w.applyBoardSnapshotLocked(fresh) {
		t.Error("fresh repo row must apply and report the payload change")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v1.0.0" {
		t.Errorf("fresh row not applied: %+v", got)
	}
	// ETags are token-scoped per process (#454): even a fresh, applicable
	// row's ETags are never imported — the local ETags survive untouched.
	if w.etags["tags:o/r"] != `W/"local-tags"` {
		t.Errorf("fresh row imported a peer ETag: tags=%q, want the local `W/\"local-tags\"`", w.etags["tags:o/r"])
	}
	w.mu.Unlock()

	// A row with an unknown (zero) changed_at always applies: never
	// upserted through the store, there is no stamp to age-check.
	zero := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:  "o/r",
		Forge: boardCacheForge,
		Tags:  mustMarshalJSON(t, []BoardRelease{{Tag: "v0.0.1"}}),
	}}}
	if !w.applyBoardSnapshotLocked(zero) {
		t.Error("zero-changed_at repo row must apply (no stamp to age-check)")
	}

	// A repo this replica never fetched/wrote locally (repoLocalAt zero):
	// even an old-stamped row applies — the store row is the only source.
	unfetched := &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:      "o/other",
		Forge:     boardCacheForge,
		Tags:      mustMarshalJSON(t, []BoardRelease{{Tag: "v2.0.0"}}),
		ChangedAt: local.Add(-24 * time.Hour),
	}}}
	if !w.applyBoardSnapshotLocked(unfetched) {
		t.Error("repo row for a never-locally-fetched repo must apply")
	}
	w.mu.Lock()
	if got := w.tagsData["o/other"]; len(got) != 1 || got[0].Tag != "v2.0.0" {
		t.Errorf("never-fetched repo row not applied: %+v", got)
	}
	w.mu.Unlock()
}

// TestApplyBoardSnapshotRepoAppliedHighWaterMark pins the applied-row
// high-water-mark guard (#441 review follow-up): repoLocalAt only covers
// this replica's own write-throughs, so concurrent refreshers (PollOnce and
// store reloads) loading v1/v2 of the same repo row outside w.mu
// could apply them out of order and regress tags/policy. Each applied
// stamped store row must advance repoAppliedAt, and a row not strictly
// newer than that mark must be skipped.
func TestApplyBoardSnapshotRepoAppliedHighWaterMark(t *testing.T) {
	t.Parallel()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(state.NewMemoryBoardCacheStore()))
	base := time.Now()

	repoSnap := func(tag, etag string, changedAt time.Time) *state.BoardCacheSnapshot {
		return &state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
			Repo:      "o/r",
			Forge:     boardCacheForge,
			ETags:     map[string]string{"tags": etag},
			Tags:      mustMarshalJSON(t, []BoardRelease{{Tag: tag}}),
			ChangedAt: changedAt,
		}}}
	}

	// v2 applies first (the newer store commit wins the apply race).
	v2At := base
	v1At := base.Add(-time.Minute)
	if !w.applyBoardSnapshotLocked(repoSnap("v2.0.0", `W/"v2"`, v2At)) {
		t.Fatal("v2 repo row must apply")
	}
	w.mu.Lock()
	if got := w.repoAppliedAt["o/r"]; !got.Equal(v2At) {
		t.Fatalf("repoAppliedAt = %v, want %v", got, v2At)
	}
	// ETags are never imported from the shared store (#454): the v2 row's
	// ETag must not land in w.etags.
	if w.etags["tags:o/r"] != "" {
		t.Errorf("applied row imported a peer ETag: %q, want none", w.etags["tags:o/r"])
	}
	w.mu.Unlock()

	// The out-of-order v1 apply (an older row loaded before v2 committed,
	// applied after) must be skipped: no tag/policy regression and no
	// reported change.
	if w.applyBoardSnapshotLocked(repoSnap("v1.0.0", `W/"v1"`, v1At)) {
		t.Error("out-of-order v1 repo row reported a change; it must be skipped")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v2.0.0" {
		t.Errorf("out-of-order v1 row regressed tags: %+v, want v2.0.0", got)
	}
	if w.etags["tags:o/r"] != "" {
		t.Errorf("out-of-order v1 row imported a peer ETag: %q, want none", w.etags["tags:o/r"])
	}
	w.mu.Unlock()

	// A re-read of the SAME row (the overlap-window idempotent re-load) is
	// skipped too: it is not strictly newer than the mark.
	if w.applyBoardSnapshotLocked(repoSnap("v2.0.0", `W/"v2"`, v2At)) {
		t.Error("duplicate re-read of the same repo row must be skipped")
	}

	// A strictly newer row still applies and advances the mark.
	if !w.applyBoardSnapshotLocked(repoSnap("v3.0.0", `W/"v3"`, v2At.Add(time.Minute))) {
		t.Fatal("newer repo row must apply")
	}
	w.mu.Lock()
	if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v3.0.0" {
		t.Errorf("newer row not applied: %+v", got)
	}
	if got := w.repoAppliedAt["o/r"]; got != v2At.Add(time.Minute) {
		t.Errorf("repoAppliedAt = %v, want %v", got, v2At.Add(time.Minute))
	}
	w.mu.Unlock()

	// An unstamped (zero changed_at) row always applies and never moves the
	// mark: without a store stamp there is no ordering claim.
	if !w.applyBoardSnapshotLocked(repoSnap("v0.0.1", "", time.Time{})) {
		t.Fatal("zero-changed_at repo row must apply (no stamp to age-check)")
	}
	w.mu.Lock()
	if got := w.repoAppliedAt["o/r"]; got != v2At.Add(time.Minute) {
		t.Errorf("unstamped row moved repoAppliedAt: %v, want %v", got, v2At.Add(time.Minute))
	}
	w.mu.Unlock()

	// The mark is per-repo: a newer row for another repo does not block a
	// first-applied (older but still newest) row for this one.
	if !w.applyBoardSnapshotLocked(&state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo:      "o/s",
		Forge:     boardCacheForge,
		Tags:      mustMarshalJSON(t, []BoardRelease{{Tag: "v1.5.0"}}),
		ChangedAt: v1At,
	}}}) {
		t.Fatal("first row for a fresh repo must apply")
	}
}

// ---------- Process-local ETags (#454) ----------

// peerETagSnapshot is the #454 test snapshot: one repo row, one issue row,
// and one merged PR row, each carrying the ETags a PEER process minted under
// its own auth token, plus full payloads for every applied cache column.
func peerETagSnapshot(t *testing.T) *state.BoardCacheSnapshot {
	t.Helper()
	return &state.BoardCacheSnapshot{
		Repos: []state.RepoCacheRecord{{
			Repo:            "o/r",
			Forge:           boardCacheForge,
			ETags:           map[string]string{"tags": `W/"peer-tags"`, "policy": `W/"peer-policy"`, "open_issues": `W/"peer-issues"`},
			Tags:            mustMarshalJSON(t, []BoardRelease{{Tag: "v1.0.0"}}),
			AutomergePolicy: mustMarshalJSON(t, &AutomergePolicy{BlockedPaths: []string{"docs/"}}),
		}},
		Issues: []state.IssueCacheRecord{{
			Repo: "o/r", Forge: boardCacheForge, Number: 7,
			ETag: `W/"peer-issue"`,
			Data: mustMarshalJSON(t, &IssueInfo{Number: 7, State: "open"}),
		}},
		PRs: []state.PRCacheRecord{{
			Repo: "o/r", Forge: boardCacheForge, Number: 42,
			HeadSHA:        "headsha",
			MergeCommitSHA: "mergesha",
			ETags: map[string]string{
				"pr": `W/"peer-pr"`, "files": `W/"peer-files"`, "pr-reviews": `W/"peer-reviews"`,
				"checks": `W/"peer-checks"`, "runs": `W/"peer-runs"`,
			},
			Data: mustMarshalJSON(t, prCacheEnvelope{
				Pull:      &PullInfo{Number: 42, State: "closed", Merged: true, HeadSHA: "headsha", MergeCommitSHA: "mergesha", UpdatedAt: "2026-01-01T00:00:00Z"},
				Files:     cachedPullFiles{{Filename: "a.go"}},
				Reviews:   []PullReview{{ID: 1, State: "APPROVED", SubmittedAt: "2026-01-01T00:00:00Z"}},
				Checks:    []CheckRunInfo{{Id: 5, Name: "ci"}},
				Runs:      []ActionsRunInfo{{Name: "build", CreatedAt: "2026-01-01T00:00:00Z"}},
				RunsKnown: true,
			}),
		}},
	}
}

// TestApplyBoardSnapshotNeverImportsPeerETags is the #454 regression:
// GitHub's REST API folds the auth token into its weak ETags, so ETags in
// the shared store belong to whichever process wrote them. applyBoardSnapshotLocked
// must apply every payload column of a snapshot (tags, policy, issue info,
// PR pull/files/reviews/checks/runs) while leaving w.etags strictly
// process-local: importing a peer's (or a pre-restart process's) ETags
// destroyed each replica's warm 304 set and burned the rate limit on
// cross-token 304→200 bounces.
func TestApplyBoardSnapshotNeverImportsPeerETags(t *testing.T) {
	t.Parallel()
	t.Run("direct apply", func(t *testing.T) {
		w := NewTaskWatcher(nil, nil, 0, WithBoardCache(state.NewMemoryBoardCacheStore()))
		if !w.applyBoardSnapshotLocked(peerETagSnapshot(t)) {
			t.Fatal("snapshot with new payloads must report a change")
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		// Payloads apply in full.
		if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v1.0.0" {
			t.Errorf("tags not applied: %+v", got)
		}
		if !w.tagsFetched["o/r"] {
			t.Error("tagsFetched not set")
		}
		if p := w.policyData["o/r"]; p == nil || len(p.BlockedPaths) != 1 || p.BlockedPaths[0] != "docs/" {
			t.Errorf("policy not applied: %+v", p)
		}
		if w.issueData["o/r#7"] == nil {
			t.Error("issue payload not applied")
		}
		if w.prData["o/r#42"] == nil || !w.prData["o/r#42"].Merged {
			t.Error("PR payload not applied")
		}
		if got := w.filesData["o/r#42"]; len(got) != 1 || got[0].Filename != "a.go" {
			t.Errorf("files not applied: %+v", got)
		}
		if got := w.reviewsData["o/r#42"]; len(got) != 1 || got[0].ID != 1 {
			t.Errorf("reviews not applied: %+v", got)
		}
		if got := w.checksData["o/r#headsha"]; len(got) != 1 || got[0].Id != 5 {
			t.Errorf("checks not applied: %+v", got)
		}
		if got := w.runsData["o/r#mergesha"]; len(got) != 1 || got[0].Name != "build" {
			t.Errorf("runs not applied: %+v", got)
		}
		if !w.runsFetched["o/r#mergesha"] {
			t.Error("runsFetched not set")
		}
		// No ETag of any kind is imported — the w.etags map stays empty.
		if len(w.etags) != 0 {
			t.Errorf("peer ETags imported into w.etags: %v", w.etags)
		}
	})
	t.Run("warm hydration", func(t *testing.T) {
		// Warm hydration (restart into a store populated by a previous
		// process): the stored ETags belong to the dead process's token and
		// must never be restored.
		store := state.NewMemoryBoardCacheStore()
		ctx := context.Background()
		snap := peerETagSnapshot(t)
		for _, rec := range snap.Repos {
			if err := store.UpsertRepo(ctx, rec); err != nil {
				t.Fatal(err)
			}
		}
		for _, rec := range snap.Issues {
			if err := store.UpsertIssue(ctx, rec); err != nil {
				t.Fatal(err)
			}
		}
		for _, rec := range snap.PRs {
			if err := store.UpsertPR(ctx, rec); err != nil {
				t.Fatal(err)
			}
		}
		w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
		if !w.hydrateBoardCache(ctx) {
			t.Fatal("hydration of new payloads must report a change")
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		if len(w.etags) != 0 {
			t.Errorf("hydration imported ETags into w.etags: %v", w.etags)
		}
		if got := w.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v1.0.0" {
			t.Errorf("hydrated tags not applied: %+v", got)
		}
		if w.issueData["o/r#7"] == nil {
			t.Error("hydrated issue payload not applied")
		}
		if w.prData["o/r#42"] == nil {
			t.Error("hydrated PR payload not applied")
		}
	})
}

// TestBoardCacheETagsNotExchangedBetweenWatchers is the cross-replica half
// of the #454 regression: two watchers (replicas) sharing one board cache
// store must never exchange ETags. Watcher A writes through its own
// token-scoped ETags, watcher B writes through ITS OWN incompatible ones,
// and A's next refresh applies B's payloads (tags/policy flow across
// replicas as designed) while A's w.etags keep A's original values — so A's
// next fetch still sends A's own ETags and can 304 instead of burning a
// 200 on a dead cross-token ETag.
func TestBoardCacheETagsNotExchangedBetweenWatchers(t *testing.T) {
	t.Parallel()
	store := state.NewMemoryBoardCacheStore()
	ctx := context.Background()
	a := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
	b := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))

	// Replica A fetches and writes through its own ETag set.
	a.mu.Lock()
	a.etags["tags:o/r"] = `W/"a-tags"`
	a.etags["policy:o/r"] = `W/"a-policy"`
	a.tagsData["o/r"] = []BoardRelease{{Tag: "v1.0.0"}}
	a.mu.Unlock()
	a.upsertRepoCache(ctx, "o/r")

	// Replica B (a different token) writes through its own incompatible
	// ETag set. Sleep so B's store-changed_at stamp is strictly after A's
	// repoLocalAt anchor — otherwise A's stale guard would skip B's row for
	// clock granularity, not cross-token ETag policy.
	time.Sleep(2 * time.Millisecond)
	b.mu.Lock()
	b.etags["tags:o/r"] = `W/"b-tags"`
	b.etags["policy:o/r"] = `W/"b-policy"`
	b.tagsData["o/r"] = []BoardRelease{{Tag: "v2.0.0"}}
	b.mu.Unlock()
	b.upsertRepoCache(ctx, "o/r")

	// A's reload applies B's row (B stamped later): payloads propagate...
	reloadFromStore(t, a)
	a.mu.Lock()
	defer a.mu.Unlock()
	if got := a.tagsData["o/r"]; len(got) != 1 || got[0].Tag != "v2.0.0" {
		t.Errorf("peer payload did not propagate to A: %+v, want v2.0.0", got)
	}
	// ...but A's ETags keep their ORIGINAL values: A's next fetch would
	// still send A's own ETags, not B's dead-on-arrival cross-token ones.
	if a.etags["tags:o/r"] != `W/"a-tags"` {
		t.Errorf("A imported B's tags ETag: %q, want `W/\"a-tags\"`", a.etags["tags:o/r"])
	}
	if a.etags["policy:o/r"] != `W/"a-policy"` {
		t.Errorf("A imported B's policy ETag: %q, want `W/\"a-policy\"`", a.etags["policy:o/r"])
	}
}

// ---------- Multi-replica release-projection propagation (#445) ----------

// replicaTestFetcher is a minimal BoardFetcher for the multi-replica release
// propagation tests: only FetchTags and FetchCompare serve real data; every
// other method is a zero-value stub (the paths under test — fetchTags,
// resolveRelease, hydrateBoardCache, upsertPRCache —
// never reach the rest).
type replicaTestFetcher struct {
	mu           sync.Mutex
	tags         map[string][]BoardRelease
	tagsErr      map[string]error
	compares     map[string]int
	compareErr   map[string]error
	etagSeq      int
	compareCalls int
}

func newReplicaTestFetcher() *replicaTestFetcher {
	return &replicaTestFetcher{
		tags:       map[string][]BoardRelease{},
		tagsErr:    map[string]error{},
		compares:   map[string]int{},
		compareErr: map[string]error{},
	}
}

func (f *replicaTestFetcher) FetchTags(_ context.Context, repo, etag string) ([]BoardRelease, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.tagsErr[repo]; err != nil {
		return nil, etag, false, err
	}
	tags := f.tags[repo]
	out := make([]BoardRelease, len(tags))
	copy(out, tags)
	f.etagSeq++
	return out, fmt.Sprintf("etag-%d", f.etagSeq), false, nil
}

func (f *replicaTestFetcher) FetchCompare(_ context.Context, repo, base, head string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.compareCalls++
	key := fmt.Sprintf("%s#%s#%s", repo, base, head)
	if err := f.compareErr[key]; err != nil {
		return 0, err
	}
	return f.compares[key], nil
}

func (f *replicaTestFetcher) FetchCompareCommits(_ context.Context, _, _, _ string) ([]string, bool, error) {
	return nil, false, nil
}

func (f *replicaTestFetcher) countFetchCompare() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.compareCalls
}

func (f *replicaTestFetcher) FetchPull(context.Context, string, int, string) (*PullInfo, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchPullFiles(context.Context, string, int, string) ([]PullFileDetail, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchReviews(context.Context, string, int, string) ([]PullReview, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchIssue(context.Context, string, int, string) (*IssueInfo, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchOpenIssues(context.Context, string, string) ([]IssueInfo, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchCheckRuns(context.Context, string, string, string) ([]CheckRunInfo, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchActionsRuns(context.Context, string, string, string) ([]ActionsRunInfo, string, bool, error) {
	return nil, "", false, nil
}

func (f *replicaTestFetcher) FetchAutomergePolicy(context.Context, string, string) (*AutomergePolicy, string, bool, error) {
	return nil, "", false, nil
}

// loadPRProjection reads the shared store's release projections for repo#pr.
func loadPRProjection(t *testing.T, store state.BoardCacheStore, repo string, pr int) (string, bool) {
	t.Helper()
	snap, err := store.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range snap.PRs {
		if r.Repo == repo && r.Number == pr {
			return r.ReleaseTag, r.ReleaseResolved
		}
	}
	t.Fatalf("no PR row for %s#%d in store", repo, pr)
	return "", false
}

// TestBoardCacheSyncClearedReleaseResolvedPropagates is the #445 regression:
// replica A resolves a merged PR as unreleased (exhausted crawl ⇒ store row
// release_resolved=true, no chip), replica B hydrates it (releaseDone=true), a
// newer tag is pushed (prefix-additive) and A's sweep invalidates the
// unreleased entry + writes the cleared ("", false) row through. B's refresh
// must CLEAR its in-memory releaseDone from the applied row, and B's
// subsequent webhook-style write-through must leave ("", false) in the store
// — not resurrect resolved=true over the shared store (which strands the
// already-released PR in UNRELEASED for every replica).
func TestBoardCacheSyncClearedReleaseResolvedPropagates(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	merged := &PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true,
		MergeCommitSHA: "m1", HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z"}

	// Replica A: crawls every tag and finds no chip — the exhausted crawl
	// caches the unreleased resolution ("", true).
	fa := newReplicaTestFetcher()
	fa.tags["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	fa.compares["o/r#m1#v0.9.0"] = 7
	fa.compares["o/r#m1#v1.0.0"] = 3
	wa := NewTaskWatcher(nil, fa, 0, WithBoardCache(store))
	wa.mu.Lock()
	wa.prData["o/r#9"] = merged
	wa.mu.Unlock()
	if !wa.fetchTags(ctx, "o/r") {
		t.Fatal("first fetchTags did not populate the tag cache")
	}
	res, found := wa.resolveRelease(ctx, "o/r", merged)
	if !res || found {
		t.Fatalf("first resolution = (resolved %v, found %v), want (true, false) (exhausted crawl)", res, found)
	}
	wa.upsertPRCache(ctx, "o/r", 9)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || !resolved {
		t.Fatalf("initial store row = (%q, %v), want (\"\", true) (exhausted-crawl unreleased)", tag, resolved)
	}

	// Replica B warm-hydrates: the unreleased resolution restores releaseDone.
	wb := NewTaskWatcher(nil, newReplicaTestFetcher(), 0, WithBoardCache(store))
	wb.hydrateBoardCache(ctx)
	wb.mu.Lock()
	done := wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if !done {
		t.Fatal("hydration lost the resolved-unreleased state (releaseDone unset)")
	}

	// A newer tag is pushed; A's sweep invalidates the unreleased entry
	// (prefix-additive) and writes the cleared row. A's re-resolution fails
	// (the new oldest-unknown tag's compare errors), so the cleared row is
	// what persists.
	fa.mu.Lock()
	fa.tags["o/r"] = []BoardRelease{{Tag: "v2.0.0"}, {Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	fa.compareErr["o/r#m1#v2.0.0"] = errors.New("compare boom")
	fa.mu.Unlock()
	if !wa.fetchTags(ctx, "o/r") {
		t.Fatal("tag-set change did not report a change")
	}
	if resolved, _ := wa.resolveRelease(ctx, "o/r", merged); resolved {
		t.Fatal("A's re-resolution unexpectedly succeeded; compareErr must keep the cleared row")
	}
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after A's invalidation = (%q, %v), want (\"\", false)", tag, resolved)
	}

	// B's reload applies the new tag row + cleared PR row: its
	// releaseDone must be cleared (both by the applied tag-set invalidation and
	// the two-way PR projection).
	if !reloadFromStore(t, wb) {
		t.Error("refresh must report the tag-set/projection change")
	}
	wb.mu.Lock()
	done = wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if done {
		t.Fatal("cleared release_resolved did not propagate: B still holds releaseDone")
	}

	// B's webhook-style write-through (upsertPRCache) must leave the cleared
	// projection in the store — the stranding bug re-persisted resolved=true
	// from B's stale in-memory state.
	wb.upsertPRCache(ctx, "o/r", 9)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after B's write-through = (%q, %v), want (\"\", false) (no resurrection)", tag, resolved)
	}
}

// TestBoardCacheSyncOutOfOrderTagPushClearsPeerMarkers is the tag-set half of
// #445, adapted for #720 (resolved chips are immutable during routine tag
// polling, so the propagation is exercised with an exhausted-crawl unreleased
// marker): A holds the marker for PR 9, B hydrates it, A pushes an
// out-of-order (mid-list) tag ⇒ the invalidation drops the marker on A + the
// cleared row written through. After B's refresh, B's in-memory releaseDone
// must be dropped (the applied tag row triggers the same invalidation
// semantics as a local fetchTags) and B's write-through must persist the
// clear rather than the stale marker.
func TestBoardCacheSyncOutOfOrderTagPushClearsPeerMarkers(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	merged := &PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true,
		MergeCommitSHA: "m1", HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z"}

	// Replica A holds an exhausted-crawl unreleased marker for PR 9 and
	// writes both rows through.
	fa := newReplicaTestFetcher()
	wa := NewTaskWatcher(nil, fa, 0, WithBoardCache(store))
	wa.mu.Lock()
	wa.prData["o/r#9"] = merged
	wa.tagsData["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	wa.tagsFetched["o/r"] = true
	wa.releaseDone["o/r#9"] = true
	wa.mu.Unlock()
	wa.upsertRepoCache(ctx, "o/r")
	wa.upsertPRCache(ctx, "o/r", 9)

	// Replica B hydrates the marker.
	wb := NewTaskWatcher(nil, newReplicaTestFetcher(), 0, WithBoardCache(store))
	wb.hydrateBoardCache(ctx)
	wb.mu.Lock()
	chip := wb.releaseData["o/r#9"]
	done := wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if chip != nil || !done {
		t.Fatalf("hydration lost the unreleased marker: chip=%+v done=%v", chip, done)
	}

	// A pushes an out-of-order (mid-list) tag: the invalidation clears the
	// marker and writes the cleared row through. (#720: a resolved chip would
	// be immutable here and survive untouched.)
	fa.mu.Lock()
	fa.tags["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.5"}, {Tag: "v0.9.0"}}
	fa.mu.Unlock()
	if !wa.fetchTags(ctx, "o/r") {
		t.Fatal("out-of-order tag push did not report a change")
	}
	wa.mu.Lock()
	waDone := wa.releaseDone["o/r#9"]
	wa.mu.Unlock()
	if waDone {
		t.Fatal("A kept the unreleased marker after invalidation")
	}

	// B's reload applies the new tag row (prev differs ⇒ invalidation drops
	// B's releaseDone) and the cleared PR row.
	if !reloadFromStore(t, wb) {
		t.Error("reload must report the tag-set/projection change")
	}
	wb.mu.Lock()
	bChip := wb.releaseData["o/r#9"]
	bDone := wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if bChip != nil || bDone {
		t.Fatalf("peer marker survived the out-of-order tag push: chip=%+v done=%v", bChip, bDone)
	}

	// B's write-through persists the clear, not the stale marker.
	wb.upsertPRCache(ctx, "o/r", 9)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after B's write-through = (%q, %v), want (\"\", false)", tag, resolved)
	}
}

// TestBoardCacheSyncHydrateReleaseProjectionsSurvive pins the warm-hydration
// contract the #445 invalidation ordering must NOT regress: a resolved row
// hydrates chip + releaseDone with zero FetchCompare probes from the fresh
// replica (the invalidation runs before the PR loop with empty maps, so it is
// a no-op during hydration), and a cleared row ("", false) hydrates as
// unreleased (no releaseDone).
func TestBoardCacheSyncHydrateReleaseProjectionsSurvive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	envData := func(number int) []byte {
		b, err := json.Marshal(prCacheEnvelope{Pull: &PullInfo{
			Number: number, State: "closed", Merged: true, MergeCommitSHA: "m1",
			HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z",
		}})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	if err := store.UpsertPR(ctx, state.PRCacheRecord{
		Repo: "o/r", Forge: boardCacheForge, Number: 9, State: "closed", Merged: true,
		HeadSHA: "h1", MergeCommitSHA: "m1", ReleaseTag: "v1.0.0", ReleaseResolved: true,
		Data: envData(9), FetchedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertPR(ctx, state.PRCacheRecord{
		Repo: "o/r", Forge: boardCacheForge, Number: 8, State: "closed", Merged: true,
		HeadSHA: "h1", MergeCommitSHA: "m1", ReleaseResolved: false,
		Data: envData(8), FetchedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	tags, err := json.Marshal([]BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertRepo(ctx, state.RepoCacheRecord{
		Repo: "o/r", Forge: boardCacheForge, Tags: tags,
	}); err != nil {
		t.Fatal(err)
	}

	fb := newReplicaTestFetcher()
	wb := NewTaskWatcher(nil, fb, 0, WithBoardCache(store))
	wb.hydrateBoardCache(ctx)

	wb.mu.Lock()
	chip := wb.releaseData["o/r#9"]
	done9 := wb.releaseDone["o/r#9"]
	done8 := wb.releaseDone["o/r#8"]
	chip8 := wb.releaseData["o/r#8"]
	wb.mu.Unlock()
	if chip == nil || chip.Tag != "v1.0.0" || !done9 {
		t.Fatalf("resolved row did not hydrate chip + releaseDone: chip=%+v done=%v", chip, done9)
	}
	if done8 || chip8 != nil {
		t.Fatalf("cleared row hydrated as released: chip=%+v done=%v", chip8, done8)
	}
	if n := fb.countFetchCompare(); n != 0 {
		t.Fatalf("warm hydration issued %d FetchCompare probes, want 0", n)
	}
	// The hydration-time invalidation must not have rewritten the store rows.
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "v1.0.0" || !resolved {
		t.Fatalf("hydration rewrote the resolved row: (%q, %v)", tag, resolved)
	}
	if tag, resolved := loadPRProjection(t, store, "o/r", 8); tag != "" || resolved {
		t.Fatalf("hydration rewrote the cleared row: (%q, %v)", tag, resolved)
	}
}

// TestBoardCacheSyncInvalidatedKeyNotResurrectedByPeerRow is the #445 review
// regression: within ONE snapshot apply, the Repos-loop tag-set invalidation
// clears the in-memory chip and queues the PR for write-through, but the
// PRs loop of the same apply may then re-apply a stale resolved projection
// from a lagging peer row (changed_at inside the refresh window, payload
// unchanged so the updated_at stale guard never fires), and the flush would
// re-persist that resurrected state with a fresh changed_at — re-propagating
// the stale chip cluster-wide. The apply must skip release projections for
// exactly the keys it invalidated, and the flush must persist the clear.
func TestBoardCacheSyncInvalidatedKeyNotResurrectedByPeerRow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	merged := &PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true,
		MergeCommitSHA: "m1", HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z"}

	// Replica A holds the exhausted-crawl unreleased marker for PR 9 and
	// writes both rows through.
	fa := newReplicaTestFetcher()
	wa := NewTaskWatcher(nil, fa, 0, WithBoardCache(store))
	wa.mu.Lock()
	wa.prData["o/r#9"] = merged
	wa.tagsData["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	wa.tagsFetched["o/r"] = true
	wa.releaseDone["o/r#9"] = true
	wa.mu.Unlock()
	wa.upsertRepoCache(ctx, "o/r")
	wa.upsertPRCache(ctx, "o/r", 9)

	// Replica B hydrates the marker.
	wb := NewTaskWatcher(nil, newReplicaTestFetcher(), 0, WithBoardCache(store))
	wb.hydrateBoardCache(ctx)

	// A pushes an out-of-order (mid-list) tag: the invalidation clears A's
	// marker and writes the cleared row through.
	fa.mu.Lock()
	fa.tags["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.5"}, {Tag: "v0.9.0"}}
	fa.mu.Unlock()
	if !wa.fetchTags(ctx, "o/r") {
		t.Fatal("out-of-order tag push did not report a change")
	}

	// A lagging replica C (never refreshed) webhook-write-throughs its
	// stale state, re-stamping the store row to the stale resolved marker
	// with a fresh changed_at. The PR payload is unchanged, so the row is
	// NOT stale by the updated_at guard on any replica.
	wc := NewTaskWatcher(nil, newReplicaTestFetcher(), 0, WithBoardCache(store))
	wc.mu.Lock()
	wc.prData["o/r#9"] = merged
	wc.releaseDone["o/r#9"] = true
	wc.mu.Unlock()
	wc.upsertPRCache(ctx, "o/r", 9)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || !resolved {
		t.Fatalf("lagging peer's write-through did not re-stamp the row: (%q, %v)", tag, resolved)
	}

	// B's reload loads A's tag row + C's stale row in ONE snapshot: the
	// repos loop invalidates B's marker state and queues PR 9, and the PRs
	// loop must NOT re-apply C's stale resolved projection — the flush then
	// persists the clear, not the resurrected state.
	if !reloadFromStore(t, wb) {
		t.Error("refresh must report the tag-set change")
	}
	wb.mu.Lock()
	bChip := wb.releaseData["o/r#9"]
	bDone := wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if bChip != nil || bDone {
		t.Fatalf("invalidation was undone by the peer's stale row: chip=%+v done=%v", bChip, bDone)
	}
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after refresh = (%q, %v), want (\"\", false): the stale projection must not be re-propagated", tag, resolved)
	}
}

// TestBoardCacheSyncConcurrentApplySkipsKeyPendingFlush is the #445 review
// follow-up regression: releaseInvalidatedKeys is FLUSH-scoped, not
// apply-scoped. Apply sources can overlap, so a second
// applyBoardSnapshotLocked whose snapshot loaded BEFORE the first apply's
// flushReleaseInvalidation lands must still skip the pending keys —
// otherwise it re-applies the lagging peer's stale resolved projection (not
// stale by the updated_at guard: invalidation write-throughs never change the
// PR payload) and the second flush re-persists the resurrected state
// cluster-wide. After the flush drains, the skip set is cleared and a genuine
// post-invalidation resolution re-applies.
func TestBoardCacheSyncConcurrentApplySkipsKeyPendingFlush(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	merged := &PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true,
		MergeCommitSHA: "m1", HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z"}
	envData, err := json.Marshal(prCacheEnvelope{Pull: merged})
	if err != nil {
		t.Fatal(err)
	}
	wb := NewTaskWatcher(nil, newReplicaTestFetcher(), 0, WithBoardCache(store))
	wb.mu.Lock()
	wb.prData["o/r#9"] = merged
	wb.tagsData["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	wb.releaseDone["o/r#9"] = true
	wb.mu.Unlock()
	wb.upsertPRCache(ctx, "o/r", 9)

	stalePR := state.PRCacheRecord{Repo: "o/r", Number: 9, Forge: boardCacheForge,
		ReleaseResolved: true, Data: envData}
	tagsJSON, err := json.Marshal([]BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.5"}, {Tag: "v0.9.0"}})
	if err != nil {
		t.Fatal(err)
	}
	// Apply 1 (e.g. the PollOnce sweep): the tag-set invalidation clears the
	// unreleased marker and queues PR 9 for write-through.
	snap1 := &state.BoardCacheSnapshot{
		Repos: []state.RepoCacheRecord{{Repo: "o/r", Forge: boardCacheForge, Tags: tagsJSON}},
		PRs:   []state.PRCacheRecord{stalePR},
	}
	wb.mu.Lock()
	if !wb.applyBoardSnapshotLocked(snap1) {
		t.Fatal("tag-set invalidation apply did not report a change")
	}
	wb.mu.Unlock()
	// Apply 2 (an overlapping apply source) loads a snapshot that
	// carries ONLY the lagging peer's stale resolved row and lands before
	// flushReleaseInvalidation: the flush-scoped skip set must still honor
	// the pending key.
	snap2 := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{stalePR}}
	wb.mu.Lock()
	wb.applyBoardSnapshotLocked(snap2)
	chip, done, kept := wb.releaseData["o/r#9"], wb.releaseDone["o/r#9"], wb.releaseInvalidatedKeys["o/r#9"]
	wb.mu.Unlock()
	if chip != nil || done {
		t.Fatalf("concurrent pre-flush apply resurrected the stale projection: chip=%+v done=%v", chip, done)
	}
	if !kept {
		t.Fatal("pending key was pruned from the skip set before the flush drained it")
	}
	wb.flushReleaseInvalidation(ctx)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after flush = (%q, %v), want (\"\", false)", tag, resolved)
	}
	wb.mu.Lock()
	kept = wb.releaseInvalidatedKeys["o/r#9"]
	wb.mu.Unlock()
	if kept {
		t.Fatal("flush drained the key but left it in the skip set")
	}
	// Once the flush has landed, later applies must be able to re-apply a
	// genuine post-invalidation resolution.
	resolvedPR := state.PRCacheRecord{Repo: "o/r", Number: 9, Forge: boardCacheForge,
		ReleaseTag: "v1.0.1", ReleaseResolved: true, Data: envData}
	snap3 := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{resolvedPR}}
	wb.mu.Lock()
	wb.applyBoardSnapshotLocked(snap3)
	chip, done = wb.releaseData["o/r#9"], wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if chip == nil || chip.Tag != "v1.0.1" || !done {
		t.Fatalf("post-flush resolution not re-applied: chip=%+v done=%v", chip, done)
	}
}

// TestBoardCacheSyncResolvedUnreleasedChipDeleteMarksChanged covers the
// review nit: an applied resolved-unreleased row that DELETES an in-memory
// chip must mark the apply changed (like the unresolved branch and the
// chip-setting branch), or an overlapping apply suppresses the
// board_updated re-broadcast and connected browsers keep rendering the chip.
func TestBoardCacheSyncResolvedUnreleasedChipDeleteMarksChanged(t *testing.T) {
	t.Parallel()
	wb := NewTaskWatcher(nil, newReplicaTestFetcher(), 0)
	envData, err := json.Marshal(prCacheEnvelope{Pull: &PullInfo{
		Number: 9, State: "closed", Merged: true, MergeCommitSHA: "m1",
		HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z",
	}})
	if err != nil {
		t.Fatal(err)
	}
	wb.mu.Lock()
	wb.releaseData["o/r#9"] = &BoardRelease{Tag: "v1.0.0", Name: "v1.0.0"}
	wb.releaseDone["o/r#9"] = true
	wb.mu.Unlock()
	snap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Number: 9, Forge: boardCacheForge,
		ReleaseResolved: true, Data: envData,
	}}}
	if !wb.applyBoardSnapshotLocked(snap) {
		t.Fatal("resolved-unreleased row deleting an in-memory chip did not mark the apply changed")
	}
	wb.mu.Lock()
	chip := wb.releaseData["o/r#9"]
	done := wb.releaseDone["o/r#9"]
	wb.mu.Unlock()
	if chip != nil {
		t.Fatalf("resolved-unreleased row did not clear the chip: %+v", chip)
	}
	if !done {
		t.Fatal("resolved-unreleased row did not set releaseDone")
	}
}

// failingUpsertStore wraps a BoardCacheStore and can toggle write failures
// (UpsertPR / UpdatePR) to test the fail-open invalidation flush: flushReleaseInvalidation must
// keep the pending entry AND the skip key when the cleared row never reached
// the store, and retry on the next flush once writes succeed again.
type failingUpsertStore struct {
	state.BoardCacheStore
	mu   sync.Mutex
	fail bool
}

func (s *failingUpsertStore) UpsertPR(ctx context.Context, rec state.PRCacheRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errors.New("store down")
	}
	return s.BoardCacheStore.UpsertPR(ctx, rec)
}

func (s *failingUpsertStore) UpdatePR(ctx context.Context, repo string, number int, mutate func(*state.PRCacheRecord) state.PRCacheRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errors.New("store down")
	}
	return s.BoardCacheStore.UpdatePR(ctx, repo, number, mutate)
}

func (s *failingUpsertStore) setFail(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = v
}

// TestBoardCacheSyncFlushKeepsPendingOnStoreFailure is the #445 review
// regression on the flush's fail-open behavior: upsertPRCache only LOGS store
// errors, so if the invalidation write-through fails (transient
// Postgres/network failure), the cleared row never reaches the store — and
// pruning the skip key would remove the only guard against the stale
// resolved=true row being re-applied on the next full load (warm hydration on
// any replica restart). The failed flush must keep BOTH the pending entry and
// the skip key, and the next (successful) flush must drain and clear them.
func TestBoardCacheSyncFlushKeepsPendingOnStoreFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := &failingUpsertStore{BoardCacheStore: state.NewMemoryBoardCacheStore()}
	merged := &PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true,
		MergeCommitSHA: "m1", HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z"}
	wb := NewTaskWatcher(nil, newReplicaTestFetcher(), 0, WithBoardCache(store))
	wb.mu.Lock()
	wb.prData["o/r#9"] = merged
	wb.tagsData["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	wb.releaseDone["o/r#9"] = true
	wb.mu.Unlock()
	wb.upsertPRCache(ctx, "o/r", 9)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || !resolved {
		t.Fatalf("setup failed: store row = (%q, %v), want (\"\", true)", tag, resolved)
	}

	// Apply a tag-set invalidation (new tag set differs from the cached one):
	// the unreleased marker is cleared and PR 9 is queued in the pending/skip
	// sets.
	tagsJSON := mustMarshalJSON(t, []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.5"}, {Tag: "v0.9.0"}})
	wb.mu.Lock()
	wb.applyBoardSnapshotLocked(&state.BoardCacheSnapshot{Repos: []state.RepoCacheRecord{{
		Repo: "o/r", Forge: boardCacheForge, Tags: tagsJSON,
	}}})
	wb.mu.Unlock()

	// The write-through FAILS (transient store outage): the flush must keep
	// the pending entry and the skip key — pruning would drop the only guard
	// against the stale resolved row in the store being re-applied.
	store.setFail(true)
	wb.flushReleaseInvalidation(ctx)
	wb.mu.Lock()
	kept := wb.releaseInvalidatedKeys["o/r#9"]
	pending := wb.releaseInvalidatedPending["o/r"]
	wb.mu.Unlock()
	if !kept {
		t.Fatal("failed write-through pruned the skip key: the clear never reached the store")
	}
	if len(pending) != 1 || pending[0] != 9 {
		t.Fatalf("failed write-through dropped the pending entry: %v, want [9]", pending)
	}
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || !resolved {
		t.Fatalf("store row changed despite the failed write: (%q, %v)", tag, resolved)
	}

	// Store recovers: the next flush retries, persists the clear, and only
	// then prunes the skip key.
	store.setFail(false)
	wb.flushReleaseInvalidation(ctx)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after the retry flush = (%q, %v), want (\"\", false)", tag, resolved)
	}
	wb.mu.Lock()
	kept = wb.releaseInvalidatedKeys["o/r#9"]
	pending = wb.releaseInvalidatedPending["o/r"]
	wb.mu.Unlock()
	if kept {
		t.Fatal("successful retry flush left the key in the skip set")
	}
	if len(pending) != 0 {
		t.Fatalf("successful retry flush left the pending entry: %v, want none", pending)
	}
}

// TestBoardCacheSyncFetchTagsInvalidationQueuesSkipKeys is the #445 review
// regression on the local fetchTags path: its invalidation shares the exact
// resurrection window the apply path's skip set closes — between the lock
// release and the write-throughs, a concurrent peer-sync catch-up / sweep
// refresh can re-apply the stored resolved=true row (payload updated_at ties,
// so the stale guard cannot tell it apart). fetchTags must therefore queue
// the affected keys in releaseInvalidatedPending/releaseInvalidatedKeys under
// the same lock hold as the invalidation, and drain them via
// flushReleaseInvalidation. With a failing store the keys must survive (and
// a concurrent stale row must not resurrect the chip); with a working store
// the flush clears the store row and prunes the keys.
func TestBoardCacheSyncFetchTagsInvalidationQueuesSkipKeys(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := &failingUpsertStore{BoardCacheStore: state.NewMemoryBoardCacheStore()}
	merged := &PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true,
		MergeCommitSHA: "m1", HeadSHA: "h1", UpdatedAt: "2026-01-01T00:00:00Z"}
	fa := newReplicaTestFetcher()
	wa := NewTaskWatcher(nil, fa, 0, WithBoardCache(store))
	wa.mu.Lock()
	wa.prData["o/r#9"] = merged
	wa.tagsData["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	wa.tagsFetched["o/r"] = true
	wa.releaseDone["o/r#9"] = true
	wa.mu.Unlock()
	store.setFail(false)
	wa.upsertRepoCache(ctx, "o/r")
	wa.upsertPRCache(ctx, "o/r", 9)

	// Out-of-order tag push ⇒ the unreleased marker is invalidated (resolved
	// chips are immutable, #720), but the store write-through fails:
	// fetchTags must have queued the key in the pending/skip sets, and the
	// failed drain must keep it there.
	store.setFail(true)
	fa.mu.Lock()
	fa.tags["o/r"] = []BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.5"}, {Tag: "v0.9.0"}}
	fa.mu.Unlock()
	if !wa.fetchTags(ctx, "o/r") {
		t.Fatal("out-of-order tag push did not report a change")
	}
	wa.mu.Lock()
	chip := wa.releaseData["o/r#9"]
	markerDone := wa.releaseDone["o/r#9"]
	kept := wa.releaseInvalidatedKeys["o/r#9"]
	pending := wa.releaseInvalidatedPending["o/r"]
	wa.mu.Unlock()
	if chip != nil {
		t.Fatalf("chip survived the invalidation: %+v", chip)
	}
	if markerDone {
		t.Fatal("unreleased marker survived the invalidation")
	}
	if !kept {
		t.Fatal("fetchTags invalidation did not populate the skip set (or a failed write-through pruned it)")
	}
	if len(pending) != 1 || pending[0] != 9 {
		t.Fatalf("fetchTags invalidation did not queue the pending entry: %v, want [9]", pending)
	}
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || !resolved {
		t.Fatalf("store row changed despite the failed write-through: (%q, %v)", tag, resolved)
	}

	// A concurrent apply / sweep reload on THIS replica loads a
	// snapshot carrying only the lagging peer's stale resolved row while the
	// keys are still pending: the skip set must block the resurrection even
	// though the invalidation originated in fetchTags, not in an apply.
	stalePR := state.PRCacheRecord{Repo: "o/r", Number: 9, Forge: boardCacheForge,
		ReleaseResolved: true}
	wa.mu.Lock()
	wa.applyBoardSnapshotLocked(&state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{stalePR}})
	staleChip, staleDone := wa.releaseData["o/r#9"], wa.releaseDone["o/r#9"]
	wa.mu.Unlock()
	if staleChip != nil || staleDone {
		t.Fatalf("stale row resurrected the invalidation cleared state despite the skip key: chip=%+v done=%v", staleChip, staleDone)
	}

	// Store recovers: the next flush drains the pending entry, persists the
	// clear, and prunes the skip key.
	store.setFail(false)
	wa.flushReleaseInvalidation(ctx)
	if tag, resolved := loadPRProjection(t, store, "o/r", 9); tag != "" || resolved {
		t.Fatalf("store row after the retry flush = (%q, %v), want (\"\", false)", tag, resolved)
	}
	wa.mu.Lock()
	kept = wa.releaseInvalidatedKeys["o/r#9"]
	pending = wa.releaseInvalidatedPending["o/r"]
	wa.mu.Unlock()
	if kept || len(pending) != 0 {
		t.Fatalf("retry flush did not drain: kept=%v pending=%v", kept, pending)
	}
}

// TestNotifyMarkMaxWiseMerge pins the notification-watermark merge rules
// (issue #518): booleans OR, the review watermark advances by LastReviewID,
// and a stale/older peer envelope with cleared watermarks can never un-mark
// a notification the local replica already sent.
func TestNotifyMarkMaxWiseMerge(t *testing.T) {
	t.Parallel()

	local := prNotifyMark{Opened: true, Merged: true, ReviewState: "approved", LastReviewID: 500}

	// Cleared watermarks on the incoming row: nothing regresses.
	if got := mergeNotifyMark(local, prNotifyMark{}); got != local {
		t.Fatalf("cleared incoming row changed local marks: %+v, want %+v", got, local)
	}

	// Older review watermark incoming: local review state wins.
	older := prNotifyMark{ReviewState: "changes_requested", LastReviewID: 400}
	if got := mergeNotifyMark(local, older); got != local {
		t.Fatalf("older review watermark changed local marks: %+v, want %+v", got, local)
	}

	// Newer review watermark incoming: review fields advance, booleans kept.
	newer := prNotifyMark{ReviewState: "changes_requested", LastReviewID: 800}
	want := prNotifyMark{Opened: true, Merged: true, ReviewState: "changes_requested", LastReviewID: 800}
	if got := mergeNotifyMark(local, newer); got != want {
		t.Fatalf("newer review watermark merge = %+v, want %+v", got, want)
	}

	// Boolean-only progress on the incoming row ORs in.
	peer := prNotifyMark{Merged: true}
	want = prNotifyMark{Opened: true, Merged: true}
	if got := mergeNotifyMark(prNotifyMark{Opened: true}, peer); got != want {
		t.Fatalf("boolean OR merge = %+v, want %+v", got, want)
	}

	// The watermark round-trips through the persisted envelope JSON, and an
	// envelope without the field decodes to the zero mark (old rows).
	b, err := json.Marshal(prCacheEnvelope{Notified: local})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	var env prCacheEnvelope
	if err := json.Unmarshal(b, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if env.Notified != local {
		t.Fatalf("envelope round-trip = %+v, want %+v", env.Notified, local)
	}
	var legacy prCacheEnvelope
	if err := json.Unmarshal([]byte(`{"pull":{"number":1}}`), &legacy); err != nil {
		t.Fatalf("unmarshal legacy envelope: %v", err)
	}
	if legacy.Notified != (prNotifyMark{}) {
		t.Fatalf("legacy envelope watermark = %+v, want zero", legacy.Notified)
	}
}

// mixedVersionFilesRow is a PRCacheRecord.Data envelope whose files section
// was written by a peer in a shape this binary's cachedPullFiles decoder
// cannot parse (mixed-version rollout drift, issue #903): a plain whole-
// envelope json.Unmarshal fails on it, but every other section is intact.
const mixedVersionFilesRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"abc123","merge_commit_sha":"deadbeef","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"files":[42],` +
	`"reviews":[{"id":7,"state":"approved","user":{"login":"rev"}}],` +
	`"checks":[{"id":1,"name":"ci","status":"completed","conclusion":"success"}],` +
	`"runs":[{"status":"completed","conclusion":"success",` +
	`"created_at":"2026-01-02T03:04:05Z","name":"ci","path":".github/workflows/ci.yml"}],` +
	`"runs_known":true,` +
	`"notified":{"opened":true,"merged":true}}`

// TestEnvelopeMixedVersionFilesSectionRecovery pins issue #903: an envelope
// row whose files section arrives in an unreadable shape must not cost the
// record's whole hydration. The per-section fallback recovers the Pull
// payload, reviews, checks/runs hydration, and notification watermarks,
// dropping only the files section.
func TestEnvelopeMixedVersionFilesSectionRecovery(t *testing.T) {
	t.Parallel()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(state.NewMemoryBoardCacheStore()))
	snap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Forge: boardCacheForge, Number: 52, Data: []byte(mixedVersionFilesRow),
	}}}
	if !w.applyBoardSnapshotLocked(snap) {
		t.Fatal("recovered envelope reported no change; expected hydration")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if pr := w.prData["o/r#52"]; pr == nil || pr.HeadSHA != "abc123" || !pr.Merged {
		t.Errorf("pull payload not recovered: %+v", pr)
	}
	if len(w.filesData["o/r#52"]) != 0 {
		t.Errorf("unreadable files section must be dropped, got %+v", w.filesData["o/r#52"])
	}
	if rv := w.reviewsData["o/r#52"]; len(rv) != 1 || rv[0].ID != 7 {
		t.Errorf("reviews not recovered: %+v", rv)
	}
	if ck := w.checksData["o/r#abc123"]; len(ck) != 1 || ck[0].Name != "ci" {
		t.Errorf("checks not recovered: %+v", ck)
	}
	if rn := w.runsData["o/r#deadbeef"]; len(rn) != 1 || rn[0].Path != ".github/workflows/ci.yml" {
		t.Errorf("runs not recovered: %+v", rn)
	}
	if !w.runsFetched["o/r#deadbeef"] {
		t.Error("runs_known not recovered from unreadable-files envelope")
	}
	if m := w.prNotified["o/r#52"]; !m.Opened || !m.Merged {
		t.Errorf("notification watermarks not recovered: %+v", m)
	}
}

// TestDecodePREnvelopeShapes covers the decode helper's shape matrix: the
// new []PullFileDetail shape, the legacy []string shape, a mixed-version
// unreadable files shape (per-section recovery), and a fully undecodable
// payload (false).
func TestDecodePREnvelopeShapes(t *testing.T) {
	t.Parallel()

	env, ok := decodePREnvelope([]byte(`{"pull":{"number":1},"files":[{"filename":"a.go","additions":3,"deletions":1}]}`))
	if !ok || env.Pull == nil || env.Pull.Number != 1 {
		t.Fatalf("new-shape envelope decode failed: ok=%v pull=%+v", ok, env.Pull)
	}
	if len(env.Files) != 1 || env.Files[0].Filename != "a.go" || env.Files[0].Additions != 3 {
		t.Fatalf("new-shape files decode = %+v", env.Files)
	}

	env, ok = decodePREnvelope([]byte(`{"pull":{"number":2},"files":["a.go","b.go"]}`))
	if !ok || len(env.Files) != 2 || env.Files[0].Filename != "a.go" || !env.Files[0].NoCounts {
		t.Fatalf("legacy []string envelope decode = ok=%v files=%+v", ok, env.Files)
	}

	env, ok = decodePREnvelope([]byte(`{"pull":{"number":3,"head_sha":"s1"},"files":[42],"notified":{"ready":true}}`))
	if !ok || env.Pull == nil || env.Pull.Number != 3 {
		t.Fatalf("unreadable files section must recover the pull: ok=%v pull=%+v", ok, env.Pull)
	}
	if len(env.Files) != 0 {
		t.Fatalf("unreadable files section must decode empty, got %+v", env.Files)
	}
	if !env.Notified.Ready {
		t.Fatalf("unreadable files section must not cost the watermark: %+v", env.Notified)
	}

	if _, ok := decodePREnvelope([]byte(`"not-an-envelope"`)); ok {
		t.Fatal("non-object payload must report no decodable envelope")
	}

	// An unreadable NON-files section (reviews here, #908) must decode with
	// siblings recovered and be reported in the failed map like files, so
	// the write-through preservation is not files-specific.
	env, ok, failed := decodePREnvelopeDetailed([]byte(`{"pull":{"number":4,"head_sha":"s4"},` +
		`"reviews":42,"notified":{"ready":true}}`))
	if !ok || env.Pull == nil || env.Pull.Number != 4 {
		t.Fatalf("unreadable reviews section must recover the pull: ok=%v pull=%+v", ok, env.Pull)
	}
	if len(env.Reviews) != 0 {
		t.Fatalf("unreadable reviews section must decode empty, got %+v", env.Reviews)
	}
	if !env.Notified.Ready {
		t.Fatalf("unreadable reviews section must not cost the watermark: %+v", env.Notified)
	}
	if raw, bad := failed["reviews"]; !bad || string(raw) != "42" {
		t.Fatalf("unreadable non-files section not reported for preservation: bad=%v raw=%s", bad, raw)
	}
}

// TestDecodePREnvelopeSectionAllOrNothing pins the #906 review fix: a
// section whose decode FAILS must not commit its partially-decoded value
// (encoding/json does not roll back dst). A bad field type in the pull
// section used to hydrate a truncated non-nil PullInfo; a bad element in
// the reviews section used to append a phantom zero-Id entry. Both must now
// drop the whole section while sibling sections still recover, and the
// failed sections' raw values must be reported for preservation.
func TestDecodePREnvelopeSectionAllOrNothing(t *testing.T) {
	t.Parallel()

	// pull has a wrong-typed head_sha (123); reviews has a bad element (42).
	env, ok, failed := decodePREnvelopeDetailed([]byte(`{"pull":{"number":52,` +
		`"updated_at":"2026-01-02T03:04:05Z","head_sha":123},` +
		`"files":[{"filename":"a.go"}],` +
		`"reviews":[{"id":7},42],` +
		`"notified":{"ready":true}}`))
	if !ok {
		t.Fatal("partially bad envelope must still decode")
	}
	if env.Pull != nil {
		t.Fatalf("partially decoded pull committed (truncated PullInfo): %+v", *env.Pull)
	}
	if len(env.Reviews) != 0 {
		t.Fatalf("phantom partial reviews committed: %+v", env.Reviews)
	}
	if len(env.Files) != 1 || env.Files[0].Filename != "a.go" {
		t.Fatalf("sibling files section lost: %+v", env.Files)
	}
	if !env.Notified.Ready {
		t.Fatalf("sibling notified section lost: %+v", env.Notified)
	}
	for _, key := range []string{"pull", "reviews"} {
		if _, bad := failed[key]; !bad {
			t.Fatalf("failed section %q not reported for preservation", key)
		}
	}

	// A bad field in the value-struct notified section drops the whole mark
	// (no fields-decoded-so-far commit) without costing siblings.
	env, ok, failed = decodePREnvelopeDetailed([]byte(`{"pull":{"number":53},` +
		`"notified":{"ready":true,"last_review_id":"x"}}`))
	if !ok || env.Pull == nil || env.Pull.Number != 53 {
		t.Fatalf("pull recovery alongside bad notified failed: ok=%v pull=%+v", ok, env.Pull)
	}
	if env.Notified != (prNotifyMark{}) {
		t.Fatalf("partially decoded notified committed: %+v", env.Notified)
	}
	if _, bad := failed["notified"]; !bad {
		t.Fatal("failed notified section not reported for preservation")
	}
}

// repairedVersionFilesRow is mixedVersionFilesRow with the files section
// repaired to a shape this binary can parse (a replica rewrote the row).
const repairedVersionFilesRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"abc123","merge_commit_sha":"deadbeef","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"files":[{"filename":"a.go","additions":1,"deletions":0}],` +
	`"notified":{"opened":true,"merged":true}}`

// TestUnparseableFilesPreservedAcrossWriteThrough pins the #906 review fix
// on the WRITE side: "present but unparseable" files data is distinct from
// "absent". The preservation lives solely in store.UpdatePR's row-locked
// mutate callback (no watcher-side retention): a write-through of the row
// carrying no local files (merged-delivery webhook / release-invalidation
// flush) must re-emit the stored raw section verbatim instead of persisting
// a files-less envelope that erases the peer's data; a repaired row
// (parseable files) supersedes it on the next write-through.
func TestUnparseableFilesPreservedAcrossWriteThrough(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))

	snap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Forge: boardCacheForge, Number: 52, Data: []byte(mixedVersionFilesRow),
	}}}
	if !w.applyBoardSnapshotLocked(snap) {
		t.Fatal("recovered envelope reported no change; expected hydration")
	}
	// Seed the shared row as the peer wrote it (in production the watcher
	// loaded this very snapshot from the store).
	if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
		return state.PRCacheRecord{
			Repo: "o/r", Forge: boardCacheForge, Number: 52,
			Data: []byte(mixedVersionFilesRow),
		}
	}); err != nil {
		t.Fatalf("seed store row: %v", err)
	}

	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}
	loadData := func() []byte {
		t.Helper()
		s, err := store.LoadBoardCache(ctx)
		if err != nil {
			t.Fatalf("load board cache: %v", err)
		}
		for _, r := range s.PRs {
			if r.Repo == "o/r" && r.Number == 52 {
				return r.Data
			}
		}
		t.Fatal("no PR row for o/r#52 in store")
		return nil
	}

	env, ok, failed := decodePREnvelopeDetailed(loadData())
	if !ok {
		t.Fatal("written row does not decode as an envelope")
	}
	if _, bad := failed["files"]; !bad {
		t.Fatal("write-through erased the preserved files section")
	}
	if string(failed["files"]) != "[42]" {
		t.Fatalf("preserved files section not re-emitted verbatim: %s", failed["files"])
	}
	if env.Pull == nil || env.Pull.HeadSHA != "abc123" {
		t.Fatalf("pull payload lost from written row: %+v", env.Pull)
	}

	// A repaired row (parseable files) supersedes the stored raw section:
	// applying it hydrates parsed local files, which win on write-through.
	snap = &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Forge: boardCacheForge, Number: 52, Data: []byte(repairedVersionFilesRow),
	}}}
	w.applyBoardSnapshotLocked(snap)
	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("second upsertPRCacheErr: %v", err)
	}
	env, ok, failed = decodePREnvelopeDetailed(loadData())
	if !ok || len(failed) != 0 {
		t.Fatalf("second write-through: ok=%v failed=%v", ok, failed)
	}
	if len(env.Files) != 1 || env.Files[0].Filename != "a.go" {
		t.Fatalf("repaired files section not persisted: %+v", env.Files)
	}
}

// repairedNoMarkRow is repairedVersionFilesRow without the notified section
// (zero watermark), for exercising the plain rec-return write path.
const repairedNoMarkRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"abc123","merge_commit_sha":"deadbeef","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"files":[{"filename":"a.go","additions":1,"deletions":0}]}`

// TestStoreCarriesStoredFilesOnFileslessWriteThrough pins the #906 review
// follow-up: preservation is the STORE ROW's responsibility under the row
// lock, not a replica-local retention that depends on this replica having
// applied a snapshot. When this replica holds no files for the key and
// never applied the stored row (no retention could exist), a files-less
// write-through must still carry the stored files section — parseable
// (re-marshaled) or unparseable (verbatim raw) — or the only copy of the
// payload (worst case: a terminal merged PR that is never re-polled) is
// erased cluster-wide.
func TestStoreCarriesStoredFilesOnFileslessWriteThrough(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name      string
		row       string
		mine      prNotifyMark // this replica's watermark; the row's drives the path
		wantRaw   string       // expected verbatim files section (empty = parseable)
		wantFiles string       // expected parsed files payload (empty = raw path)
	}{
		{
			// No snapshot apply at all: the row was written by a peer and
			// this replica's files section is unparseable here.
			name:      "unparseable stored files, no retention",
			row:       mixedVersionFilesRow,
			wantRaw:   "[42]",
			wantFiles: "",
		},
		{
			// Stored row ahead of ours -> the mergedEnv re-marshal path.
			name:      "parseable stored files, mergedEnv path",
			row:       repairedVersionFilesRow,
			mine:      prNotifyMark{Opened: true},
			wantFiles: "a.go",
		},
		{
			// Stored and local watermarks both zero -> the plain rec path.
			name:      "parseable stored files, plain path",
			row:       repairedNoMarkRow,
			wantFiles: "a.go",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := state.NewMemoryBoardCacheStore()
			w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
			key := "o/r#52"

			// Seed the shared row directly, as a peer replica would have;
			// this replica has NOT applied it and holds no files or
			// watermark state beyond tc.mine.
			if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
				return state.PRCacheRecord{
					Repo: "o/r", Forge: boardCacheForge, Number: 52,
					Data: []byte(tc.row),
				}
			}); err != nil {
				t.Fatalf("seed store row: %v", err)
			}
			w.mu.Lock()
			w.prNotified[key] = tc.mine
			w.mu.Unlock()

			if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
				t.Fatalf("upsertPRCacheErr: %v", err)
			}

			snap, err := store.LoadBoardCache(ctx)
			if err != nil {
				t.Fatalf("load board cache: %v", err)
			}
			var data []byte
			for _, r := range snap.PRs {
				if r.Repo == "o/r" && r.Number == 52 {
					data = r.Data
				}
			}
			if data == nil {
				t.Fatal("no PR row for o/r#52 in store")
			}
			env, ok, failed := decodePREnvelopeDetailed(data)
			if !ok {
				t.Fatal("written row does not decode as an envelope")
			}
			if tc.wantRaw != "" {
				raw, bad := failed["files"]
				if !bad || string(raw) != tc.wantRaw {
					t.Fatalf("unparseable files section not re-emitted verbatim: bad=%v raw=%s", bad, raw)
				}
				return
			}
			if len(failed) != 0 {
				t.Fatalf("stored files section clobbered by files-less write-through: failed=%v", failed)
			}
			if len(env.Files) != 1 || env.Files[0].Filename != tc.wantFiles {
				t.Fatalf("stored parseable files section not carried into the written row: %+v", env.Files)
			}
		})
	}
}

// TestUpsertPRCacheLocalFilesOverrideStored pins the #906 review follow-up:
// local parsed files always win on write-through. When this replica holds
// fresh parsed files AND the stored row carries an unparseable files section
// AND the peer's stored watermark is ahead of ours (forcing the mergedEnv
// path inside the store mutate callback), the freshly marshaled files section
// must survive — the stored raw blob must not clobber it (there may be no
// later write-through to repair a terminal merged PR's row).
func TestUpsertPRCacheLocalFilesOverrideStored(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
	key := "o/r#52"

	// Seed the shared row with an unreadable files section and a watermark
	// (opened+merged) ahead of ours, so the mergedEnv re-marshal path runs
	// on the write-through.
	if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
		return state.PRCacheRecord{
			Repo: "o/r", Forge: boardCacheForge, Number: 52,
			Data: []byte(mixedVersionFilesRow),
		}
	}); err != nil {
		t.Fatalf("seed store row: %v", err)
	}

	w.mu.Lock()
	w.prNotified[key] = prNotifyMark{Opened: true} // behind the peer's mark
	w.filesData[key] = []PullFileDetail{{Filename: "fresh.go", Additions: 3}}
	w.mu.Unlock()

	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}

	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	var data []byte
	for _, r := range snap.PRs {
		if r.Repo == "o/r" && r.Number == 52 {
			data = r.Data
		}
	}
	if data == nil {
		t.Fatal("no PR row for o/r#52 in store")
	}
	env, ok, failed := decodePREnvelopeDetailed(data)
	if !ok || len(failed) != 0 {
		t.Fatalf("merged-env write-through clobbered fresh files with the stored raw section: ok=%v failed=%v", ok, failed)
	}
	if len(env.Files) != 1 || env.Files[0].Filename != "fresh.go" {
		t.Fatalf("fresh files section lost from stored row: %+v", env.Files)
	}
}

// unreadableNonFilesRow is a PRCacheRecord.Data envelope whose reviews
// section was written by a peer in a shape this binary cannot decode (#908:
// the drift class generalizes beyond files). The per-section decode
// recovers every other section (including the parseable files section) and
// reports reviews as failed; a files-less write-through must preserve the
// unreadable section verbatim.
const unreadableNonFilesRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"abc123","merge_commit_sha":"deadbeef","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"files":[{"filename":"a.go","additions":1,"deletions":0}],` +
	`"reviews":42,` +
	`"checks":[{"id":1,"name":"ci","status":"completed","conclusion":"success"}],` +
	`"runs":[{"status":"completed","conclusion":"success",` +
	`"created_at":"2026-01-02T03:04:05Z","name":"ci","path":".github/workflows/ci.yml"}],` +
	`"runs_known":true,` +
	`"notified":{"opened":true,"merged":true}}`

// unreadableNonFilesNoMarkRow is unreadableNonFilesRow without the notified
// section (zero watermark), for exercising the plain rec-return write path.
const unreadableNonFilesNoMarkRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"abc123","merge_commit_sha":"deadbeef","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"files":[{"filename":"a.go","additions":1,"deletions":0}],` +
	`"reviews":42,` +
	`"checks":[{"id":1,"name":"ci","status":"completed","conclusion":"success"}],` +
	`"runs":[{"status":"completed","conclusion":"success",` +
	`"created_at":"2026-01-02T03:04:05Z","name":"ci","path":".github/workflows/ci.yml"}],` +
	`"runs_known":true}`

// TestUpsertPRCacheUnreadableNonFilesSectionPreserved pins issue #908: the
// write-through section preservation is no longer files-specific. A stored
// row carrying an unreadable NON-files section (reviews here) must survive
// a write-through on which this replica holds nothing of its own — on BOTH
// the mergedEnv re-marshal path (stored watermark ahead of ours) and the
// plain rec path (both marks zero) — re-emitted verbatim, while the
// recovered sibling sections (pull, files, checks, runs, runs_known) land
// in the written row alongside it.
func TestUpsertPRCacheUnreadableNonFilesSectionPreserved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name         string
		row          string
		wantNotified bool
	}{
		// Stored notified {opened,merged} ahead of this replica's zero mark
		// -> the mergedEnv re-marshal path.
		{name: "unreadable reviews, mergedEnv path", row: unreadableNonFilesRow, wantNotified: true},
		// Stored and local watermarks both zero -> the plain rec path.
		{name: "unreadable reviews, plain rec path", row: unreadableNonFilesNoMarkRow},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := state.NewMemoryBoardCacheStore()
			w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))

			// Seed the shared row directly, as a peer replica would have;
			// this replica has NOT applied it and holds no local state.
			if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
				return state.PRCacheRecord{
					Repo: "o/r", Forge: boardCacheForge, Number: 52,
					Data: []byte(tc.row),
				}
			}); err != nil {
				t.Fatalf("seed store row: %v", err)
			}

			if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
				t.Fatalf("upsertPRCacheErr: %v", err)
			}

			snap, err := store.LoadBoardCache(ctx)
			if err != nil {
				t.Fatalf("load board cache: %v", err)
			}
			var data []byte
			for _, r := range snap.PRs {
				if r.Repo == "o/r" && r.Number == 52 {
					data = r.Data
				}
			}
			if data == nil {
				t.Fatal("no PR row for o/r#52 in store")
			}
			env, ok, failed := decodePREnvelopeDetailed(data)
			if !ok {
				t.Fatal("written row does not decode as an envelope")
			}
			raw, bad := failed["reviews"]
			if !bad || string(raw) != "42" {
				t.Fatalf("unreadable non-files section not re-emitted verbatim: bad=%v raw=%s", bad, raw)
			}
			if _, bad := failed["files"]; bad {
				t.Fatalf("sibling files section unexpectedly unreadable: %v", failed)
			}
			if env.Pull == nil || env.Pull.HeadSHA != "abc123" {
				t.Fatalf("pull payload lost from written row: %+v", env.Pull)
			}
			if len(env.Files) != 1 || env.Files[0].Filename != "a.go" {
				t.Fatalf("stored parseable files section not carried: %+v", env.Files)
			}
			if len(env.Checks) != 1 || env.Checks[0].Name != "ci" {
				t.Fatalf("stored checks section not carried: %+v", env.Checks)
			}
			if len(env.Runs) != 1 || !env.RunsKnown {
				t.Fatalf("stored runs/runs_known sections not carried: runs=%+v known=%v", env.Runs, env.RunsKnown)
			}
			if tc.wantNotified && (!env.Notified.Opened || !env.Notified.Merged) {
				t.Fatalf("stored notified watermark not carried: %+v", env.Notified)
			}
		})
	}
}

// unreadableNotifiedRow is a PRCacheRecord.Data envelope whose notified
// section carries a shape this binary cannot decode (a bad last_review_id
// type): the mark is unreadable-but-present, and a zero-mark local write-
// through must not erase it (the #908 watermark class: dropping it would
// risk re-notifying lifecycle events for a terminal merged PR that is never
// re-polled).
const unreadableNotifiedRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"abc123","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"notified":{"opened":true,"last_review_id":"x"}}`

// TestUpsertPRCacheUnreadableNotifiedPreserved pins the #908 watermark
// class: a stored notified section this binary cannot parse is preserved
// verbatim on a files-less write-through when the local mark is zero,
// instead of being silently replaced by a zero envelope that would re-open
// lifecycle re-notification. A local mark that is NOT zero wins per section
// (the unreadable stored bytes cannot be merged into it).
func TestUpsertPRCacheUnreadableNotifiedPreserved(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Zero local mark: the stored raw mark must survive.
	store := state.NewMemoryBoardCacheStore()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
	if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
		return state.PRCacheRecord{
			Repo: "o/r", Forge: boardCacheForge, Number: 52,
			Data: []byte(unreadableNotifiedRow),
		}
	}); err != nil {
		t.Fatalf("seed store row: %v", err)
	}
	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}
	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	var data []byte
	for _, r := range snap.PRs {
		if r.Repo == "o/r" && r.Number == 52 {
			data = r.Data
		}
	}
	if data == nil {
		t.Fatal("no PR row for o/r#52 in store")
	}
	env, ok, failed := decodePREnvelopeDetailed(data)
	if !ok {
		t.Fatal("written row does not decode as an envelope")
	}
	raw, bad := failed["notified"]
	if !bad || string(raw) != `{"opened":true,"last_review_id":"x"}` {
		t.Fatalf("unreadable notified section not re-emitted verbatim: bad=%v raw=%s", bad, raw)
	}
	if env.Notified != (prNotifyMark{}) {
		t.Fatalf("unreadable notified section must decode to the zero mark, got %+v", env.Notified)
	}
	if env.Pull == nil || env.Pull.HeadSHA != "abc123" {
		t.Fatalf("pull payload lost from written row: %+v", env.Pull)
	}

	// Non-zero local mark: local parsed data wins per section; the
	// unreadable stored mark is dropped in favor of the mergeable local one.
	w.mu.Lock()
	w.prNotified["o/r#52"] = prNotifyMark{Opened: true}
	w.mu.Unlock()
	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("second upsertPRCacheErr: %v", err)
	}
	snap, err = store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	data = nil
	for _, r := range snap.PRs {
		if r.Repo == "o/r" && r.Number == 52 {
			data = r.Data
		}
	}
	env, ok, failed = decodePREnvelopeDetailed(data)
	if !ok {
		t.Fatal("written row does not decode as an envelope")
	}
	if _, bad := failed["notified"]; bad {
		t.Fatalf("local mark must win over the unreadable stored mark: %v", failed)
	}
	if !env.Notified.Opened {
		t.Fatalf("local notified mark not persisted: %+v", env.Notified)
	}
}

// shasScopedStoredRow is a stored PRCacheRecord.Data envelope with a
// parseable pull (oldhead/oldmerge) plus the SHA-scoped sections that must
// only survive a write-through when the local pull provably agrees on
// those SHAs.
const shasScopedStoredRow = `{"pull":{"number":52,"title":"T","state":"open",` +
	`"head_sha":"oldhead","merge_commit_sha":"oldmerge","merged":true,` +
	`"merged_at":"2026-01-02T03:04:05Z","updated_at":"2026-01-02T03:04:05Z"},` +
	`"files":[{"filename":"a.go","additions":1,"deletions":0}],` +
	`"checks":[{"id":1,"name":"ci","status":"completed","conclusion":"success"}],` +
	`"runs":[{"status":"completed","conclusion":"success",` +
	`"created_at":"2026-01-02T03:04:05Z","name":"ci","path":".github/workflows/ci.yml"}],` +
	`"runs_known":true}`

// noPullStoredRow is shasScopedStoredRow without the pull section: a stored
// row whose SHA scope cannot be verified against a local pull.
const noPullStoredRow = `{"files":[{"filename":"a.go","additions":1,"deletions":0}],` +
	`"checks":[{"id":1,"name":"ci","status":"completed","conclusion":"success"}],` +
	`"runs":[{"status":"completed","conclusion":"success",` +
	`"created_at":"2026-01-02T03:04:05Z","name":"ci","path":".github/workflows/ci.yml"}],` +
	`"runs_known":true}`

// TestUpsertPRCacheShasScopedSectionsGate pins the SHA gating on the
// write-through carry: checks/runs/runs_known are keyed repo#headSHA /
// repo#mergeSHA everywhere else, so a local envelope carrying a different
// head/merge SHA (the sweep's fetchPR write-through firing after a push,
// before fetchCheckRuns repopulates the SHA-keyed maps) must NOT carry the
// stored row's old-head sections into the written envelope — hydrating
// replicas would key them under the new head and show stale CI. PR-scoped
// sections (pull/files/reviews) keep the unconditional carry, and provable
// SHA equality (or no local pull at all) keeps the carry.
func TestUpsertPRCacheShasScopedSectionsGate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	cases := []struct {
		name       string
		row        string
		localPull  *PullInfo
		wantCarry  bool
		wantFiles  bool
		wantPullSH string
	}{
		{
			name: "pushed head: sha-scoped sections dropped",
			row:  shasScopedStoredRow,
			localPull: &PullInfo{
				Number: 52, Title: "T", State: "open", Merged: true,
				HeadSHA: "newhead", MergeCommitSHA: "newmerge",
				MergedAt: "2026-01-02T03:04:05Z", UpdatedAt: "2026-01-02T03:04:05Z",
			},
			wantFiles:  true,
			wantPullSH: "newhead",
		},
		{
			name: "equal shas: sha-scoped sections carried",
			row:  shasScopedStoredRow,
			localPull: &PullInfo{
				Number: 52, Title: "T", State: "open", Merged: true,
				HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
				MergedAt: "2026-01-02T03:04:05Z", UpdatedAt: "2026-01-02T03:04:05Z",
			},
			wantCarry: true, wantFiles: true, wantPullSH: "oldhead",
		},
		{
			name: "no stored pull: shas unverifiable, sections dropped",
			row:  noPullStoredRow,
			localPull: &PullInfo{
				Number: 52, Title: "T", State: "open", Merged: true,
				HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
				MergedAt: "2026-01-02T03:04:05Z", UpdatedAt: "2026-01-02T03:04:05Z",
			},
			wantFiles:  true,
			wantPullSH: "oldhead",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := state.NewMemoryBoardCacheStore()
			w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))
			key := "o/r#52"
			if tc.localPull != nil {
				w.mu.Lock()
				w.prData[key] = tc.localPull
				w.mu.Unlock()
			}
			if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
				return state.PRCacheRecord{
					Repo: "o/r", Forge: boardCacheForge, Number: 52,
					Data: []byte(tc.row),
				}
			}); err != nil {
				t.Fatalf("seed store row: %v", err)
			}
			if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
				t.Fatalf("upsertPRCacheErr: %v", err)
			}
			snap, err := store.LoadBoardCache(ctx)
			if err != nil {
				t.Fatalf("load board cache: %v", err)
			}
			var data []byte
			for _, r := range snap.PRs {
				if r.Repo == "o/r" && r.Number == 52 {
					data = r.Data
				}
			}
			if data == nil {
				t.Fatal("no PR row for o/r#52 in store")
			}
			env, ok, _ := decodePREnvelopeDetailed(data)
			if !ok {
				t.Fatal("written row does not decode as an envelope")
			}
			if tc.wantPullSH == "" {
				if env.Pull != nil {
					t.Fatalf("stored pull should be dropped, got %+v", env.Pull)
				}
			} else if env.Pull == nil || env.Pull.HeadSHA != tc.wantPullSH {
				t.Fatalf("pull section wrong: want head %s, got %+v", tc.wantPullSH, env.Pull)
			}
			if tc.wantFiles && (len(env.Files) != 1 || env.Files[0].Filename != "a.go") {
				t.Fatalf("PR-scoped files section not carried: %+v", env.Files)
			}
			if !tc.wantFiles && len(env.Files) != 0 {
				t.Fatalf("files section unexpectedly present: %+v", env.Files)
			}
			if tc.wantCarry {
				if len(env.Checks) != 1 || env.Checks[0].Name != "ci" {
					t.Fatalf("sha-equal carry should preserve checks: %+v", env.Checks)
				}
				if len(env.Runs) != 1 || !env.RunsKnown {
					t.Fatalf("sha-equal carry should preserve runs/runs_known: runs=%+v known=%v", env.Runs, env.RunsKnown)
				}
			} else {
				if len(env.Checks) != 0 {
					t.Fatalf("sha-mismatched carry must drop checks: %+v", env.Checks)
				}
				if len(env.Runs) != 0 || env.RunsKnown {
					t.Fatalf("sha-mismatched carry must drop runs/runs_known: runs=%+v known=%v", env.Runs, env.RunsKnown)
				}
			}
		})
	}
}

// TestUpsertPRCachePrDatalessCarriesFlatProjections pins the #909 review
// follow-up (+ #911 extension): a write-through for a key this replica holds
// no local prData for (webhook before first poll, or an aged-out terminal
// PR) must still carry the stored pull's flat projections (State/Merged/
// HeadSHA/MergeCommitSHA) AND the stored release projections
// (ReleaseTag/ReleaseResolved) onto the written row, under the same row
// lock as the envelope-section carry. boardUpdatePRRowSQL sets those
// columns unconditionally, so a prData-less write-through would otherwise
// blank them until some replica next polls the PR — which may never happen
// for a terminal PR — and the task backfill (decodeBackfillPR reads rec.Merged
// for the merged->done status mapping) would import a merged PR as
// unmerged/in_review. Blanking ReleaseTag/ReleaseResolved would additionally
// trip the two-way release clear in applyBoardSnapshotLocked (#445) and
// blink the resolved chip away cluster-wide until the next resolution poll
// re-resolves it (#911). The release projections are still NOT carried when
// the key is invalidation-pending: the release-invalidation flush relies on
// peers applying a resolved=false row as the deliberate chip clear (#445) —
// pinned in TestUpsertPRCacheInvalidatedPrDatalessClearsReleaseProjections.
func TestUpsertPRCachePrDatalessCarriesFlatProjections(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))

	storedPull := &PullInfo{
		Number: 52, Title: "T", State: "closed", Merged: true,
		HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
		MergedAt: "2026-01-02T03:04:05Z", UpdatedAt: "2026-01-02T03:04:05Z",
	}
	storedData, err := json.Marshal(prCacheEnvelope{Pull: storedPull})
	if err != nil {
		t.Fatalf("marshal stored envelope: %v", err)
	}
	// Seed the stored row as a peer replica wrote it after polling a
	// terminal merged PR: populated flat projections, a resolved release
	// projection, and the pull payload. This replica has NOT applied it
	// (no prData) and holds no release state either.
	if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
		return state.PRCacheRecord{
			Repo: "o/r", Forge: boardCacheForge, Number: 52,
			State: "closed", Merged: true,
			HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
			ReleaseTag: "v1.2.3", ReleaseResolved: true,
			Data: storedData,
		}
	}); err != nil {
		t.Fatalf("seed store row: %v", err)
	}

	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}

	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	var written state.PRCacheRecord
	found := false
	for _, r := range snap.PRs {
		if r.Repo == "o/r" && r.Number == 52 {
			written = r
			found = true
		}
	}
	if !found {
		t.Fatal("no PR row for o/r#52 in store")
	}
	if written.State != "closed" || !written.Merged ||
		written.HeadSHA != "oldhead" || written.MergeCommitSHA != "oldmerge" {
		t.Fatalf("prData-less write-through blanked flat projections: %+v", written)
	}
	if written.ReleaseTag != "v1.2.3" || !written.ReleaseResolved {
		t.Fatalf("prData-less write-through dropped release projections: %+v", written)
	}
	env, ok, _ := decodePREnvelopeDetailed(written.Data)
	if !ok {
		t.Fatal("written row does not decode as an envelope")
	}
	if env.Pull == nil || env.Pull.HeadSHA != "oldhead" || !env.Pull.Merged {
		t.Fatalf("stored pull section not carried: %+v", env.Pull)
	}
}

// TestUpsertPRCacheInvalidatedPrDatalessClearsReleaseProjections pins the
// other half of the #911 distinction: a prData-less write-through whose key
// is invalidation-pending (in the flush-scoped releaseInvalidatedKeys skip
// set, as during a #445 release-invalidation flush) must still persist the
// deliberate resolved=false chip clear — the release-projection carry must
// not turn invalidation into a no-op.
func TestUpsertPRCacheInvalidatedPrDatalessClearsReleaseProjections(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))

	storedPull := &PullInfo{
		Number: 52, Title: "T", State: "closed", Merged: true,
		HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
		MergedAt: "2026-01-02T03:04:05Z", UpdatedAt: "2026-01-02T03:04:05Z",
	}
	storedData, err := json.Marshal(prCacheEnvelope{Pull: storedPull})
	if err != nil {
		t.Fatalf("marshal stored envelope: %v", err)
	}
	if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
		return state.PRCacheRecord{
			Repo: "o/r", Forge: boardCacheForge, Number: 52,
			State: "closed", Merged: true,
			HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
			ReleaseTag: "v1.2.3", ReleaseResolved: true,
			Data: storedData,
		}
	}); err != nil {
		t.Fatalf("seed store row: %v", err)
	}

	// Simulate a release-invalidation flush in flight: this replica cleared
	// its in-memory release projections for the key and queued it in the
	// flush-scoped skip set (fetchTags / applyBoardSnapshotLocked do this
	// before flushReleaseInvalidation drains it), so upsertPRCacheErr sees
	// cleared releaseData/releaseDone for it.
	w.mu.Lock()
	w.releaseInvalidatedKeys["o/r#52"] = true
	w.mu.Unlock()

	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}

	snap, err := store.LoadBoardCache(ctx)
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	var written state.PRCacheRecord
	found := false
	for _, r := range snap.PRs {
		if r.Repo == "o/r" && r.Number == 52 {
			written = r
			found = true
		}
	}
	if !found {
		t.Fatal("no PR row for o/r#52 in store")
	}
	if written.ReleaseTag != "" || written.ReleaseResolved {
		t.Fatalf("invalidation write-through must persist the resolved=false chip clear: %+v", written)
	}
	// The flat pull projections are still carried — the #911 skip only
	// gates the release columns.
	if written.State != "closed" || !written.Merged ||
		written.HeadSHA != "oldhead" || written.MergeCommitSHA != "oldmerge" {
		t.Fatalf("prData-less write-through blanked flat projections: %+v", written)
	}
}

// TestUpsertPRCacheInvalidationSkipSetIsMutexGuarded pins the #912 review
// fix: the releaseInvalidatedKeys skip-set read inside the store UpdatePR
// mutate callback (which runs under only the store-row lock, on the
// caller's goroutine) must be w.mu-guarded like every other access to the
// map — writes in applyBoardSnapshotLocked/fetchTags/ReleaseResync and the
// flush-time prune run on other goroutines. Without the lock, -race flags
// the concurrent read/write here (and the Go runtime can fatal-error on a
// concurrent map read+write).
func TestUpsertPRCacheInvalidationSkipSetIsMutexGuarded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	w := NewTaskWatcher(nil, nil, 0, WithBoardCache(store))

	storedPull := &PullInfo{
		Number: 52, Title: "T", State: "closed", Merged: true,
		HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
		MergedAt: "2026-01-02T03:04:05Z", UpdatedAt: "2026-01-02T03:04:05Z",
	}
	storedData, err := json.Marshal(prCacheEnvelope{Pull: storedPull})
	if err != nil {
		t.Fatalf("marshal stored envelope: %v", err)
	}
	if err := store.UpdatePR(ctx, "o/r", 52, func(*state.PRCacheRecord) state.PRCacheRecord {
		return state.PRCacheRecord{
			Repo: "o/r", Forge: boardCacheForge, Number: 52,
			State: "closed", Merged: true,
			HeadSHA: "oldhead", MergeCommitSHA: "oldmerge",
			ReleaseTag: "v1.2.3", ReleaseResolved: true,
			Data: storedData,
		}
	}); err != nil {
		t.Fatalf("seed store row: %v", err)
	}

	// Concurrent write-throughs against a goroutine churning the skip set
	// the way an in-flight release-invalidation flush would. Run under
	// -race: an unguarded read of w.releaseInvalidatedKeys inside the
	// mutate callback trips the race detector.
	done := make(chan struct{})
	var mutator sync.WaitGroup
	mutator.Add(1)
	go func() {
		defer mutator.Done()
		for {
			select {
			case <-done:
				return
			default:
			}
			w.mu.Lock()
			w.releaseInvalidatedKeys["o/r#52"] = true
			w.mu.Unlock()
			w.mu.Lock()
			delete(w.releaseInvalidatedKeys, "o/r#52")
			w.mu.Unlock()
		}
	}()

	const iters = 200
	for i := 0; i < iters; i++ {
		if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
			close(done)
			mutator.Wait()
			t.Fatalf("upsertPRCacheErr: %v", err)
		}
	}
	close(done)
	mutator.Wait()
}
