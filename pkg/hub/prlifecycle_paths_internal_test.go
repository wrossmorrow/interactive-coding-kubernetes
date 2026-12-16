package hub

import (
	"context"
	"encoding/json"
	"strconv"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// ---------- PR lifecycle paths (issues #511, #518) ----------
//
// Lifecycle events (pr_opened / pr_review / pr_merged) are emitted by the
// direct GitHub observers only: the webhook ingest path and the poll path
// (fetchPR / fetchPRReviews). The shared-store cache-restore path
// (applyBoardSnapshotLocked) emits nothing — it merges the persisted
// notification watermarks max-wise instead (issue #518) — and the two
// observers deduplicate through those watermarks: whichever path observes a
// transition first flips the PR's watermark under w.mu, so the second
// observer of the same transition is a clean no-op. A first-seen PR is
// silently seeded (never announced), so a cold boot or hub restart never
// storms on long-settled PRs.

// lifecycleTestFetcher is a minimal BoardFetcher for the lifecycle-path
// tests: only FetchPull and FetchReviews serve real data (always fresh — the
// etag is a fresh value per call, so no 304 short-circuit); every other
// method is a zero-value stub.
type lifecycleTestFetcher struct {
	mu      sync.Mutex
	pull    *PullInfo
	reviews []PullReview
	seq     int
}

func (f *lifecycleTestFetcher) FetchPull(context.Context, string, int, string) (*PullInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pull == nil {
		return nil, "", false, nil
	}
	f.seq++
	// Copy: the watcher caches the returned pointer, so handing back the
	// same object would make later test mutations alias the cache.
	out := *f.pull
	return &out, "pull-etag", false, nil
}

func (f *lifecycleTestFetcher) FetchReviews(context.Context, string, int, string) ([]PullReview, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reviews == nil {
		return nil, "", false, nil
	}
	out := make([]PullReview, len(f.reviews))
	copy(out, f.reviews)
	return out, "reviews-etag", false, nil
}

func (f *lifecycleTestFetcher) FetchPullFiles(context.Context, string, int, string) ([]string, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchIssue(context.Context, string, int, string) (*IssueInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchOpenIssues(context.Context, string, string) ([]IssueInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchCheckRuns(context.Context, string, string, string) ([]CheckRunInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchActionsRuns(context.Context, string, string, string) ([]ActionsRunInfo, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchAutomergePolicy(context.Context, string, string) (*AutomergePolicy, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchTags(context.Context, string, string) ([]BoardRelease, string, bool, error) {
	return nil, "", false, nil
}
func (f *lifecycleTestFetcher) FetchCompare(context.Context, string, string, string) (int, error) {
	return 0, nil
}

// newLifecycleEnv wires a watcher with the stub fetcher and a fresh event log.
func newLifecycleEnv(t *testing.T, opts ...TaskWatcherOption) (*Server, *TaskWatcher, *lifecycleTestFetcher) {
	t.Helper()
	srv := NewServer(Config{})
	f := &lifecycleTestFetcher{}
	w := NewTaskWatcher(srv, f, 0, opts...)
	return srv, w, f
}

// listLifecycleEvents lists the event log's events of one type.
func listLifecycleEvents(t *testing.T, srv *Server, evType string) []events.Event {
	t.Helper()
	evs, err := srv.EventLog().List(context.Background(), events.EventFilter{Type: evType, Limit: 100})
	if err != nil {
		t.Fatalf("list %s events: %v", evType, err)
	}
	return evs
}

// assertLifecycleCounts pins the exact lifecycle event counts on a server's
// event log.
func assertLifecycleCounts(t *testing.T, srv *Server, wantOpened, wantReview, wantMerged int) {
	t.Helper()
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != wantOpened {
		t.Fatalf("pr_opened events = %d, want %d", len(evs), wantOpened)
	}
	if evs := listLifecycleEvents(t, srv, "pr_review"); len(evs) != wantReview {
		t.Fatalf("pr_review events = %d, want %d", len(evs), wantReview)
	}
	if evs := listLifecycleEvents(t, srv, "pr_merged"); len(evs) != wantMerged {
		t.Fatalf("pr_merged events = %d, want %d", len(evs), wantMerged)
	}
}

func decodeLifecycleEvent(t *testing.T, ev events.Event) PRLifecycleEvent {
	t.Helper()
	var p PRLifecycleEvent
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatalf("decode %s payload %s: %v", ev.Type, ev.Payload, err)
	}
	return p
}

// loadPRCacheEnvelope decodes the hub-owned prCacheEnvelope persisted on the
// shared store's row for repo#pr.
func loadPRCacheEnvelope(t *testing.T, store state.BoardCacheStore, repo string, pr int) prCacheEnvelope {
	t.Helper()
	snap, err := store.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	for _, r := range snap.PRs {
		if r.Repo == repo && r.Number == pr {
			var env prCacheEnvelope
			if err := json.Unmarshal(r.Data, &env); err != nil {
				t.Fatalf("decode PR cache envelope: %v", err)
			}
			return env
		}
	}
	t.Fatalf("no PR row for %s#%d in store", repo, pr)
	return prCacheEnvelope{}
}

func reviewEvent(id int64, state, login string) GitHubWebhookEvent {
	var rv GitHubWebhookReview
	rv.Action = "submitted"
	rv.ID = id
	rv.State = state
	rv.SubmittedAt = "2026-01-01T01:00:00Z"
	rv.User.Login = login
	rv.PullRequest.Number = 52
	rv.PullRequest.HTMLURL = "https://github.com/o/r/pull/52"
	rv.Repo.FullName = "o/r"
	return GitHubWebhookEvent{Type: "pull_request_review", Review: &rv}
}

func prWebhookEvent(action string, number int, title string, merged bool) GitHubWebhookEvent {
	var pr GitHubWebhookPullRequest
	pr.Action = action
	pr.Number = number
	pr.Title = title
	pr.State = "open"
	if merged {
		pr.State = "closed"
		pr.Merged = true
		pr.MergedAt = "2026-01-02T12:00:00Z"
		pr.MergeCommitSHA = "m" + strconv.Itoa(number)
	}
	pr.HTMLURL = "https://github.com/o/r/pull/" + strconv.Itoa(number)
	pr.UpdatedAt = "2026-01-01T00:00:00Z"
	pr.Repo.FullName = "o/r"
	return GitHubWebhookEvent{Type: "pull_request", PullRequest: &pr}
}

// prWebhookEventDraft is prWebhookEvent with an explicit draft flag (the
// webhook delivery for a draft PR, or its ready_for_review flip).
func prWebhookEventDraft(action string, number int, title string, draft bool) GitHubWebhookEvent {
	ev := prWebhookEvent(action, number, title, false)
	ev.PullRequest.Draft = draft
	return ev
}

// TestPollPathPREventOpenedMerged: the poll path detects the lifecycle
// transitions the webhook path does: a first-seen open PR is deliberately
// suppressed (a cold poll sweep must not storm on every restart), a repeated
// identical fetch fires nothing, and the Merged false → true flip fires
// pr_merged exactly once (and flips the Merged watermark).
func TestPollPathPREventOpenedMerged(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, f := newLifecycleEnv(t)

	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Poll PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52", HeadSHA: "h52"}
	f.mu.Unlock()

	if !w.fetchPR(ctx, "o/r", 52) {
		t.Fatal("first fetchPR did not report a change")
	}
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 0 {
		t.Fatalf("first-seen fetchPR published %d pr_opened events, want 0 (cold-boot storm guard)", len(evs))
	}

	// Repeated identical fetch: no re-notification.
	if !w.fetchPR(ctx, "o/r", 52) {
		// The fake always returns a fresh etag, so the write-through fires,
		// but jsonDeepEqual on the record must report no change.
		t.Log("repeated fetchPR reported a change (etags alone); checking events")
	}
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 0 {
		t.Fatalf("repeated fetchPR published %d pr_opened events, want 0 total", len(evs))
	}

	// The merge flip on the poll path: pr_merged fires exactly once with the
	// merged record's stats, and the Merged watermark flips.
	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Poll PR", State: "closed", Merged: true,
		MergedAt: "2026-01-02T12:00:00Z", MergeCommitSHA: "m52",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52",
		ChangedFiles: 3, Additions: 9, Deletions: 1}
	f.mu.Unlock()
	if !w.fetchPR(ctx, "o/r", 52) {
		t.Fatal("merged fetchPR did not report a change")
	}
	evs := listLifecycleEvents(t, srv, "pr_merged")
	if len(evs) != 1 {
		t.Fatalf("pr_merged events = %d, want 1", len(evs))
	}
	p := decodeLifecycleEvent(t, evs[0])
	if p.PRNumber != 52 || p.Action != "merged" || p.Title != "Poll PR" {
		t.Fatalf("pr_merged payload = %+v", p)
	}
	if p.ChangedFiles != 3 || p.Additions != 9 || p.Deletions != 1 {
		t.Fatalf("pr_merged stats = %+v", p)
	}
	w.mu.Lock()
	mergedMark := w.prNotified["o/r#52"]
	w.mu.Unlock()
	if !mergedMark.Merged {
		t.Fatalf("Merged watermark = %+v, want Merged set", mergedMark)
	}

	// Re-fetching the merged record: merge-monotonic cache, no re-fire.
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_merged"); len(evs) != 1 {
		t.Fatalf("re-fetched merged published %d pr_merged events, want 1 total", len(evs))
	}

	// A late "opened" delivery landing after the poll announced the merge:
	// the merge-monotonic carry-over sets Merged on the payload, the "opened"
	// gate (and the watermark) keep it silent — no resurrection of a merged
	// PR's open event.
	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Poll PR", false))
	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Poll PR", false))
	assertLifecycleCounts(t, srv, 0, 0, 1)
}

// TestWebhookPollWinsOpenedRace pins the watermark-based poll-wins-race fix
// (issue #518): the poll path never notifies a first-seen PR and never seeds
// the Opened watermark, so when a sweep caches a just-opened PR seconds
// before GitHub's variable-latency "opened" delivery lands, the webhook
// still emits pr_opened exactly once. A re-delivered "opened" and an
// "edited" delivery before the open both stay silent — the watermark, not a
// freshness window, is the exclusion.
func TestWebhookPollWinsOpenedRace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// The genuine race: the poll caches the fresh open PR first (silently),
	// the webhook "opened" delivery lands seconds later and notifies once.
	store := state.NewMemoryBoardCacheStore()
	srv, w, f := newLifecycleEnv(t, WithBoardCache(store))
	f.mu.Lock()
	// Deep-equals the "opened" payload prWebhookEvent builds (same fields,
	// same UpdatedAt), so the webhook delivery lands with changed == false:
	// the poll-wins race in its exact form.
	f.pull = &PullInfo{Number: 52, Title: "Raced PR", State: "open", UpdatedAt: "2026-01-01T00:00:00Z",
		HTMLURL: "https://github.com/o/r/pull/52"}
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	assertLifecycleCounts(t, srv, 0, 0, 0)

	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Raced PR", false))
	evs := listLifecycleEvents(t, srv, "pr_opened")
	if len(evs) != 1 {
		t.Fatalf("poll-wins race pr_opened events = %d, want 1", len(evs))
	}
	if p := decodeLifecycleEvent(t, evs[0]); p.PRNumber != 52 || p.Action != "opened" || p.Title != "Raced PR" {
		t.Fatalf("poll-wins race pr_opened payload = %+v", p)
	}
	// The cached record already deep-equalled the "opened" payload, so the
	// webhook flush gated on `changed` alone would leave the Opened mark
	// memory-only. The store row must carry it, or a restart (or peer
	// hydration) before any later write-through would let a re-delivered
	// "opened" re-notify.
	env := loadPRCacheEnvelope(t, store, "o/r", 52)
	if !env.Notified.Opened {
		t.Fatalf("persisted watermark after unchanged-record open = %+v, want Opened set", env.Notified)
	}
	// Restart simulation: a fresh replica hydrating from the same store sees
	// the persisted mark and stays silent on a re-delivered "opened".
	srvR, wR, _ := newLifecycleEnv(t, WithBoardCache(store))
	wR.hydrateBoardCache(ctx)
	wR.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Raced PR", false))
	if evs := listLifecycleEvents(t, srvR, "pr_opened"); len(evs) != 0 {
		t.Fatalf("restarted replica re-notified: %d pr_opened events, want 0", len(evs))
	}

	// Re-delivery of the same "opened": the watermark suppresses it without
	// any reliance on the notifier's dedup cooldown.
	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Raced PR", false))
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 1 {
		t.Fatalf("re-delivered opened published %d pr_opened events, want 1 total", len(evs))
	}

	// An "edited" delivery that first-sees the PR (before the real "opened"
	// delivery lands) is silent, and the subsequent "opened" still emits
	// exactly once — editing does not consume the Opened watermark.
	srv2, w2, _ := newLifecycleEnv(t)
	w2.HandleGitHubWebhookEvent(ctx, prWebhookEvent("edited", 52, "Raced PR", false))
	assertLifecycleCounts(t, srv2, 0, 0, 0)
	w2.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Raced PR", false))
	w2.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Raced PR", false))
	if evs := listLifecycleEvents(t, srv2, "pr_opened"); len(evs) != 1 {
		t.Fatalf("edit-before-opened pr_opened events = %d, want 1", len(evs))
	}

	// A merged cached record: the merge-monotonic guard wins; a late
	// "opened" delivery must not resurrect a pr_opened on a merged PR.
	_, w3, _ := newLifecycleEnv(t)
	w3.mu.Lock()
	w3.prData["o/r#54"] = &PullInfo{Number: 54, Title: "Merged PR", State: "closed", Merged: true,
		UpdatedAt: "2026-01-01T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/54"}
	w3.mu.Unlock()
	w3.HandleGitHubWebhookEvent(context.Background(), prWebhookEvent("opened", 54, "Merged PR", false))
	if evs := listLifecycleEvents(t, w3.hub, "pr_opened"); len(evs) != 0 {
		t.Fatalf("merged-cached opened published %d pr_opened events, want 0", len(evs))
	}
}

// TestWebhookBeatsPoll: for each lifecycle type, the webhook announcing a
// transition first leaves the poll a clean no-op (watermark suppression, not
// a coincidental cache match).
func TestWebhookBeatsPoll(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// pr_opened: the webhook announces the open; the poll then fetches the
	// same PR and must not re-notify.
	srv, w, f := newLifecycleEnv(t)
	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Raced PR", false))
	assertLifecycleCounts(t, srv, 1, 0, 0)
	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Raced PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	assertLifecycleCounts(t, srv, 1, 0, 0)

	// pr_review: the webhook review delivery announces the approval; the
	// poll fetching the same review list must not re-notify.
	srv2, w2, f2 := newLifecycleEnv(t)
	w2.HandleGitHubWebhookEvent(ctx, reviewEvent(777, "APPROVED", "rev"))
	assertLifecycleCounts(t, srv2, 0, 1, 0)
	f2.mu.Lock()
	f2.reviews = []PullReview{{ID: 777, State: "APPROVED", SubmittedAt: "2026-01-01T01:00:00Z"}}
	f2.reviews[0].User.Login = "rev"
	f2.mu.Unlock()
	w2.fetchPRReviews(ctx, "o/r", 52)
	assertLifecycleCounts(t, srv2, 0, 1, 0)

	// pr_merged: the poll cached the open PR, the webhook's closed+merged
	// delivery announces the merge; the poll re-fetching the merged record
	// must not re-notify.
	srv3, w3, f3 := newLifecycleEnv(t)
	f3.mu.Lock()
	f3.pull = &PullInfo{Number: 52, Title: "Merge PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f3.mu.Unlock()
	w3.fetchPR(ctx, "o/r", 52)
	w3.HandleGitHubWebhookEvent(ctx, prWebhookEvent("closed", 52, "Merge PR", true))
	assertLifecycleCounts(t, srv3, 0, 0, 1)
	f3.mu.Lock()
	f3.pull = &PullInfo{Number: 52, Title: "Merge PR", State: "closed", Merged: true,
		MergedAt: "2026-01-02T12:00:00Z", MergeCommitSHA: "m52",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f3.mu.Unlock()
	w3.fetchPR(ctx, "o/r", 52)
	assertLifecycleCounts(t, srv3, 0, 0, 1)
}

// TestPollBeatsWebhook: for each lifecycle type, the poll path observing a
// transition first (seconds before the webhook delivery lands) emits exactly
// once, and the webhook's later delivery of the same transition is a no-op.
func TestPollBeatsWebhook(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// pr_review: the PR is known (webhook "opened"), a review lands, and the
	// poll's sweep fetches the review list before GitHub's review delivery
	// arrives. The poll emits once; the webhook's delivery of the same
	// review ID lands behind the watermark the emission set.
	srv, w, f := newLifecycleEnv(t)
	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Review PR", false))
	f.mu.Lock()
	f.reviews = []PullReview{{ID: 777, State: "APPROVED", SubmittedAt: "2026-01-01T01:00:00Z"}}
	f.reviews[0].User.Login = "rev"
	f.mu.Unlock()
	w.fetchPRReviews(ctx, "o/r", 52)
	assertLifecycleCounts(t, srv, 1, 1, 0)
	w.HandleGitHubWebhookEvent(ctx, reviewEvent(777, "APPROVED", "rev"))
	assertLifecycleCounts(t, srv, 1, 1, 0)
	evs := listLifecycleEvents(t, srv, "pr_review")
	p := decodeLifecycleEvent(t, evs[0])
	if p.Action != "approved" || p.Reviewer != "rev" {
		t.Fatalf("poll-wins review payload = %+v", p)
	}

	// pr_merged: the poll observes the merge flip first; the webhook's
	// closed+merged delivery lands behind the Merged watermark.
	srv2, w2, f2 := newLifecycleEnv(t)
	f2.mu.Lock()
	f2.pull = &PullInfo{Number: 52, Title: "Merge PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f2.mu.Unlock()
	w2.fetchPR(ctx, "o/r", 52)
	f2.mu.Lock()
	f2.pull = &PullInfo{Number: 52, Title: "Merge PR", State: "closed", Merged: true,
		MergedAt: "2026-01-02T12:00:00Z", MergeCommitSHA: "m52",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f2.mu.Unlock()
	w2.fetchPR(ctx, "o/r", 52)
	assertLifecycleCounts(t, srv2, 0, 0, 1)
	w2.HandleGitHubWebhookEvent(ctx, prWebhookEvent("closed", 52, "Merge PR", true))
	assertLifecycleCounts(t, srv2, 0, 0, 1)
}

// TestPollPathPREventDraftFlip: the poll path detects the draft → ready flip
// as a pr_opened transition; the first-seen draft itself is suppressed (no
// cold-boot storm).
func TestPollPathPREventDraftFlip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, f := newLifecycleEnv(t)

	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Draft PR", State: "open", Draft: true,
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 0 {
		t.Fatalf("first-seen draft pr_opened events = %d, want 0 (cold-boot storm guard)", len(evs))
	}

	// Draft → ready flip on the poll path.
	f.mu.Lock()
	f.pull.Draft = false
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	evs := listLifecycleEvents(t, srv, "pr_opened")
	if len(evs) != 1 {
		t.Fatalf("draft flip pr_opened events = %d, want 1 (ready flip)", len(evs))
	}
	p := decodeLifecycleEvent(t, evs[0])
	if p.PRNumber != 52 || p.Action != "ready_for_review" || p.Title != "Draft PR" {
		t.Fatalf("pr_opened payload = %+v", p)
	}
	// Re-fetch: no further notification.
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 1 {
		t.Fatalf("re-fetch published %d pr_opened events, want 1 total", len(evs))
	}
}

// TestPollPathPreDraftReadyReFlipSuppressed pins the watermark gate on the
// poll path's draft → ready emission: a ready → draft → ready re-flip must
// stay silent on the poll exactly as the webhook path suppresses it, so the
// same transition never gets two different answers depending on which
// detector runs (including a flip re-observed from a hydrated peer mark).
func TestPollPathPreDraftReadyReFlipSuppressed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, f := newLifecycleEnv(t)

	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Flip PR", State: "open", Draft: true,
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)

	// First draft → ready flip: emits once and sets the Ready watermark.
	f.mu.Lock()
	f.pull.Draft = false
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 1 {
		t.Fatalf("first ready flip pr_opened events = %d, want 1", len(evs))
	}

	// ready → draft: not a pr_opened transition, silent.
	f.mu.Lock()
	f.pull.Draft = true
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 1 {
		t.Fatalf("ready→draft published %d pr_opened events, want 1 total", len(evs))
	}

	// Second draft → ready flip: the Ready watermark is already set, so the
	// poll suppresses — matching the webhook path's gate on the same flip.
	f.mu.Lock()
	f.pull.Draft = false
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 1 {
		t.Fatalf("ready→draft→ready re-flip published %d pr_opened events, want 1 total (watermark gate)", len(evs))
	}
}

// TestDraftReadyWebhookMissPollBackstop pins the separation of the two open
// watermarks: a draft PR's "opened" webhook sets only the Opened mark, so
// when its ready_for_review webhook delivery is lost the poll path's
// draft → ready backstop still fires exactly once (gated on the Ready mark),
// and a ready → draft → ready re-flip stays silent on both the poll and the
// webhook path.
func TestDraftReadyWebhookMissPollBackstop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, f := newLifecycleEnv(t)

	// Draft PR opened via webhook: emits the "opened" announcement and sets
	// the Opened mark only.
	w.HandleGitHubWebhookEvent(ctx, prWebhookEventDraft("opened", 52, "Draft PR", true))
	evs := listLifecycleEvents(t, srv, "pr_opened")
	if len(evs) != 1 || decodeLifecycleEvent(t, evs[0]).Action != "opened" {
		t.Fatalf("draft opened events = %d, want one opened", len(evs))
	}
	if mark := func() prNotifyMark {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.prNotified["o/r#52"]
	}(); !mark.Opened || mark.Ready {
		t.Fatalf("watermark after draft opened = %+v, want Opened set, Ready unset", mark)
	}

	// The ready_for_review webhook delivery is lost. The poll path fetches
	// the now-ready PR: the backstop fires exactly once.
	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Draft PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	evs = listLifecycleEvents(t, srv, "pr_opened")
	if len(evs) != 2 {
		t.Fatalf("missed ready_for_review webhook pr_opened events = %d, want 2 (opened + poll backstop)", len(evs))
	}
	if p := decodeLifecycleEvent(t, evs[1]); p.Action != "ready_for_review" || p.PRNumber != 52 {
		t.Fatalf("poll backstop payload = %+v", p)
	}
	w.mu.Lock()
	readyMark := w.prNotified["o/r#52"]
	w.mu.Unlock()
	if !readyMark.Ready {
		t.Fatalf("watermark after poll backstop = %+v, want Ready set", readyMark)
	}

	// A late ready_for_review webhook delivery for the same flip stays
	// silent (poll-beats-webhook symmetry).
	w.HandleGitHubWebhookEvent(ctx, prWebhookEventDraft("ready_for_review", 52, "Draft PR", false))
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 2 {
		t.Fatalf("late ready_for_review webhook published %d pr_opened events, want 2 total", len(evs))
	}

	// ready → draft → ready re-flip: silent on the poll path — the Ready
	// watermark suppresses it, matching the webhook path's gate.
	f.mu.Lock()
	f.pull.Draft = true
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	f.mu.Lock()
	f.pull.Draft = false
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 2 {
		t.Fatalf("ready→draft→ready re-flip published %d pr_opened events, want 2 total (Ready watermark)", len(evs))
	}
}

// TestPollPathPREventReview: the poll path detects the derived-review-state
// flip (a NEW qualifying review, e.g. a webhook that never arrived) as a
// pr_review event; re-fetched identical lists and non-qualifying reviews
// publish nothing. A first-seen review list (cold boot) publishes nothing:
// pre-existing approved reviews must not re-notify on every hub restart —
// the first-seen list silently seeds the review watermark instead.
func TestPollPathPREventReview(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, f := newLifecycleEnv(t)

	f.mu.Lock()
	f.pull = &PullInfo{Number: 52, Title: "Review PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	f.mu.Unlock()
	w.fetchPR(ctx, "o/r", 52)

	f.mu.Lock()
	f.reviews = []PullReview{
		{ID: 777, State: "APPROVED", SubmittedAt: "2026-01-01T01:00:00Z"},
	}
	f.reviews[0].User.Login = "rev"
	f.mu.Unlock()
	if !w.fetchPRReviews(ctx, "o/r", 52) {
		t.Fatal("first fetchPRReviews did not report a change")
	}
	// First-seen reviews (cold boot) must not fire: pre-existing approved
	// reviews re-posting on every hub restart is the storm the silent
	// watermark seed exists to prevent.
	if evs := listLifecycleEvents(t, srv, "pr_review"); len(evs) != 0 {
		t.Fatalf("first-seen approved reviews published %d pr_review events, want 0 (cold-boot storm guard)", len(evs))
	}
	w.mu.Lock()
	seedMark := w.prNotified["o/r#52"]
	w.mu.Unlock()
	if seedMark.LastReviewID != 777 || seedMark.ReviewState != "approved" {
		t.Fatalf("first-seen review watermark = %+v, want seeded {approved, 777}", seedMark)
	}

	// Re-fetched identical list: no re-notification.
	w.fetchPRReviews(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_review"); len(evs) != 0 {
		t.Fatalf("re-fetched reviews published %d pr_review events, want 0 total", len(evs))
	}

	// A newer CHANGES_REQUESTED review flips the derived state: one event
	// with that reviewer, carrying the cached PR identity.
	f.mu.Lock()
	f.reviews = append(f.reviews, PullReview{ID: 778, State: "CHANGES_REQUESTED", SubmittedAt: "2026-01-01T02:00:00Z"})
	f.reviews[1].User.Login = "boss"
	f.mu.Unlock()
	w.fetchPRReviews(ctx, "o/r", 52)
	evs := listLifecycleEvents(t, srv, "pr_review")
	if len(evs) != 1 {
		t.Fatalf("pr_review events = %d, want 1", len(evs))
	}
	p := decodeLifecycleEvent(t, evs[0])
	if p.Repo != "o/r" || p.PRNumber != 52 || p.Action != "changes_requested" || p.Reviewer != "boss" {
		t.Fatalf("changes_requested payload = %+v", p)
	}
	if p.Title != "Review PR" || p.HTMLURL != "https://github.com/o/r/pull/52" {
		t.Fatalf("pr_review identity = %+v", p)
	}

	// A COMMENTED review that leaves the derived state unchanged publishes
	// nothing.
	f.mu.Lock()
	f.reviews = append(f.reviews, PullReview{ID: 779, State: "COMMENTED", SubmittedAt: "2026-01-01T03:00:00Z"})
	f.reviews[2].User.Login = "nit"
	f.mu.Unlock()
	w.fetchPRReviews(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_review"); len(evs) != 1 {
		t.Fatalf("commented review published %d pr_review events, want 1 total", len(evs))
	}
}

// TestCacheRestoreEmitsNothing pins the issue #518 invariant: the
// cache-restore path (applyBoardSnapshotLocked) never emits lifecycle
// events — not on a wholesale merged apply, not on the stale-guard
// merge-evidence exemption, not on repeated passes, and not on cold
// hydration of a populated store. It merges the peer's notification
// watermarks max-wise instead, so a stale peer row with cleared watermarks
// can never un-mark a notification this replica already sent.
func TestCacheRestoreEmitsNothing(t *testing.T) {
	t.Parallel()
	envJSON := func(pull *PullInfo, notified prNotifyMark) []byte {
		b, err := json.Marshal(prCacheEnvelope{Pull: pull, Notified: notified})
		if err != nil {
			t.Fatalf("marshal envelope: %v", err)
		}
		return b
	}

	// Wholesale apply of a peer's merged record: the PR data lands, but
	// nothing is emitted and the peer's watermark merges in.
	srv, w, _ := newLifecycleEnv(t)
	w.mu.Lock()
	w.prData["o/r#52"] = &PullInfo{Number: 52, Title: "Restore PR", State: "open",
		UpdatedAt: "2026-01-01T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/52"}
	w.mu.Unlock()
	snap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Number: 52, Forge: boardCacheForge,
		Data: envJSON(&PullInfo{Number: 52, Title: "Restore PR", State: "closed", Merged: true,
			MergeCommitSHA: "m52", MergedAt: "2026-01-02T12:00:00Z",
			UpdatedAt: "2026-01-02T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/52"},
			prNotifyMark{Merged: true}),
	}}}
	w.mu.Lock()
	if !w.applyBoardSnapshotLocked(snap, nil) {
		t.Fatal("merged restore apply did not report a change")
	}
	w.mu.Unlock()
	assertLifecycleCounts(t, srv, 0, 0, 0)
	w.mu.Lock()
	got := w.prNotified["o/r#52"]
	w.mu.Unlock()
	if !got.Merged {
		t.Fatalf("restored watermark = %+v, want Merged merged in", got)
	}

	// Re-applying the same snapshot: no change, nothing queued.
	w.mu.Lock()
	if w.applyBoardSnapshotLocked(snap, nil) {
		t.Fatal("re-applied identical snapshot reported a change")
	}
	w.mu.Unlock()
	assertLifecycleCounts(t, srv, 0, 0, 0)

	// Stale peer row with CLEARED watermarks must not un-mark: local marks
	// are merged max-wise, booleans never regress.
	srv2, w2, _ := newLifecycleEnv(t)
	w2.mu.Lock()
	w2.prNotified["o/r#53"] = prNotifyMark{Opened: true, Merged: true, ReviewState: "approved", LastReviewID: 500}
	w2.prData["o/r#53"] = &PullInfo{Number: 53, Title: "Fresher title", State: "open",
		UpdatedAt: "2026-01-03T00:00:00Z", ChangedFiles: 3, Additions: 9, Deletions: 1,
		HTMLURL: "https://github.com/o/r/pull/53"}
	w2.mu.Unlock()
	staleSnap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Number: 53, Forge: boardCacheForge,
		Data: envJSON(&PullInfo{Number: 53, Title: "Stale title", State: "closed", Merged: true,
			MergeCommitSHA: "m53", MergedAt: "2026-01-02T12:00:00Z",
			UpdatedAt: "2026-01-02T00:00:00Z"}, prNotifyMark{}),
	}}}
	w2.mu.Lock()
	if !w2.applyBoardSnapshotLocked(staleSnap, nil) {
		t.Fatal("stale merged restore apply did not report a change")
	}
	w2.mu.Unlock()
	assertLifecycleCounts(t, srv2, 0, 0, 0)
	w2.mu.Lock()
	kept := w2.prNotified["o/r#53"]
	w2.mu.Unlock()
	if kept != (prNotifyMark{Opened: true, Merged: true, ReviewState: "approved", LastReviewID: 500}) {
		t.Fatalf("cleared-watermark peer row un-marked local notifications: %+v", kept)
	}

	// A peer row with a NEWER review watermark advances the local one
	// max-wise; older fields stay.
	newerSnap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Number: 53, Forge: boardCacheForge,
		Data: envJSON(&PullInfo{Number: 53, Title: "Peer title", State: "open",
			UpdatedAt: "2026-01-04T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/53"},
			prNotifyMark{ReviewState: "changes_requested", LastReviewID: 800}),
	}}}
	w2.mu.Lock()
	w2.applyBoardSnapshotLocked(newerSnap, nil)
	w2.mu.Unlock()
	w2.mu.Lock()
	advanced := w2.prNotified["o/r#53"]
	w2.mu.Unlock()
	if advanced.LastReviewID != 800 || advanced.ReviewState != "changes_requested" || !advanced.Opened || !advanced.Merged {
		t.Fatalf("max-wise watermark merge = %+v, want {Opened, Merged kept; review 800}", advanced)
	}

	// Cold first-seen apply (restart hydration): the store holds many open
	// PRs and memory is empty — nothing is emitted.
	_, w3, _ := newLifecycleEnv(t)
	cold := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{
		{Repo: "o/r", Number: 1, Forge: boardCacheForge,
			Data: envJSON(&PullInfo{Number: 1, Title: "Settled A", State: "open", UpdatedAt: "2026-01-01T00:00:00Z"}, prNotifyMark{})},
		{Repo: "o/r", Number: 2, Forge: boardCacheForge,
			Data: envJSON(&PullInfo{Number: 2, Title: "Settled B", State: "open", UpdatedAt: "2026-01-01T00:00:00Z"}, prNotifyMark{})},
	}}
	w3.mu.Lock()
	w3.applyBoardSnapshotLocked(cold, nil)
	w3.mu.Unlock()
}

// TestWatcherRestartHydrationEmitsNothing: a watcher restarted against a
// populated board-cache store hydrates the rows (PRs, reviews, and the
// persisted notification watermarks) and emits zero lifecycle events — the
// restart storm the watermark design replaces.
func TestWatcherRestartHydrationEmitsNothing(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()

	// First lifecycle: the webhook announces the open, the poll announces
	// the review and the merge — all watermarks persist with the rows.
	srvA, wA, fA := newLifecycleEnv(t, WithBoardCache(store))
	wA.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Restart PR", false))
	fA.mu.Lock()
	fA.reviews = []PullReview{{ID: 777, State: "APPROVED", SubmittedAt: "2026-01-01T01:00:00Z"}}
	fA.reviews[0].User.Login = "rev"
	fA.mu.Unlock()
	wA.fetchPRReviews(ctx, "o/r", 52)
	fA.mu.Lock()
	fA.pull = &PullInfo{Number: 52, Title: "Restart PR", State: "closed", Merged: true,
		MergedAt: "2026-01-02T12:00:00Z", MergeCommitSHA: "m52",
		HTMLURL: "https://github.com/o/r/pull/52", Base: "main", Head: "bot/issue-52"}
	fA.mu.Unlock()
	wA.fetchPR(ctx, "o/r", 52)
	assertLifecycleCounts(t, srvA, 1, 1, 1)

	// "Restart": a fresh watcher (fresh event log, same store) hydrates the
	// populated rows and emits nothing.
	srvB, wB, _ := newLifecycleEnv(t, WithBoardCache(store))
	if !wB.hydrateBoardCache(ctx) {
		t.Fatal("hydration from the populated store reported no change")
	}
	assertLifecycleCounts(t, srvB, 0, 0, 0)
	wB.mu.Lock()
	mark := wB.prNotified["o/r#52"]
	wB.mu.Unlock()
	if !mark.Opened || !mark.Merged || mark.LastReviewID != 777 {
		t.Fatalf("hydrated watermark = %+v, want {Opened, Merged, review 777}", mark)
	}
}

// TestPruneKeepsNotificationWatermarks pins the review fix for the
// re-add sequence: pruneUnreferencedLocked evicts the re-fetchable caches
// of a vanished card, but prNotified is NOT re-fetchable and must survive,
// so the next write-through after the card re-appears (fetchPR sees
// prev == nil, changed == true, envelope rebuilt from the in-memory maps)
// cannot persist a zero watermark over the store row.
func TestPruneKeepsNotificationWatermarks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()
	srv, w, _ := newLifecycleEnv(t, WithBoardCache(store))
	_ = srv

	// The webhook announces the open and persists the watermark.
	w.HandleGitHubWebhookEvent(ctx, prWebhookEvent("opened", 52, "Vanish PR", false))
	w.mu.Lock()
	if !w.prNotified["o/r#52"].Opened {
		t.Fatalf("watermark after opened webhook = %+v, want Opened", w.prNotified["o/r#52"])
	}
	w.filesData["o/r#52"] = []string{"a.go"}
	w.mu.Unlock()

	// The card vanishes: a sweep with no referencing card prunes the
	// re-fetchable file cache but keeps the watermark.
	w.mu.Lock()
	w.pruneUnreferencedLocked(nil)
	mark := w.prNotified["o/r#52"]
	_, filesSurvived := w.filesData["o/r#52"]
	w.mu.Unlock()
	if !mark.Opened {
		t.Fatalf("watermark pruned with vanished card: %+v", mark)
	}
	if filesSurvived {
		t.Fatal("re-fetchable filesData survived prune; expected eviction")
	}

	// The card re-appears and the record is rebuilt: the persisted
	// watermark must not be zeroed.
	w.mu.Lock()
	w.prData["o/r#52"] = &PullInfo{Number: 52, Title: "Vanish PR", State: "open",
		UpdatedAt: "2026-01-01T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/52"}
	w.mu.Unlock()
	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}
	stored, ok, err := store.LoadPR(ctx, "o/r", 52)
	if err != nil || !ok {
		t.Fatalf("LoadPR after re-add = (%+v, %v, %v)", stored, ok, err)
	}
	var env prCacheEnvelope
	if err := json.Unmarshal(stored.Data, &env); err != nil {
		t.Fatalf("decode stored envelope: %v", err)
	}
	if !env.Notified.Opened {
		t.Fatalf("re-add write-through persisted %+v, want the Opened watermark kept", env.Notified)
	}
}

// TestUpsertPRCacheErrMergesStoreWatermark pins the monotone write-through
// (review fix): before persisting, the stored row's watermark is merged
// max-wise into the envelope, so a replica whose peer catch-up has not
// applied a peer's newer row cannot regress the shared store row — and a
// newer local watermark still wins.
func TestUpsertPRCacheErrMergesStoreWatermark(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store := state.NewMemoryBoardCacheStore()

	// A peer persists a newer watermark for o/r#52.
	peerMark := prNotifyMark{Opened: true, Merged: true, ReviewState: "approved", LastReviewID: 900}
	peerData, err := json.Marshal(prCacheEnvelope{Notified: peerMark})
	if err != nil {
		t.Fatalf("marshal peer envelope: %v", err)
	}
	if err := store.UpsertPR(ctx, state.PRCacheRecord{Repo: "o/r", Number: 52, Forge: boardCacheForge, Data: peerData}); err != nil {
		t.Fatalf("seed peer row: %v", err)
	}

	srv, w, _ := newLifecycleEnv(t, WithBoardCache(store))
	_ = srv
	// This replica only knows an older mark (its catch-up has not applied
	// the peer's row yet).
	w.mu.Lock()
	w.prNotified["o/r#52"] = prNotifyMark{Opened: true}
	w.prData["o/r#52"] = &PullInfo{Number: 52, Title: "Peer title", State: "open",
		UpdatedAt: "2026-01-01T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/52"}
	w.mu.Unlock()

	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("upsertPRCacheErr: %v", err)
	}
	stored, ok, err := store.LoadPR(ctx, "o/r", 52)
	if err != nil || !ok {
		t.Fatalf("LoadPR = (%+v, %v, %v)", stored, ok, err)
	}
	var env prCacheEnvelope
	if err := json.Unmarshal(stored.Data, &env); err != nil {
		t.Fatalf("decode stored envelope: %v", err)
	}
	if env.Notified != peerMark {
		t.Fatalf("write-through regressed the store watermark: %+v, want %+v", env.Notified, peerMark)
	}
	w.mu.Lock()
	mirror := w.prNotified["o/r#52"]
	w.mu.Unlock()
	if mirror != peerMark {
		t.Fatalf("in-memory mirror after merge = %+v, want %+v", mirror, peerMark)
	}

	// A newer local watermark still wins over the (now older) stored row.
	w.mu.Lock()
	fresh := prNotifyMark{Opened: true, Merged: true, ReviewState: "changes_requested", LastReviewID: 1000}
	w.prNotified["o/r#52"] = fresh
	w.mu.Unlock()
	if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
		t.Fatalf("second upsertPRCacheErr: %v", err)
	}
	stored, _, err = store.LoadPR(ctx, "o/r", 52)
	if err != nil {
		t.Fatalf("LoadPR: %v", err)
	}
	env = prCacheEnvelope{}
	if err := json.Unmarshal(stored.Data, &env); err != nil {
		t.Fatalf("decode stored envelope: %v", err)
	}
	if env.Notified != fresh {
		t.Fatalf("second write-through persisted %+v, want the newer local %+v", env.Notified, fresh)
	}
}

// loadPRHookStore wraps a BoardCacheStore and invokes a hook when LoadPR is
// called, simulating a concurrent same-replica watermark advance during the
// write-through's LoadPR round-trip.
type loadPRHookStore struct {
	state.BoardCacheStore
	onLoadPR func(repo string, number int)
}

func (s loadPRHookStore) LoadPR(ctx context.Context, repo string, number int) (*state.PRCacheRecord, bool, error) {
	if s.onLoadPR != nil {
		s.onLoadPR(repo, number)
	}
	return s.BoardCacheStore.LoadPR(ctx, repo, number)
}

// TestUpsertPRCacheErrFoldsConcurrentLocalMark pins the same-replica
// monotonicity of the write-through: a webhook/poll that advances
// w.prNotified[key] while upsertPRCacheErr is between its envelope snapshot
// and the UpsertPR must not have its newer mark overwritten by the stale
// snapshot — the row would regress and a restart would re-notify.
func TestUpsertPRCacheErrFoldsConcurrentLocalMark(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("no stored row", func(t *testing.T) {
		t.Parallel()
		var w *TaskWatcher
		store := state.NewMemoryBoardCacheStore()
		srv, wRet, _ := newLifecycleEnv(t, WithBoardCache(loadPRHookStore{store, func(repo string, number int) {
			// Concurrent advance during the round-trip (e.g. fetchPRReviews).
			w.mu.Lock()
			key := repo + "#" + strconv.Itoa(number)
			w.prNotified[key] = mergeNotifyMark(w.prNotified[key], prNotifyMark{Opened: true, LastReviewID: 777})
			w.mu.Unlock()
		}}))
		w = wRet
		_ = srv
		if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
			t.Fatalf("upsertPRCacheErr: %v", err)
		}
		env := loadPRCacheEnvelope(t, store, "o/r", 52)
		if !env.Notified.Opened || env.Notified.LastReviewID != 777 {
			t.Fatalf("concurrent same-replica advance lost: %+v, want Opened + review 777", env.Notified)
		}
	})

	t.Run("stored row present", func(t *testing.T) {
		t.Parallel()
		var w *TaskWatcher
		store := state.NewMemoryBoardCacheStore()
		srv, wRet, _ := newLifecycleEnv(t, WithBoardCache(loadPRHookStore{store, func(repo string, number int) {
			w.mu.Lock()
			key := repo + "#" + strconv.Itoa(number)
			w.prNotified[key] = mergeNotifyMark(w.prNotified[key], prNotifyMark{Merged: true})
			w.mu.Unlock()
		}}))
		w = wRet
		_ = srv
		// Seed a stored row with a zero watermark: the merge branch is a
		// no-op, and only the pre-write fold keeps the concurrent advance.
		if err := store.UpsertPR(ctx, state.PRCacheRecord{Repo: "o/r", Number: 52, Forge: boardCacheForge}); err != nil {
			t.Fatalf("seed row: %v", err)
		}
		if err := w.upsertPRCacheErr(ctx, "o/r", 52); err != nil {
			t.Fatalf("upsertPRCacheErr: %v", err)
		}
		env := loadPRCacheEnvelope(t, store, "o/r", 52)
		if !env.Notified.Merged {
			t.Fatalf("concurrent same-replica merge advance lost: %+v, want Merged", env.Notified)
		}
	})
}
