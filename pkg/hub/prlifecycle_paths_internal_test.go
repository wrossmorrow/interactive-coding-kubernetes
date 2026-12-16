package hub

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// ---------- Poll / cache-restore PR lifecycle transitions (issue #511) ----------
//
// The webhook ingest path detects pr_opened / pr_review / pr_merged
// transitions, but the same transitions also land via the poll path (fetchPR
// / fetchPRReviews) and the shared-store cache-restore path
// (applyBoardSnapshotLocked). These tests pin that a webhook miss does not
// swallow the lifecycle event: each non-webhook path detects the same
// old-vs-new transitions, exactly once per transition, with no double-fire
// when both a webhook and a poll observe the same record.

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

func decodeLifecycleEvent(t *testing.T, ev events.Event) PRLifecycleEvent {
	t.Helper()
	var p PRLifecycleEvent
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatalf("decode %s payload %s: %v", ev.Type, ev.Payload, err)
	}
	return p
}

// TestPollPathPREventOpenedMerged: the poll path detects the lifecycle
// transitions the webhook path does: a first-seen open PR is deliberately
// suppressed (a cold poll sweep must not storm on every restart), a repeated
// identical fetch fires nothing, and the Merged false → true flip fires
// pr_merged exactly once.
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
	// merged record's stats.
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

	// Re-fetching the merged record: merge-monotonic cache, no re-fire.
	w.fetchPR(ctx, "o/r", 52)
	if evs := listLifecycleEvents(t, srv, "pr_merged"); len(evs) != 1 {
		t.Fatalf("re-fetched merged published %d pr_merged events, want 1 total", len(evs))
	}

	// A webhook "opened" delivery landing after the poll pre-populated the
	// cache must NOT double-notify: the webhook's prev != nil suppression
	// plus the poll's cached record = zero duplicate notifications (the
	// first-seen open itself was never announced by the poll).
	w.HandleGitHubWebhookEvent(ctx, GitHubWebhookEvent{Type: "pull_request", PullRequest: &GitHubWebhookPullRequest{
		Action: "opened", Number: 52, Title: "Poll PR", State: "open",
		HTMLURL: "https://github.com/o/r/pull/52", UpdatedAt: "2026-01-03T00:00:00Z",
	}})
	w.HandleGitHubWebhookEvent(ctx, GitHubWebhookEvent{Type: "pull_request", PullRequest: &GitHubWebhookPullRequest{
		Action: "opened", Number: 52, Title: "Poll PR", State: "open", Draft: false,
		HTMLURL: "https://github.com/o/r/pull/52", UpdatedAt: "2026-01-01T00:00:00Z",
	}})
	if evs := listLifecycleEvents(t, srv, "pr_opened"); len(evs) != 0 {
		t.Fatalf("webhook opened after poll fired %d pr_opened events, want 0 total", len(evs))
	}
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

// TestPollPathPREventReview: the poll path detects the derived-review-state
// flip (a NEW qualifying review, e.g. a webhook that never arrived) as a
// pr_review event; re-fetched identical lists and non-qualifying reviews
// publish nothing. A first-seen review list (cold boot) publishes nothing:
// pre-existing approved reviews must not re-notify on every hub restart.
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
	// reviews re-posting on every hub restart is the storm the pr_opened
	// prev != nil guard exists to prevent.
	if evs := listLifecycleEvents(t, srv, "pr_review"); len(evs) != 0 {
		t.Fatalf("first-seen approved reviews published %d pr_review events, want 0 (cold-boot storm guard)", len(evs))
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

// TestCacheRestorePREventMerged: the shared-store cache-restore path detects
// the Merged false → true flip (wholesale apply and the merge-evidence
// exemption under the stale guard) and queues the pr_merged event for
// unlocked publishing; a cold first-seen record (restart hydration) queues
// nothing, so a restart never storms on long-settled PRs.
func TestCacheRestorePREventMerged(t *testing.T) {
	t.Parallel()
	envJSON := func(pull *PullInfo) []byte {
		b, err := json.Marshal(prCacheEnvelope{Pull: pull})
		if err != nil {
			t.Fatalf("marshal envelope: %v", err)
		}
		return b
	}

	// Wholesale apply: an in-memory open record replaced by a peer's merged
	// record flips Merged → pr_merged queued.
	srv, w, _ := newLifecycleEnv(t)
	w.mu.Lock()
	w.prData["o/r#52"] = &PullInfo{Number: 52, Title: "Restore PR", State: "open",
		UpdatedAt: "2026-01-01T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/52"}
	w.mu.Unlock()
	snap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Number: 52, Forge: boardCacheForge,
		Data: envJSON(&PullInfo{Number: 52, Title: "Restore PR", State: "closed", Merged: true,
			MergeCommitSHA: "m52", MergedAt: "2026-01-02T12:00:00Z",
			UpdatedAt: "2026-01-02T00:00:00Z", HTMLURL: "https://github.com/o/r/pull/52"}),
	}}}
	w.mu.Lock()
	if !w.applyBoardSnapshotLocked(snap, nil) {
		t.Fatal("merged restore apply did not report a change")
	}
	w.mu.Unlock()
	pending := w.drainPREvents()
	if len(pending) != 1 || pending[0].evType != "pr_merged" {
		t.Fatalf("wholesale restore queued %+v, want one pr_merged", pending)
	}
	w.publishDrainedPREvents(pending)
	evs := listLifecycleEvents(t, srv, "pr_merged")
	if len(evs) != 1 || decodeLifecycleEvent(t, evs[0]).PRNumber != 52 {
		t.Fatalf("published pr_merged events = %+v, want one for PR 52", evs)
	}
	// Re-applying the same snapshot: no flip, nothing queued.
	w.mu.Lock()
	if w.applyBoardSnapshotLocked(snap, nil) {
		t.Fatal("re-applied identical snapshot reported a change")
	}
	w.mu.Unlock()
	if pending := w.drainPREvents(); len(pending) != 0 {
		t.Fatalf("re-applied snapshot queued %+v, want nothing", pending)
	}

	// Stale guard with merge-evidence exemption: the cached record is newer
	// than the stale merged payload; the merge fields still land and the
	// event is queued from the fresher cached record.
	_, w2, _ := newLifecycleEnv(t)
	w2.mu.Lock()
	w2.prData["o/r#53"] = &PullInfo{Number: 53, Title: "Fresher title", State: "open",
		UpdatedAt: "2026-01-03T00:00:00Z", ChangedFiles: 3, Additions: 9, Deletions: 1,
		HTMLURL: "https://github.com/o/r/pull/53"}
	w2.mu.Unlock()
	staleSnap := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{{
		Repo: "o/r", Number: 53, Forge: boardCacheForge,
		Data: envJSON(&PullInfo{Number: 53, Title: "Stale title", State: "closed", Merged: true,
			MergeCommitSHA: "m53", MergedAt: "2026-01-02T12:00:00Z",
			UpdatedAt: "2026-01-02T00:00:00Z"}),
	}}}
	w2.mu.Lock()
	if !w2.applyBoardSnapshotLocked(staleSnap, nil) {
		t.Fatal("stale merged restore apply did not report a change")
	}
	w2.mu.Unlock()
	pending = w2.drainPREvents()
	if len(pending) != 1 || pending[0].evType != "pr_merged" {
		t.Fatalf("stale-guard restore queued %+v, want one pr_merged", pending)
	}
	if pending[0].ev.Title != "Fresher title" || pending[0].ev.ChangedFiles != 3 {
		t.Fatalf("stale-guard pr_merged payload = %+v, want the fresher cached record", pending[0].ev)
	}

	// Cold first-seen apply (restart hydration): the store holds many open
	// PRs and memory is empty — nothing may be queued (no restart storm).
	_, w3, _ := newLifecycleEnv(t)
	cold := &state.BoardCacheSnapshot{PRs: []state.PRCacheRecord{
		{Repo: "o/r", Number: 1, Forge: boardCacheForge,
			Data: envJSON(&PullInfo{Number: 1, Title: "Settled A", State: "open", UpdatedAt: "2026-01-01T00:00:00Z"})},
		{Repo: "o/r", Number: 2, Forge: boardCacheForge,
			Data: envJSON(&PullInfo{Number: 2, Title: "Settled B", State: "open", UpdatedAt: "2026-01-01T00:00:00Z"})},
	}}
	w3.mu.Lock()
	w3.applyBoardSnapshotLocked(cold, nil)
	w3.mu.Unlock()
	if pending := w3.drainPREvents(); len(pending) != 0 {
		t.Fatalf("cold hydration queued %+v, want nothing", pending)
	}
}
