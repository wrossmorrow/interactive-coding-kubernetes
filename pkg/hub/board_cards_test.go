package hub_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"encoding/json"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
)

func TestBoardStitchByHeadBranchAndBody(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-review", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// Branch stitch: PR head is bot/issue-51.
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "bot/issue-51", State: "open", Base: "main", HeadSHA: "abc123"}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	metas := []sessions.Metadata{
		{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51},
		{SessionID: "sess-review", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52},
	}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1: %+v", len(views), views)
	}
	if views[0].IssueNumber != 51 {
		t.Fatalf("issue = %d, want 51", views[0].IssueNumber)
	}
	if views[0].PRNumber != 52 {
		t.Fatalf("pr = %d, want 52", views[0].PRNumber)
	}
	if len(views[0].Sessions) != 2 {
		t.Fatalf("sessions = %+v, want 2", views[0].Sessions)
	}

	// Body stitch: head branch doesn't match; body carries the stitch key.
	fetcher2 := newFakeBoardFetcher()
	fetcher2.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "feature", Body: "close: Closes #51", State: "open", Base: "main", HeadSHA: "def456"}
	w2 := hub.NewTaskWatcher(srv, fetcher2, 0)
	w2.PollOnce(context.Background())
	views2 := w2.BoardCards(metas)
	if len(views2) != 1 {
		t.Fatalf("cards = %d, want 1", len(views2))
	}
	if views2[0].IssueNumber != 51 || views2[0].PRNumber != 52 {
		t.Fatalf("card ids = issue %d pr %d, want 51/52", views2[0].IssueNumber, views2[0].PRNumber)
	}

	// No stitch: sessions carry a single ID each and neither branch nor body
	// link to an issue.
	metas = []sessions.Metadata{
		{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51},
		{SessionID: "sess-review", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52},
	}
	fetcher3 := newFakeBoardFetcher()
	fetcher3.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "feature", Body: "unrelated", State: "open", Base: "main", HeadSHA: "x"}
	w3 := hub.NewTaskWatcher(srv, fetcher3, 0)
	w3.PollOnce(context.Background())
	views3 := w3.BoardCards(metas)
	if len(views3) != 2 {
		t.Fatalf("cards = %d, want 2", len(views3))
	}
}

// TestBoardDuplicateIssuePR verifies that a session whose issue_number equals
// its pr_number (bogus aliased issue) is not given a separate i:N card; it is
// dropped to the PR-only path and merged onto the real issue card.
func TestBoardDuplicateIssuePR(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 126})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 127})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-c", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 127, PRNumber: 127})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#127"] = &hub.PullInfo{Number: 127, Head: "bot/issue-126", State: "open", Base: "main", HeadSHA: "abc123"}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	metas := []sessions.Metadata{
		{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 126},
		{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 127},
		{SessionID: "sess-c", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 127, PRNumber: 127},
	}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1: %+v", len(views), views)
	}
	if views[0].IssueNumber != 126 {
		t.Fatalf("issue = %d, want 126", views[0].IssueNumber)
	}
	if views[0].PRNumber != 127 {
		t.Fatalf("pr = %d, want 127", views[0].PRNumber)
	}
	if len(views[0].Sessions) != 3 {
		t.Fatalf("sessions = %+v, want 3", views[0].Sessions)
	}
	seen := map[string]bool{}
	for _, s := range views[0].Sessions {
		seen[s.SessionID] = true
	}
	for _, want := range []string{"sess-a", "sess-b", "sess-c"} {
		if !seen[want] {
			t.Fatalf("card missing session %s: %+v", want, views[0].Sessions)
		}
	}
}

// TestBoardPRReviewStateDerivation covers the review-state chip derivation:
// latest review by ID wins, PENDING/DISMISSED are skipped, and merged cards
// carry no review_state.
func TestBoardPRReviewStateDerivation(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	openPull := func(n int) *hub.PullInfo {
		return &hub.PullInfo{Number: n, State: "open", Merged: false, Base: "main", Head: fmt.Sprintf("bot/issue-%d", n), HeadSHA: fmt.Sprintf("hsha-%d", n)}
	}
	// 52: latest approval wins over an earlier changes-requested + comment.
	fetcher.pulls["o/r#52"] = openPull(52)
	fetcher.reviews["o/r#52"] = []hub.PullReview{
		{ID: 1, State: "CHANGES_REQUESTED"},
		{ID: 2, State: "COMMENTED"},
		{ID: 3, State: "APPROVED"},
	}
	// 53: later CHANGES_REQUESTED overrides an earlier approval.
	fetcher.pulls["o/r#53"] = openPull(53)
	fetcher.reviews["o/r#53"] = []hub.PullReview{
		{ID: 1, State: "APPROVED"},
		{ID: 2, State: "CHANGES_REQUESTED"},
	}
	// 54: comment-only review.
	fetcher.pulls["o/r#54"] = openPull(54)
	fetcher.reviews["o/r#54"] = []hub.PullReview{{ID: 1, State: "COMMENTED"}}
	// 55: DISMISSED/PENDING reviews are skipped; the approval still stands.
	fetcher.pulls["o/r#55"] = openPull(55)
	fetcher.reviews["o/r#55"] = []hub.PullReview{
		{ID: 1, State: "APPROVED"},
		{ID: 2, State: "DISMISSED"},
		{ID: 3, State: "PENDING"},
	}
	// 56: no reviews at all → unreviewed.
	fetcher.pulls["o/r#56"] = openPull(56)
	// 58: only PENDING/DISMISSED reviews → unreviewed.
	fetcher.pulls["o/r#58"] = openPull(58)
	fetcher.reviews["o/r#58"] = []hub.PullReview{
		{ID: 1, State: "PENDING"},
		{ID: 2, State: "DISMISSED"},
	}
	// 57: merged → no review_state even though reviews exist.
	fetcher.pulls["o/r#57"] = &hub.PullInfo{Number: 57, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.reviews["o/r#57"] = []hub.PullReview{{ID: 1, State: "APPROVED"}}

	var metas []sessions.Metadata
	for _, n := range []int{52, 53, 54, 55, 56, 57, 58} {
		m := sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", n), Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: n}
		seedBoardMeta(t, store, m)
		metas = append(metas, m)
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	views := w.BoardCards(metas)
	if len(views) != 7 {
		t.Fatalf("cards = %d, want 7", len(views))
	}
	want := map[int]string{52: "approved", 53: "changes_requested", 54: "commented", 55: "approved", 56: "unreviewed", 57: "", 58: "unreviewed"}
	for _, v := range views {
		if v.PR == nil {
			t.Fatalf("card pr = nil for PR %d", v.PRNumber)
		}
		got, ok := want[v.PR.Number]
		if !ok {
			t.Fatalf("unexpected PR %d", v.PR.Number)
		}
		if v.PR.ReviewState != got {
			t.Fatalf("PR %d review_state = %q, want %q", v.PR.Number, v.PR.ReviewState, got)
		}
	}
	// Merged PRs must not even fetch reviews.
	if n := fetcher.callsFor("reviews:o/r#57"); n != 0 {
		t.Fatalf("merged PR reviews fetch calls = %d, want 0", n)
	}
	// Open PRs fetch reviews exactly once.
	for _, n := range []int{52, 53, 54, 55, 56, 58} {
		if fetcher.callsFor(fmt.Sprintf("reviews:o/r#%d", n)) == 0 {
			t.Fatalf("open PR %d never fetched reviews", n)
		}
	}
}

// TestBoardMergedCardFailureStaysPollingUntilGreen: a merged card whose
// check-runs and main build complete with failure must not be marked terminal
// in the sweep that first sees the failure. Once the re-run reports green the
// card flips to green and only then becomes terminal.
func TestBoardMergedCardFailureStaysPollingUntilGreen(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "failure"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")

	metas := []sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].Checks[0].Conclusion != "failure" {
		t.Fatalf("check conclusion = %q, want failure", views[0].Checks[0].Conclusion)
	}
	if views[0].MainBuild == nil || views[0].MainBuild.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want completed/failure", views[0].MainBuild)
	}

	// A failure must not mark the card terminal: the next sweep re-polls.
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls+1 {
		t.Fatalf("pull calls = %d, want %d (failed card must keep polling)", fetcher.callsFor("pull:"), pullCalls+1)
	}

	// Re-run goes green: drop cached etags so fresh data is fetched.
	// The re-run is a NEW record on the same head_sha (GitHub retains the
	// superseded failure record), so the re-run is APPENDED, not replacing.
	fetcher.tegs["checks:o/r#hsha"] = ""
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.tegs["runs:o/r#msha"] = ""
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/ci.yml"},
	}
	w.PollOnce(context.Background())

	views = w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].Checks[0].Conclusion != "success" {
		t.Fatalf("check conclusion = %q, want success", views[0].Checks[0].Conclusion)
	}
	if views[0].MainBuild == nil || views[0].MainBuild.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success", views[0].MainBuild)
	}

	// Green sweep made the card terminal: no further polling.
	greenCalls := fetcher.callsFor("pull:")
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != greenCalls {
		t.Fatalf("pull calls grew after green-terminal sweep: %d -> %d", greenCalls, fetcher.callsFor("pull:"))
	}
}

// TestBoardMergedCardPassingChecksTerminalSameSweep: a merged card whose
// checks and main build pass becomes terminal on the same sweep that sees the
// green data (no extra poll needed).
func TestBoardMergedCardPassingChecksTerminalSameSweep(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")

	views := w.BoardCards([]sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}})
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].Checks[0].Conclusion != "success" || views[0].MainBuild == nil || views[0].MainBuild.Conclusion != "success" {
		t.Fatalf("views = %+v, want green check and main_build", views[0])
	}

	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after same-sweep terminal: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

func TestBoardTerminalCardStopsPolling(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	prCalls := fetcher.callsFor("pull:")
	checksCalls := fetcher.callsFor("checks:")
	runsCalls := fetcher.callsFor("runs:")
	if prCalls == 0 || checksCalls == 0 || runsCalls == 0 {
		t.Fatalf("expected poll calls (pull=%d checks=%d runs=%d)", prCalls, checksCalls, runsCalls)
	}

	// Second sweep: card is terminal and drops out of the polling set.
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != prCalls {
		t.Fatalf("pull calls grew after terminal: %d -> %d", prCalls, fetcher.callsFor("pull:"))
	}
	if fetcher.callsFor("checks:") != checksCalls {
		t.Fatalf("checks calls grew after terminal: %d -> %d", checksCalls, fetcher.callsFor("checks:"))
	}
	if fetcher.callsFor("runs:") != runsCalls {
		t.Fatalf("runs calls grew after terminal: %d -> %d", runsCalls, fetcher.callsFor("runs:"))
	}
}

func TestBoardETagConditionalPolling(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	firstPullCalls := fetcher.callsFor("pull:")
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != firstPullCalls+1 { // conditional hit, but still requested (304)
		t.Fatalf("pull calls = %d, want %d", fetcher.callsFor("pull:"), firstPullCalls+1)
	}
	// First sweep: 1 checks call; second sweep issues the conditional call and
	// gets a 304 (still one HTTP request), so 2 total.
	if got := fetcher.callsFor("checks:"); got != 2 {
		t.Fatalf("checks calls = %d, want 2", got)
	}
}

func TestBoardPollSkipsStaleTerminalEligibleCards(t *testing.T) {
	t.Parallel()
	stale := time.Now().UTC().Add(-15 * 24 * time.Hour).Format(time.RFC3339)
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: stale, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "hsha"}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("pull:"); got != 0 {
		t.Fatalf("pull calls = %d, want 0 for stale closed card", got)
	}
}

func TestBoardRouteWithWatcherMergedCard(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52, Tokens: map[string]any{"input": 10, "output": 5, "total": 15}, ToolCalls: 2})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-review", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52, WakeupsSinceHumanTurn: 1, LastReviewSessionID: "sess-x"})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	policy := &hub.AutomergePolicy{
		MaxChangedFiles: intPtr(10),
		MaxChangedLines: intPtr(500),
		BlockedPaths:    []string{".github/**", "charts/**", "**/CODEOWNERS", "go.mod"},
	}
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "Add chart", State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha", ChangedFiles: 12, Additions: 300, Deletions: 60}
	fetcher.files["o/r#52"] = []hub.PullFileDetail{{Filename: "charts/widget/values.yaml"}, {Filename: "pkg/x.go"}, {Filename: "CODEOWNERS"}, {Filename: "pkg/CODEOWNERS"}}
	fetcher.issues["o/r#51"] = &hub.IssueInfo{Number: 51, State: "open", HTMLURL: "https://example/issue/51"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "test", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z"}}
	fetcher.policies["o/r"] = policy

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		GitHubConfigured bool `json:"github_configured"`
		Cards            []struct {
			Repo     string `json:"repo"`
			IssueNum int    `json:"issue_number"`
			PRNum    int    `json:"pr_number"`
			PR       *struct {
				Number       int    `json:"number"`
				Merged       bool   `json:"merged"`
				ChangedFiles int    `json:"changed_files"`
				Title        string `json:"title"`
			} `json:"pr"`
			Issue *struct {
				Number int    `json:"number"`
				State  string `json:"state"`
			} `json:"issue"`
			Checks []struct {
				Name string `json:"name"`
			} `json:"checks"`
			MainBuild *struct {
				Status string `json:"status"`
			} `json:"main_build"`
			Policy *struct {
				Present         bool     `json:"present"`
				MaxChangedFiles int      `json:"max_changed_files"`
				WithinFiles     bool     `json:"within_files"`
				WithinLines     bool     `json:"within_lines"`
				BlockedPathHits []string `json:"blocked_path_hits"`
			} `json:"policy"`
			Stats struct {
				Tokens              map[string]float64 `json:"tokens"`
				ToolCalls           int64              `json:"tool_calls"`
				ReviewSessions      int                `json:"review_sessions"`
				FixSessions         int                `json:"fix_sessions"`
				Wakeups             int                `json:"wakeups"`
				LastReviewSessionID string             `json:"last_review_session_id"`
			} `json:"stats"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if !resp.GitHubConfigured {
		t.Fatal("github_configured = false, want true")
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	card := resp.Cards[0]
	if card.Repo != "o/r" || card.IssueNum != 51 || card.PRNum != 52 {
		t.Fatalf("card = repo %q issue %d pr %d", card.Repo, card.IssueNum, card.PRNum)
	}
	if card.PR == nil || card.PR.Number != 52 || !card.PR.Merged || card.PR.ChangedFiles != 12 || card.PR.Title != "Add chart" {
		t.Fatalf("pr = %+v", card.PR)
	}
	if card.Issue == nil || card.Issue.Number != 51 {
		t.Fatalf("issue = %+v", card.Issue)
	}
	if len(card.Checks) != 1 || card.Checks[0].Name != "test" {
		t.Fatalf("checks = %+v", card.Checks)
	}
	if card.MainBuild == nil || card.MainBuild.Status != "completed" {
		t.Fatalf("main_build = %+v", card.MainBuild)
	}
	if card.Policy == nil || !card.Policy.Present {
		t.Fatal("policy missing")
	}
	if card.Policy.MaxChangedFiles != 10 {
		t.Fatalf("max_changed_files = %d, want 10", card.Policy.MaxChangedFiles)
	}
	if card.Policy.WithinFiles {
		t.Fatal("within_files = true, want false (12 > 10)")
	}
	if !card.Policy.WithinLines {
		t.Fatal("within_lines = false, want true (360 <= 500)")
	}
	wantHits := []string{"charts/widget/values.yaml", "CODEOWNERS", "pkg/CODEOWNERS"}
	gotHits := card.Policy.BlockedPathHits
	if len(gotHits) != len(wantHits) {
		t.Fatalf("blocked_path_hits = %v, want %v", gotHits, wantHits)
	}
	for i := range wantHits {
		if gotHits[i] != wantHits[i] {
			t.Fatalf("hits = %v, want %v", gotHits, wantHits)
		}
	}
	if card.Stats.Tokens["total"] != 15 || card.Stats.ToolCalls != 2 || card.Stats.Wakeups != 1 {
		t.Fatalf("stats = %+v", card.Stats)
	}
	if card.Stats.ReviewSessions != 1 || card.Stats.FixSessions != 0 {
		t.Fatalf("review/fix counts = %+v", card.Stats)
	}
	if card.Stats.LastReviewSessionID != "sess-x" {
		t.Fatalf("last_review_session_id = %q", card.Stats.LastReviewSessionID)
	}
}

func TestBoardMergedCardIgnoresBranchWideNoise(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "Add chart", State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "test", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}
	// A fresh in_progress run on the base branch (e.g. an issue_comment-triggered
	// /solve run on main). The poll must never see it for this card.
	fetcher.runs["o/r#main"] = []hub.ActionsRunInfo{{Status: "in_progress", CreatedAt: "2026-08-02T00:00:00Z", HTMLURL: "https://example/run/2"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	metas := []sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].MainBuild == nil || views[0].MainBuild.Status != "completed" || views[0].MainBuild.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success despite base-branch noise", views[0].MainBuild)
	}

	// Card is terminal: a second sweep must not issue any further calls.
	pullCalls := fetcher.callsFor("pull:")
	runsCalls := fetcher.callsFor("runs:")
	checksCalls := fetcher.callsFor("checks:")
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls || fetcher.callsFor("runs:") != runsCalls || fetcher.callsFor("checks:") != checksCalls {
		t.Fatalf("terminal card kept polling: pull %d->%d runs %d->%d checks %d->%d",
			pullCalls, fetcher.callsFor("pull:"), runsCalls, fetcher.callsFor("runs:"), checksCalls, fetcher.callsFor("checks:"))
	}
}

func TestBoardMainBuildAggregatesPushRuns(t *testing.T) {
	t.Parallel()
	// Mixed completed + in_progress => in_progress
	mb := boardMainBuildForRuns(t, []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"},
		{Status: "in_progress", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2"},
	})
	if mb == nil || mb.Status != "in_progress" {
		t.Fatalf("main_build = %+v, want in_progress", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest run URL", mb.HTMLURL)
	}

	// One failure (or cancelled) ⇒ failure, html_url from the newest failed run.
	// (Same workflow: newest fails, cancelled is ignored.)
	mb = boardMainBuildForRuns(t, []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "cancelled", CreatedAt: "2026-08-01T10:04:00Z", HTMLURL: "https://example/run/3", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want completed/failure", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest failed run URL", mb.HTMLURL)
	}

	// Re-run (same workflow, old failure + newer success) ⇒ success.
	mb = boardMainBuildForRuns(t, []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/ci.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success for superseded failure", mb)
	}

	// Different workflows: one failed LATEST run ⇒ failure, html_url from
	// that run. An action_required (waiting) latest run is NOT a failure.
	mb = boardMainBuildForRuns(t, []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "timed_out", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want completed/failure for timed_out", mb)
	}
	if mb.HTMLURL != "https://example/run/1" {
		t.Fatalf("html_url = %q, want newest failed run URL", mb.HTMLURL)
	}
	mb = boardMainBuildForRuns(t, []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "action_required", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "stale", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want completed/failure for stale", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest failed run URL", mb.HTMLURL)
	}

	// success + skipped + neutral ⇒ success
	mb = boardMainBuildForRuns(t, []hub.ActionsRunInfo{
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"},
		{Status: "completed", Conclusion: "skipped", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2"},
		{Status: "completed", Conclusion: "neutral", CreatedAt: "2026-08-01T10:07:00Z", HTMLURL: "https://example/run/3"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success", mb)
	}

	// Empty push-run set ⇒ vacuously complete (main_build: null)
	mb = boardMainBuildForRuns(t, nil)
	if mb != nil {
		t.Fatalf("main_build = %+v, want nil for zero push runs", mb)
	}
}

func TestBoardZeroPushRunsTerminal(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	// Empty-but-fetched: the merge commit was definitively fetched and has no
	// push runs (workflow never triggered for that push).
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	// No push runs were triggered for the merge commit: during the grace
	// window the card must keep polling on each sweep.
	w.PollOnce(context.Background())
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")
	if pullCalls != 3 {
		t.Fatalf("pull calls = %d, want 3 (grace window must keep polling)", pullCalls)
	}

	// After emptyRunsTerminalSweeps (3) consecutive empty-set sweeps the card
	// is vacuously terminal and stops polling.
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after vacuous-terminal sweep: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

// TestBoardEmptyRunsGraceWindowLateRuns: runs registered after the first
// (empty) fetch must surface on the card instead of being hidden by a
// premature vacuous-terminal verdict.
func TestBoardEmptyRunsGraceWindowLateRuns(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	// A run registers late (Actions registration lag) before the grace window
	// expires: the fake drops its old etag so the next fetch reports fresh data.
	fetcher.tegs["runs:o/r#msha"] = ""
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "in_progress", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")

	// The card is not terminal and main_build renders the late run.
	views := w.BoardCards([]sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}})
	if views == nil || len(views) != 1 {
		t.Fatalf("views = %v, want 1 card", views)
	}
	if views[0].MainBuild == nil || views[0].MainBuild.Status != "in_progress" {
		t.Fatalf("main_build = %+v, want in_progress late-registered run", views[0].MainBuild)
	}

	// Card keeps polling while the run is in progress (not vacuously terminal).
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls+1 {
		t.Fatalf("pull calls = %d, want %d (in-progress run must not mark card terminal)", fetcher.callsFor("pull:"), pullCalls+1)
	}

	// Run completes: terminal on the following sweep.
	fetcher.tegs["runs:o/r#msha"] = ""
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}
	w.PollOnce(context.Background())
	pullCalls = fetcher.callsFor("pull:")
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after completed-runs terminal sweep: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

// TestBoardMergedCardKeepsPollingWhenRunsUnseen: a merged card whose push
// runs were never fetched (unseen, not definitively empty) must not be
// marked terminal — the runs may arrive asynchronously, so the card keeps
// polling.
func TestBoardMergedCardKeepsPollingWhenRunsUnseen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	// No runs seeded: the run set is unseen, not definitively empty.

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")

	// Card is still eligible: a second sweep must re-issue pull requests.
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls+1 {
		t.Fatalf("pull calls = %d, want %d (unseen runs must not mark card terminal)", fetcher.callsFor("pull:"), pullCalls+1)
	}
}

// TestBoardMergedCardKeepsPollingWhenRunsFetchFails: a transient runs-fetch
// error must not mark the card terminal; recovery on the next sweep
// (runs now present and completed) reaches terminal.
func TestBoardMergedCardKeepsPollingWhenRunsFetchFails(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runsErr["o/r#msha"] = errors.New("transient runs fetch error")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls+1 {
		t.Fatalf("pull calls = %d, want %d (error must not mark card terminal)", fetcher.callsFor("pull:"), pullCalls+1)
	}

	// Recovery: fetch succeeds and returns an all-completed set → terminal.
	delete(fetcher.runsErr, "o/r#msha")
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}
	w.PollOnce(context.Background())
	pullCalls = fetcher.callsFor("pull:")
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after recovery-terminal sweep: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

func TestBoardStitchLowercaseCloses(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-review", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "feature", Body: "closes #51", State: "open", Base: "main", HeadSHA: "def456"}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	metas := []sessions.Metadata{
		{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51},
		{SessionID: "sess-review", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52},
	}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].IssueNumber != 51 || views[0].PRNumber != 52 {
		t.Fatalf("card ids = issue %d pr %d, want 51/52", views[0].IssueNumber, views[0].PRNumber)
	}
}

func TestBoardSortsActiveAbovePausedAndLiveClass(t *testing.T) {
	t.Parallel()
	srv := hub.NewServer(hub.Config{})
	w := hub.NewTaskWatcher(srv, nil, 0)
	// The paused card is newer than the active card, so if the live tier did
	// not trump updated_at it would sort first.
	metas := []sessions.Metadata{
		{SessionID: "sess-paused", Repo: "o/r", SessionKind: sessions.KindInteractive, Status: sessions.StatusPaused, UpdatedAt: "2026-08-02T00:00:00Z", IssueNumber: 51, PRNumber: 52},
		{SessionID: "sess-active", Repo: "o/r", SessionKind: sessions.KindInteractive, Status: sessions.StatusActive, UpdatedAt: "2026-08-01T00:00:00Z", IssueNumber: 53, PRNumber: 54},
		{SessionID: "sess-attention", Repo: "o/r", SessionKind: sessions.KindInteractive, Status: sessions.StatusNeedsAttention, UpdatedAt: "2026-08-01T12:00:00Z", IssueNumber: 55, PRNumber: 56},
		{SessionID: "sess-closed", Repo: "o/r", SessionKind: sessions.KindInteractive, Status: sessions.StatusClosed, UpdatedAt: "2026-08-01T13:00:00Z", IssueNumber: 57, PRNumber: 58},
	}
	cards := w.BoardCards(metas)
	if len(cards) != 4 {
		t.Fatalf("cards = %d, want 4", len(cards))
	}
	// Live tier (active or needs-attention) comes first, regardless of the
	// paused card's newer updated_at.
	liveSet := map[int]bool{cards[0].PRNumber: true, cards[1].PRNumber: true}
	if !liveSet[54] || !liveSet[56] {
		t.Fatalf("cards[0:2] = (%d, %d), want live cards 54 and 56 first", cards[0].PRNumber, cards[1].PRNumber)
	}
	if cards[2].PRNumber != 52 {
		t.Fatalf("cards[2].PRNumber = %d, want 52 (paused) after live cards", cards[2].PRNumber)
	}
	if cards[3].PRNumber != 58 {
		t.Fatalf("cards[3].PRNumber = %d, want 58 (closed) last", cards[3].PRNumber)
	}
}

func TestBoardZeroSessionBacklogCards(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "bot/issue-51", State: "open", Base: "main", HeadSHA: "hsha"}
	fetcher.openIssues["o/r"] = []hub.IssueInfo{
		{Number: 51, Title: "Session-backed issue", State: "open", UpdatedAt: "2026-08-01T00:00:00Z", HTMLURL: "https://example/issue/51"},
		{Number: 60, Title: "Backlog issue", State: "open", UpdatedAt: "2026-08-02T00:00:00Z", HTMLURL: "https://example/issue/60"},
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			IssueNum int `json:"issue_number"`
			PRNum    int `json:"pr_number"`
			Sessions []struct {
				SessionID string `json:"session_id"`
			} `json:"sessions"`
			Issue *struct {
				Number int    `json:"number"`
				Title  string `json:"title"`
			} `json:"issue"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 2 {
		t.Fatalf("cards = %d, want 2: %+v", len(resp.Cards), resp.Cards)
	}
	// The session-backed card carries the sessions; the backlog card has none.
	var sessCount, backlogCount int
	for _, c := range resp.Cards {
		if c.IssueNum == 51 {
			sessCount = len(c.Sessions)
			if len(c.Sessions) != 1 || c.Sessions[0].SessionID != "sess-solve" {
				t.Fatalf("session card sessions = %+v, want sess-solve", c.Sessions)
			}
			if c.PRNum != 52 {
				t.Fatalf("session card pr = %d, want 52", c.PRNum)
			}
		}
		if c.IssueNum == 60 {
			backlogCount++
			if c.Issue == nil || c.Issue.Title != "Backlog issue" {
				t.Fatalf("backlog card issue = %+v, want title %q", c.Issue, "Backlog issue")
			}
			if len(c.Sessions) != 0 {
				t.Fatalf("backlog card sessions = %+v, want empty", c.Sessions)
			}
		}
	}
	if sessCount != 1 {
		t.Fatalf("session-backed card sess-solve count = %d, want 1", sessCount)
	}
	if backlogCount != 1 {
		t.Fatalf("backlog cards = %d, want 1", backlogCount)
	}
}

func TestBoardBacklogCardDropsWhenIssueCloses(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 70})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.openIssues["o/r"] = []hub.IssueInfo{
		{Number: 60, Title: "Backlog issue", State: "open", UpdatedAt: "2026-08-02T00:00:00Z", HTMLURL: "https://example/issue/60"},
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)

	w.PollOnce(context.Background())
	views := w.BoardCards(nil)
	byNumber := map[int]bool{}
	for _, c := range views {
		byNumber[c.IssueNumber] = true
	}
	if !byNumber[60] {
		t.Fatalf("after first sweep: cards = %+v, want backlog card (60) present", views)
	}

	// Issue closes: the upstream list is now empty. Drop the stored ETag so
	// the fresh body is served (mirrors a real ETag change after edits).
	delete(fetcher.tegs, "open_issues:o/r")
	fetcher.openIssues["o/r"] = []hub.IssueInfo{}
	w.PollOnce(context.Background())

	views = w.BoardCards(nil)
	byNumber = map[int]bool{}
	for _, c := range views {
		byNumber[c.IssueNumber] = true
	}
	if byNumber[60] {
		t.Fatalf("after close: backlog card still present in %+v, want removed", views)
	}
}

func TestBoardOpenIssuesDataFallbackInApplyCache(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// Open-issue cache populated (backlog card) but no per-issue fetch yet:
	// the active transition must reuse the open-issue entry.
	fetcher.openIssues["o/r"] = []hub.IssueInfo{
		{Number: 51, Title: "Backlog to active", State: "open", UpdatedAt: "2026-08-01T00:00:00Z", HTMLURL: "https://example/issue/51", Labels: []string{"needs-human"}},
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	views := w.BoardCards(nil)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	c := views[0]
	if c.IssueNumber != 51 {
		t.Fatalf("card issue = %d, want 51", c.IssueNumber)
	}
	if c.Issue == nil {
		t.Fatal("card issue = nil, want open-issue fallback applied")
	}
	if c.Issue.Title != "Backlog to active" || c.Issue.HTMLURL != "https://example/issue/51" {
		t.Fatalf("card issue = %+v, want title/url from open-issues cache", c.Issue)
	}
	if len(c.Issue.Labels) != 1 || c.Issue.Labels[0] != "needs-human" {
		t.Fatalf("card issue labels = %+v, want [needs-human]", c.Issue.Labels)
	}
}

func TestBoardSameSweepStitchIssueFetch(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	// PR-only session: issue number is only discovered once the PR is known.
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindWriteBranch, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 77})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#77"] = &hub.PullInfo{Number: 77, Head: "bot/issue-51", State: "open", Base: "main", HeadSHA: "hsha"}
	fetcher.issues["o/r#51"] = &hub.IssueInfo{Number: 51, Title: "Stitched issue", State: "open"}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if n := fetcher.calls["issue:o/r#51"]; n == 0 {
		t.Fatal("issue:o/r#51 never fetched on the same sweep as fetchPR; want a same-sweep fetchIssue")
	}
}

func TestBoardMultiPRStitchPrefersMergedThenNewer(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		pr10Merged bool
		pr11Merged bool
		wantPR     int
	}{
		{"neither merged keeps newer PR", false, false, 11},
		{"merged target keeps target PR", true, false, 10},
		{"merged source keeps source PR", false, true, 11},
		{"both merged keeps newer PR", true, true, 11},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindWriteBranch, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 10})
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindWriteBranch, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 11})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
			fetcher := newFakeBoardFetcher()
			pr10 := &hub.PullInfo{Number: 10, Head: "bot/issue-51", State: "open", Base: "main", HeadSHA: "hsha10"}
			if tc.pr10Merged {
				pr10.State = "closed"
				pr10.Merged = true
				pr10.MergedAt = "2026-08-01T00:00:00Z"
				pr10.MergeCommitSHA = "msha10"
				pr10.HeadSHA = ""
			}
			pr11 := &hub.PullInfo{Number: 11, Head: "bot/issue-51", State: "open", Base: "main", HeadSHA: "hsha11"}
			if tc.pr11Merged {
				pr11.State = "closed"
				pr11.Merged = true
				pr11.MergedAt = "2026-08-02T00:00:00Z"
				pr11.MergeCommitSHA = "msha11"
				pr11.HeadSHA = ""
			}
			fetcher.pulls["o/r#10"] = pr10
			fetcher.pulls["o/r#11"] = pr11
			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			var resp struct {
				Cards []struct {
					IssueNum int `json:"issue_number"`
					PRNum    int `json:"pr_number"`
					Sessions []struct {
						SessionID string `json:"session_id"`
					} `json:"sessions"`
				} `json:"cards"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("decode board response: %v", err)
			}
			if len(resp.Cards) != 1 {
				t.Fatalf("cards = %d, want 1: %+v", len(resp.Cards), resp.Cards)
			}
			if resp.Cards[0].PRNum != tc.wantPR {
				t.Fatalf("card PR = %d, want %d", resp.Cards[0].PRNum, tc.wantPR)
			}
			if len(resp.Cards[0].Sessions) != 2 {
				t.Fatalf("card sessions = %d, want 2", len(resp.Cards[0].Sessions))
			}
		})
	}
}

func TestBoardStitchedTerminalKeySweep1(t *testing.T) {
	t.Parallel()
	// Sweep 1: prData is empty when buildCards runs, so the card is a
	// pre-stitch PR-only card; the terminal entry must still be keyed on the
	// stitched issue so the sweep-2 stitched card is not re-polled.
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "bot/issue-51", State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")
	if pullCalls == 0 {
		t.Fatal("sweep 1 never fetched the PR")
	}

	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after sweep-1 terminal: %d -> %d (terminal entry must be keyed on the stitched issue)", pullCalls, fetcher.callsFor("pull:"))
	}
}

// TestBoardMergedCardOptionAHeadChecksVsMainBuild: merged cards must keep the
// checks chip pinned to the PR HEAD-commit CI (the automerge prerequisite)
// while merge-commit push runs feed only main_build. Head checks success +
// merge-commit failure ⇒ checks green, main build red. Head success +
// merge-commit success ⇒ both green.
func TestBoardMergedCardOptionAHeadChecksVsMainBuild(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	metas := []sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}}
	setup := func(t *testing.T, runConclusion string, runCount int) (*fakeBoardFetcher, *hub.TaskWatcher) {
		store := newStore(t)
		seedBoardMeta(t, store, metas[0])
		spawner := &fakeSpawner{running: map[string]bool{}}
		srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
		fetcher := newFakeBoardFetcher()
		fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
		// Head-commit checks green throughout.
		fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "ci", Status: "completed", Conclusion: "success"}}
		// Merge-commit: one old run + a newer run (same workflow, append semantics).
		runs := []hub.ActionsRunInfo{
			{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		}
		if runCount > 1 {
			runs = append(runs, hub.ActionsRunInfo{Status: "completed", Conclusion: runConclusion, CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/ci.yml"})
		}
		fetcher.runs["o/r#msha"] = runs
		w := hub.NewTaskWatcher(srv, fetcher, 0)
		w.PollOnce(context.Background())
		return fetcher, w
	}

	// Head checks success + merge-commit failure ⇒ checks green, main build red.
	_, w := setup(t, "failure", 1)
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if len(views[0].Checks) != 1 || views[0].Checks[0].Conclusion != "success" {
		t.Fatalf("checks = %+v, want head success", views[0].Checks)
	}
	if views[0].MainBuild == nil || views[0].MainBuild.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want merge-commit failure", views[0].MainBuild)
	}

	// Head checks success + merge-commit success (superseding re-run) ⇒ both green.
	_, w = setup(t, "success", 2)
	views = w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if len(views[0].Checks) != 1 || views[0].Checks[0].Conclusion != "success" {
		t.Fatalf("checks = %+v, want head success", views[0].Checks)
	}
	if views[0].MainBuild == nil || views[0].MainBuild.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want merge-commit success", views[0].MainBuild)
	}
}

// TestBoardMergedCardTerminalIgnoresHeadChecks: terminal acceptance must not
// consult the head-commit checks chip (Option A) — a merged card with green
// main build but red head checks is terminal on the sweep that sees green.
func TestBoardMergedCardTerminalIgnoresHeadChecks(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "ci", Status: "completed", Conclusion: "failure"}}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", Path: ".github/workflows/ci.yml"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	pullCalls := fetcher.callsFor("pull:")

	// Green main build + failing head checks: card is terminal immediately
	// (head checks are not consulted for acceptance).
	w.PollOnce(context.Background())
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after green-terminal sweep: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

// TestBoardZeroPushRunsTerminalWithRealFetcher: end-to-end regression for the
// nil-slice regression — with the real GitHubBoardFetcher (not a fake seeded
// with a non-nil empty slice), a merged card whose merge push produced zero
// push runs must become vacuously terminal after the grace window and stop
// polling.
func TestBoardZeroPushRunsTerminalWithRealFetcher(t *testing.T) {
	t.Parallel()
	var pullCount int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/repos/o/r/pulls/52":
			pullCount++
			w.Write([]byte(`{"number":52,"state":"merged","merged":true,"merged_at":"2026-08-01T10:00:00Z","merge_commit_sha":"msha","head":{"sha":"hsha","ref":"feat"},"base":{"ref":"main"}}`))
		case r.URL.Path == "/repos/o/r/commits/hsha/check-runs":
			w.Write([]byte(`{"check_runs":[{"id":1,"name":"ci","status":"completed","conclusion":"success"}]}`))
		case strings.HasPrefix(r.URL.Path, "/repos/o/r/actions/runs"):
			w.Write([]byte(`{"workflow_runs":[]}`))
		case strings.HasPrefix(r.URL.Path, "/repos/o/r/issues"):
			w.Write([]byte(`[]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0)

	for i := 0; i < 3; i++ {
		w.PollOnce(context.Background())
	}
	calls := pullCount
	if calls == 0 {
		t.Fatal("no pull fetches observed; card should have polled")
	}

	// After emptyRunsTerminalSweeps consecutive empty-set sweeps the card is
	// vacuously terminal: polling must stop (and be pruned from future sweeps).
	w.PollOnce(context.Background())
	if pullCount > calls {
		t.Fatalf("pull fetches grew after vacuous-terminal sweep: %d -> %d", calls, pullCount)
	}
}
