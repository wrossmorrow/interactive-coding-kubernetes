package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- Board webhook wiring: parsed events → watcher caches ----------
//
// Each test drives a signed POST /webhooks/github end-to-end through
// srv.Routes() and asserts: the rendered board (GET /api/board) reflects the
// event, the row is persisted in the BoardCacheStore, exactly one
// board_updated event was broadcast, and the BoardFetcher was NEVER called
// (zero GitHub polling for the five data events) and no pods were spawned.

type boardWebhookEnv struct {
	srv     *hub.Server
	fetcher *fakeBoardFetcher
	cache   *state.MemoryBoardCacheStore
	spawner *fakeSpawner
	store   sessions.Store
	w       *hub.TaskWatcher
}

func newBoardWebhookEnv(t *testing.T, opts ...hub.TaskWatcherOption) *boardWebhookEnv {
	t.Helper()
	store := newStore(t)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{
		Store:               store,
		Spawner:             spawner,
		GitHubWebhookSecret: webhookTestSecret,
	})
	fetcher := newFakeBoardFetcher()
	cache := state.NewMemoryBoardCacheStore()
	// Interval 0 disables the poller: every BoardFetcher call observed here
	// would come from the webhook path (which must never fetch). The
	// broadcast debounce defaults to 0 (immediate) so the single-event
	// assertions below stay deterministic; the coalescing tests pass their
	// own WithWebhookBroadcastDebounce.
	w := hub.NewTaskWatcher(srv, fetcher, 0,
		append([]hub.TaskWatcherOption{hub.WithWebhookBroadcastDebounce(0), hub.WithBoardCache(cache)}, opts...)...)
	srv.SetTaskWatcher(w)
	srv.SetGitHubWebhookHandler(w.HandleGitHubWebhookEvent)
	return &boardWebhookEnv{srv: srv, fetcher: fetcher, cache: cache, spawner: spawner, store: store, w: w}
}

// post drives a signed webhook delivery and requires a 200 acknowledgment.
func (e *boardWebhookEnv) post(t *testing.T, eventType, body string) {
	t.Helper()
	rec := postWebhook(e.srv, eventType, "d-"+eventType, body, signBody(t, webhookTestSecret, body))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /webhooks/github %s = %d, want 200: %s", eventType, rec.Code, rec.Body.String())
	}
}

// wbCard is one decoded GET /api/board card.
type wbCard struct {
	Repo        string `json:"repo"`
	IssueNumber int    `json:"issue_number"`
	PRNumber    int    `json:"pr_number"`
	Issue       *struct {
		Number   int    `json:"number"`
		Title    string `json:"title"`
		State    string `json:"state"`
		ClosedAt string `json:"closed_at"`
	} `json:"issue"`
	PR *struct {
		Number         int      `json:"number"`
		Title          string   `json:"title"`
		State          string   `json:"state"`
		Merged         bool     `json:"merged"`
		Draft          bool     `json:"draft"`
		MergeCommitSHA string   `json:"merge_commit_sha"`
		ReviewState    string   `json:"review_state"`
		Labels         []string `json:"labels"`
	} `json:"pr"`
	Checks []struct {
		Id         int64  `json:"id"`
		Name       string `json:"name"`
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	} `json:"checks"`
	MainBuild *struct {
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
	} `json:"main_build"`
}

// wbBoard decodes the GET /api/board response.
type wbBoard struct {
	Cards      []wbCard          `json:"cards"`
	LatestTags map[string]string `json:"latest_tags"`
}

func (e *boardWebhookEnv) board(t *testing.T) wbBoard {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	rec := httptest.NewRecorder()
	e.srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200: %s", rec.Code, rec.Body.String())
	}
	var b wbBoard
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	return b
}

// boardUpdates counts board_updated events on the hub event log.
func (e *boardWebhookEnv) boardUpdates(t *testing.T) int {
	t.Helper()
	evs, err := e.srv.EventLog().List(context.Background(), events.EventFilter{Type: "board_updated", Limit: 1000})
	if err != nil {
		t.Fatalf("list board_updated events: %v", err)
	}
	return len(evs)
}

// assertNoFetcherCalls fails when any BoardFetcher call (or ETag bump) was
// recorded: the webhook data paths must not poll GitHub.
func (e *boardWebhookEnv) assertNoFetcherCalls(t *testing.T) {
	t.Helper()
	for _, p := range []string{"pull:", "files:", "reviews:", "issue:", "open_issues:", "checks:", "runs:", "policy:", "compare:", "tags:", "etag:"} {
		if n := e.fetcher.callsFor(p); n != 0 {
			t.Fatalf("fetcher calls %s* = %d, want 0", p, n)
		}
	}
}

// assertNoSpawns fails when the fake spawner recorded any Spawn call.
func (e *boardWebhookEnv) assertNoSpawns(t *testing.T) {
	t.Helper()
	e.spawner.mu.Lock()
	defer e.spawner.mu.Unlock()
	if e.spawner.spawns != 0 {
		t.Fatalf("spawner spawns = %d, want 0", e.spawner.spawns)
	}
}

// wbEnvelope decodes the hub-owned prCacheEnvelope in PRCacheRecord.Data.
type wbEnvelope struct {
	Pull    *hub.PullInfo        `json:"pull"`
	Reviews []hub.PullReview     `json:"reviews"`
	Checks  []hub.CheckRunInfo   `json:"checks"`
	Runs    []hub.ActionsRunInfo `json:"runs"`
	// Notified is the PR's persisted notification watermark (issue #518).
	Notified struct {
		Opened       bool   `json:"opened"`
		Merged       bool   `json:"merged"`
		ReviewState  string `json:"review_state"`
		LastReviewID int64  `json:"last_review_id"`
	} `json:"notified"`
}

func (e *boardWebhookEnv) cachedPR(t *testing.T, repo string, num int) (state.PRCacheRecord, wbEnvelope) {
	t.Helper()
	snap, err := e.cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	for _, rec := range snap.PRs {
		if rec.Repo == repo && rec.Number == num {
			var env wbEnvelope
			if err := json.Unmarshal(rec.Data, &env); err != nil {
				t.Fatalf("decode PR cache envelope: %v", err)
			}
			return rec, env
		}
	}
	t.Fatalf("no cached PR record for %s#%d (%d PRs cached)", repo, num, len(snap.PRs))
	return state.PRCacheRecord{}, wbEnvelope{}
}

func (e *boardWebhookEnv) cachedIssue(t *testing.T, repo string, num int) state.IssueCacheRecord {
	t.Helper()
	snap, err := e.cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatalf("load board cache: %v", err)
	}
	for _, rec := range snap.Issues {
		if rec.Repo == repo && rec.Number == num {
			return rec
		}
	}
	t.Fatalf("no cached issue record for %s#%d (%d issues cached)", repo, num, len(snap.Issues))
	return state.IssueCacheRecord{}
}

func wbPRBody(number int, extra string) string {
	return `{"action":"opened","pull_request":{"number":` + itoa(number) + `,"title":"Webhook PR","state":"open","draft":false,` +
		extra +
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-` + itoa(number) + `","sha":"h` + itoa(number) + `"},` +
		`"labels":[{"name":"enhancement"}]},"repository":{"full_name":"o/r"}}`
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}

// seedPRSession adds one session pinned to PR 52 so the card renders.
func (e *boardWebhookEnv) seedPRSession(t *testing.T) {
	t.Helper()
	seedBoardMeta(t, e.store, sessions.Metadata{
		SessionID: "sess-wh", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52,
	})
}

// TestBoardWebhookIssueEvent drives an issues event end-to-end: the backlog
// card appears with parsed dependencies, the row persists, one
// board_updated fires, and nothing is fetched or spawned.
func TestBoardWebhookIssueEvent(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	body := `{"action":"opened","issue":{"number":2,"title":"Webhook issue","state":"open",` +
		`"body":"Depends on #1\nBlocked by: #3","html_url":"http://x/issues/2",` +
		`"updated_at":"2026-01-01T00:00:00Z","labels":[{"name":"bug"}]},` +
		`"repository":{"full_name":"o/r"}}`
	e.post(t, "issues", body)

	b := e.board(t)
	var card *wbCard
	for i := range b.Cards {
		if b.Cards[i].IssueNumber == 2 {
			card = &b.Cards[i]
		}
	}
	if card == nil || card.Issue == nil {
		t.Fatalf("no issue-2 card on board: %+v", b.Cards)
	}
	if card.Issue.Title != "Webhook issue" || card.Issue.State != "open" {
		t.Fatalf("issue card = %+v", card.Issue)
	}

	rec := e.cachedIssue(t, "o/r", 2)
	var info hub.IssueInfo
	if err := json.Unmarshal(rec.Data, &info); err != nil {
		t.Fatalf("decode cached issue: %v", err)
	}
	if len(info.DependsOn) != 2 || info.DependsOn[0] != 1 || info.DependsOn[1] != 3 {
		t.Fatalf("cached issue DependsOn = %v, want [1 3]", info.DependsOn)
	}

	if n := e.boardUpdates(t); n != 1 {
		t.Fatalf("board_updated events = %d, want 1", n)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)

	// An issues delivery that carries the pull_request sibling key is a PR:
	// skipped entirely (no cache row, no broadcast).
	before := e.boardUpdates(t)
	e.post(t, "issues", `{"action":"opened","issue":{"number":9,"title":"PR-ish","state":"open",`+
		`"pull_request":{"url":"http://x/pr/9"}},"repository":{"full_name":"o/r"}}`)
	if n := e.boardUpdates(t); n != before {
		t.Fatalf("PR-sibling issues event broadcast %d events, want 0", n-before)
	}
	snap, err := e.cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range snap.Issues {
		if r.Number == 9 {
			t.Fatalf("PR-sibling issues event persisted issue 9")
		}
	}

	// Closing removes the backlog card and persists the closed state.
	e.post(t, "issues", `{"action":"closed","issue":{"number":2,"title":"Webhook issue","state":"closed",`+
		`"body":"","updated_at":"2026-01-02T00:00:00Z"},"repository":{"full_name":"o/r"}}`)
	b = e.board(t)
	for _, c := range b.Cards {
		if c.IssueNumber == 2 {
			t.Fatalf("closed issue still on board: %+v", c)
		}
	}
	e.cachedIssue(t, "o/r", 2)
	if n := e.boardUpdates(t); n != 2 {
		t.Fatalf("board_updated events after close = %d, want 2", n)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookIssueClosedAtPreserved covers the closed_at regression
// guard: a poller-seeded closed issue keeps its closed_at through a signed
// issues/edited delivery whose payload lacks closed_at, on both the rendered
// board and the persisted IssueCacheRecord. A later delivery that carries
// closed_at (e.g. the close event itself) still wins. A reopen (state
// "open", no closed_at) clears the stale closed_at so the card never reports
// a completion timestamp while open.
func TestBoardWebhookIssueClosedAtPreserved(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	seedBoardMeta(t, e.store, sessions.Metadata{
		SessionID: "sess-closed-at", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 7,
	})
	// Poller-style seed: one sweep fetches a closed issue carrying its
	// closed_at (issueData + persisted IssueCacheRecord).
	e.fetcher.mu.Lock()
	e.fetcher.issues["o/r#7"] = &hub.IssueInfo{
		Number: 7, Title: "Closed issue", State: "closed",
		ClosedAt: "2026-01-01T00:00:00Z", UpdatedAt: "2026-01-01T00:00:00Z",
	}
	e.fetcher.mu.Unlock()
	e.w.PollOnce(context.Background())

	boardClosedAt := func(t *testing.T) string {
		t.Helper()
		b := e.board(t)
		for _, c := range b.Cards {
			if c.IssueNumber == 7 && c.Issue != nil {
				return c.Issue.ClosedAt
			}
		}
		t.Fatalf("no issue-7 card on board: %+v", b.Cards)
		return ""
	}
	if got := boardClosedAt(t); got != "2026-01-01T00:00:00Z" {
		t.Fatalf("seeded board closed_at = %q, want 2026-01-01T00:00:00Z", got)
	}

	// An issues/edited delivery without closed_at must not blank it.
	e.post(t, "issues", `{"action":"edited","issue":{"number":7,"title":"Closed issue","state":"closed",`+
		`"body":"","updated_at":"2026-01-02T00:00:00Z"},"repository":{"full_name":"o/r"}}`)
	if got := boardClosedAt(t); got != "2026-01-01T00:00:00Z" {
		t.Fatalf("edited webhook blanked closed_at: %q", got)
	}
	rec := e.cachedIssue(t, "o/r", 7)
	var info hub.IssueInfo
	if err := json.Unmarshal(rec.Data, &info); err != nil {
		t.Fatalf("decode cached issue: %v", err)
	}
	if info.ClosedAt != "2026-01-01T00:00:00Z" {
		t.Fatalf("persisted IssueInfo closed_at = %q, want 2026-01-01T00:00:00Z", info.ClosedAt)
	}
	if rec.ClosedAt.IsZero() {
		t.Fatalf("persisted IssueCacheRecord.ClosedAt is zero, want the seeded timestamp")
	}

	// A delivery that carries closed_at wins over the cached value.
	e.post(t, "issues", `{"action":"closed","issue":{"number":7,"title":"Closed issue","state":"closed",`+
		`"body":"","updated_at":"2026-01-03T00:00:00Z","closed_at":"2026-01-03T00:00:00Z"},`+
		`"repository":{"full_name":"o/r"}}`)
	if got := boardClosedAt(t); got != "2026-01-03T00:00:00Z" {
		t.Fatalf("board closed_at after close event = %q, want 2026-01-03T00:00:00Z", got)
	}
	rec = e.cachedIssue(t, "o/r", 7)
	if err := json.Unmarshal(rec.Data, &info); err != nil {
		t.Fatalf("decode cached issue: %v", err)
	}
	if info.ClosedAt != "2026-01-03T00:00:00Z" {
		t.Fatalf("persisted IssueInfo closed_at = %q, want 2026-01-03T00:00:00Z", info.ClosedAt)
	}

	// A reopened delivery (state "open", no closed_at) must clear the stale
	// closed_at instead of preserving it: an open card never reports a
	// completion timestamp.
	e.post(t, "issues", `{"action":"reopened","issue":{"number":7,"title":"Closed issue","state":"open",`+
		`"body":"","updated_at":"2026-01-04T00:00:00Z"},"repository":{"full_name":"o/r"}}`)
	if got := boardClosedAt(t); got != "" {
		t.Fatalf("board closed_at after reopen = %q, want empty", got)
	}
	rec = e.cachedIssue(t, "o/r", 7)
	if err := json.Unmarshal(rec.Data, &info); err != nil {
		t.Fatalf("decode cached issue: %v", err)
	}
	if info.ClosedAt != "" || info.State != "open" {
		t.Fatalf("persisted IssueInfo after reopen = %+v, want state open with empty closed_at", info)
	}
	if !rec.ClosedAt.IsZero() {
		t.Fatalf("persisted IssueCacheRecord.ClosedAt after reopen = %v, want zero", rec.ClosedAt)
	}
	e.assertNoSpawns(t)
}

// TestBoardWebhookPullRequestEvent drives a pull_request event end-to-end,
// including the draft flag surfacing on the rendered board.
func TestBoardWebhookPullRequestEvent(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	body := `{"action":"opened","pull_request":{"number":52,"title":"Draft thing","state":"open","draft":true,` +
		`"body":"Closes #248","base":{"ref":"main"},"head":{"ref":"bot/issue-248","sha":"h52"},` +
		`"changed_files":3,"additions":9,"deletions":1,` +
		`"labels":[{"name":"enhancement"}]},"repository":{"full_name":"o/r"}}`
	e.post(t, "pull_request", body)

	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil || pr.PR == nil {
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
	}
	if !pr.PR.Draft || pr.PR.State != "open" || pr.PR.Title != "Draft thing" {
		t.Fatalf("PR card = %+v", pr.PR)
	}
	if len(pr.PR.Labels) != 1 || pr.PR.Labels[0] != "enhancement" {
		t.Fatalf("PR labels = %v", pr.PR.Labels)
	}

	rec, env := e.cachedPR(t, "o/r", 52)
	if env.Pull == nil || !env.Pull.Draft || env.Pull.HeadSHA != "h52" || env.Pull.Base != "main" {
		t.Fatalf("cached pull = %+v", env.Pull)
	}
	if rec.HeadSHA != "h52" || rec.State != "open" {
		t.Fatalf("cached PR record = %+v", rec)
	}

	if n := e.boardUpdates(t); n != 1 {
		t.Fatalf("board_updated events = %d, want 1", n)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookReviewEvent drives a pull_request_review event end-to-end:
// the approved chip flips on the rendered board immediately.
func TestBoardWebhookReviewEvent(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", wbPRBody(52, ""))
	e.post(t, "pull_request_review", `{"action":"submitted","review":{`+
		`"id":777,"state":"APPROVED","body":"lgtm","commit_id":"h52",`+
		`"html_url":"http://x/review/777","submitted_at":"2026-01-01T01:00:00Z",`+
		`"user":{"login":"rev"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)

	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil || pr.PR == nil {
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
	}
	if pr.PR.ReviewState != "approved" {
		t.Fatalf("PR review_state = %q, want approved", pr.PR.ReviewState)
	}

	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Reviews) != 1 || env.Reviews[0].ID != 777 || env.Reviews[0].State != "APPROVED" {
		t.Fatalf("cached reviews = %+v", env.Reviews)
	}

	if n := e.boardUpdates(t); n != 2 {
		t.Fatalf("board_updated events = %d, want 2 (PR + review)", n)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookCheckRunEvent drives a check_run event end-to-end: the
// Checks chip lands on the card and persists in the PR envelope.
func TestBoardWebhookCheckRunEvent(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", wbPRBody(52, ""))
	e.post(t, "check_run", `{"check_run":{"id":100,"name":"build","status":"completed",`+
		`"conclusion":"success","head_sha":"h52"},"repository":{"full_name":"o/r"}}`)

	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil {
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
	}
	if len(pr.Checks) != 1 || pr.Checks[0].Name != "build" || pr.Checks[0].Conclusion != "success" || pr.Checks[0].Id != 100 {
		t.Fatalf("checks = %+v", pr.Checks)
	}

	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Checks) != 1 || env.Checks[0].Name != "build" {
		t.Fatalf("cached checks = %+v", env.Checks)
	}

	if n := e.boardUpdates(t); n != 2 {
		t.Fatalf("board_updated events = %d, want 2 (PR + check)", n)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookWorkflowRunEvent drives a workflow_run (push) event
// end-to-end: MainBuild renders from the merge-commit run set.
func TestBoardWebhookWorkflowRunEvent(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", `{"action":"closed","pull_request":{"number":52,"title":"Merged thing","state":"closed",`+
		`"merged":true,"merged_at":"2026-01-01T02:00:00Z","merge_commit_sha":"m52",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	e.post(t, "workflow_run", `{"workflow_run":{"id":555,"name":"CI","event":"push",`+
		`"path":".github/workflows/ci.yml","head_sha":"m52","status":"completed",`+
		`"conclusion":"success","html_url":"http://x/run/555","created_at":"2026-01-01T02:05:00Z"},`+
		`"repository":{"full_name":"o/r"}}`)

	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil {
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
	}
	if pr.PR == nil || !pr.PR.Merged || pr.PR.MergeCommitSHA != "m52" {
		t.Fatalf("PR card = %+v", pr.PR)
	}
	if pr.MainBuild == nil || pr.MainBuild.Status != "completed" || pr.MainBuild.Conclusion != "success" {
		t.Fatalf("main_build = %+v", pr.MainBuild)
	}

	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Runs) != 1 || env.Runs[0].Conclusion != "success" || env.Runs[0].Path != ".github/workflows/ci.yml" {
		t.Fatalf("cached runs = %+v", env.Runs)
	}

	if n := e.boardUpdates(t); n != 2 {
		t.Fatalf("board_updated events = %d, want 2 (PR + run)", n)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookWorkflowRunProgression covers issue #843: same-run
// workflow_run deliveries (identical created_at across queued →
// in_progress → completed) must advance the cached run via the
// boardRunProgresses guard instead of being dropped by the CreatedAt-only
// stale check, while out-of-order earlier-stage deliveries never regress a
// cached completed run, genuinely older distinct runs are still discarded,
// and a strictly-newer distinct re-run supersedes the completed verdict.
func TestBoardWebhookWorkflowRunProgression(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", `{"action":"closed","pull_request":{"number":52,"title":"Merged thing","state":"closed",`+
		`"merged":true,"merged_at":"2026-01-01T02:00:00Z","merge_commit_sha":"m52",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)

	const (
		createdAt = "2026-01-01T02:05:00Z"
		url       = "http://x/run/555"
	)
	postRun := func(t *testing.T, status, conclusion string) {
		t.Helper()
		e.post(t, "workflow_run", `{"workflow_run":{"id":555,"name":"CI","event":"push",`+
			`"path":".github/workflows/ci.yml","head_sha":"m52","status":"`+status+`",`+
			`"conclusion":"`+conclusion+`","html_url":"`+url+`","created_at":"`+createdAt+`"},`+
			`"repository":{"full_name":"o/r"}}`)
	}
	mainBuild := func(t *testing.T) *wbCard {
		t.Helper()
		b := e.board(t)
		for i := range b.Cards {
			if b.Cards[i].PRNumber == 52 {
				return &b.Cards[i]
			}
		}
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
		return nil
	}
	// cachedRuns reads the persisted runs for PR 52 (the webhook persists
	// synchronously through upsertPRCache).
	cachedRuns := func(t *testing.T) []hub.ActionsRunInfo {
		t.Helper()
		_, env := e.cachedPR(t, "o/r", 52)
		return env.Runs
	}

	// Same-run progression: queued → in_progress → completed, all with the
	// identical created_at (GitHub's immutable webhook timestamp). Before
	// the fix, every delivery after the first was silently dropped by the
	// CreatedAt-only stale guard.
	postRun(t, "queued", "")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "queued" {
		t.Fatalf("after queued delivery: cached runs = %+v", runs)
	}
	postRun(t, "in_progress", "")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "in_progress" {
		t.Fatalf("after in_progress delivery: cached runs = %+v", runs)
	}
	postRun(t, "completed", "success")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "success" {
		t.Fatalf("after completed delivery: cached runs = %+v", runs)
	}
	if pr := mainBuild(t); pr.MainBuild == nil || pr.MainBuild.Status != "completed" || pr.MainBuild.Conclusion != "success" {
		t.Fatalf("after completed delivery: main_build = %+v", pr.MainBuild)
	}

	// Out-of-order delivery: an in_progress payload (even with a strictly
	// newer created_at) must not regress the cached completed run.
	e.post(t, "workflow_run", `{"workflow_run":{"id":555,"name":"CI","event":"push",`+
		`"path":".github/workflows/ci.yml","head_sha":"m52","status":"in_progress",`+
		`"html_url":"`+url+`","created_at":"2026-01-01T02:05:01Z"},`+
		`"repository":{"full_name":"o/r"}}`)
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "success" {
		t.Fatalf("completed regressed on out-of-order delivery: cached runs = %+v", runs)
	}

	// A genuinely older distinct run (different html_url, older created_at)
	// is still discarded.
	e.post(t, "workflow_run", `{"workflow_run":{"id":554,"name":"CI","event":"push",`+
		`"path":".github/workflows/ci.yml","head_sha":"m52","status":"in_progress",`+
		`"html_url":"http://x/run/554","created_at":"2026-01-01T02:04:00Z"},`+
		`"repository":{"full_name":"o/r"}}`)
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].HTMLURL != url || runs[0].Status != "completed" {
		t.Fatalf("older distinct run replaced cached run: cached runs = %+v", runs)
	}

	// A strictly-newer distinct record (new id/html_url/created_at — a
	// producer that mints a separate run instead of bumping the attempt;
	// GitHub's own re-runs reuse the record and are covered by
	// TestBoardWebhookWorkflowRunRerunAttempt) delivered while
	// queued/in_progress must supersede the cached completed verdict instead
	// of being pinned by the completed-never-regresses rule, and its own
	// completed delivery then completes the same-run progression.
	e.post(t, "workflow_run", `{"workflow_run":{"id":556,"name":"CI","event":"push",`+
		`"path":".github/workflows/ci.yml","head_sha":"m52","status":"in_progress",`+
		`"html_url":"http://x/run/556","created_at":"2026-01-01T02:06:00Z"},`+
		`"repository":{"full_name":"o/r"}}`)
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "in_progress" || runs[0].HTMLURL != "http://x/run/556" {
		t.Fatalf("re-run in_progress dropped behind cached completed run: cached runs = %+v", runs)
	}
	if pr := mainBuild(t); pr.MainBuild == nil || pr.MainBuild.Status != "in_progress" {
		t.Fatalf("board kept stale completed verdict during re-run: main_build = %+v", pr.MainBuild)
	}
	e.post(t, "workflow_run", `{"workflow_run":{"id":556,"name":"CI","event":"push",`+
		`"path":".github/workflows/ci.yml","head_sha":"m52","status":"completed","conclusion":"failure",`+
		`"html_url":"http://x/run/556","created_at":"2026-01-01T02:06:00Z"},`+
		`"repository":{"full_name":"o/r"}}`)
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "failure" {
		t.Fatalf("re-run completed delivery did not finalize: cached runs = %+v", runs)
	}

	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookWorkflowRunRerunAttempt covers GitHub's canonical re-run
// shape ("Re-run failed jobs" / "Re-run all jobs"): the run record is reused
// — same id, same html_url, unchanged created_at — with an incremented
// run_attempt. The higher-attempt deliveries (queued then completed) must
// supersede and finalize over the cached completed verdict via the
// (run id, attempt) key, while a same-attempt or older-attempt delivery
// never supersedes it.
func TestBoardWebhookWorkflowRunRerunAttempt(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", `{"action":"closed","pull_request":{"number":52,"title":"Merged thing","state":"closed",`+
		`"merged":true,"merged_at":"2026-01-01T02:00:00Z","merge_commit_sha":"m52",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)

	const (
		createdAt = "2026-01-01T02:05:00Z"
		url       = "http://x/run/555"
	)
	// postAttempt delivers an attempt of run 555; every attempt shares the
	// identical immutable html_url/created_at, as GitHub's re-runs do.
	postAttempt := func(t *testing.T, attempt int, status, conclusion string) {
		t.Helper()
		e.post(t, "workflow_run", `{"workflow_run":{"id":555,"name":"CI","event":"push",`+
			`"path":".github/workflows/ci.yml","head_sha":"m52","run_attempt":`+strconv.Itoa(attempt)+`,"status":"`+status+`",`+
			`"conclusion":"`+conclusion+`","html_url":"`+url+`","created_at":"`+createdAt+`"},`+
			`"repository":{"full_name":"o/r"}}`)
	}
	cachedRuns := func(t *testing.T) []hub.ActionsRunInfo {
		t.Helper()
		_, env := e.cachedPR(t, "o/r", 52)
		return env.Runs
	}
	mainBuild := func(t *testing.T) *wbCard {
		t.Helper()
		b := e.board(t)
		for i := range b.Cards {
			if b.Cards[i].PRNumber == 52 {
				return &b.Cards[i]
			}
		}
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
		return nil
	}

	// Attempt 1 completes successfully.
	postAttempt(t, 1, "queued", "")
	postAttempt(t, 1, "completed", "success")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "success" {
		t.Fatalf("after attempt 1 completion: cached runs = %+v", runs)
	}
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].RunID != 555 || runs[0].Attempt != 1 {
		t.Fatalf("(run id, attempt) not persisted with the PR envelope: cached runs = %+v", runs)
	}

	// Re-run: attempt 2 of the SAME run record (same id/html_url/created_at)
	// queued — must supersede the cached completed verdict rather than be
	// pinned by the completed-never-regresses rule (before the fix this
	// delivery was dropped: equal html_url, equal created_at).
	postAttempt(t, 2, "queued", "")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "queued" || runs[0].Attempt != 2 || runs[0].RunID != 555 {
		t.Fatalf("re-run queued delivery did not supersede completed verdict: cached runs = %+v", runs)
	}
	if pr := mainBuild(t); pr.MainBuild == nil || pr.MainBuild.Status != "in_progress" {
		// aggregatePushRuns folds the non-completed re-run into in_progress.
		t.Fatalf("board kept stale completed verdict during re-run: main_build = %+v", pr.MainBuild)
	}

	// Mid-re-run window: a late/redelivered attempt-1 completed(success)
	// payload (GitHub's at-least-once webhook redelivery) must not replace
	// the cached attempt-2 entry even though boardRunProgresses' stage
	// ranking alone (completed > queued) would let it through.
	postAttempt(t, 1, "completed", "success")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "queued" || runs[0].Attempt != 2 {
		t.Fatalf("older attempt delivery regressed the in-flight re-run: cached runs = %+v", runs)
	}
	if pr := mainBuild(t); pr.MainBuild == nil || pr.MainBuild.Status != "in_progress" {
		t.Fatalf("board regressed to stale verdict on older-attempt delivery: main_build = %+v", pr.MainBuild)
	}

	// Attempt 2's queued delivery is not stale-by-attempt but must not
	// re-supersede (same attempt only progresses via boardRunProgresses);
	// then attempt 2's completed(failure) delivery finalizes it.
	postAttempt(t, 2, "in_progress", "")
	postAttempt(t, 2, "completed", "failure")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "failure" || runs[0].Attempt != 2 {
		t.Fatalf("re-run completed delivery did not finalize: cached runs = %+v", runs)
	}
	if pr := mainBuild(t); pr.MainBuild == nil || pr.MainBuild.Status != "completed" || pr.MainBuild.Conclusion != "failure" {
		t.Fatalf("main_build = %+v after re-run completion", pr.MainBuild)
	}

	// A late out-of-order attempt-1 completed(success) delivery must not
	// regress the newer attempt's verdict.
	postAttempt(t, 1, "completed", "success")
	if runs := cachedRuns(t); len(runs) != 1 || runs[0].Conclusion != "failure" || runs[0].Attempt != 2 {
		t.Fatalf("older attempt delivery regressed the cached verdict: cached runs = %+v", runs)
	}

	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookWorkflowRunKeepsSiblingRuns verifies the in-place replace
// keeps the other workflows' cached runs on the same merge SHA: a CI
// delivery replaces only the CI entry, so a Lint verdict already cached
// survives instead of being silently dropped (which would let
// aggregatePushRuns decide the merge verdict without it until the next
// poll).
func TestBoardWebhookWorkflowRunKeepsSiblingRuns(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", `{"action":"closed","pull_request":{"number":52,"title":"Merged thing","state":"closed",`+
		`"merged":true,"merged_at":"2026-01-01T02:00:00Z","merge_commit_sha":"m52",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	post := func(name, path, url string) {
		e.post(t, "workflow_run", `{"workflow_run":{"id":555,"name":"`+name+`","event":"push",`+
			`"path":"`+path+`","head_sha":"m52","status":"completed","conclusion":"success",`+
			`"html_url":"`+url+`","created_at":"2026-01-01T02:05:00Z"},`+
			`"repository":{"full_name":"o/r"}}`)
	}
	post("CI", ".github/workflows/ci.yml", "http://x/run/555")
	post("Lint", ".github/workflows/lint.yml", "http://x/run/554")

	// A newer CI delivery replaces the CI entry in place; the Lint entry
	// after it must survive.
	e.post(t, "workflow_run", `{"workflow_run":{"id":556,"name":"CI","event":"push",`+
		`"path":".github/workflows/ci.yml","head_sha":"m52","status":"in_progress",`+
		`"html_url":"http://x/run/556","created_at":"2026-01-01T02:06:00Z"},`+
		`"repository":{"full_name":"o/r"}}`)
	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Runs) != 2 {
		t.Fatalf("sibling run dropped on in-place replace: cached runs = %+v", env.Runs)
	}
	var ci, lint *hub.ActionsRunInfo
	for i := range env.Runs {
		switch env.Runs[i].Path {
		case ".github/workflows/ci.yml":
			ci = &env.Runs[i]
		case ".github/workflows/lint.yml":
			lint = &env.Runs[i]
		}
	}
	if ci == nil || ci.Status != "in_progress" || ci.HTMLURL != "http://x/run/556" {
		t.Fatalf("CI run not replaced in place: %+v", ci)
	}
	if lint == nil || lint.Status != "completed" || lint.Conclusion != "success" {
		t.Fatalf("Lint sibling run lost or altered: %+v", lint)
	}

	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookCheckRunKeepsSiblingRuns verifies the in-place replace in
// webhookCheckRun keeps the other checks' cached runs on the same head SHA:
// an updated build delivery replaces only the build entry, so a lint verdict
// already cached survives instead of being silently dropped (which would let
// aggregatePushRuns-style verdicts lose its conclusion until the next poll).
// Twin of TestBoardWebhookWorkflowRunKeepsSiblingRuns for the check_run path.
func TestBoardWebhookCheckRunKeepsSiblingRuns(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", wbPRBody(52, ""))
	post := func(id int, name, status, conclusion string) {
		e.post(t, "check_run", `{"check_run":{"id":`+itoa(id)+`,"name":"`+name+`","status":"`+status+`","conclusion":"`+conclusion+`","head_sha":"h52"},`+
			`"repository":{"full_name":"o/r"}}`)
	}
	post(100, "build", "completed", "success")
	post(101, "lint", "completed", "failure")

	// A newer build delivery replaces the build entry in place; the lint
	// entry after it must survive.
	post(102, "build", "in_progress", "")
	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Checks) != 2 {
		t.Fatalf("sibling check dropped on in-place replace: cached checks = %+v", env.Checks)
	}
	var build, lint *hub.CheckRunInfo
	for i := range env.Checks {
		switch env.Checks[i].Name {
		case "build":
			build = &env.Checks[i]
		case "lint":
			lint = &env.Checks[i]
		}
	}
	if build == nil || build.Id != 102 || build.Status != "in_progress" {
		t.Fatalf("build check not replaced in place: %+v", build)
	}
	if lint == nil || lint.Id != 101 || lint.Status != "completed" || lint.Conclusion != "failure" {
		t.Fatalf("lint sibling check lost or altered: %+v", lint)
	}

	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookTagEvent drives a create (tag push) event end-to-end:
// exactly one FetchTags call (async, off-request), LatestTags updates, and
// the board broadcasts once tags land.
func TestBoardWebhookTagEvent(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.fetcher.mu.Lock()
	e.fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.2.3"}}
	e.fetcher.mu.Unlock()

	e.post(t, "create", `{"ref":"v1.2.3","ref_type":"tag","repository":{"full_name":"o/r"}}`)

	waitForCondition(t, 5*time.Second, func() bool {
		return e.fetcher.callsFor("tags:o/r") == 1
	}, "tag webhook never triggered FetchTags")
	for _, p := range []string{"pull:", "files:", "reviews:", "issue:", "open_issues:", "checks:", "runs:", "policy:", "compare:"} {
		if n := e.fetcher.callsFor(p); n != 0 {
			t.Fatalf("fetcher calls %s* = %d, want 0", p, n)
		}
	}
	waitForCondition(t, 5*time.Second, func() bool {
		return e.boardUpdates(t) >= 1
	}, "tag webhook never broadcast board_updated")

	b := e.board(t)
	if b.LatestTags["o/r"] != "v1.2.3" {
		t.Fatalf("latest_tags = %v, want o/r -> v1.2.3", b.LatestTags)
	}
	e.assertNoSpawns(t)
}

// TestBoardWebhookPullRequestStaleDelivery covers the out-of-order pull_request
// guard: a retry delivery whose updated_at is older than the cached PR must
// not clobber the cache — no broadcast and no store write (the poller 304s
// and could never repair it).
func TestBoardWebhookPullRequestStaleDelivery(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", wbPRBody(52, `"updated_at":"2026-01-02T00:00:00Z",`))
	rec1, env1 := e.cachedPR(t, "o/r", 52)
	if env1.Pull == nil || env1.Pull.UpdatedAt != "2026-01-02T00:00:00Z" {
		t.Fatalf("cached pull UpdatedAt = %+v, want 2026-01-02T00:00:00Z", env1.Pull)
	}

	// Stale retry: older updated_at with a stale title.
	updates := e.boardUpdates(t)
	e.post(t, "pull_request", `{"action":"opened","pull_request":{"number":52,"title":"Stale title","state":"open",`+
		`"updated_at":"2026-01-01T00:00:00Z",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	if n := e.boardUpdates(t); n != updates {
		t.Fatalf("stale pull_request delivery broadcast %d events, want 0", n-updates)
	}
	rec2, env2 := e.cachedPR(t, "o/r", 52)
	if env2.Pull == nil || env2.Pull.Title != "Webhook PR" || env2.Pull.UpdatedAt != "2026-01-02T00:00:00Z" {
		t.Fatalf("stale pull_request delivery clobbered the cache: %+v", env2.Pull)
	}
	if !rec2.FetchedAt.Equal(rec1.FetchedAt) {
		t.Fatalf("stale pull_request delivery wrote through the store (FetchedAt %v -> %v)", rec1.FetchedAt, rec2.FetchedAt)
	}

	// A genuinely newer delivery (later updated_at) still applies.
	e.post(t, "pull_request", `{"action":"edited","pull_request":{"number":52,"title":"Newer title","state":"open",`+
		`"updated_at":"2026-01-03T00:00:00Z",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	if n := e.boardUpdates(t); n != updates+1 {
		t.Fatalf("newer pull_request delivery broadcast %d events, want 1", n-updates)
	}
	_, env3 := e.cachedPR(t, "o/r", 52)
	if env3.Pull == nil || env3.Pull.Title != "Newer title" || env3.Pull.UpdatedAt != "2026-01-03T00:00:00Z" {
		t.Fatalf("newer pull_request delivery did not apply: %+v", env3.Pull)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookReviewStaleDelivery covers the out-of-order review guards:
//  1. a retry with an older submitted_at must not clobber a newer cached
//     same-ID review;
//  2. a dismissed delivery flips the review to DISMISSED (chip unreviewed);
//  3. a replayed submitted delivery cannot resurrect the approved state.
func TestBoardWebhookReviewStaleDelivery(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", wbPRBody(52, ""))
	e.post(t, "pull_request_review", `{"action":"submitted","review":{`+
		`"id":777,"state":"APPROVED","body":"lgtm","commit_id":"h52",`+
		`"html_url":"http://x/review/777","submitted_at":"2026-01-02T00:00:00Z",`+
		`"user":{"login":"rev"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)

	// Stale retry: same ID, older submitted_at, stale state.
	updates := e.boardUpdates(t)
	e.post(t, "pull_request_review", `{"action":"submitted","review":{`+
		`"id":777,"state":"COMMENTED","body":"old","commit_id":"h52",`+
		`"html_url":"http://x/review/777","submitted_at":"2026-01-01T00:00:00Z",`+
		`"user":{"login":"rev"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)
	if n := e.boardUpdates(t); n != updates {
		t.Fatalf("stale review delivery broadcast %d events, want 0", n-updates)
	}
	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Reviews) != 1 || env.Reviews[0].State != "APPROVED" || env.Reviews[0].SubmittedAt != "2026-01-02T00:00:00Z" {
		t.Fatalf("stale review delivery clobbered the cache: %+v", env.Reviews)
	}

	// Dismissal: the cached review flips to DISMISSED and the chip drops.
	e.post(t, "pull_request_review", `{"action":"dismissed","review":{`+
		`"id":777,"state":"APPROVED","body":"lgtm","commit_id":"h52",`+
		`"html_url":"http://x/review/777","submitted_at":"2026-01-02T00:00:00Z",`+
		`"user":{"login":"rev"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)
	b := e.board(t)
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 && b.Cards[i].PR != nil && b.Cards[i].PR.ReviewState != "unreviewed" {
			t.Fatalf("dismissed review review_state = %q, want unreviewed", b.Cards[i].PR.ReviewState)
		}
	}
	_, env = e.cachedPR(t, "o/r", 52)
	if len(env.Reviews) != 1 || env.Reviews[0].State != "DISMISSED" {
		t.Fatalf("dismissed review not recorded: %+v", env.Reviews)
	}

	// Replayed submitted delivery (same submitted_at) must not resurrect.
	updates = e.boardUpdates(t)
	e.post(t, "pull_request_review", `{"action":"submitted","review":{`+
		`"id":777,"state":"APPROVED","body":"lgtm","commit_id":"h52",`+
		`"html_url":"http://x/review/777","submitted_at":"2026-01-02T00:00:00Z",`+
		`"user":{"login":"rev"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)
	if n := e.boardUpdates(t); n != updates {
		t.Fatalf("replayed review delivery broadcast %d events, want 0", n-updates)
	}
	_, env = e.cachedPR(t, "o/r", 52)
	if len(env.Reviews) != 1 || env.Reviews[0].State != "DISMISSED" {
		t.Fatalf("replayed review delivery resurrected the approval: %+v", env.Reviews)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookStaleGuards covers the out-of-order protections:
//  1. a merged pull_request delivery followed by a stale "open" payload must
//     not demote the cached merge state;
//  2. a check_run with a lower Id for the same name must not overwrite a
//     higher-Id cached run.
func TestBoardWebhookStaleGuards(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	e.post(t, "pull_request", `{"action":"closed","pull_request":{"number":52,"title":"Merged thing","state":"closed",`+
		`"merged":true,"merged_at":"2026-01-01T02:00:00Z","merge_commit_sha":"m52",`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	// Stale out-of-order delivery: an "open" payload without merge fields.
	e.post(t, "pull_request", `{"action":"opened","pull_request":{"number":52,"title":"Merged thing","state":"open",`+
		`"merged":false,"merge_commit_sha":null,"merged_at":null,`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)

	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil || pr.PR == nil {
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
	}
	if !pr.PR.Merged || pr.PR.MergeCommitSHA != "m52" {
		t.Fatalf("stale open payload demoted the merge: %+v", pr.PR)
	}
	if pr.PR.State != "closed" {
		t.Fatalf("stale open payload demoted State: got %q, want closed", pr.PR.State)
	}
	rec, env := e.cachedPR(t, "o/r", 52)
	if !rec.Merged || rec.MergeCommitSHA != "m52" || env.Pull == nil || !env.Pull.Merged {
		t.Fatalf("persisted merge state demoted: rec=%+v pull=%+v", rec, env.Pull)
	}
	if env.Pull.State != "closed" {
		t.Fatalf("persisted State demoted: got %q, want closed", env.Pull.State)
	}

	// Check-run monotonicity by Id.
	e.post(t, "check_run", `{"check_run":{"id":100,"name":"build","status":"completed",`+
		`"conclusion":"success","head_sha":"h52"},"repository":{"full_name":"o/r"}}`)
	updates := e.boardUpdates(t)
	e.post(t, "check_run", `{"check_run":{"id":50,"name":"build","status":"completed",`+
		`"conclusion":"failure","head_sha":"h52"},"repository":{"full_name":"o/r"}}`)

	b = e.board(t)
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil || len(pr.Checks) != 1 || pr.Checks[0].Id != 100 || pr.Checks[0].Conclusion != "success" {
		t.Fatalf("lower-Id check_run overwrote the higher-Id run: %+v", pr)
	}
	if n := e.boardUpdates(t); n != updates {
		t.Fatalf("stale check_run broadcast %d events, want 0", n-updates)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookBroadcastCoalescing drives a burst of signed check_run
// deliveries (a CI push shape) through the debounce window: every delivery
// still updates the caches, but the burst produces exactly ONE
// board_updated SSE notification, on the trailing edge, and it reflects the
// newest state of every delivery.
func TestBoardWebhookBroadcastCoalescing(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t, hub.WithWebhookBroadcastDebounce(150*time.Millisecond))
	e.seedPRSession(t)
	e.post(t, "pull_request", wbPRBody(52, ""))

	const n = 6
	for i := 1; i <= n; i++ {
		e.post(t, "check_run", `{"check_run":{"id":`+itoa(100+i)+`,"name":"check-`+itoa(i)+`","status":"completed",`+
			`"conclusion":"success","head_sha":"h52"},"repository":{"full_name":"o/r"}}`)
	}

	// The PR delivery and the whole burst share one debounce window: no
	// notification has fired yet while events keep arriving.
	if got := e.boardUpdates(t); got != 0 {
		t.Fatalf("board_updated events during the burst window = %d, want 0", got)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return e.boardUpdates(t) == 1
	}, "coalesced board_updated never fired")

	// The single trailing notification covers the newest state: all n checks
	// are on the card and persisted.
	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil || len(pr.Checks) != n {
		t.Fatalf("checks on card = %+v, want %d", pr, n)
	}
	_, env := e.cachedPR(t, "o/r", 52)
	if len(env.Checks) != n {
		t.Fatalf("cached checks = %d, want %d", len(env.Checks), n)
	}

	// Once the burst settles, no further notifications fire.
	time.Sleep(250 * time.Millisecond)
	if got := e.boardUpdates(t); got != 1 {
		t.Fatalf("board_updated events after settle = %d, want 1", got)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// TestBoardWebhookTagCoalescing drives a burst of concurrent tag deliveries
// for one repo while the first rebuild job is blocked in FetchTags: the
// burst collapses to the in-flight rebuild plus a single queued re-run (two
// FetchTags calls total, not one per delivery), and a second repo's
// deliveries run independently instead of queueing behind o/r's job.
func TestBoardWebhookTagCoalescing(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	gate := make(chan struct{})
	e.fetcher.mu.Lock()
	e.fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1"}, {Tag: "v2"}, {Tag: "v3"}}
	e.fetcher.tags["o2/r"] = []hub.BoardRelease{{Tag: "v9"}}
	e.fetcher.tagsGate = map[string]chan struct{}{"o/r": gate}
	e.fetcher.mu.Unlock()

	// First delivery: the job records its FetchTags call, then blocks.
	e.post(t, "create", `{"ref":"v1","ref_type":"tag","repository":{"full_name":"o/r"}}`)
	waitForCondition(t, 5*time.Second, func() bool {
		return e.fetcher.callsFor("tags:o/r") == 1
	}, "first tag job never reached FetchTags")

	// Burst of four more deliveries for o/r while the job is in flight.
	for _, body := range []string{
		`{"ref":"v2","ref_type":"tag","repository":{"full_name":"o/r"}}`,
		`{"ref":"v3","ref_type":"tag","repository":{"full_name":"o/r"}}`,
		`{"ref":"v3","ref_type":"delete","repository":{"full_name":"o/r"}}`,
		`{"ref":"v3","ref_type":"tag","repository":{"full_name":"o/r"}}`,
	} {
		evType := "create"
		if strings.Contains(body, "delete") {
			evType = "delete"
		}
		e.post(t, evType, body)
	}

	// A different repo is NOT coalesced behind o/r's in-flight job.
	e.post(t, "create", `{"ref":"v9","ref_type":"tag","repository":{"full_name":"o2/r"}}`)
	waitForCondition(t, 5*time.Second, func() bool {
		return e.fetcher.callsFor("tags:o2/r") == 1
	}, "second repo's tag job never ran")
	if n := e.fetcher.callsFor("tags:o/r"); n != 1 {
		t.Fatalf("o/r FetchTags calls while the job is blocked = %d, want 1", n)
	}

	// Release the in-flight job: it finishes, then runs exactly one queued
	// re-run for o/r despite the four collapsed deliveries.
	close(gate)
	waitForCondition(t, 5*time.Second, func() bool {
		return e.fetcher.callsFor("tags:o/r") == 2
	}, "queued tag re-run never ran")
	time.Sleep(200 * time.Millisecond)
	if n := e.fetcher.callsFor("tags:o/r"); n != 2 {
		t.Fatalf("o/r FetchTags calls after settle = %d, want 2 (in-flight + one queued re-run)", n)
	}
	waitForCondition(t, 5*time.Second, func() bool {
		return e.boardUpdates(t) >= 1
	}, "tag webhook never broadcast board_updated")
	e.assertNoSpawns(t)
}

// TestBoardWebhookStaleMergedApplied covers the merge-evidence exemption to
// the PR stale guard: a late merged delivery whose updated_at predates a
// freshly-polled cached PR must still land its merge fields, so the board
// converges on the merge immediately instead of one poll later — while the
// fresher cached non-merge fields (title/updated_at) are retained rather
// than regressed to the stale payload's snapshot.
func TestBoardWebhookStaleMergedApplied(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.seedPRSession(t)
	// Poller-like fresh delivery: cache holds open state, updated_at newer
	// than the merge delivery that follows.
	e.post(t, "pull_request", `{"action":"synchronize","pull_request":{"number":52,"title":"Fresh title","state":"open",`+
		`"updated_at":"2026-01-03T00:00:00Z","merged":false,"html_url":"https://github.com/o/r/pull/52",`+
		`"changed_files":3,"additions":9,"deletions":1,`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	// Late merged delivery with an older updated_at: stale by timestamp but
	// carries merge evidence the cache lacks, so only the merge fields must
	// be carried over the fresher cached record.
	e.post(t, "pull_request", `{"action":"closed","pull_request":{"number":52,"title":"Stale title","state":"closed",`+
		`"updated_at":"2026-01-02T00:00:00Z","merged":true,"merged_at":"2026-01-02T12:00:00Z","merge_commit_sha":"m52",`+
		`"changed_files":1,"additions":2,"deletions":0,`+
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)

	b := e.board(t)
	var pr *wbCard
	for i := range b.Cards {
		if b.Cards[i].PRNumber == 52 {
			pr = &b.Cards[i]
		}
	}
	if pr == nil || pr.PR == nil {
		t.Fatalf("no PR-52 card on board: %+v", b.Cards)
	}
	if !pr.PR.Merged || pr.PR.MergeCommitSHA != "m52" || pr.PR.State != "closed" {
		t.Fatalf("late merged delivery was dropped by the stale guard: %+v", pr.PR)
	}
	if pr.PR.Title != "Fresh title" {
		t.Fatalf("stale payload regressed fresher cached title: %+v", pr.PR)
	}
	// The pr_merged notification in this stale-guard path must carry the
	// cached (fresher) title/stats, not the superseded payload's.
	evMerge := e.prEvents(t, "pr_merged")
	if len(evMerge) != 1 {
		t.Fatalf("pr_merged events = %d, want 1", len(evMerge))
	}
	p := decodePREvent(t, evMerge[0])
	if p.Title != "Fresh title" {
		t.Fatalf("pr_merged payload title = %q, want fresher cached title", p.Title)
	}
	if p.ChangedFiles != 3 || p.Additions != 9 || p.Deletions != 1 {
		t.Fatalf("pr_merged stats = %+v, want the cached record's 3/9/1", p)
	}
	rec, env := e.cachedPR(t, "o/r", 52)
	if !rec.Merged || rec.MergeCommitSHA != "m52" {
		t.Fatalf("persisted merge state missing: rec=%+v", rec)
	}
	if env.Pull == nil || env.Pull.Title != "Fresh title" || env.Pull.UpdatedAt != "2026-01-03T00:00:00Z" ||
		!env.Pull.Merged || env.Pull.MergeCommitSHA != "m52" || env.Pull.MergedAt != "2026-01-02T12:00:00Z" {
		t.Fatalf("persisted record regressed to the stale payload: %+v", env.Pull)
	}
	e.assertNoFetcherCalls(t)
	e.assertNoSpawns(t)
}

// ---------- PR lifecycle events (issue #511) ----------
//
// Each real PR transition (opened, draft → ready, approve, merge) must
// publish exactly one typed event on the hub event log; re-delivered,
// stale, and dismissed deliveries must publish nothing.

// wbPREvent is one decoded pr_opened / pr_review / pr_merged payload.
type wbPREvent struct {
	Repo         string `json:"repo"`
	PRNumber     int    `json:"pr_number"`
	Title        string `json:"title"`
	HTMLURL      string `json:"html_url"`
	Action       string `json:"action"`
	Head         string `json:"head"`
	Base         string `json:"base"`
	Reviewer     string `json:"reviewer"`
	ChangedFiles int    `json:"changed_files"`
	Additions    int    `json:"additions"`
	Deletions    int    `json:"deletions"`
}

// prEvents lists the hub event log's events of one type.
func (e *boardWebhookEnv) prEvents(t *testing.T, evType string) []events.Event {
	t.Helper()
	evs, err := e.srv.EventLog().List(context.Background(), events.EventFilter{Type: evType, Limit: 100})
	if err != nil {
		t.Fatalf("list %s events: %v", evType, err)
	}
	return evs
}

// decodePREvent decodes one lifecycle event payload.
func decodePREvent(t *testing.T, ev events.Event) wbPREvent {
	t.Helper()
	var p wbPREvent
	if err := json.Unmarshal(ev.Payload, &p); err != nil {
		t.Fatalf("decode %s payload %s: %v", ev.Type, ev.Payload, err)
	}
	return p
}

// TestBoardWebhookPREventOpened: a first-seen "opened" delivery publishes
// exactly one pr_opened event; a re-delivered identical body publishes
// nothing (changed/stale guards hold).
func TestBoardWebhookPREventOpened(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	body := `{"action":"opened","pull_request":{"number":52,"title":"Webhook PR","state":"open","draft":false,` +
		`"html_url":"https://github.com/o/r/pull/52","changed_files":3,"additions":9,"deletions":1,` +
		`"base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`
	e.post(t, "pull_request", body)

	evs := e.prEvents(t, "pr_opened")
	if len(evs) != 1 {
		t.Fatalf("pr_opened events = %d, want 1", len(evs))
	}
	p := decodePREvent(t, evs[0])
	if p.Repo != "o/r" || p.PRNumber != 52 || p.Action != "opened" {
		t.Fatalf("pr_opened payload = %+v", p)
	}
	if p.Title != "Webhook PR" || p.HTMLURL != "https://github.com/o/r/pull/52" {
		t.Fatalf("pr_opened payload title/url = %+v", p)
	}
	if p.Head != "bot/issue-52" || p.Base != "main" {
		t.Fatalf("pr_opened payload head/base = %+v", p)
	}
	if evs[0].Repo != "o/r" {
		t.Fatalf("pr_opened envelope repo = %q, want o/r", evs[0].Repo)
	}

	// The Opened watermark persists with the PR row (issue #518), so any
	// replica observing the store sees the open as already announced.
	_, env := e.cachedPR(t, "o/r", 52)
	if !env.Notified.Opened {
		t.Fatalf("persisted notification watermark = %+v, want Opened set", env.Notified)
	}

	// Re-delivered identical body: no cache change, no re-notification.
	e.post(t, "pull_request", body)
	if evs := e.prEvents(t, "pr_opened"); len(evs) != 1 {
		t.Fatalf("re-delivered opened published %d pr_opened events, want 1 total", len(evs))
	}
}

// TestBoardWebhookPREventReadyForReview: a draft → ready transition
// publishes pr_opened with the ready_for_review action; a repeat of the same
// ready body publishes nothing more.
func TestBoardWebhookPREventReadyForReview(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.post(t, "pull_request", `{"action":"opened","pull_request":{"number":52,"title":"Draft thing","state":"open","draft":true,`+
		`"html_url":"https://github.com/o/r/pull/52","base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	if evs := e.prEvents(t, "pr_opened"); len(evs) != 1 || decodePREvent(t, evs[0]).Action != "opened" {
		t.Fatalf("draft opened events = %+v, want one opened", e.prEvents(t, "pr_opened"))
	}
	ready := `{"action":"ready_for_review","pull_request":{"number":52,"title":"Draft thing","state":"open","draft":false,` +
		`"html_url":"https://github.com/o/r/pull/52","base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`
	e.post(t, "pull_request", ready)
	evs := e.prEvents(t, "pr_opened")
	if len(evs) != 2 {
		t.Fatalf("pr_opened events = %d, want 2 (opened + ready)", len(evs))
	}
	if p := decodePREvent(t, evs[1]); p.Action != "ready_for_review" || p.PRNumber != 52 {
		t.Fatalf("ready_for_review payload = %+v", p)
	}
	// Re-delivered ready body: no further notification.
	e.post(t, "pull_request", ready)
	if evs := e.prEvents(t, "pr_opened"); len(evs) != 2 {
		t.Fatalf("re-delivered ready published %d pr_opened events, want 2 total", len(evs))
	}
}

// TestBoardWebhookPREventMerged: the cached Merged false → true flip
// publishes exactly one pr_merged event (with diff stats); a re-delivered
// merge body publishes nothing more.
func TestBoardWebhookPREventMerged(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.post(t, "pull_request", `{"action":"opened","pull_request":{"number":52,"title":"Merge me","state":"open","draft":false,`+
		`"html_url":"https://github.com/o/r/pull/52","base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	merged := `{"action":"closed","pull_request":{"number":52,"title":"Merge me","state":"closed",` +
		`"merged":true,"merged_at":"2026-01-02T12:00:00Z","merge_commit_sha":"m52",` +
		`"changed_files":3,"additions":9,"deletions":1,` +
		`"html_url":"https://github.com/o/r/pull/52","base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`
	e.post(t, "pull_request", merged)

	evs := e.prEvents(t, "pr_merged")
	if len(evs) != 1 {
		t.Fatalf("pr_merged events = %d, want 1", len(evs))
	}
	p := decodePREvent(t, evs[0])
	if p.PRNumber != 52 || p.Action != "merged" || p.Title != "Merge me" {
		t.Fatalf("pr_merged payload = %+v", p)
	}
	if p.ChangedFiles != 3 || p.Additions != 9 || p.Deletions != 1 {
		t.Fatalf("pr_merged stats = %+v", p)
	}
	// Re-delivered merge body: merge-monotonic guard makes it a no-op.
	e.post(t, "pull_request", merged)
	if evs := e.prEvents(t, "pr_merged"); len(evs) != 1 {
		t.Fatalf("re-delivered merge published %d pr_merged events, want 1 total", len(evs))
	}
}

// TestBoardWebhookPREventReview: a new APPROVED review that flips the
// derived review state publishes one pr_review event with the reviewer;
// re-delivered review IDs, COMMENTED reviews, and dismissed deliveries
// publish nothing.
func TestBoardWebhookPREventReview(t *testing.T) {
	t.Parallel()
	e := newBoardWebhookEnv(t)
	e.post(t, "pull_request", `{"action":"opened","pull_request":{"number":52,"title":"Review me","state":"open","draft":false,`+
		`"html_url":"https://github.com/o/r/pull/52","base":{"ref":"main"},"head":{"ref":"bot/issue-52","sha":"h52"}},"repository":{"full_name":"o/r"}}`)
	approve := `{"action":"submitted","review":{"id":777,"state":"APPROVED","body":"lgtm","commit_id":"h52",` +
		`"html_url":"https://github.com/o/r/pull/52#review-777","submitted_at":"2026-01-01T01:00:00Z",` +
		`"user":{"login":"rev"},"pull_request":{"number":52,"html_url":"https://github.com/o/r/pull/52"}},"repository":{"full_name":"o/r"}}`
	e.post(t, "pull_request_review", approve)

	evs := e.prEvents(t, "pr_review")
	if len(evs) != 1 {
		t.Fatalf("pr_review events = %d, want 1", len(evs))
	}
	p := decodePREvent(t, evs[0])
	if p.Repo != "o/r" || p.PRNumber != 52 || p.Action != "approved" || p.Reviewer != "rev" {
		t.Fatalf("pr_review payload = %+v", p)
	}
	if p.Title != "Review me" || p.HTMLURL != "https://github.com/o/r/pull/52" {
		t.Fatalf("pr_review identity = %+v", p)
	}
	if evs[0].Repo != "o/r" {
		t.Fatalf("pr_review envelope repo = %q, want o/r", evs[0].Repo)
	}

	// Re-delivered review ID: suppressed.
	e.post(t, "pull_request_review", approve)
	// COMMENTED review: derived state leaves approved, but commented is not
	// a qualifying transition — no pr_review.
	e.post(t, "pull_request_review", `{"action":"submitted","review":{"id":778,"state":"COMMENTED","body":"nit",`+
		`"submitted_at":"2026-01-01T02:00:00Z","user":{"login":"nit"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)
	// Dismissed delivery of the comment: terminal, no event.
	e.post(t, "pull_request_review", `{"action":"dismissed","review":{"id":778,"state":"COMMENTED",`+
		`"submitted_at":"2026-01-01T02:00:00Z","user":{"login":"nit"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)
	// Re-approval after the dismissal must NOT resurrect: the dismissed ID
	// is cached DISMISSED, so the replay hits the stale guard.
	e.post(t, "pull_request_review", approve)
	if evs := e.prEvents(t, "pr_review"); len(evs) != 1 {
		t.Fatalf("pr_review events = %d, want 1 total (re-deliveries/comment/dismissal silent)", len(evs))
	}

	// A fresh CHANGES_REQUESTED review flips approved → changes_requested:
	// exactly one more pr_review.
	e.post(t, "pull_request_review", `{"action":"submitted","review":{"id":779,"state":"CHANGES_REQUESTED","body":"fix up",`+
		`"submitted_at":"2026-01-01T03:00:00Z","user":{"login":"boss"},"pull_request":{"number":52}},"repository":{"full_name":"o/r"}}`)
	evs = e.prEvents(t, "pr_review")
	if len(evs) != 2 {
		t.Fatalf("pr_review events = %d, want 2", len(evs))
	}
	if p := decodePREvent(t, evs[1]); p.Action != "changes_requested" || p.Reviewer != "boss" {
		t.Fatalf("changes_requested payload = %+v", p)
	}
}
