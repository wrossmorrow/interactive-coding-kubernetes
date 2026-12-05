package hub_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// fakeBoardFetcher is a conditional-ETag fake of the board's read-only GitHub
// polling. First call per key returns data + a fresh etag; a call whose etag
// matches the stored one returns notModified.
type fakeBoardFetcher struct {
	mu          sync.Mutex
	pulls       map[string]*hub.PullInfo
	files       map[string][]string
	reviews     map[string][]hub.PullReview
	issues      map[string]*hub.IssueInfo
	checks      map[string][]hub.CheckRunInfo
	runs        map[string][]hub.ActionsRunInfo
	runsErr     map[string]error
	policies    map[string]*hub.AutomergePolicy
	openIssues  map[string][]hub.IssueInfo
	tags        map[string][]hub.BoardRelease
	compares    map[string]int
	compareErr  map[string]error
	tagsErr     map[string]error
	tegs        map[string]string
	calls       map[string]int
	compareTags []string
	// seenEtag records the most recent etag argument received per fetch key
	// (used by the board-cache hydration tests to verify stored ETags are
	// sent on a warm start).
	seenEtag map[string]string
}

func newFakeBoardFetcher() *fakeBoardFetcher {
	return &fakeBoardFetcher{
		pulls:      map[string]*hub.PullInfo{},
		files:      map[string][]string{},
		reviews:    map[string][]hub.PullReview{},
		issues:     map[string]*hub.IssueInfo{},
		checks:     map[string][]hub.CheckRunInfo{},
		runs:       map[string][]hub.ActionsRunInfo{},
		runsErr:    map[string]error{},
		policies:   map[string]*hub.AutomergePolicy{},
		openIssues: map[string][]hub.IssueInfo{},
		tags:       map[string][]hub.BoardRelease{},
		compares:   map[string]int{},
		compareErr: map[string]error{},
		tagsErr:    map[string]error{},
		tegs:       map[string]string{},
		calls:      map[string]int{},
		seenEtag:   map[string]string{},
	}
}

func (f *fakeBoardFetcher) notModified(etag, key string) bool {
	f.seenEtag[key] = etag
	return etag != "" && etag == f.tegs[key]
}

func (f *fakeBoardFetcher) nextETag(key string) string {
	f.calls["etag:"+key]++
	return fmt.Sprintf("etag-%d", f.calls["etag:"+key])
}

func (f *fakeBoardFetcher) FetchPull(_ context.Context, repo string, pr int, etag string) (*hub.PullInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, pr)
	f.calls["pull:"+key]++
	if f.notModified(etag, "pull:"+key) {
		return nil, etag, true, nil
	}
	if f.pulls[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("pull:" + key)
	f.tegs["pull:"+key] = e
	return f.pulls[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchPullFiles(_ context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, pr)
	f.calls["files:"+key]++
	if f.notModified(etag, "files:"+key) {
		return nil, etag, true, nil
	}
	if f.files[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("files:" + key)
	f.tegs["files:"+key] = e
	return f.files[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchReviews(_ context.Context, repo string, pr int, etag string) ([]hub.PullReview, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, pr)
	f.calls["reviews:"+key]++
	if f.notModified(etag, "reviews:"+key) {
		return nil, etag, true, nil
	}
	if f.reviews[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("reviews:" + key)
	f.tegs["reviews:"+key] = e
	return f.reviews[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchIssue(_ context.Context, repo string, issue int, etag string) (*hub.IssueInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%d", repo, issue)
	f.calls["issue:"+key]++
	if f.notModified(etag, "issue:"+key) {
		return nil, etag, true, nil
	}
	if f.issues[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("issue:" + key)
	f.tegs["issue:"+key] = e
	return f.issues[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchCheckRuns(_ context.Context, repo string, sha string, etag string) ([]hub.CheckRunInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%s", repo, sha)
	f.calls["checks:"+key]++
	if f.notModified(etag, "checks:"+key) {
		return nil, etag, true, nil
	}
	if f.checks[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("checks:" + key)
	f.tegs["checks:"+key] = e
	return f.checks[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchActionsRuns(_ context.Context, repo string, sha string, etag string) ([]hub.ActionsRunInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%s", repo, sha)
	f.calls["runs:"+key]++
	if err := f.runsErr[key]; err != nil {
		return nil, etag, false, err
	}
	if f.notModified(etag, "runs:"+key) {
		return nil, etag, true, nil
	}
	if f.runs[key] == nil {
		return nil, etag, false, nil
	}
	e := f.nextETag("runs:" + key)
	f.tegs["runs:"+key] = e
	return f.runs[key], e, false, nil
}

func (f *fakeBoardFetcher) FetchAutomergePolicy(_ context.Context, repo string, etag string) (*hub.AutomergePolicy, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["policy:"+repo]++
	if f.notModified(etag, "policy:"+repo) {
		return nil, etag, true, nil
	}
	if f.policies[repo] == nil {
		return nil, etag, false, hub.ErrAutomergePolicyAbsent
	}
	e := f.nextETag("policy:" + repo)
	f.tegs["policy:"+repo] = e
	return f.policies[repo], e, false, nil
}

func (f *fakeBoardFetcher) FetchTags(_ context.Context, repo string, etag string) ([]hub.BoardRelease, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["tags:"+repo]++
	if f.notModified(etag, "tags:"+repo) {
		return nil, etag, true, nil
	}
	if err := f.tagsErr[repo]; err != nil {
		return nil, etag, false, err
	}
	tags := f.tags[repo]
	e := f.nextETag("tags:" + repo)
	f.tegs["tags:"+repo] = e
	return tags, e, false, nil
}

func (f *fakeBoardFetcher) FetchCompare(_ context.Context, repo string, base string, head string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := fmt.Sprintf("%s#%s#%s", repo, base, head)
	f.calls["compare:"+key]++
	f.compareTags = append(f.compareTags, head)
	if err := f.compareErr[key]; err != nil {
		return 0, err
	}
	return f.compares[key], nil
}

func (f *fakeBoardFetcher) FetchOpenIssues(_ context.Context, repo string, etag string) ([]hub.IssueInfo, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls["open_issues:"+repo]++
	if f.notModified(etag, "open_issues:"+repo) {
		return nil, etag, true, nil
	}
	issues := f.openIssues[repo]
	e := f.nextETag("open_issues:" + repo)
	f.tegs["open_issues:"+repo] = e
	return issues, e, false, nil
}

func (f *fakeBoardFetcher) callsFor(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for k, v := range f.calls {
		if strings.HasPrefix(k, prefix) {
			n += v
		}
	}
	return n
}

// seedMeta writes one sessions.Metadata entry into the store.
func seedBoardMeta(t *testing.T, store sessions.Store, m sessions.Metadata) {
	t.Helper()
	b, err := json.MarshalIndent(&m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func nowISO() string { return time.Now().UTC().Format(time.RFC3339) }

func newStore(t *testing.T) sessions.Store {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestBoardFailOpenRouteNoGitHubToken(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID:             "sess-1",
		Repo:                  "o/r",
		SessionKind:           sessions.KindPlanner,
		Status:                sessions.StatusActive,
		UpdatedAt:             "2026-08-02T00:00:00Z",
		IssueNumber:           7,
		PRNumber:              9,
		WakeupsSinceHumanTurn: 1,
		ToolCalls:             3,
	})
	spawner := &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		GeneratedAt      string `json:"generated_at"`
		GitHubConfigured bool   `json:"github_configured"`
		Cards            []struct {
			Repo     string `json:"repo"`
			IssueNum int    `json:"issue_number"`
			PRNum    int    `json:"pr_number"`
			Sessions []struct {
				SessionID string `json:"session_id"`
			} `json:"sessions"`
			Stats struct {
				Wakeups   int   `json:"wakeups"`
				ToolCalls int64 `json:"tool_calls"`
			} `json:"stats"`
			PR *struct {
				Number int `json:"number"`
			} `json:"pr"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if resp.GitHubConfigured {
		t.Fatal("github_configured = true, want false when no watcher attached")
	}
	if resp.GeneratedAt == "" {
		t.Fatal("generated_at is empty")
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	card := resp.Cards[0]
	if card.IssueNum != 7 || card.PRNum != 9 {
		t.Fatalf("card ids = issue %d pr %d, want issue 7 pr 9", card.IssueNum, card.PRNum)
	}
	if card.PR != nil {
		t.Fatal("pr should be null without GitHub data")
	}
	if card.Stats.Wakeups != 1 || card.Stats.ToolCalls != 3 {
		t.Fatalf("stats = %+v, want wakeups=1 tool_calls=3", card.Stats)
	}
	if len(card.Sessions) != 1 || card.Sessions[0].SessionID != "sess-1" {
		t.Fatalf("sessions = %+v, want sess-1", card.Sessions)
	}
}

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

func TestFetchCheckRunsLatestFilterAndDedupsByID(t *testing.T) {
	t.Parallel()
	var gotRequestURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRequestURI = r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"check_runs":[
			{"id":10,"name":"build","status":"completed","conclusion":"failure"},
			{"id":20,"name":"build","status":"completed","conclusion":"success"}
		]}`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	out, _, notModified, err := fetcher.FetchCheckRuns(context.Background(), "o/r", "sha", "")
	if err != nil {
		t.Fatalf("FetchCheckRuns err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if !strings.Contains(gotRequestURI, "check-runs?") ||
		!strings.Contains(gotRequestURI, "filter=latest") ||
		!strings.Contains(gotRequestURI, "per_page=100") {
		t.Fatalf("requested URL = %q, want filter=latest&per_page=100", gotRequestURI)
	}
	if len(out) != 1 {
		t.Fatalf("checks = %+v, want one deduped entry", out)
	}
	if out[0].Id != 20 || out[0].Name != "build" || out[0].Conclusion != "success" {
		t.Fatalf("deduped check = %+v, want highest-id (id=20) success attempt", out[0])
	}
}

func TestFetchReviewsDecodesAndPassesETag(t *testing.T) {
	t.Parallel()
	var gotIfNoneMatch string
	var gotRequestURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRequestURI = r.URL.RequestURI()
		gotIfNoneMatch = r.Header.Get("If-None-Match")
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`[{"id":1,"state":"APPROVED","submitted_at":"2026-08-01T10:00:00Z"}]`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	out, _, notModified, err := fetcher.FetchReviews(context.Background(), "o/r", 52, "etag-9")
	if err != nil {
		t.Fatalf("FetchReviews err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if !strings.Contains(gotRequestURI, "/repos/o/r/pulls/52/reviews") ||
		!strings.Contains(gotRequestURI, "per_page=100") {
		t.Fatalf("requested URL = %q, want /repos/o/r/pulls/52/reviews?per_page=100", gotRequestURI)
	}
	if gotIfNoneMatch != "etag-9" {
		t.Fatalf("If-None-Match = %q, want etag-9", gotIfNoneMatch)
	}
	if len(out) != 1 || out[0].ID != 1 || out[0].State != "APPROVED" {
		t.Fatalf("reviews = %+v, want one APPROVED review", out)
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
	fetcher.files["o/r#52"] = []string{"charts/widget/values.yaml", "pkg/x.go", "CODEOWNERS", "pkg/CODEOWNERS"}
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

func TestFetchTagsAndCompare(t *testing.T) {
	t.Parallel()
	var sawComparePath string
	var compareETag string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/compare/") {
			sawComparePath = r.URL.Path
			w.Write([]byte(`{"status":"identical","behind_by":0,"ahead_by":3}`))
			return
		}
		compareETag = r.Header.Get("If-None-Match")
		if compareETag == "tags-etag-1" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", "tags-etag-1")
		w.Write([]byte(`[{"name":"v1.2.3"},{"name":"v1.0.0"}]`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	tags, etag, notModified, err := fetcher.FetchTags(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchTags err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true on first fetch")
	}
	if len(tags) != 2 || tags[0].Tag != "v1.2.3" || tags[1].Tag != "v1.0.0" {
		t.Fatalf("tags = %+v, want v1.2.3, v1.0.0", tags)
	}
	if tags[0].HTMLURL != "https://github.com/o/r/tree/v1.2.3" {
		t.Fatalf("html_url = %q", tags[0].HTMLURL)
	}
	if etag != "tags-etag-1" {
		t.Fatalf("etag = %q", etag)
	}
	_, etag2, notModified, err := fetcher.FetchTags(context.Background(), "o/r", etag)
	if err != nil {
		t.Fatalf("FetchTags (304) err = %v", err)
	}
	if !notModified {
		t.Fatal("expected 304 on conditional fetch")
	}
	if etag2 != "tags-etag-1" {
		t.Fatalf("304 etag = %q", etag2)
	}

	behind, err := fetcher.FetchCompare(context.Background(), "o/r", "msha", "v1.0.0")
	if err != nil {
		t.Fatalf("FetchCompare err = %v", err)
	}
	if behind != 0 {
		t.Fatalf("behind_by = %d, want 0", behind)
	}
	if !strings.Contains(sawComparePath, "/compare/msha...v1.0.0") {
		t.Fatalf("compare path = %q", sawComparePath)
	}
}

func TestBoardRouteMergedCardReleaseOldestContainingTagWins(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "ship it", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Newest first, as the API returns them. Both commits contain "msha";
	// the oldest (v1.0.0) must win.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2.3", Name: "v1.2.3"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	fetcher.compares["o/r#msha#v1.2.3"] = 0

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
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release = %+v, want v1.0.0 (oldest containing tag)", resp.Cards[0].Release)
	}

	// A second sweep with unchanged tags must not re-resolve (no more compare calls).
	comparesBefore := fetcher.callsFor("compare:")
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != comparesBefore {
		t.Fatalf("compare calls grew from %d -> %d with unchanged tags", comparesBefore, got)
	}
}

func TestBoardRouteMergedCardPicksNewestContainingWhenOldestMisses(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "ship it", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2.3", Name: "v1.2.3"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	fetcher.compares["o/r#msha#v1.0.0"] = 3 // v1.0.0 does NOT contain msha
	fetcher.compares["o/r#msha#v1.2.3"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "v1.2.3" {
		t.Fatalf("release = %+v, want v1.2.3 (oldest containing)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseNoReleaseForUnmergedPR(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "open work", State: "open", Merged: false, Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (unmerged PR)", resp.Cards[0].Release)
	}
	if got := fetcher.callsFor("compare:"); got != 0 {
		t.Fatalf("compare calls = %d, want 0 (no merge commit)", got)
	}
}

func TestBoardReleaseNoReleaseWhenCommitPostdatesTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 2 // the commit is ahead of the tag

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (commit postdates all tags)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseNoMergeCommitNoRelease(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (no merge commit SHA)", resp.Cards[0].Release)
	}
	if got := fetcher.callsFor("compare:"); got != 0 {
		t.Fatalf("compare calls = %d, want 0", got)
	}
}

func TestBoardReleaseTagFetchErrorFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tagsErr["o/r"] = errors.New("boom")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200 (fail-open)", rec.Code)
	}
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (tags fetch failed)", resp.Cards[0].Release)
	}
}

func TestBoardReleaseCompareErrorFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compareErr["o/r#msha#v1.0.0"] = errors.New("compare 500")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (compare failed)", resp.Cards[0].Release)
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal(msg)
}

func TestBoardWatcherStartPollsImmediately(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "hsha"}

	// A long interval would normally suppress the first poll for a full tick;
	// Start must poll immediately instead.
	w := hub.NewTaskWatcher(srv, fetcher, time.Hour)
	stop := w.Start(context.Background())
	defer stop()
	waitForCondition(t, 5*time.Second, func() bool {
		return fetcher.callsFor("pull:") >= 1
	}, "Start did not trigger an immediate poll within 5s")
}

func TestBoardSweepDedupsPolicyAndRunsPerRepo(t *testing.T) {
	t.Parallel()
	mergedTime := "2026-08-01T10:00:00Z"
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 53})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha-shared", Base: "main", HeadSHA: "hsha-1"}
	fetcher.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: mergedTime, MergeCommitSHA: "msha-shared", Base: "main", HeadSHA: "hsha-2"}
	fetcher.checks["o/r#hsha-1"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha-shared"] = []hub.ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z"}}
	fetcher.policies["o/r"] = &hub.AutomergePolicy{MaxChangedFiles: intPtr(10)}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("policy:"); got != 1 {
		t.Fatalf("policy calls = %d, want 1 (one repo per sweep)", got)
	}
	if got := fetcher.callsFor("runs:"); got != 1 {
		t.Fatalf("runs calls = %d, want 1 (one repo#merge-sha per sweep)", got)
	}
	if got := fetcher.callsFor("pull:"); got != 2 {
		t.Fatalf("pull calls = %d, want 2 (one per PR)", got)
	}
}

// gatedPolicyFetcher delays FetchAutomergePolicy until FetchPull has
// completed for `want` distinct PRs (or the release timeout expires),
// forcing deterministic interleaving between the policy fetch and the
// card workers. If the policy is fetched in-pool (old behavior), a
// non-claiming worker sees a nil policy and skips fetchPullFiles while
// the claimed policy fetch is still blocked in flight; if the policy is
// fetched pre-pool (fixed behavior), the gate always expires on timeout
// because no card pull has happened yet, and both cards get file fetches.
type gatedPolicyFetcher struct {
	*fakeBoardFetcher
	mu       sync.Mutex
	pullDone map[int]bool
	want     int
	released chan struct{}
}

func (g *gatedPolicyFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*hub.PullInfo, string, bool, error) {
	out, tag, notModified, err := g.fakeBoardFetcher.FetchPull(ctx, repo, pr, etag)
	g.mu.Lock()
	g.pullDone[pr] = true
	if len(g.pullDone) >= g.want {
		g.mu.Unlock()
		select {
		case <-g.released:
		default:
			close(g.released)
		}
		return out, tag, notModified, err
	}
	g.mu.Unlock()
	return out, tag, notModified, err
}

func (g *gatedPolicyFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*hub.AutomergePolicy, string, bool, error) {
	// Wait for both card pulls to land, but never longer than a bounded
	// timeout: on the fixed (pre-pool) code path no card worker has run
	// yet, so the wait must expire and let the sweep proceed.
	select {
	case <-g.released:
	case <-time.After(2 * time.Second):
	}
	return g.fakeBoardFetcher.FetchAutomergePolicy(ctx, repo, etag)
}

func TestBoardSweepFetchesPolicyBeforeCardWorkers(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 53})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := newFakeBoardFetcher()
	inner.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "hsha-1"}
	inner.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "open", Base: "main", HeadSHA: "hsha-2"}
	inner.policies["o/r"] = &hub.AutomergePolicy{MaxChangedFiles: intPtr(10)}
	fetcher := &gatedPolicyFetcher{
		fakeBoardFetcher: inner,
		want:             2,
		released:         make(chan struct{}),
		pullDone:         map[int]bool{},
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardPollWorkers(2))
	w.PollOnce(context.Background())

	// Both PRs must get file fetches in the same sweep: policyData is
	// guaranteed fresh before any card worker reads it.
	if got := inner.callsFor("files:"); got != 2 {
		t.Fatalf("files calls = %d, want 2 (policy must be fetched before any card worker runs)", got)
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

// boardMainBuildForRuns polls a merged card whose only run source is the
// given push-run set and returns the rendered main_build.
func boardMainBuildForRuns(t *testing.T, runs []hub.ActionsRunInfo) *hub.BoardRun {
	t.Helper()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	if runs != nil {
		fetcher.runs["o/r#msha"] = runs
	}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())
	metas := []sessions.Metadata{{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52}}
	views := w.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	return views[0].MainBuild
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

func TestFetchPullOKWithoutETag(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// Intentionally omit the ETag header.
		w.Write([]byte(`{"number":52,"title":"Add chart","state":"open","merged":false,"base":{"ref":"main"},"head":{"ref":"feature","sha":"hsha"}}`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	info, newETag, notModified, err := fetcher.FetchPull(context.Background(), "o/r", 52, "")
	if err != nil {
		t.Fatalf("FetchPull err = %v, want nil (missing ETag must not be a hard error)", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if info == nil || info.Number != 52 || info.Base != "main" || info.HeadSHA != "hsha" {
		t.Fatalf("info = %+v", info)
	}
	if newETag != "" {
		t.Fatalf("newETag = %q, want empty", newETag)
	}
}

func TestFetch404DoesNotMapToErrAutomergePolicyAbsent(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}

	_, _, _, errPull := fetcher.FetchPull(context.Background(), "o/r", 52, "")
	if errPull == nil {
		t.Fatal("FetchPull err = nil, want HTTP 404 error")
	}
	if errors.Is(errPull, hub.ErrAutomergePolicyAbsent) {
		t.Fatalf("FetchPull err = %v, must not be ErrAutomergePolicyAbsent", errPull)
	}
	if !strings.Contains(errPull.Error(), "404") {
		t.Fatalf("FetchPull err = %v, want descriptive 404", errPull)
	}

	_, _, _, errIssue := fetcher.FetchIssue(context.Background(), "o/r", 51, "")
	if errIssue == nil {
		t.Fatal("FetchIssue err = nil, want HTTP 404 error")
	}
	if errors.Is(errIssue, hub.ErrAutomergePolicyAbsent) {
		t.Fatalf("FetchIssue err = %v, must not be ErrAutomergePolicyAbsent", errIssue)
	}
	if !strings.Contains(errIssue.Error(), "404") {
		t.Fatalf("FetchIssue err = %v, want descriptive 404", errIssue)
	}

	// The policy endpoint still maps a 404 to ErrAutomergePolicyAbsent.
	_, _, _, errPolicy := fetcher.FetchAutomergePolicy(context.Background(), "o/r", "")
	if !errors.Is(errPolicy, hub.ErrAutomergePolicyAbsent) {
		t.Fatalf("FetchAutomergePolicy err = %v, want ErrAutomergePolicyAbsent", errPolicy)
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

func intPtr(n int) *int { return &n }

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

func TestFetchOpenIssuesFiltersPRsAndCapturesFields(t *testing.T) {
	t.Parallel()
	var sawIfNoneMatch bool
	var sawQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawQuery = r.URL.RawQuery
		sawIfNoneMatch = r.Header.Get("If-None-Match") == "etag-A"
		if r.Header.Get("If-None-Match") == "etag-A" {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", "etag-A")
		_, _ = w.Write([]byte(`[
			{"number":10,"title":"Real issue","state":"open","updated_at":"2026-08-01T00:00:00Z","html_url":"https://example/issue/10","labels":[{"name":"bug"},{"name":"docs"}]},
			{"number":11,"title":"A PR, not an issue","state":"open","updated_at":"2026-08-01T01:00:00Z","html_url":"https://example/pull/11","labels":[],"pull_request":{"url":"https://example/pull/11","html_url":"https://example/pull/11"}},
			{"number":12,"title":"No labels","state":"open","updated_at":"2026-08-01T02:00:00Z","html_url":"https://example/issue/12"}
		]`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	issues, etag, notModified, err := fetcher.FetchOpenIssues(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchOpenIssues err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if etag != "etag-A" {
		t.Fatalf("etag = %q, want etag-A", etag)
	}
	if !strings.Contains(sawQuery, "state=open") || !strings.Contains(sawQuery, "per_page=100") {
		t.Fatalf("query = %q, want state=open&per_page=100", sawQuery)
	}
	if len(issues) != 2 {
		t.Fatalf("issues = %d, want 2 (PR item filtered): %+v", len(issues), issues)
	}
	if issues[0].Number != 10 || issues[0].Title != "Real issue" || issues[0].State != "open" || issues[0].UpdatedAt != "2026-08-01T00:00:00Z" || issues[0].HTMLURL != "https://example/issue/10" {
		t.Fatalf("issue[0] = %+v", issues[0])
	}
	if len(issues[0].Labels) != 2 || issues[0].Labels[0] != "bug" || issues[0].Labels[1] != "docs" {
		t.Fatalf("issue[0].Labels = %+v", issues[0].Labels)
	}
	if issues[1].Number != 12 {
		t.Fatalf("issue[1].Number = %d, want 12", issues[1].Number)
	}

	// Conditional ETag hit: 304 short-circuits the body.
	issues2, etag2, notModified2, err := fetcher.FetchOpenIssues(context.Background(), "o/r", etag)
	if err != nil {
		t.Fatalf("FetchOpenIssues (304) err = %v", err)
	}
	if !notModified2 {
		t.Fatal("notModified = false, want true on If-None-Match match")
	}
	if issues2 != nil {
		t.Fatalf("issues = %+v, want nil on 304", issues2)
	}
	if etag2 != "etag-A" {
		t.Fatalf("etag = %q, want etag-A", etag2)
	}
	if !sawIfNoneMatch {
		t.Fatal("If-None-Match not sent on second call")
	}
}

func TestFetchOpenIssuesPaginatesLinkNext(t *testing.T) {
	t.Parallel()
	var sawIfNoneMatch bool
	var pages []string
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages = append(pages, r.URL.RawQuery)
		if r.Header.Get("If-None-Match") == "etag-full" {
			sawIfNoneMatch = true
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.RawQuery == "state=open&per_page=100" {
			w.Header().Set("ETag", "etag-full")
			w.Header().Set("Link", fmt.Sprintf(`<%s/repos/o/r/issues?state=open&per_page=100&page=2>; rel="next"`, server.URL))
			_, _ = w.Write([]byte(`[{"number":20,"title":"Page one","state":"open","updated_at":"2026-08-01T00:00:00Z","html_url":"https://example/issue/20","labels":[]}]`))
			return
		}
		if strings.Contains(r.URL.RawQuery, "page=2") {
			_, _ = w.Write([]byte(`[{"number":21,"title":"Page two","state":"open","updated_at":"2026-08-01T01:00:00Z","html_url":"https://example/issue/21","labels":[],"pull_request":{"url":"https://example/pull/21"}}]`))
			return
		}
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	issues, etag, notModified, err := fetcher.FetchOpenIssues(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchOpenIssues err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if etag != "etag-full" {
		t.Fatalf("etag = %q, want etag-full", etag)
	}
	if len(pages) != 2 {
		t.Fatalf("requests = %d, want 2 pages: %v", len(pages), pages)
	}
	// Issue 21 is a PR, filtered out; issue 20 survives.
	if len(issues) != 1 || issues[0].Number != 20 {
		t.Fatalf("issues = %+v, want single issue 20", issues)
	}

	// Conditional ETag hit: 304 short-circuits pagination.
	issues2, _, notModified2, err := fetcher.FetchOpenIssues(context.Background(), "o/r", "etag-full")
	if err != nil {
		t.Fatalf("FetchOpenIssues (304) err = %v", err)
	}
	if !notModified2 {
		t.Fatal("notModified = false, want true on If-None-Match match")
	}
	if issues2 != nil {
		t.Fatalf("issues = %+v, want nil on 304", issues2)
	}
	if !sawIfNoneMatch {
		t.Fatal("If-None-Match not sent")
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

func TestBoardFetchPullLabelsDecodingAndRendering(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"number":52,"title":"Add chart","state":"open","merged":false,"base":{"ref":"main"},"head":{"ref":"feature","sha":"hsha"},"labels":[{"name":"needs-human"},{"name":"bug"},{"name":""}]}`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	info, _, notModified, err := fetcher.FetchPull(context.Background(), "o/r", 52, "")
	if err != nil {
		t.Fatalf("FetchPull err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if len(info.Labels) != 2 || info.Labels[0] != "needs-human" || info.Labels[1] != "bug" {
		t.Fatalf("info.Labels = %+v, want [needs-human bug]", info.Labels)
	}

	// Rendering: a PullInfo with labels surfaces on the board card.
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindWriteBranch, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	wFetcher := newFakeBoardFetcher()
	wFetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Head: "bot/issue-51", State: "open", HeadSHA: "hsha", Labels: []string{"needs-human"}}
	w := hub.NewTaskWatcher(srv, wFetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			PR *struct {
				Number int      `json:"number"`
				Labels []string `json:"labels"`
			} `json:"pr"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].PR == nil {
		t.Fatal("card PR = nil")
	}
	if len(resp.Cards[0].PR.Labels) != 1 || resp.Cards[0].PR.Labels[0] != "needs-human" {
		t.Fatalf("card PR labels = %+v, want [needs-human]", resp.Cards[0].PR.Labels)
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

// countingFetcher wraps a fakeBoardFetcher with a mutex-tracked in-flight
// counter so tests can assert on observed fetch concurrency.
type countingFetcher struct {
	inner *fakeBoardFetcher
	mu    sync.Mutex
	in    int
	max   int
}

func (c *countingFetcher) track(fn func()) {
	c.mu.Lock()
	c.in++
	if c.in > c.max {
		c.max = c.in
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.in--
		c.mu.Unlock()
	}()
	fn()
}

func (c *countingFetcher) FetchPull(ctx context.Context, repo string, pr int, etag string) (*hub.PullInfo, string, bool, error) {
	var out *hub.PullInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchPull(ctx, repo, pr, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchPullFiles(ctx context.Context, repo string, pr int, etag string) ([]string, string, bool, error) {
	var out []string
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchPullFiles(ctx, repo, pr, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchReviews(ctx context.Context, repo string, pr int, etag string) ([]hub.PullReview, string, bool, error) {
	var out []hub.PullReview
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchReviews(ctx, repo, pr, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchIssue(ctx context.Context, repo string, issue int, etag string) (*hub.IssueInfo, string, bool, error) {
	var out *hub.IssueInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchIssue(ctx, repo, issue, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchCheckRuns(ctx context.Context, repo string, sha string, etag string) ([]hub.CheckRunInfo, string, bool, error) {
	var out []hub.CheckRunInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchCheckRuns(ctx, repo, sha, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchActionsRuns(ctx context.Context, repo string, sha string, etag string) ([]hub.ActionsRunInfo, string, bool, error) {
	var out []hub.ActionsRunInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchActionsRuns(ctx, repo, sha, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchAutomergePolicy(ctx context.Context, repo string, etag string) (*hub.AutomergePolicy, string, bool, error) {
	var out *hub.AutomergePolicy
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchAutomergePolicy(ctx, repo, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchTags(ctx context.Context, repo string, etag string) ([]hub.BoardRelease, string, bool, error) {
	var out []hub.BoardRelease
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchTags(ctx, repo, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) FetchCompare(ctx context.Context, repo string, base string, head string) (int, error) {
	var out int
	var err error
	c.track(func() { out, err = c.inner.FetchCompare(ctx, repo, base, head) })
	return out, err
}

func (c *countingFetcher) FetchOpenIssues(ctx context.Context, repo string, etag string) ([]hub.IssueInfo, string, bool, error) {
	var out []hub.IssueInfo
	var tag string
	var notModified bool
	var err error
	c.track(func() { out, tag, notModified, err = c.inner.FetchOpenIssues(ctx, repo, etag) })
	return out, tag, notModified, err
}

func (c *countingFetcher) maxInFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.max
}

// seedEligibleCards seeds n eligible cards across the given repos.
func seedEligibleCards(t *testing.T, store sessions.Store, repos []string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		repo := repos[i%len(repos)]
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID:   fmt.Sprintf("sess-%d", i),
			Repo:        repo,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusPaused,
			UpdatedAt:   nowISO(),
			PRNumber:    1000 + i,
		})
	}
}

func TestBoardSweepConcurrentPoolBoundedAndRefreshesAll(t *testing.T) {
	t.Parallel()
	repos := []string{"o/a", "o/b", "o/c", "o/d", "o/e"}
	store := newStore(t)
	seedEligibleCards(t, store, repos, 40)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := newFakeBoardFetcher()
	for i := 0; i < 40; i++ {
		repo := repos[i%len(repos)]
		inner.pulls[fmt.Sprintf("%s#%d", repo, 1000+i)] = &hub.PullInfo{Number: 1000 + i, State: "open", Base: "main", HeadSHA: fmt.Sprintf("hsha-%d", i)}
	}
	inner.policies["o/a"] = &hub.AutomergePolicy{MaxChangedFiles: intPtr(10)}

	fetcher := &countingFetcher{inner: inner}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	if got := fetcher.maxInFlight(); got > 8 {
		t.Fatalf("max in-flight = %d, want <= 8", got)
	}
	if got := inner.callsFor("pull:"); got != 40 {
		t.Fatalf("pull calls = %d, want 40 (every card refreshed in one sweep)", got)
	}
}

func TestBoardSweepWorkersOneIsSerial(t *testing.T) {
	t.Parallel()
	repos := []string{"o/a", "o/b"}
	store := newStore(t)
	seedEligibleCards(t, store, repos, 20)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := newFakeBoardFetcher()
	for i := 0; i < 20; i++ {
		repo := repos[i%len(repos)]
		inner.pulls[fmt.Sprintf("%s#%d", repo, 1000+i)] = &hub.PullInfo{Number: 1000 + i, State: "open", Base: "main", HeadSHA: fmt.Sprintf("hsha-%d", i)}
	}

	fetcher := &countingFetcher{inner: inner}
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardPollWorkers(1))
	w.PollOnce(context.Background())

	if got := fetcher.maxInFlight(); got != 1 {
		t.Fatalf("max in-flight = %d, want 1 (serial)", got)
	}
	if got := inner.callsFor("pull:"); got != 20 {
		t.Fatalf("pull calls = %d, want 20", got)
	}
}

func TestBoardSweepNotFoundCachePreventsRefetch(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log via log.SetOutput.
	var mu sync.Mutex
	requests := 0
	status := http.StatusNotFound
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/issues") {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status == http.StatusOK {
			w.Write([]byte(`[]`))
		} else {
			w.Write([]byte(`{"message":"Not Found"}`))
		}
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-ghost", Repo: "o/ghost", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithNotFoundCacheTTL(50*time.Millisecond))

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	w.PollOnce(context.Background())
	mu.Lock()
	if requests != 1 {
		mu.Unlock()
		t.Fatalf("requests after sweep 1 = %d, want 1", requests)
	}
	mu.Unlock()
	w.PollOnce(context.Background())
	mu.Lock()
	if requests != 1 {
		mu.Unlock()
		t.Fatalf("requests after sweep 2 = %d, want 1 (404 must be negative-cached)", requests)
	}
	mu.Unlock()
	if n := strings.Count(logBuf.String(), "negative-cached"); n != 1 {
		t.Fatalf("negative-cache log lines = %d, want 1 (first sweep only): %q", n, logBuf.String())
	}

	// After the TTL expires the repo is retried; a 200 response is a
	// non-404 outcome that is not negative-cached (retried next time).
	time.Sleep(60 * time.Millisecond)
	mu.Lock()
	status = http.StatusOK
	mu.Unlock()
	w.PollOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if requests != 2 {
		t.Fatalf("requests after recovery sweep = %d, want 2", requests)
	}
}

func TestBoardSweepNotFoundCacheDisabledRefetchesEverySweep(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/issues") {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"message":"Not Found"}`))
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-ghost", Repo: "o/ghost", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithNotFoundCacheTTL(0))

	w.PollOnce(context.Background())
	w.PollOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if requests != 2 {
		t.Fatalf("requests = %d, want 2 (disabled cache = legacy behavior)", requests)
	}
}

func TestBoardSweepNotFoundCacheTransientErrorRetried(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/issues") {
			mu.Lock()
			requests++
			mu.Unlock()
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"message":"boom"}`))
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-x", Repo: "o/x", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	w := hub.NewTaskWatcher(srv, fetcher, 0)

	w.PollOnce(context.Background())
	w.PollOnce(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if requests != 2 {
		t.Fatalf("requests = %d, want 2 (transient errors are retried next sweep)", requests)
	}
}

// TestFetchActionsRunsCapturesWorkflowIdentityAndPaginates: the fetcher must
// capture path/name workflow identity and follow pagination (per_page=100) so
// commits with >100 push runs are not silently truncated.
func TestFetchActionsRunsCapturesWorkflowIdentityAndPaginates(t *testing.T) {
	t.Parallel()
	var gotRequestURI string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRequestURI = r.URL.RequestURI()
		w.Header().Set("Content-Type", "application/json")
		// Page 1: 100 runs; page 2: 1 run.
		if strings.Contains(gotRequestURI, "page=2") {
			w.Write([]byte(`{"workflow_runs":[{"status":"completed","conclusion":"success","html_url":"https://example/run/1","created_at":"2026-08-01T10:00:00Z","path":".github/workflows/one.yml","name":"One"}]}`))
			return
		}
		var buf strings.Builder
		buf.WriteString(`{"workflow_runs":[`)
		for i := 0; i < 100; i++ {
			if i > 0 {
				buf.WriteString(",")
			}
			fmt.Fprintf(&buf, `{"status":"completed","conclusion":"success","html_url":"https://example/run/%d","created_at":"2026-08-01T10:00:00Z","path":".github/workflows/one.yml","name":"One"}`, i)
		}
		buf.WriteString(`]}`)
		w.Write([]byte(buf.String()))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	out, _, notModified, err := fetcher.FetchActionsRuns(context.Background(), "o/r", "sha", "")
	if err != nil {
		t.Fatalf("FetchActionsRuns err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if !strings.Contains(gotRequestURI, "per_page=100") {
		t.Fatalf("requested URL = %q, want per_page=100", gotRequestURI)
	}
	if len(out) != 101 {
		t.Fatalf("runs = %d, want 101 (100 on page 1 + 1 on page 2)", len(out))
	}
	if out[0].Path != ".github/workflows/one.yml" || out[0].Name != "One" {
		t.Fatalf("identity = %+v, want path/name captured from payload", out[0])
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

// TestFetchActionsRunsEmptySetReturnsNonNilEmpty: with the real fetcher, a
// commit with zero push runs must return a definitive non-nil empty slice;
// nil would be indistinguishable from "never fetched" and the card would never
// be marked runsFetched.
func TestFetchActionsRunsEmptySetReturnsNonNilEmpty(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"workflow_runs":[]}`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	out, _, notModified, err := fetcher.FetchActionsRuns(context.Background(), "o/r", "sha", "")
	if err != nil {
		t.Fatalf("FetchActionsRuns err = %v", err)
	}
	if notModified {
		t.Fatal("notModified = true, want false")
	}
	if out == nil {
		t.Fatal("out = nil; want non-nil empty slice for a definitive zero-run set")
	}
	if len(out) != 0 {
		t.Fatalf("out = %+v, want empty slice", out)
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

// TestBoardWarmHydrationEmptyRunsTerminal304Only (#203): a replica hydrated
// from a store snapshot of a merged PR with a definitively empty push-run set
// must reach the vacuous terminal after emptyRunsTerminalSweeps sweeps even
// when every runs fetch is a 304 — the runs etag hydrates and the stored
// empty set is never re-materialized as a fresh payload, so the definiteness
// signal (runs_known in the envelope / the 304 itself) must carry runsFetched.
func TestBoardWarmHydrationEmptyRunsTerminal304Only(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	cache := state.NewMemoryBoardCacheStore()
	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []hub.CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	// Definitively empty push-run set: fetched fresh once, every later fetch
	// is a 304 (the fake keeps the etag it issued).
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{}

	ctx := context.Background()

	// Phase 1: a peer replica performs the fresh empty fetch and writes the
	// row through. The empty Runs payload is dropped by JSON omitempty, so
	// runs_known must carry the definiteness signal in the persisted envelope.
	w1 := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardCache(cache))
	w1.PollOnce(ctx)

	snap, err := cache.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 {
		t.Fatalf("store rows = %+v, want 1 PR", snap.PRs)
	}
	if snap.PRs[0].ETags["runs"] == "" {
		t.Fatalf("store row ETags = %+v, want a runs etag", snap.PRs[0].ETags)
	}
	var env map[string]any
	if err := json.Unmarshal(snap.PRs[0].Data, &env); err != nil {
		t.Fatal(err)
	}
	if env["runs_known"] != true {
		t.Fatalf("envelope = %s, want runs_known:true for a definitively empty run set", snap.PRs[0].Data)
	}

	// Phase 2: a fresh replica (hub restart) hydrates from the snapshot; the
	// hydrated runs etag makes every runs fetch a 304. After
	// emptyRunsTerminalSweeps (3) sweeps the card must be vacuously terminal:
	// polling stops, with zero fresh (non-304) runs fetches.
	w2 := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardCache(cache))
	freshRuns := fetcher.callsFor("etag:runs:o/r#msha")
	for i := 0; i < 3; i++ { // emptyRunsTerminalSweeps
		w2.PollOnce(ctx)
	}
	if got := fetcher.callsFor("etag:runs:o/r#msha"); got != freshRuns {
		t.Fatalf("fresh runs fetches = %d, want %d (304-only sweeps must not issue fresh runs fetches)", got, freshRuns)
	}
	pullCalls := fetcher.callsFor("pull:")
	w2.PollOnce(ctx)
	if fetcher.callsFor("pull:") != pullCalls {
		t.Fatalf("pull calls grew after vacuous-terminal sweep: %d -> %d", pullCalls, fetcher.callsFor("pull:"))
	}
}

func TestBoardReleaseRetriesAfterTransientCompareError(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compareErr["o/r#msha#v1.0.0"] = errors.New("compare 500")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Failing compare leaves the PR unresolved (fail-open, no chip, not cached).
	if got := fetcher.callsFor("compare:"); got != 1 {
		t.Fatalf("compare calls = %d, want 1", got)
	}

	// The tag set is unchanged, so tags are not re-fetched next sweep; the
	// negative resolution must simply not be cached. Clear the error and
	// sweep again: the PR re-resolves and the chip appears.
	delete(fetcher.compareErr, "o/r#msha#v1.0.0")
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (re-resolution on retry sweep)", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release = %+v, want v1.0.0 after retry sweep", resp.Cards[0].Release)
	}
}

// TestBoardReleaseFailedProbeAbortsResolutionUntilRetry (#159): on a
// GitHub-ordered (non-semver) repo the oldest-first crawl applies, and a
// failed compare aborts that PR's resolution for the sweep — it may not
// skip the failed tag and resolve via a later one. The PR must be left
// unresolved (no cached result, no chip) and resolve on a later sweep once
// the error clears; the cache must not be poisoned by the failed sweep.
func TestBoardReleaseFailedProbeAbortsResolutionUntilRetry(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Date-based tags only (no full semver): the list stays in GitHub order
	// and the oldest-first crawl applies.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "20260601", Name: "20260601"},
		{Tag: "20260501", Name: "20260501"},
	}
	// msha is contained in both tags; the first (oldest) crawl probe errors.
	fetcher.compares["o/r#msha#20260501"] = 0
	fetcher.compareErr["o/r#msha#20260501"] = errors.New("compare 500")

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// The first crawl probe failed: the PR is left unresolved and uncached.
	if got := fetcher.callsFor("compare:"); got != 1 {
		t.Fatalf("compare calls = %d, want 1 (aborted after the failed probe)", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release != nil {
		t.Fatalf("release = %+v, want nil (failed probe must not resolve)", resp.Cards[0].Release)
	}

	// Clear the error and sweep again: the PR re-resolves from the oldest
	// tag upward and lands on the oldest containing tag.
	delete(fetcher.compareErr, "o/r#msha#20260501")
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (1 failed probe + 20260501)", got)
	}

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if resp.Cards[0].Release == nil || resp.Cards[0].Release.Tag != "20260501" {
		t.Fatalf("release = %+v, want 20260501 (oldest containing tag) after retry sweep", resp.Cards[0].Release)
	}

	// The cache is not poisoned: a third sweep with an unchanged tag set
	// adds no compares.
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (resolved result cached)", got)
	}
}

func TestBoardReleaseProbeBudgetBoundsFanOut(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// 205 date-based tags (newest first; no full semver, so the list stays
	// in GitHub order); the only containing tag is the newest (index 0 =
	// 20250204). No tag order is trusted to be monotonic, so resolution
	// crawls the whole list oldest-first: 205 compares, and the per-repo
	// budget (sized from actual need, 205 + slack) must cover the full
	// crawl within this tag-set change.
	var tags []hub.BoardRelease
	for i := 0; i < 205; i++ {
		tag := fmt.Sprintf("2025%04d", 204-i)
		tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
		fetcher.compares["o/r#msha#"+tag] = 3
	}
	fetcher.compares["o/r#msha#20250204"] = 0
	fetcher.tags["o/r"] = tags

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Budget is sized per repo per tag-set change from actual need:
	// 1 merged PR × (nTags + slack) compares, so the full crawl completes
	// within this tag-set change (no straggler under a flat cap).
	wantProbes := 205 + 2 // budget ceiling for 1 PR × 205 tags + slack
	if got := fetcher.callsFor("compare:"); got != 205 || got > wantProbes {
		t.Fatalf("compare calls = %d, want 205 (<= %d: full oldest-first crawl within budget)", got, wantProbes)
	}

	// Retrying the sweep must not spend more compares on the same tag set.
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != 205 {
		t.Fatalf("compare calls = %d, want 205 (cap holds across sweeps)", got)
	}
}

// TestBoardReleaseFreshWatcherResolvesOldClosedCard is a restart simulation
// (#153): a card whose sessions are all closed and older than the 14-day
// poll window is never poll-eligible, so on a fresh TaskWatcher (empty
// in-memory PR/release caches) its release chip must still resolve when a
// tag contains its merge commit.
func TestBoardReleaseFreshWatcherResolvesOldClosedCard(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-old", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "shipped long ago", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (out-of-window card must resolve on a fresh watcher)", got)
	}
}

// TestBoardReleaseFreshWatcherKeepsChipAfterTagSetChange (#153): a merged
// card with a completed main build (terminal) keeps its release chip across
// a tag-set change on a fresh watcher — the new tag set invalidates the
// in-memory resolutions, and the out-of-window card must re-resolve via the
// per-repo resolution pass instead of losing its chip until the next push.
func TestBoardReleaseFreshWatcherKeepsChipAfterTagSetChange(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-old", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, Title: "shipped", State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.runs["o/r#msha"] = []hub.ActionsRunInfo{{Name: "ci", Status: "completed", Conclusion: "success"}}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (initial resolution)", got)
	}

	// A new tag is pushed and the hub restarts: fresh watcher, same fetcher.
	// Containment is monotonic (a newer tag of the same line contains the
	// merge iff an older one does), so the new tag also contains the merge;
	// the chip must still resolve to the oldest containing tag, v1.0.0.
	fetcher.compares["o/r#msha#v2.0.0"] = 0
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v2.0.0", Name: "v2.0.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	w2 := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w2)
	w2.PollOnce(context.Background())

	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (chip must survive the tag-set change on a fresh watcher)", got)
	}
}

// TestBoardReleaseBudgetCoversAllMergedPRs (#153): a repo where
// mergedPRs × tags exceeds the old flat cap of 200 must still resolve every
// merged PR to its oldest containing tag within the same tag-set change —
// no chip-less stragglers waiting for the next tag push. (#159: the budget
// is sized from actual need — full oldest-first crawl cost per PR — rather
// than a flat per-PR probe count.)
func TestBoardReleaseBudgetCoversAllMergedPRs(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	const nPRs = 10
	for j := 1; j <= nPRs; j++ {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", j), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: 50 + j})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// 25 date-based tags, newest first: 2025024 .. 2025000 (no full semver,
	// so the list stays in GitHub order). PR j (number 50+j, merge sha
	// msha-j) is contained in tags 20250(14+j) and newer (indices 0..10-j of
	// the list), so its oldest containing tag is 20250(14+j). The
	// oldest-first crawl for PR j probes indices 24 down to 10-j: 15+j
	// compares. Naively the total is 205 > the old flat cap of 200, but the
	// per-repo budget is sized from actual need so all PRs resolve within
	// this tag-set change.
	var tags []hub.BoardRelease
	for i := 24; i >= 0; i-- {
		tag := fmt.Sprintf("20250%02d", i)
		tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
	}
	fetcher.tags["o/r"] = tags
	for j := 1; j <= nPRs; j++ {
		sha := fmt.Sprintf("msha-%d", j)
		fetcher.pulls[fmt.Sprintf("o/r#%d", 50+j)] = &hub.PullInfo{Number: 50 + j, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: sha, Base: "main"}
		for i := 0; i <= 24; i++ {
			key := fmt.Sprintf("o/r#%s#20250%02d", sha, i)
			if i >= 14+j {
				fetcher.compares[key] = 0
			} else {
				fetcher.compares[key] = 3
			}
		}
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	wantTotal := 0
	for j := 1; j <= nPRs; j++ {
		// Oldest-first crawl over 25 tags stops at the first containing tag
		// (index 10-j), probing indices 24 down to 10-j: 15+j compares.
		wantTotal += 15 + j
	}
	if got := fetcher.callsFor("compare:"); got != wantTotal {
		t.Fatalf("compare calls = %d, want %d (all PRs resolve within one tag-set change)", got, wantTotal)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			PRNumber int `json:"pr_number"`
			Release  *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	byPR := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release == nil {
			t.Fatalf("card pr %d has no release chip (budget starved it)", c.PRNumber)
		}
		byPR[c.PRNumber] = c.Release.Tag
	}
	for j := 1; j <= nPRs; j++ {
		want := fmt.Sprintf("20250%02d", 14+j)
		if got := byPR[50+j]; got != want {
			t.Fatalf("pr %d release = %q, want %q (oldest containing tag)", 50+j, got, want)
		}
	}

	// A repeat sweep with unchanged tags must not re-probe.
	before := fetcher.callsFor("compare:")
	w.PollOnce(context.Background())
	if got := fetcher.callsFor("compare:"); got != before {
		t.Fatalf("compare calls grew from %d -> %d with unchanged tags", before, got)
	}
}

func boardReleaseTag(t *testing.T, srv *hub.Server, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			Release *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if len(resp.Cards) != 1 {
		t.Fatalf("cards = %d, want 1", len(resp.Cards))
	}
	if resp.Cards[0].Release == nil {
		return ""
	}
	return resp.Cards[0].Release.Tag
}

func TestBoardRouteMergedCardReleaseSortsNumericAndFiltersFloatingAlias(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// GitHub's reverse-lexicographical order: v0.1.9 before v0.1.10, v0 near the tail.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v0.1.9", Name: "v0.1.9"},
		{Tag: "v0.1.10", Name: "v0.1.10"},
		{Tag: "v0.1.8", Name: "v0.1.8"},
		{Tag: "v0.1.0", Name: "v0.1.0"},
		{Tag: "v0", Name: "v0"},
	}
	// msha is contained in v0.1.9 and v0.1.10; not contained in v0.1.8/v0.1.0.
	fetcher.compares["o/r#msha#v0.1.0"] = 3
	fetcher.compares["o/r#msha#v0.1.8"] = 3
	fetcher.compares["o/r#msha#v0.1.9"] = 0
	fetcher.compares["o/r#msha#v0.1.10"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	// Oldest containing numeric tag wins: v0.1.9, not the floating alias v0.
	if got := boardReleaseTag(t, srv, rec); got != "v0.1.9" {
		t.Fatalf("release = %q, want v0.1.9", got)
	}

	if got := fetcher.calls["compare:o/r#msha#v0"]; got != 0 {
		t.Fatalf("compare calls for floating alias v0 = %d, want 0", got)
	}
	// Full-semver tags are version-sorted, not commit-time ordered, so
	// containment is not trusted to be monotonic: the resolver crawls
	// oldest-first — v0.1.0 (not contained), v0.1.8 (not contained), v0.1.9
	// (contained: the oldest containing tag) — and stops there, never
	// probing v0.1.10 or the floating alias.
	wantProbes := []string{"v0.1.0", "v0.1.8", "v0.1.9"}
	if len(fetcher.compareTags) != len(wantProbes) {
		t.Fatalf("probe order = %v, want %v (oldest-first crawl)", fetcher.compareTags, wantProbes)
	}
	for i, want := range wantProbes {
		if fetcher.compareTags[i] != want {
			t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, wantProbes, i)
		}
	}
	if got := fetcher.calls["compare:o/r#msha#v0.1.10"]; got != 0 {
		t.Fatalf("compare calls for v0.1.10 = %d, want 0 (crawl stopped at v0.1.9)", got)
	}
}

func TestBoardRouteMergedCardReleaseExcludesNonSemverAliasesAtTail(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Non-semver aliases sit at the tail (never probed when semver exists).
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v0.1.2", Name: "v0.1.2"},
		{Tag: "v0.1.1", Name: "v0.1.1"},
		{Tag: "v0", Name: "v0"},
		{Tag: "snapshot-1", Name: "snapshot-1"},
	}
	// msha is contained in both full-semver tags; the oldest wins.
	fetcher.compares["o/r#msha#v0.1.1"] = 0
	fetcher.compares["o/r#msha#v0.1.2"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v0.1.1" {
		t.Fatalf("release = %q, want v0.1.1 (oldest full-semver containing tag)", got)
	}
	for _, tag := range []string{"v0", "snapshot-1"} {
		if got := fetcher.calls["compare:o/r#msha#"+tag]; got != 0 {
			t.Fatalf("compare calls for non-semver tag %s = %d, want 0", tag, got)
		}
	}
}

func TestBoardRouteReleaseKeepsNonSemverTagsWhenNoSemverExists(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Date-based tags only (GitHub order: newest-first). No full semver at
	// all, so nothing may be dropped.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "20250601", Name: "20250601"},
		{Tag: "20250501", Name: "20250501"},
	}
	// msha is contained in both tags; the oldest wins.
	fetcher.compares["o/r#msha#20250501"] = 0
	fetcher.compares["o/r#msha#20250601"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Release chip resolves from the oldest containing tag.
	if got := w.LatestTags()["o/r"]; got != "20250601" {
		t.Fatalf("LatestTags[o/r] = %q, want 20250601", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "20250501" {
		t.Fatalf("release = %q, want 20250501 (oldest non-semver tag containing the merge)", got)
	}
	// The oldest-first crawl probes the oldest tag first (contained — the
	// oldest containing tag) and stops there, never probing the newer one.
	if len(fetcher.compareTags) != 1 || fetcher.compareTags[0] != "20250501" {
		t.Fatalf("probe order = %v, want [20250501] (oldest-first crawl)", fetcher.compareTags)
	}
}

func TestBoardRouteReleaseAliasOnlyTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Alias-only repo: v1.2 and v1 are not full semver (v1 lacks a patch
	// component). They must survive so chips/latest_tags still work.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.2", Name: "v1.2"},
		{Tag: "v1", Name: "v1"},
	}
	// msha is contained in both tags; the oldest wins.
	fetcher.compares["o/r#msha#v1"] = 0
	fetcher.compares["o/r#msha#v1.2"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if got := w.LatestTags()["o/r"]; got != "v1.2" {
		t.Fatalf("LatestTags[o/r] = %q, want v1.2", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1" {
		t.Fatalf("release = %q, want v1 (oldest alias-only tag containing the merge)", got)
	}
}

func TestBoardRouteReleaseSingleSemverTagNeverResolvesToAlias(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// One real semver tag plus an alias that also contains the merge: the
	// alias must never win or shadow the real release.
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.0.0", Name: "v1.0.0"},
		{Tag: "v1", Name: "v1"},
	}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	fetcher.compares["o/r#msha#v1"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (semver beats alias)", got)
	}
	if got := fetcher.calls["compare:o/r#msha#v1"]; got != 0 {
		t.Fatalf("compare calls for alias v1 = %d, want 0", got)
	}
	if got := w.LatestTags()["o/r"]; got != "v1.0.0" {
		t.Fatalf("LatestTags[o/r] = %q, want v1.0.0", got)
	}
}

func TestBoardRouteLatestTags(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.3.0"}, {Tag: "v0.2.0"}}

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
	body := rec.Body.Bytes()
	if !strings.Contains(string(body), `"latest_tags":{"o/r":"v0.3.0"}`) {
		t.Fatalf("body missing latest_tags o/r=v0.3.0: %s", body)
	}
	var resp struct {
		LatestTags map[string]string `json:"latest_tags"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	if resp.LatestTags["o/r"] != "v0.3.0" {
		t.Fatalf("latest_tags[o/r] = %q, want v0.3.0 (first-in-list wins)", resp.LatestTags["o/r"])
	}
}

func TestBoardRouteLatestTagsEmptyAndUnset(t *testing.T) {
	t.Parallel()
	// Repo with an empty tag list: latest_tags must stay omitted.
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 51, PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{}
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
	if strings.Contains(rec.Body.String(), "latest_tags") {
		t.Fatalf("body contains latest_tags for empty tag list: %s", rec.Body.String())
	}

	// No GitHub watcher: latest_tags must be absent as well.
	store2 := newStore(t)
	seedBoardMeta(t, store2, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusActive, UpdatedAt: "2026-08-02T00:00:00Z", IssueNumber: 7, PRNumber: 9})
	spawner2 := &fakeSpawner{running: map[string]bool{}}
	srv2 := hub.NewServer(hub.Config{Store: store2, Spawner: spawner2})
	rec2 := httptest.NewRecorder()
	req2 := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req2.Host = "localhost"
	srv2.Routes().ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("GET /api/board without watcher = %d, want 200", rec2.Code)
	}
	if strings.Contains(rec2.Body.String(), "latest_tags") {
		t.Fatalf("body contains latest_tags without watcher: %s", rec2.Body.String())
	}
}

func TestLatestTagsAccessor(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO()})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v0.3.0"}, {Tag: "v0.2.0"}}
	fetcher.tags["o/other"] = []hub.BoardRelease{}
	w := hub.NewTaskWatcher(srv, fetcher, 0)
	w.PollOnce(context.Background())

	got := w.LatestTags()
	if got["o/r"] != "v0.3.0" {
		t.Fatalf("LatestTags[o/r] = %q, want v0.3.0", got["o/r"])
	}
	if _, ok := got["o/other"]; ok {
		t.Fatalf("LatestTags[o/other] = %q, want skipped empty list", got["o/other"])
	}

	// An empty first tag name is filtered out during fetch (sortTagsSemverDesc),
	// leaving the newest valid tag.
	fetcher2 := newFakeBoardFetcher()
	fetcher2.tags["o/r"] = []hub.BoardRelease{{Tag: ""}, {Tag: "v0.1.0"}}
	w2 := hub.NewTaskWatcher(srv, fetcher2, 0)
	w2.PollOnce(context.Background())
	if got := w2.LatestTags(); got["o/r"] != "v0.1.0" {
		t.Fatalf("LatestTags with empty first tag = %v, want v0.1.0", got)
	}
}

// TestBoardTagsSemverPreReleaseOrdering covers semver §11 pre-release
// ordering end-to-end. The sorted tag list drives both the release-chip
// resolution and LatestTags, so a misordered pre-release suffix would
// surface in the probe sequence, the resolved chip, or both. Semver order
// is not commit-time order, so resolution crawls the sorted list
// oldest-first (tail to head); each scenario asserts the exact probe
// sequence over that order:
//   - v1.0.0-1.2 sorts older than v1.0.0-1.10 (numeric identifiers as ints);
//   - v1.0.0-1.10 sorts older than v1.0.0-2 (leading identifier 1 < 2);
//   - v1.0.0-2 (numeric) sorts older than v1.0.0-alpha (numeric < alphanumeric);
//   - v1.0.0-alpha sorts older than v1.0.0-beta.2 (ASCII lexical);
//   - v1.0.0 (no pre-release) sorts newer than any v1.0.0-* pre-release;
//   - v1.1.0-rc.1 sorts older than v1.1.0-rc.1.2 (prefix rule);
//   - v1.1.0 sorts newer than its own pre-releases.
//
// LatestTags must report the correct newest tag (v1.1.0) in every scenario.
func TestBoardTagsSemverPreReleaseOrdering(t *testing.T) {
	t.Parallel()
	// The sorted, newest-first list the fake's GitHub-ordered input must
	// normalize to (semver §11, as asserted by the probe sequences below).
	sorted := []string{
		"v1.1.0",
		"v1.1.0-rc.1.2",
		"v1.1.0-rc.1",
		"v1.0.0",
		"v1.0.0-beta.10",
		"v1.0.0-beta.2",
		"v1.0.0-alpha",
		"v1.0.0-2",
		"v1.0.0-1.10",
		"v1.0.0-1.2",
	}
	scenarios := []struct {
		name       string
		containsAt func(i int) bool // sorted index i contains the merge commit
		wantProbes []string
		wantChip   string
	}{
		{
			name:       "only newest contains",
			containsAt: func(i int) bool { return i == 0 },
			wantProbes: []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-2", "v1.0.0-alpha", "v1.0.0-beta.2", "v1.0.0-beta.10", "v1.0.0", "v1.1.0-rc.1", "v1.1.0-rc.1.2", "v1.1.0"},
			wantChip:   "v1.1.0",
		},
		{
			name:       "boundary below alpha",
			containsAt: func(i int) bool { return i <= 6 }, // v1.0.0-alpha and newer
			wantProbes: []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-2", "v1.0.0-alpha"},
			wantChip:   "v1.0.0-alpha",
		},
		{
			name:       "all contain",
			containsAt: func(i int) bool { return true },
			wantProbes: []string{"v1.0.0-1.2"},
			wantChip:   "v1.0.0-1.2",
		},
	}
	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			// GitHub's reverse-lexicographical listing: plain string compare
			// would place v1.0.0-1.2 after v1.0.0-1.10, beta.2 after beta.10,
			// and misrank numeric vs alphanumeric suffixes — all wrong per
			// semver §11.
			fetcher.tags["o/r"] = []hub.BoardRelease{
				{Tag: "v1.1.0"},
				{Tag: "v1.1.0-rc.1.2"},
				{Tag: "v1.1.0-rc.1"},
				{Tag: "v1.0.0"},
				{Tag: "v1.0.0-beta.10"},
				{Tag: "v1.0.0-beta.2"},
				{Tag: "v1.0.0-alpha"},
				{Tag: "v1.0.0-2"},
				{Tag: "v1.0.0-1.10"},
				{Tag: "v1.0.0-1.2"},
			}
			for i, tag := range sorted {
				if sc.containsAt(i) {
					fetcher.compares["o/r#msha#"+tag] = 0
				} else {
					fetcher.compares["o/r#msha#"+tag] = 3
				}
			}

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if len(fetcher.compareTags) != len(sc.wantProbes) {
				t.Fatalf("probe order = %v, want %v", fetcher.compareTags, sc.wantProbes)
			}
			for i, want := range sc.wantProbes {
				if fetcher.compareTags[i] != want {
					t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, sc.wantProbes, i)
				}
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if got := boardReleaseTag(t, srv, rec); got != sc.wantChip {
				t.Fatalf("release = %q, want %q", got, sc.wantChip)
			}

			// LatestTags reports the first (newest) entry of the sorted list.
			if got := w.LatestTags()["o/r"]; got != "v1.1.0" {
				t.Fatalf("LatestTags[o/r] = %q, want v1.1.0", got)
			}
		})
	}
}

// TestBoardTagsSemverPreReleaseOldestContainingWithPrereleases checks the
// release-chip resolution when pre-releases bracket the containing tag: the
// oldest containing tag (v1.0.0) must win, and the oldest-first crawl must
// stop as soon as it finds it.
func TestBoardTagsSemverPreReleaseOldestContainingWithPrereleases(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.1.0"},
		{Tag: "v1.1.0-rc.1"},
		{Tag: "v1.0.0"},
		{Tag: "v1.0.0-beta.10"},
		{Tag: "v1.0.0-beta.2"},
		{Tag: "v1.0.0-1.10"},
		{Tag: "v1.0.0-1.2"},
	}
	// msha is contained in v1.0.0 and newer, not in any v1.0.0 pre-release.
	for _, tag := range []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-beta.2", "v1.0.0-beta.10", "v1.1.0", "v1.1.0-rc.1"} {
		if tag == "v1.1.0" || tag == "v1.1.0-rc.1" {
			fetcher.compares["o/r#msha#"+tag] = 0
			continue
		}
		fetcher.compares["o/r#msha#"+tag] = 3
	}

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (oldest containing tag under semver ordering)", got)
	}
	// Oldest-first crawl over the 7-tag list: probes are v1.0.0-1.2, v1.0.0-
	// 1.10, v1.0.0-beta.2, v1.0.0-beta.10 (none contained), then v1.0.0
	// (contained — the oldest containing tag); it stops there and never
	// probes the newer tags.
	wantProbes := []string{"v1.0.0-1.2", "v1.0.0-1.10", "v1.0.0-beta.2", "v1.0.0-beta.10", "v1.0.0"}
	if len(fetcher.compareTags) != len(wantProbes) {
		t.Fatalf("probe order = %v, want %v", fetcher.compareTags, wantProbes)
	}
	for i, want := range wantProbes {
		if fetcher.compareTags[i] != want {
			t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, wantProbes, i)
		}
	}
}

// TestBoardTagsSemverPreReleaseReleaseBeatsPrerelease checks that a plain
// release still outranks its pre-releases when both contain the merge commit:
// the chip must be v1.0.0, not v1.0.0-rc.1, and LatestTags must report v1.0.0.
func TestBoardTagsSemverPreReleaseReleaseBeatsPrerelease(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.0.0", Name: "v1.0.0"},
		{Tag: "v1.0.0-rc.1", Name: "v1.0.0-rc.1"},
	}
	fetcher.compares["o/r#msha#v1.0.0-rc.1"] = 3
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (release outranks its pre-release)", got)
	}
	if got := w.LatestTags()["o/r"]; got != "v1.0.0" {
		t.Fatalf("LatestTags[o/r] = %q, want v1.0.0", got)
	}
}

// ---------- Release-resolution probe efficiency (#159) ----------

// TestBoardReleaseOldestFirstCrawlCallCounts asserts the probe cost of
// release resolution on GitHub-ordered (non-semver) repos: no tag order
// (semver version order OR GitHub's tag-creation order) is trusted to be
// monotonic, so every resolution crawls the tag list oldest-first. The chip
// is always the oldest containing tag, and only an exhausted crawl may
// cache "unreleased" (a full-crawl cost). The per-repo probe budget covers
// the full crawl within one tag-set change (see
// TestBoardReleaseProbeBudgetBoundsFanOut). (The semver-sorted path is
// covered by TestBoardReleaseSemverNotAssumedMonotonic.)
func TestBoardReleaseOldestFirstCrawlCallCounts(t *testing.T) {
	t.Parallel()
	t.Run("UnreleasedCrawlsAllTagsThenCaches", func(t *testing.T) {
		store := newStore(t)
		seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
		spawner := &fakeSpawner{running: map[string]bool{}}
		srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

		fetcher := newFakeBoardFetcher()
		fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
		// Date-based tags (GitHub order, no full semver): the commit postdates
		// every tag, so only an exhausted crawl may cache it unreleased.
		var tags []hub.BoardRelease
		for i := 4; i >= 0; i-- {
			tag := fmt.Sprintf("2025%04d", i)
			tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
			fetcher.compares["o/r#msha#"+tag] = 1
		}
		fetcher.tags["o/r"] = tags

		w := hub.NewTaskWatcher(srv, fetcher, 0)
		srv.SetTaskWatcher(w)
		w.PollOnce(context.Background())

		if got := fetcher.callsFor("compare:"); got != 5 {
			t.Fatalf("compare calls = %d, want 5 (full crawl proves unreleased)", got)
		}
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
		req.Host = "localhost"
		srv.Routes().ServeHTTP(rec, req)
		if got := boardReleaseTag(t, srv, rec); got != "" {
			t.Fatalf("release = %q, want no chip (commit postdates all tags)", got)
		}
		// The negative result is cached: a second sweep adds no compares.
		w.PollOnce(context.Background())
		if got := fetcher.callsFor("compare:"); got != 5 {
			t.Fatalf("compare calls = %d, want 5 (negative result cached)", got)
		}
	})

	cases := []struct {
		name      string
		nTags     int
		containAt func(i int) bool // index i (0 = newest) contains the commit
		wantCalls int              // exact expected calls: the oldest-first crawl cost
		wantChip  string
	}{
		// Oldest tag contains: the crawl settles in one probe.
		{name: "10TagsOldestContaining", nTags: 10, containAt: func(i int) bool { return true }, wantCalls: 1, wantChip: "20250000"},
		// Only the three newest tags contain: the crawl probes the 7
		// oldest (misses) then the oldest containing tag.
		{name: "10TagsOnlyNewestThreeContain", nTags: 10, containAt: func(i int) bool { return i <= 2 }, wantCalls: 8, wantChip: "20250007"},
		// Only the newest tag contains: the crawl exhausts 1000 probes.
		{name: "1000TagsOnlyNewestContaining", nTags: 1000, containAt: func(i int) bool { return i == 0 }, wantCalls: 1000, wantChip: "20250999"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			var tags []hub.BoardRelease
			for i := tc.nTags - 1; i >= 0; i-- {
				tag := fmt.Sprintf("2025%04d", i)
				tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
				if tc.containAt(tc.nTags - 1 - i) { // list index (0 = newest)
					fetcher.compares["o/r#msha#"+tag] = 0
				} else {
					fetcher.compares["o/r#msha#"+tag] = 3
				}
			}
			fetcher.tags["o/r"] = tags

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if got := fetcher.callsFor("compare:"); got != tc.wantCalls {
				t.Fatalf("compare calls = %d, want %d (full oldest-first crawl)", got, tc.wantCalls)
			}
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if chip := boardReleaseTag(t, srv, rec); chip != tc.wantChip {
				t.Fatalf("release = %q, want %q (oldest containing tag)", chip, tc.wantChip)
			}
		})
	}
}

// TestBoardReleaseResolvesNewestCardsFirst (#159): with a single worker the
// release pool is serial, so the compare-call order is deterministic. Jobs
// must be queued newest-first: the highest prNumber resolves before the
// lower ones, end to end through PollOnce.
func TestBoardReleaseResolvesNewestCardsFirst(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	old := time.Now().Add(-30 * 24 * time.Hour).UTC().Format(time.RFC3339)
	for _, pr := range []int{52, 53, 54} {
		seedBoardMeta(t, store, sessions.Metadata{SessionID: fmt.Sprintf("sess-%d", pr), Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusClosed, UpdatedAt: old, PRNumber: pr})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// Distinct containment sets: PR 54 only in v1.0.3 (newest), PR 53 in
	// v1.0.2+, PR 52 in all four tags.
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha-52", Base: "main"}
	fetcher.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha-53", Base: "main"}
	fetcher.pulls["o/r#54"] = &hub.PullInfo{Number: 54, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha-54", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{
		{Tag: "v1.0.3", Name: "v1.0.3"},
		{Tag: "v1.0.2", Name: "v1.0.2"},
		{Tag: "v1.0.1", Name: "v1.0.1"},
		{Tag: "v1.0.0", Name: "v1.0.0"},
	}
	for _, tag := range []string{"v1.0.0", "v1.0.1", "v1.0.2", "v1.0.3"} {
		fetcher.compares["o/r#msha-52#"+tag] = 0
		fetcher.compares["o/r#msha-53#"+tag] = 3
		fetcher.compares["o/r#msha-54#"+tag] = 3
	}
	fetcher.compares["o/r#msha-53#v1.0.2"] = 0
	fetcher.compares["o/r#msha-53#v1.0.3"] = 0
	fetcher.compares["o/r#msha-54#v1.0.3"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0, hub.WithBoardPollWorkers(1))
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	// Each PR's oldest-first crawl over [v1.0.3, v1.0.2, v1.0.1, v1.0.0]
	// (semver order is not commit-time order, so no fast path):
	//   PR 54 (contained only in v1.0.3): v1.0.0, v1.0.1, v1.0.2, v1.0.3
	//   PR 53 (contained in v1.0.2+):     v1.0.0, v1.0.1, v1.0.2
	//   PR 52 (contained in all):         v1.0.0
	// Newest-first job order means PR 54's probes come first.
	wantProbes := []string{
		"v1.0.0", "v1.0.1", "v1.0.2", "v1.0.3",
		"v1.0.0", "v1.0.1", "v1.0.2",
		"v1.0.0",
	}
	if len(fetcher.compareTags) != len(wantProbes) {
		t.Fatalf("probe order = %v, want %v", fetcher.compareTags, wantProbes)
	}
	for i, want := range wantProbes {
		if fetcher.compareTags[i] != want {
			t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, wantProbes, i)
		}
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	var resp struct {
		Cards []struct {
			PRNumber int `json:"pr_number"`
			Release  *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	byPR := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release == nil {
			t.Fatalf("card pr %d has no release chip", c.PRNumber)
		}
		byPR[c.PRNumber] = c.Release.Tag
	}
	for pr, want := range map[int]string{52: "v1.0.0", 53: "v1.0.2", 54: "v1.0.3"} {
		if got := byPR[pr]; got != want {
			t.Fatalf("pr %d release = %q, want %q", pr, got, want)
		}
	}
}

// TestBoardReleaseAdditiveTagsPreserveResolvedChips (#159): when a tag push
// only ADDS newer tags, already-resolved PRs keep their chips with zero new
// compares, while unreleased PRs re-resolve (picking up the new tag when it
// contains their merge commit). When a previously known tag is REMOVED, the
// cache is fully invalidated and resolved PRs re-probe.
func TestBoardReleaseAdditiveTagsPreserveResolvedChips(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-52", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-53", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 53})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	// PR 52's commit is in v1.0.0; PR 53's commit postdates it.
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	fetcher.pulls["o/r#53"] = &hub.PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha2", Base: "main"}
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.0.0"] = 0
	fetcher.compares["o/r#msha2#v1.0.0"] = 3

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	if got := fetcher.callsFor("compare:"); got != 2 {
		t.Fatalf("compare calls = %d, want 2 (one per PR)", got)
	}

	// Additive push: v1.1.0 is added (a superset of the known tags) and
	// contains PR 53's commit but not PR 52's. Drop the fake's stored tags
	// ETag so the watcher re-fetches (GitHub issues a new ETag on content
	// change).
	delete(fetcher.tegs, "tags:o/r")
	fetcher.compares["o/r#msha#v1.1.0"] = 3
	fetcher.compares["o/r#msha2#v1.1.0"] = 0
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	w.PollOnce(context.Background())

	// The resolved PR keeps its chip with zero new compares; only the
	// unreleased PR re-resolves (oldest-first crawl over [v1.1.0, v1.0.0]:
	// v1.0.0 does not contain its commit, v1.1.0 does) and picks up the
	// new tag.
	if got := fetcher.calls["compare:o/r#msha#v1.1.0"]; got != 0 {
		t.Fatalf("compare calls for resolved PR against new tag = %d, want 0 (additive push must preserve resolved chips)", got)
	}
	if got := fetcher.callsFor("compare:"); got != 4 {
		t.Fatalf("compare calls = %d, want 4 (only the unreleased PR re-resolves)", got)
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	chips := boardChips(t, rec)
	if chips[52] != "v1.0.0" {
		t.Fatalf("pr 52 chip = %q, want v1.0.0 (preserved across additive push)", chips[52])
	}
	if chips[53] != "v1.1.0" {
		t.Fatalf("pr 53 chip = %q, want v1.1.0 (new tag contains its merge commit)", chips[53])
	}

	// A known tag is REMOVED (v1.0.0): full invalidation — the previously
	// resolved PR must re-probe and re-resolve against the remaining tag.
	delete(fetcher.tegs, "tags:o/r")
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}}
	w.PollOnce(context.Background())

	if got := fetcher.calls["compare:o/r#msha#v1.1.0"]; got != 1 {
		t.Fatalf("compare calls for removed-tag PR = %d, want 1 (full invalidation forces re-probe)", got)
	}
	if got := fetcher.callsFor("compare:"); got != 6 {
		t.Fatalf("compare calls = %d, want 6 (both PRs re-resolve after tag removal)", got)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	chips = boardChips(t, rec)
	if chips[52] != "" {
		t.Fatalf("pr 52 chip = %q, want none (v1.1.0 does not contain its merge commit)", chips[52])
	}
	if chips[53] != "v1.1.0" {
		t.Fatalf("pr 53 chip = %q, want v1.1.0", chips[53])
	}
}

// TestBoardReleaseSemverNotAssumedMonotonic (PR #160 review): semver order
// is version order, not commit-time order — a v2.0.0 cut from a
// backport/maintenance branch does not contain commits merged to main after
// an older release. The resolver must NOT trust the newest-tag probe on
// semver-sorted lists (a miss there proves nothing): it crawls oldest-first
// and finds the oldest containing tag even when a newer tag does not contain
// the commit, and only an exhausted crawl caches "unreleased".
func TestBoardReleaseSemverNotAssumedMonotonic(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		tags       []string // GitHub-returned order (arbitrary)
		behind     map[string]int
		wantProbes []string
		wantChip   string
	}{
		{
			// v2.0.0 was cut from a backport branch: it does not contain the
			// merge, v1.0.0 (on main) does. The oldest-first crawl settles on
			// v1.0.0 in one probe; a newest-tag fast path would have cached
			// "unreleased" and shown no chip.
			name:       "NewerTagFromBackportBranch",
			tags:       []string{"v1.0.0", "v2.0.0"},
			behind:     map[string]int{"v1.0.0": 0, "v2.0.0": 3},
			wantProbes: []string{"v1.0.0"},
			wantChip:   "v1.0.0",
		},
		{
			// Non-monotonic containment in the middle: v1.5.0 from a backport
			// branch does not contain the merge, but both v1.0.0 and v2.0.0
			// do. The oldest containing tag is v1.0.0 (a binary search over
			// the sorted list would wrongly settle on v2.0.0).
			name:       "MiddleTagFromBackportBranch",
			tags:       []string{"v1.5.0", "v2.0.0", "v1.0.0"},
			behind:     map[string]int{"v1.0.0": 0, "v1.5.0": 3, "v2.0.0": 0},
			wantProbes: []string{"v1.0.0"},
			wantChip:   "v1.0.0",
		},
		{
			// No tag contains the commit: only an exhausted crawl may cache
			// "unreleased".
			name:       "NoTagContainsCommit",
			tags:       []string{"v2.0.0", "v1.0.0"},
			behind:     map[string]int{"v1.0.0": 3, "v2.0.0": 3},
			wantProbes: []string{"v1.0.0", "v2.0.0"},
			wantChip:   "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			var tags []hub.BoardRelease
			for _, tag := range tc.tags {
				tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
				fetcher.compares["o/r#msha#"+tag] = tc.behind[tag]
			}
			fetcher.tags["o/r"] = tags

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if len(fetcher.compareTags) != len(tc.wantProbes) {
				t.Fatalf("probe order = %v, want %v (oldest-first crawl)", fetcher.compareTags, tc.wantProbes)
			}
			for i, want := range tc.wantProbes {
				if fetcher.compareTags[i] != want {
					t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, tc.wantProbes, i)
				}
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if got := boardReleaseTag(t, srv, rec); got != tc.wantChip {
				t.Fatalf("release = %q, want %q", got, tc.wantChip)
			}

			// The result (chip or unreleased) is cached: a repeat sweep with an
			// unchanged tag set adds no compares.
			before := fetcher.callsFor("compare:")
			w.PollOnce(context.Background())
			if got := fetcher.callsFor("compare:"); got != before {
				t.Fatalf("compare calls grew from %d -> %d with unchanged tags", before, got)
			}
		})
	}
}

// TestBoardReleaseNonSemverNotAssumedMonotonic (PR #160 review round 2):
// GitHub orders tags by tag creation date, not commit ancestry — a date-
// based tag from a backport/divergent line can be the newest in the list
// yet not contain a merge commit that an older tag does. The resolver must
// NOT trust monotonic containment on GitHub-ordered lists (no newest-tag
// fast path, no binary search): it crawls oldest-first and finds the chip
// the old crawl resolved even when a newer tag does not contain the commit,
// and only an exhausted crawl caches "unreleased".
func TestBoardReleaseNonSemverNotAssumedMonotonic(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		tags       []string // GitHub order (newest-first tag creation date)
		behind     map[string]int
		wantProbes []string
		wantChip   string
	}{
		{
			// 20260601 was cut from a divergent/backport line: it does not
			// contain the merge, the older 20260501 does. A newest-tag probe
			// would have cached "unreleased" and shown no chip.
			name:       "NewerDateTagFromDivergentLine",
			tags:       []string{"20260601", "20260501"},
			behind:     map[string]int{"20260601": 3, "20260501": 0},
			wantProbes: []string{"20260501"},
			wantChip:   "20260501",
		},
		{
			// Containment only at the oldest tag: a binary search would have
			// skipped it; the oldest-first crawl settles on it in one probe.
			name:       "MiddleDateTagFromDivergentLine",
			tags:       []string{"20260601", "20260501", "20260401"},
			behind:     map[string]int{"20260601": 3, "20260501": 3, "20260401": 0},
			wantProbes: []string{"20260401"},
			wantChip:   "20260401",
		},
		{
			// No tag contains the commit: only an exhausted crawl may cache
			// "unreleased".
			name:       "NoTagContainsCommit",
			tags:       []string{"20260601", "20260501"},
			behind:     map[string]int{"20260601": 3, "20260501": 3},
			wantProbes: []string{"20260501", "20260601"},
			wantChip:   "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t)
			seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-solve", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
			spawner := &fakeSpawner{running: map[string]bool{}}
			srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

			fetcher := newFakeBoardFetcher()
			fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
			var tags []hub.BoardRelease
			for _, tag := range tc.tags {
				tags = append(tags, hub.BoardRelease{Tag: tag, Name: tag})
				fetcher.compares["o/r#msha#"+tag] = tc.behind[tag]
			}
			fetcher.tags["o/r"] = tags

			w := hub.NewTaskWatcher(srv, fetcher, 0)
			srv.SetTaskWatcher(w)
			w.PollOnce(context.Background())

			if len(fetcher.compareTags) != len(tc.wantProbes) {
				t.Fatalf("probe order = %v, want %v (oldest-first crawl)", fetcher.compareTags, tc.wantProbes)
			}
			for i, want := range tc.wantProbes {
				if fetcher.compareTags[i] != want {
					t.Fatalf("probe order = %v, want %v (mismatch at %d)", fetcher.compareTags, tc.wantProbes, i)
				}
			}

			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
			req.Host = "localhost"
			req.Host = "localhost"
			srv.Routes().ServeHTTP(rec, req)
			if got := boardReleaseTag(t, srv, rec); got != tc.wantChip {
				t.Fatalf("release = %q, want %q", got, tc.wantChip)
			}

			// The result (chip or unreleased) is cached: a repeat sweep with an
			// unchanged tag set adds no compares.
			before := fetcher.callsFor("compare:")
			w.PollOnce(context.Background())
			if got := fetcher.callsFor("compare:"); got != before {
				t.Fatalf("compare calls grew from %d -> %d with unchanged tags", before, got)
			}
		})
	}
}

// TestBoardReleaseOutOfOrderTagPushInvalidatesChips (PR #160 review): the
// additive-cache preservation must only apply when the ADDED tags are
// strictly newer (a prefix of the newest-first list). A push that adds a tag
// out of order — an older commit tagged with a lower version, sorted into
// the tail — is still a superset by tag name, but the new tag can supersede
// a cached chip: the cache must be fully invalidated and the PR must
// re-resolve to the new oldest-containing tag.
func TestBoardReleaseOutOfOrderTagPushInvalidatesChips(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-52", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 52})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/r#52"] = &hub.PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main"}
	// Only v1.0.0 contains the merge commit.
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}}
	fetcher.compares["o/r#msha#v1.1.0"] = 3
	fetcher.compares["o/r#msha#v1.0.0"] = 0

	w := hub.NewTaskWatcher(srv, fetcher, 0)
	srv.SetTaskWatcher(w)
	w.PollOnce(context.Background())

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v1.0.0" {
		t.Fatalf("release = %q, want v1.0.0 (initial resolution)", got)
	}

	// Out-of-order push: v0.9.0 (an older commit, tagged with a lower
	// version) is added and DOES contain the merge — it sorts into the tail,
	// prev is still a subset by tag name, but preservation must not apply:
	// the chip must downgrade to v0.9.0 (oldest containing in the new list).
	delete(fetcher.tegs, "tags:o/r")
	fetcher.compares["o/r#msha#v0.9.0"] = 0
	fetcher.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.1.0", Name: "v1.1.0"}, {Tag: "v1.0.0", Name: "v1.0.0"}, {Tag: "v0.9.0", Name: "v0.9.0"}}
	w.PollOnce(context.Background())

	if got := fetcher.calls["compare:o/r#msha#v0.9.0"]; got != 1 {
		t.Fatalf("compare calls for v0.9.0 = %d, want 1 (out-of-order push must re-resolve)", got)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/board", nil)
	req.Host = "localhost"
	srv.Routes().ServeHTTP(rec, req)
	if got := boardReleaseTag(t, srv, rec); got != "v0.9.0" {
		t.Fatalf("release = %q, want v0.9.0 (chip downgrades to the out-of-order older tag)", got)
	}
}

// boardChips decodes the board response into pr_number -> release tag (""
// when the card has no chip).
func boardChips(t *testing.T, rec *httptest.ResponseRecorder) map[int]string {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/board = %d, want 200", rec.Code)
	}
	var resp struct {
		Cards []struct {
			PRNumber int `json:"pr_number"`
			Release  *struct {
				Tag string `json:"tag"`
			} `json:"release"`
		} `json:"cards"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode board response: %v", err)
	}
	out := map[int]string{}
	for _, c := range resp.Cards {
		if c.Release != nil {
			out[c.PRNumber] = c.Release.Tag
		}
	}
	return out
}

// boardSweepLogLine returns the single "board sweep:" stats line in buf, or
// "" when none was logged.
func boardSweepLogLine(t *testing.T, buf *bytes.Buffer) string {
	t.Helper()
	line := ""
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, "board sweep:") {
			if line != "" {
				t.Fatalf("multiple board sweep lines logged: %q", buf.String())
			}
			line = l
		}
	}
	return line
}

// boardSweepStatField parses one integer counter (e.g. "f=", "304=", "nf=",
// "cmp=") out of a board sweep stats line.
func boardSweepStatField(t *testing.T, line, key string) int {
	t.Helper()
	i := strings.Index(line, " "+key)
	if i < 0 {
		t.Fatalf("stats line %q has no %s field", line, key)
	}
	rest := line[i+len(key)+1:]
	if j := strings.IndexByte(rest, ' '); j >= 0 {
		rest = rest[:j]
	}
	n, err := strconv.Atoi(rest)
	if err != nil {
		t.Fatalf("stats line %q: %s field %q is not an integer", line, key, rest)
	}
	return n
}

// TestBoardSweepStatsLineColdAndWarm drives two PollOnce sweeps against the
// fake fetcher: a cold sweep with fresh fetches must log one compact stats
// line with the reported counters; a warm sweep where everything revalidates
// with 304 must stay silent.
func TestBoardSweepStatsLineColdAndWarm(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log via log.SetOutput.
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-stats", Repo: "o/a", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 7})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fetcher := newFakeBoardFetcher()
	fetcher.pulls["o/a#7"] = &hub.PullInfo{Number: 7, State: "open", Base: "main", HeadSHA: "hsha-7"}
	fetcher.reviews["o/a#7"] = []hub.PullReview{{ID: 1, State: "COMMENTED"}}
	fetcher.checks["o/a#hsha-7"] = []hub.CheckRunInfo{{Name: "ci"}}

	w := hub.NewTaskWatcher(srv, fetcher, 0)

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	// Cold sweep: open_issues + tags + pull + reviews + checks are all fresh.
	w.PollOnce(context.Background())
	line := boardSweepLogLine(t, &logBuf)
	if line == "" {
		t.Fatalf("cold sweep did not log a stats line: %q", logBuf.String())
	}
	if f := boardSweepStatField(t, line, "f="); f != 5 {
		t.Fatalf("stats line %q: f = %d, want 5 (open_issues, tags, pull, reviews, checks)", line, f)
	}
	if n := boardSweepStatField(t, line, "304="); n != 0 {
		t.Fatalf("stats line %q: 304 = %d, want 0", line, n)
	}
	if n := boardSweepStatField(t, line, "nf="); n != 0 {
		t.Fatalf("stats line %q: nf = %d, want 0", line, n)
	}
	if n := boardSweepStatField(t, line, "cmp="); n != 0 {
		t.Fatalf("stats line %q: cmp = %d, want 0", line, n)
	}
	if !strings.Contains(line, "rt=-") {
		t.Fatalf("stats line %q: want rt=- when no rate-limit headers are seen", line)
	}
	if !strings.Contains(line, "dur=") {
		t.Fatalf("stats line %q: want a dur= field", line)
	}

	// Warm sweep: every endpoint revalidates with 304 (the absent
	// automerge policy is an uncounted error, not a request outcome) and no
	// board data changed, so nothing may be logged.
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l != "" {
		t.Fatalf("warm 304-only sweep logged a stats line %q; full log: %q", l, logBuf.String())
	}
}

// TestBoardSweepStatsRateLimitEdgeTrigger verifies the X-RateLimit-Remaining
// parsing and the edge-triggered emission rule: a warm sweep logs once when
// headroom drops low, stays silent while it stays low, and re-arms (logging
// again) once remaining recovers above the threshold and drops again.
func TestBoardSweepStatsRateLimitEdgeTrigger(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log via log.SetOutput.
	var mu sync.Mutex
	remaining := "4990"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		rem := remaining
		mu.Unlock()
		w.Header().Set("X-RateLimit-Limit", "5000")
		w.Header().Set("X-RateLimit-Remaining", rem)
		body := `{}`
		switch {
		case strings.Contains(r.URL.Path, "/files"):
			body = `[]`
		case strings.Contains(r.URL.Path, "/pulls/"):
			body = `{"number":1,"state":"open","base":{"ref":"main"},"head":{"ref":"main","sha":"hsha"},"labels":[]}`
		case strings.Contains(r.URL.Path, "/reviews"):
			body = `[]`
		case strings.Contains(r.URL.Path, "/check-runs"):
			body = `{"check_runs":[]}`
		case strings.Contains(r.URL.Path, "/issues"):
			body = `[]`
		case strings.Contains(r.URL.Path, "/tags"):
			body = `[]`
		case strings.Contains(r.URL.Path, "automerge-policy.json"):
			// {"maxChangedFiles":10}, base64-encoded.
			body = `{"type":"file","encoding":"base64","content":"eyJtYXhDaGFuZ2VkRmlsZXMiOjEwfQ=="}`
		}
		etag := `"e` + r.URL.Path + `"`
		w.Header().Set("ETag", etag)
		if r.Header.Get("If-None-Match") == etag {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-rl", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0)

	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(oldLog)

	setRemaining := func(v string) {
		mu.Lock()
		remaining = v
		mu.Unlock()
	}

	// Sweep 1 (cold, healthy): non-trivial, so the line is emitted with the
	// parsed rate-limit headroom.
	w.PollOnce(context.Background())
	line := boardSweepLogLine(t, &logBuf)
	if line == "" {
		t.Fatalf("cold sweep did not log a stats line: %q", logBuf.String())
	}
	if !strings.Contains(line, "rt=4990/5000") {
		t.Fatalf("stats line %q: want rt=4990/5000", line)
	}

	// Sweep 2: everything revalidates with 304, but remaining dropped to 100
	// (<= 10% of 5000): the low-headroom crossing logs exactly once.
	setRemaining("100")
	logBuf.Reset()
	w.PollOnce(context.Background())
	line = boardSweepLogLine(t, &logBuf)
	if line == "" {
		t.Fatalf("low-headroom crossing did not log a stats line; full log: %q", logBuf.String())
	}
	if !strings.Contains(line, "rt=100/5000") {
		t.Fatalf("stats line %q: want rt=100/5000", line)
	}

	// Sweep 3: still low, already logged — the edge trigger must not repeat.
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l != "" {
		t.Fatalf("sustained-low sweep re-logged %q; full log: %q", l, logBuf.String())
	}

	// Sweep 4: remaining recovers above the threshold — re-arm, silently.
	setRemaining("4990")
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l != "" {
		t.Fatalf("recovery sweep logged %q; full log: %q", l, logBuf.String())
	}

	// Sweep 5: drops low again after re-arming — logs once more.
	setRemaining("100")
	logBuf.Reset()
	w.PollOnce(context.Background())
	if l := boardSweepLogLine(t, &logBuf); l == "" {
		t.Fatalf("second low-headroom crossing did not log; full log: %q", logBuf.String())
	}
}

// ---------- GitHub rate-limit sweep backoff ----------

// rateLimitTestEnv wires an httptest GitHub stub with a request counter and
// captured logs into a TaskWatcher seeded with one paused session card.
type rateLimitTestEnv struct {
	w      *hub.TaskWatcher
	logbuf *bytes.Buffer
	hits   func() int
}

func newRateLimitTestEnv(t *testing.T, handler http.HandlerFunc) *rateLimitTestEnv {
	t.Helper()
	var mu sync.Mutex
	hits := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		handler(w, r)
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-rl", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), PRNumber: 1})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0)

	// Not parallel-safe logs: capture the process-global stdlib log and
	// restore it after the test (matching the sweep-stats rate-limit test).
	var logBuf bytes.Buffer
	oldLog := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(oldLog) })

	return &rateLimitTestEnv{
		w:      w,
		logbuf: &logBuf,
		hits:   func() int { mu.Lock(); defer mu.Unlock(); return hits },
	}
}

// rateLimitedLogLines returns the captured log lines mentioning the
// rate-limit sweep backoff.
func rateLimitedLogLines(t *testing.T, env *rateLimitTestEnv) []string {
	t.Helper()
	return rateLimitedLines(env.logbuf)
}

func rateLimitedLines(buf *bytes.Buffer) []string {
	var out []string
	for _, l := range strings.Split(buf.String(), "\n") {
		if strings.Contains(l, "board poll: GitHub rate limited") {
			out = append(out, l)
		}
	}
	return out
}

// rateLimitLogDeadline parses the RFC3339 deadline out of a
// "GitHub rate limited, skipping sweeps until <ts>" log line.
func rateLimitLogDeadline(t *testing.T, line string) time.Time {
	t.Helper()
	f := strings.Fields(line)
	ts, err := time.Parse(time.RFC3339, f[len(f)-1])
	if err != nil {
		t.Fatalf("rate-limit log line %q has no trailing RFC3339 deadline: %v", line, err)
	}
	return ts
}

// TestRateLimitSweepSkippedUntilReset verifies that a 403 with
// X-RateLimit-Remaining: 0 sets the sweep-skip deadline (logged once), the
// next PollOnce within the window issues zero HTTP requests, and polling
// resumes once the reset has passed.
func TestRateLimitSweepSkippedUntilReset(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	reset := time.Now().Add(2 * time.Second).Unix()
	env := newRateLimitTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))
		w.WriteHeader(http.StatusForbidden)
	})

	env.w.PollOnce(context.Background())
	if env.hits() == 0 {
		t.Fatal("first sweep issued no HTTP requests")
	}
	lines := rateLimitedLogLines(t, env)
	if len(lines) != 1 {
		t.Fatalf("rate-limit lines = %d, want 1 (logged once per deadline set): %v", len(lines), lines)
	}
	if want := time.Unix(reset, 0); !rateLimitLogDeadline(t, lines[0]).Equal(want) {
		t.Fatalf("deadline = %s, want %s", rateLimitLogDeadline(t, lines[0]), want)
	}
	afterFirst := env.hits()
	env.w.PollOnce(context.Background())
	if got := env.hits(); got != afterFirst {
		t.Fatalf("second PollOnce within backoff window issued %d more HTTP requests (%d -> %d)", got-afterFirst, afterFirst, got)
	}
	if lines2 := rateLimitedLogLines(t, env); len(lines2) != 1 {
		t.Fatalf("skipped sweep re-logged the deadline: %v", lines2)
	}

	// Wait past the reset, then polling must resume (requests flow again;
	// the stub keeps returning 403, which is fine — the point is that the
	// sweep is no longer skipped).
	time.Sleep(time.Until(time.Unix(reset, 0)) + 150*time.Millisecond)
	env.w.PollOnce(context.Background())
	if got := env.hits(); got <= afterFirst {
		t.Fatalf("polling did not resume after rate-limit reset: %d -> %d", afterFirst, got)
	}
}

// TestRateLimit429RetryAfter verifies that a 429 with Retry-After sets the
// deadline from the relative header and skips subsequent sweeps.
func TestRateLimit429RetryAfter(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	env := newRateLimitTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(http.StatusTooManyRequests)
	})

	start := time.Now()
	env.w.PollOnce(context.Background())
	if env.hits() == 0 {
		t.Fatal("first sweep issued no HTTP requests")
	}
	lines := rateLimitedLogLines(t, env)
	if len(lines) != 1 {
		t.Fatalf("rate-limit lines = %d, want 1: %v", len(lines), lines)
	}
	if got, want := rateLimitLogDeadline(t, lines[0]), start.Add(2*time.Second); got.Before(want.Add(-5*time.Second)) || got.After(want.Add(5*time.Second)) {
		t.Fatalf("deadline = %s, want ~%s (Retry-After: 2)", got, want)
	}

	afterFirst := env.hits()
	env.w.PollOnce(context.Background())
	if got := env.hits(); got != afterFirst {
		t.Fatalf("second PollOnce within Retry-After window issued %d more HTTP requests", got-afterFirst)
	}
}

// TestRateLimitDeadlineSurvivesPeerReplicaUpsert is the two-watcher regression
// test for the cross-replica LWW race: watcher A hits a simulated 429 and
// persists the deadline (logFetchError backfills it onto every known repo
// row); watcher B — a replica that never saw a rate limit — then performs a
// routine write-through upsert of the same repo row (a record with a zero
// RateLimitedUntil, exactly what TaskWatcher.upsertRepoCache sends when the
// replica is not rate-limited). The deadline must survive: a fresh
// LoadBoardCache still returns it, ClaimDueRepo still skips the repo, and
// watcher B's own PollOnce claims nothing (its hydration restored the skip
// deadline, so it issues zero HTTP requests).
func TestRateLimitDeadlineSurvivesPeerReplicaUpsert(t *testing.T) {
	ctx := context.Background()
	bc := state.NewMemoryBoardCacheStore()

	// Watcher A: the open-issues fetch succeeds (so o/a is a known repo for
	// the deadline backfill), the tags fetch 429s with Retry-After: 300.
	var aHits, bHits int
	var mu sync.Mutex
	aServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		aHits++
		mu.Unlock()
		switch r.URL.Path {
		case "/repos/o/a/tags":
			w.Header().Set("Retry-After", "300")
			w.WriteHeader(http.StatusTooManyRequests)
		case "/repos/o/a/issues":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/repos/o/a/issues/1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"number":1,"state":"open"}`))
		case "/repos/o/a/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(aServer.Close)
	bServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		bHits++
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(bServer.Close)

	newWatcher := func(name, serverURL string) *hub.TaskWatcher {
		store := newStore(t)
		seedBoardMeta(t, store, sessions.Metadata{SessionID: name, Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
		srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
		return hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: serverURL}, 0, hub.WithBoardCache(bc))
	}

	start := time.Now()
	wA := newWatcher("sess-a", aServer.URL)
	wA.PollOnce(ctx)
	if aHits == 0 {
		t.Fatal("watcher A sweep issued no HTTP requests")
	}

	// Watcher A persisted the deadline onto the repo row via the monotonic
	// deadline UPDATE (a 429 sets it ~300s out).
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadline := rateLimitedDeadlineOf(t, snap, "o/a")
	if want := start.Add(300 * time.Second); deadline.Before(want.Add(-10*time.Second)) || deadline.After(want.Add(10*time.Second)) {
		t.Fatalf("persisted deadline = %s, want ~%s (Retry-After: 300)", deadline, want)
	}

	// Watcher B's routine write-through of the same row: a non-rate-limited
	// replica's upsertRepoCache record — zero RateLimitedUntil. This must not
	// clear the deadline a peer just persisted.
	if err := bc.UpsertRepo(ctx, state.RepoCacheRecord{
		Repo: "o/a", Forge: "github", ETags: map[string]string{"tags": `W/"b1"`}, Tags: []byte(`[]`),
	}); err != nil {
		t.Fatal(err)
	}

	// A fresh load still returns the deadline.
	snap, err = bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := rateLimitedDeadlineOf(t, snap, "o/a"); !got.Equal(deadline) {
		t.Fatalf("deadline after peer upsert = %s, want it preserved at %s", got, deadline)
	}

	// ClaimDueRepo still skips the repo for every replica while the deadline
	// is active (next_poll_at is due by then; only the rate limit guards it).
	if repo, ok, err := bc.ClaimDueRepo(ctx, time.Now().Add(time.Minute), time.Hour); ok || err != nil || repo != "" {
		t.Fatalf("claim during active rate limit = (%q, %v, %v), want (\"\", false, nil)", repo, ok, err)
	}

	// Watcher B (never rate-limited on its own): hydration restores the skip
	// deadline from the shared store, so its sweep is skipped entirely — zero
	// HTTP requests — and the deadline is still intact afterwards.
	wB := newWatcher("sess-b", bServer.URL)
	wB.PollOnce(ctx)
	if bHits != 0 {
		t.Fatalf("watcher B issued %d HTTP requests; the shared rate-limit deadline should have skipped its sweep", bHits)
	}
	snap, err = bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := rateLimitedDeadlineOf(t, snap, "o/a"); !got.Equal(deadline) {
		t.Fatalf("deadline after watcher B sweep = %s, want it preserved at %s", got, deadline)
	}
}

// countingBoardStore wraps the memory board cache store to count how the 429
// path persists rate-limit deadlines: batched ExtendRepoRateLimits calls vs.
// the old per-repo ExtendRepoRateLimit / UpsertRepo write-through pattern.
type countingBoardStore struct {
	*state.MemoryBoardCacheStore
	mu            sync.Mutex
	extendBatches int
	extendSingles int
	lastRepos     []string
}

func (c *countingBoardStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	c.mu.Lock()
	c.extendBatches++
	c.lastRepos = append([]string(nil), repos...)
	c.mu.Unlock()
	return c.MemoryBoardCacheStore.ExtendRepoRateLimits(ctx, repos, until)
}

func (c *countingBoardStore) ExtendRepoRateLimit(ctx context.Context, repo string, until time.Time) error {
	c.mu.Lock()
	c.extendSingles++
	c.mu.Unlock()
	return c.MemoryBoardCacheStore.ExtendRepoRateLimit(ctx, repo, until)
}

// TestRateLimit429PersistsDeadlineBatched pins the storm cost of the 429
// persistence path: every known repo's deadline is persisted through the
// batched ExtendRepoRateLimits (one statement per call, never one per repo),
// and concurrent 429s of one sweep reuse the already-persisted set instead of
// each re-running the loop — so a two-repo storm (both tags fetches 429) costs
// at most two batched calls, never per-repo round-trips.
func TestRateLimit429PersistsDeadlineBatched(t *testing.T) {
	ctx := context.Background()
	bc := &countingBoardStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore()}

	var mu sync.Mutex
	var hits int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		mu.Unlock()
		switch r.URL.Path {
		case "/repos/o/a/tags", "/repos/o/b/tags":
			w.Header().Set("Retry-After", "300")
			w.WriteHeader(http.StatusTooManyRequests)
		case "/repos/o/a/issues", "/repos/o/b/issues":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[]`))
		case "/repos/o/a/contents/.github/automerge-policy.json", "/repos/o/b/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0, hub.WithBoardCache(bc))

	start := time.Now()
	w.PollOnce(ctx)
	if hits == 0 {
		t.Fatal("sweep issued no HTTP requests")
	}

	// Both repos carry the extended deadline (~300s out) in the store: the
	// batched call covers every repo known at the event, including repos whose
	// rows only exist as guarded deadline rows.
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := start.Add(300 * time.Second)
	for _, repo := range []string{"o/a", "o/b"} {
		got := rateLimitedDeadlineOf(t, snap, repo)
		if got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
			t.Fatalf("%s deadline = %s, want ~%s (Retry-After: 300)", repo, got, want)
		}
	}

	// Persistence went exclusively through the batched method, and the
	// concurrent 429s shared it: at most one batched call per newly-known repo
	// fact (here: two 429 events, two repos => at most 2 batched calls), never
	// the old per-repo single calls.
	bc.mu.Lock()
	defer bc.mu.Unlock()
	if bc.extendSingles != 0 {
		t.Fatalf("429 path made %d per-repo ExtendRepoRateLimit calls; want batched only", bc.extendSingles)
	}
	if bc.extendBatches > 2 {
		t.Fatalf("429 path made %d batched persistence calls; want one per sweep fact, not per event×repo", bc.extendBatches)
	}
	seen := map[string]bool{}
	for _, r := range bc.lastRepos {
		seen[r] = true
	}
	if !seen["o/a"] || !seen["o/b"] {
		t.Fatalf("last batched call covered %v, want both known repos", bc.lastRepos)
	}
}

// flakyDeadlineStore fails the first ExtendRepoRateLimits batch and delegates
// subsequent calls to the memory store, counting batched persistence calls.
type flakyDeadlineStore struct {
	*state.MemoryBoardCacheStore
	mu            sync.Mutex
	extendBatches int
	failNext      bool
}

func (f *flakyDeadlineStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	f.mu.Lock()
	f.extendBatches++
	fail := f.failNext
	f.failNext = false
	f.mu.Unlock()
	if fail {
		return errors.New("transient store failure")
	}
	return f.MemoryBoardCacheStore.ExtendRepoRateLimits(ctx, repos, until)
}

// TestRateLimit429PersistRetriesAfterStoreFailure pins the retry behavior of
// the batched 429 persistence path: a transient ExtendRepoRateLimits failure
// must not silence persistence for the rest of the storm. The failing repos
// are un-marked from rateLimitDeadlineRepos, so the next 429 event carrying
// the same deadline (moved=false) re-issues the batched call until the store
// accepts it.
func TestRateLimit429PersistRetriesAfterStoreFailure(t *testing.T) {
	ctx := context.Background()
	bc := &flakyDeadlineStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore(), failNext: true}

	// Absolute reset shared by both 403s: the second event does not move the
	// deadline (moved=false), so persistence only re-runs because the failed
	// repos were un-marked. The storm only arms after a clean first sweep, so
	// the first 403 event already sees the full two-repo set (tagsData cached):
	// with both repos marked and moved=false, only the un-mark-on-error retry
	// re-issues persistence. o/a's 403 fires first (300ms) and its failing
	// persist + un-mark completes before o/b's event (900ms) reads the marks.
	want := time.Unix(time.Now().Add(300*time.Second).Unix(), 0)
	var storm atomic.Bool
	rateLimit403 := func(w http.ResponseWriter) {
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(want.Unix(), 10))
		http.Error(w, `{"message":"rate limited"}`, http.StatusForbidden)
	}
	okJSON := func(w http.ResponseWriter, body string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/a/tags", "/repos/o/b/tags":
			if !storm.Load() {
				okJSON(w, `[]`)
				return
			}
			if r.URL.Path == "/repos/o/a/tags" {
				time.Sleep(300 * time.Millisecond)
			} else {
				time.Sleep(900 * time.Millisecond)
			}
			rateLimit403(w)
		case "/repos/o/a/issues", "/repos/o/b/issues":
			okJSON(w, `[]`)
		case "/repos/o/a/contents/.github/automerge-policy.json", "/repos/o/b/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			okJSON(w, `{}`)
		}
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0, hub.WithBoardCache(bc))

	// Sweep 1: clean fetches — both repos land in tagsData, no 429.
	w.PollOnce(ctx)
	if bc.mu.Lock(); bc.extendBatches != 0 {
		bc.mu.Unlock()
		t.Fatal("clean sweep persisted a rate-limit deadline")
	}
	bc.mu.Unlock()
	storm.Store(true)

	// Sweep 2: both tags fetches 403 with the same reset.
	w.PollOnce(ctx)

	bc.mu.Lock()
	batches := bc.extendBatches
	bc.mu.Unlock()
	if batches != 2 {
		t.Fatalf("batched persistence calls = %d; want 2 (retry after the transient failure, not silenced for the storm)", batches)
	}

	// The retried batch landed: both repos carry the extended deadline.
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, repo := range []string{"o/a", "o/b"} {
		got := rateLimitedDeadlineOf(t, snap, repo)
		if got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
			t.Fatalf("%s deadline = %s, want ~%s (X-RateLimit-Reset)", repo, got, want)
		}
	}
}

// TestRateLimitPersistRetriesOnSkippedTickAfterStoreFailure pins the
// no-later-429 retry path: when the transient ExtendRepoRateLimits failure
// un-marks the repos but the storm emits no further 429 event before the
// deadline lapses, the rate-limit-skipped PollOnce ticks themselves re-drive
// the batched persistence so the deadline still reaches the store. Once the
// retry lands, subsequent skipped ticks are no-ops (no re-persist).
func TestRateLimitPersistRetriesOnSkippedTickAfterStoreFailure(t *testing.T) {
	ctx := context.Background()
	bc := &flakyDeadlineStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore(), failNext: true}

	want := time.Unix(time.Now().Add(300*time.Second).Unix(), 0)
	var storm atomic.Bool

	okJSON := func(w http.ResponseWriter, body string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/a/tags":
			if !storm.Load() {
				okJSON(w, `[]`)
				return
			}
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(want.Unix(), 10))
			http.Error(w, `{"message":"rate limited"}`, http.StatusForbidden)
		case "/repos/o/b/tags":
			// o/b stays clean for the whole test: the storm emits exactly one
			// 429 event, so no later event can re-drive persistence.
			okJSON(w, `[]`)
		case "/repos/o/a/issues", "/repos/o/b/issues":
			okJSON(w, `[]`)
		case "/repos/o/a/contents/.github/automerge-policy.json", "/repos/o/b/contents/.github/automerge-policy.json":
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
		default:
			okJSON(w, `{}`)
		}
	}))
	t.Cleanup(server.Close)

	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/a", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	seedBoardMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/b", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: nowISO(), IssueNumber: 1})
	srv := hub.NewServer(hub.Config{Store: store, Spawner: &fakeSpawner{running: map[string]bool{}}})
	w := hub.NewTaskWatcher(srv, &hub.GitHubBoardFetcher{BaseURL: server.URL}, 0, hub.WithBoardCache(bc))

	// Sweep 1: clean fetches — both repos land in tagsData, no 429.
	w.PollOnce(ctx)
	storm.Store(true)

	// Sweep 2: the single 429 arms the deadline; its batched persist fails
	// transiently and both repos are un-marked.
	w.PollOnce(ctx)
	bc.mu.Lock()
	batches := bc.extendBatches
	bc.mu.Unlock()
	if batches != 1 {
		t.Fatalf("batched persistence calls = %d; want 1 (the failing storm write)", batches)
	}
	snap, err := bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range snap.Repos {
		if (r.Repo == "o/a" || r.Repo == "o/b") && !r.RateLimitedUntil.IsZero() {
			t.Fatalf("%s deadline = %s before retry; want unpersisted (transient failure)", r.Repo, r.RateLimitedUntil)
		}
	}

	// Sweep 3: no further 429 — the sweep skips, but the skipped tick must
	// re-drive the persistence and land the deadline in the store.
	w.PollOnce(ctx)
	bc.mu.Lock()
	batches = bc.extendBatches
	bc.mu.Unlock()
	if batches != 2 {
		t.Fatalf("batched persistence calls = %d; want 2 (retry fired from the skipped tick, not only a later 429)", batches)
	}
	snap, err = bc.LoadBoardCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, repo := range []string{"o/a", "o/b"} {
		got := rateLimitedDeadlineOf(t, snap, repo)
		if got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
			t.Fatalf("%s deadline = %s, want ~%s (X-RateLimit-Reset)", repo, got, want)
		}
	}

	// Sweep 4: still rate-limited, everything marked persisted — the skipped
	// tick must be a no-op, not another write-through.
	w.PollOnce(ctx)
	bc.mu.Lock()
	batches = bc.extendBatches
	bc.mu.Unlock()
	if batches != 2 {
		t.Fatalf("batched persistence calls = %d; want 2 (subsequent skipped ticks must not re-persist)", batches)
	}
}

// rateLimitedDeadlineOf returns the persisted rate-limit deadline for a repo
// in a board cache snapshot, failing the test when the repo or its deadline
// is missing (the exact regression this guards: a peer's routine upsert
// clearing the deadline back to zero).
func rateLimitedDeadlineOf(t *testing.T, snap *state.BoardCacheSnapshot, repo string) time.Time {
	t.Helper()
	for _, r := range snap.Repos {
		if r.Repo == repo {
			if r.RateLimitedUntil.IsZero() {
				t.Fatalf("repo %s lost its rate-limit deadline: %+v", repo, r)
			}
			return r.RateLimitedUntil
		}
	}
	t.Fatalf("repo %s missing from board cache snapshot", repo)
	return time.Time{}
}

// TestRateLimitPlain403NoSweepSkip verifies that a 403 without rate-limit
// headers (bad token, permission) is an ordinary per-call error: no backoff
// deadline, no sweep skip, and the usual per-call error logging still runs.
func TestRateLimitPlain403NoSweepSkip(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	env := newRateLimitTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, `{"message":"Forbidden"}`, http.StatusForbidden)
	})

	env.w.PollOnce(context.Background())
	if lines := rateLimitedLogLines(t, env); len(lines) != 0 {
		t.Fatalf("plain 403 set a backoff deadline: %v", lines)
	}
	afterFirst := env.hits()
	if afterFirst == 0 {
		t.Fatal("sweep issued no HTTP requests")
	}
	env.w.PollOnce(context.Background())
	if got := env.hits(); got <= afterFirst {
		t.Fatalf("plain 403 must not skip sweeps: %d -> %d", afterFirst, got)
	}
}

// TestRateLimitDeadlineFallback verifies deadline computation when the reset
// headers are unusable: a past X-RateLimit-Reset and a missing/unparseable
// Retry-After both clamp to the conservative fallback backoff (~60s), never
// disabling backoff.
func TestRateLimitDeadlineFallback(t *testing.T) {
	// Not parallel: redirects the process-global stdlib log.
	cases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{
			name: "reset in the past",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(-5*time.Minute).Unix(), 10))
				w.WriteHeader(http.StatusForbidden)
			},
		},
		{
			name: "unparseable Retry-After",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "soon")
				w.WriteHeader(http.StatusTooManyRequests)
			},
		},
		{
			name: "missing Retry-After",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusTooManyRequests)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newRateLimitTestEnv(t, tc.handler)
			start := time.Now()
			env.w.PollOnce(context.Background())
			lines := rateLimitedLogLines(t, env)
			if len(lines) != 1 {
				t.Fatalf("rate-limit lines = %d, want 1: %v", len(lines), lines)
			}
			want := start.Add(60 * time.Second)
			if got := rateLimitLogDeadline(t, lines[0]); got.Before(want.Add(-10*time.Second)) || got.After(want.Add(10*time.Second)) {
				t.Fatalf("deadline = %s, want ~%s (fallback backoff)", got, want)
			}
			afterFirst := env.hits()
			env.w.PollOnce(context.Background())
			if got := env.hits(); got != afterFirst {
				t.Fatalf("second PollOnce within fallback window issued %d more HTTP requests", got-afterFirst)
			}
		})
	}
}

// ---------- BoardCacheStore warm hydration + fail-open write-through ----------

// failingBoardCacheStore is a BoardCacheStore stub for the fail-open tests:
// it can fail LoadBoardCache and/or every Upsert* with a fixed error while
// counting invocations.
type failingBoardCacheStore struct {
	mu        sync.Mutex
	loadErr   error
	upsertErr error
	loads     int
	upserts   int
	// claims backs the work-claiming half of the interface with a real
	// memory store: only Load/Upsert fail in these tests, so the sweep must
	// still register + claim repos and poll them.
	claims *state.MemoryBoardCacheStore
}

func (f *failingBoardCacheStore) LoadBoardCache(_ context.Context) (*state.BoardCacheSnapshot, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.loads++
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	return &state.BoardCacheSnapshot{}, nil
}

func (f *failingBoardCacheStore) LoadBoardCacheSince(_ context.Context, _ time.Time) (*state.BoardCacheSnapshot, error) {
	// The per-sweep cross-replica refresh counts as a load too: fail-open
	// tests assert the total load count across hydration + refresh.
	return f.LoadBoardCache(context.Background())
}

func (f *failingBoardCacheStore) UpsertRepo(_ context.Context, _ state.RepoCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

func (f *failingBoardCacheStore) UpsertIssue(_ context.Context, _ state.IssueCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

func (f *failingBoardCacheStore) UpsertPR(_ context.Context, _ state.PRCacheRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.upserts++
	return f.upsertErr
}

func (f *failingBoardCacheStore) Close() error { return nil }

func (f *failingBoardCacheStore) claimsStore() *state.MemoryBoardCacheStore {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.claims == nil {
		f.claims = state.NewMemoryBoardCacheStore()
	}
	return f.claims
}

func (f *failingBoardCacheStore) RegisterRepos(ctx context.Context, repos []string) error {
	return f.claimsStore().RegisterRepos(ctx, repos)
}

func (f *failingBoardCacheStore) ClaimDueRepo(ctx context.Context, now time.Time, pollInterval time.Duration) (string, bool, error) {
	return f.claimsStore().ClaimDueRepo(ctx, now, pollInterval)
}

func (f *failingBoardCacheStore) ExtendRepoRateLimit(ctx context.Context, repo string, until time.Time) error {
	return f.claimsStore().ExtendRepoRateLimit(ctx, repo, until)
}

func (f *failingBoardCacheStore) ExtendRepoRateLimits(ctx context.Context, repos []string, until time.Time) error {
	for _, r := range repos {
		if err := f.claimsStore().ExtendRepoRateLimit(ctx, r, until); err != nil {
			return err
		}
	}
	return nil
}

func boardCacheMeta() sessions.Metadata {
	return sessions.Metadata{
		SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 10, PRNumber: 9,
	}
}

func seedBoardCacheFetcher(f *fakeBoardFetcher) {
	f.pulls["o/r#9"] = &hub.PullInfo{Number: 9, Title: "merged PR", State: "closed", Merged: true, MergeCommitSHA: "m1", HeadSHA: "h1"}
	f.issues["o/r#10"] = &hub.IssueInfo{Number: 10, Title: "an issue", State: "open"}
	f.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}}
	// Oldest-first crawl: v0.9.0 misses by 5 commits, v1.0.0 contains m1.
	f.compares["o/r#m1#v0.9.0"] = 5
	f.compares["o/r#m1#v1.0.0"] = 0
}

// TestBoardCacheHydrateWarmStart verifies the board-cache persistence seam
// end to end: watcher w1 writes through to the store (repo/issue/PR rows with
// the resolved release chip), then a fresh watcher w2 over a fresh fetcher
// warm-hydrates from the same store — serving the cached release chip and
// issue/PR data, sending every stored ETag, and issuing zero cold-start
// FetchCompare probes.
func TestBoardCacheHydrateWarmStart(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})
	metas := []sessions.Metadata{m}

	cache := state.NewMemoryBoardCacheStore()
	f1 := newFakeBoardFetcher()
	seedBoardCacheFetcher(f1)
	w1 := hub.NewTaskWatcher(srv, f1, 0, hub.WithBoardCache(cache))
	w1.PollOnce(context.Background())

	snap, err := cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Repos) != 1 || len(snap.Issues) != 1 || len(snap.PRs) != 1 {
		t.Fatalf("write-through rows = repos %d issues %d prs %d, want 1/1/1", len(snap.Repos), len(snap.Issues), len(snap.PRs))
	}
	rr, ir, pr := snap.Repos[0], snap.Issues[0], snap.PRs[0]
	if rr.Forge != "github" || rr.ETags["tags"] == "" || len(rr.Tags) == 0 {
		t.Fatalf("repo record = %+v", rr)
	}
	if _, ok := rr.ETags["open_issues"]; ok {
		t.Fatalf("repo record persisted an open_issues etag (%q), want none: the row stores no open-issue payload, so a hydrated etag would 304 the first post-restart sweep and drop backlog cards", rr.ETags["open_issues"])
	}
	if ir.Forge != "github" || ir.ETag == "" || ir.Title != "an issue" || ir.State != "open" || len(ir.Data) == 0 {
		t.Fatalf("issue record = %+v", ir)
	}
	if !pr.Merged || pr.MergeCommitSHA != "m1" || pr.HeadSHA != "h1" || pr.ETags["pr"] == "" || len(pr.Data) == 0 {
		t.Fatalf("PR record = %+v", pr)
	}
	if pr.ReleaseTag != "v1.0.0" || !pr.ReleaseResolved {
		t.Fatalf("PR release projections = tag %q resolved %v, want v1.0.0/true", pr.ReleaseTag, pr.ReleaseResolved)
	}
	if n := f1.callsFor("compare:"); n == 0 {
		t.Fatal("w1 issued no compare probes; test seed is broken")
	}

	// Warm start: fresh fetcher (empty ETag table) + fresh watcher over the
	// same store.
	f2 := newFakeBoardFetcher()
	seedBoardCacheFetcher(f2)
	w2 := hub.NewTaskWatcher(srv, f2, 0, hub.WithBoardCache(cache))
	w2.PollOnce(context.Background())

	views := w2.BoardCards(metas)
	if len(views) != 1 {
		t.Fatalf("cards = %d, want 1", len(views))
	}
	if views[0].Release == nil || views[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release chip = %+v, want v1.0.0 (hydration lost it)", views[0].Release)
	}
	if views[0].PR == nil || views[0].PR.Title != "merged PR" {
		t.Fatalf("PR not served from cache: %+v", views[0].PR)
	}
	if views[0].Issue == nil || views[0].Issue.Title != "an issue" {
		t.Fatalf("issue not served from cache: %+v", views[0].Issue)
	}
	if n := f2.callsFor("compare:"); n != 0 {
		t.Fatalf("warm start issued %d FetchCompare probes, want 0", n)
	}
	f2.mu.Lock()
	seen := make(map[string]string, len(f2.seenEtag))
	for k, v := range f2.seenEtag {
		seen[k] = v
	}
	f2.mu.Unlock()
	for key, want := range map[string]string{
		"tags:o/r":     rr.ETags["tags"],
		"issue:o/r#10": ir.ETag,
		"pull:o/r#9":   pr.ETags["pr"],
	} {
		if got := seen[key]; got != want {
			t.Fatalf("etag sent for %s = %q, want stored %q", key, got, want)
		}
	}
	// The open-issues ETag is never persisted, so the warm start must re-fetch
	// the open-issue list with no etag (not 304 against a stale one).
	if got := seen["open_issues:o/r"]; got != "" {
		t.Fatalf("etag sent for open_issues:o/r = %q, want empty (open_issues etags are not persisted)", got)
	}
}

// TestBoardCacheHydrateSkipsLegacyOpenIssuesETag is the regression for the
// warm-hydration gap: a legacy repos row persisted an "open_issues" ETag but
// not the open-issue list payload. Hydrating that ETag would 304 the first
// post-restart sweep (the fake fetcher below 304s on exactly that ETag) and
// leave openIssuesData empty — silently dropping zero-session backlog cards.
// Hydration must drop the stored etag and re-fetch the list in full.
func TestBoardCacheHydrateSkipsLegacyOpenIssuesETag(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, boardCacheMeta())
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	cache := state.NewMemoryBoardCacheStore()
	legacy := state.RepoCacheRecord{
		Repo: "o/r", Forge: "github",
		ETags: map[string]string{"open_issues": `W/"stale"`},
	}
	if err := cache.UpsertRepo(context.Background(), legacy); err != nil {
		t.Fatal(err)
	}

	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	f.openIssues["o/r"] = []hub.IssueInfo{
		{Number: 60, Title: "Backlog issue", State: "open", UpdatedAt: "2026-08-02T00:00:00Z", HTMLURL: "https://example/issue/60"},
	}
	// The stale etag would 304 if it were ever hydrated and sent.
	f.tegs["open_issues:o/r"] = `W/"stale"`

	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(cache))
	w.PollOnce(context.Background())

	f.mu.Lock()
	sent := f.seenEtag["open_issues:o/r"]
	calls := f.calls["open_issues:o/r"]
	f.mu.Unlock()
	if calls == 0 {
		t.Fatal("no open-issues fetch after warm start")
	}
	if sent != "" {
		t.Fatalf("open-issues fetch sent stored etag %q, want none (legacy open_issues etags must not hydrate)", sent)
	}

	views := w.BoardCards([]sessions.Metadata{boardCacheMeta()})
	var backlog bool
	for _, c := range views {
		if c.IssueNumber == 60 {
			backlog = c.Issue != nil && c.Issue.Title == "Backlog issue" && len(c.Sessions) == 0
		}
	}
	if !backlog {
		t.Fatalf("backlog card 60 missing after warm start: %+v", views)
	}
}

// concurrentWriteBoardCacheStore wraps a memory store and simulates the
// concurrent-writer race on the hydration load: while the full
// LoadBoardCache is executing, a peer's write-through lands new rows (issue
// payload for a repo this replica does NOT claim this tick, plus a repo row
// scheduled for the future so ClaimDueRepo skips it). The hydration snapshot
// was already taken without those rows, so they must be recovered by the
// first incremental refresh — which only works if the high-water mark is
// captured BEFORE LoadBoardCache (rows written during the load get
// changed_at > mark); capturing it after the load returns would silently
// swallow the write until the row changes again.
type concurrentWriteBoardCacheStore struct {
	*state.MemoryBoardCacheStore
	once sync.Once
}

func (s *concurrentWriteBoardCacheStore) LoadBoardCache(ctx context.Context) (*state.BoardCacheSnapshot, error) {
	snap, err := s.MemoryBoardCacheStore.LoadBoardCache(ctx)
	if err != nil {
		return nil, err
	}
	s.once.Do(func() {
		data, _ := json.Marshal(hub.IssueInfo{Number: 12, Title: "Landed during hydration", State: "open"})
		_ = s.MemoryBoardCacheStore.UpsertRepo(ctx, state.RepoCacheRecord{
			Repo: "o/peer", Forge: "github", NextPollAt: time.Now().Add(time.Hour),
		})
		_ = s.MemoryBoardCacheStore.UpsertIssue(ctx, state.IssueCacheRecord{
			Repo: "o/peer", Forge: "github", Number: 12, State: "open",
			Title: "Landed during hydration", Data: data,
		})
	})
	return snap, err
}

// TestBoardCacheHydrationWatermarkCoversConcurrentWrite verifies the
// hydration high-water mark is armed BEFORE the full load: rows whose
// changed_at lands during the hydration query are absent from the hydration
// snapshot but must still be applied by the same sweep's cross-replica
// refresh (changed_at > mark), never stranded stale in the in-memory view.
// The write target mirrors the production race: a repo another replica owns
// (never claimed here) whose session IS on this replica's board, so the
// applied cache row survives the sweep's stale-entry pruning.
func TestBoardCacheHydrationWatermarkCoversConcurrentWrite(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-peer", Repo: "o/peer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 12,
	})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	st := &concurrentWriteBoardCacheStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore()}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(st))
	w.PollOnce(context.Background())

	// o/peer's row was never due for claim (future NextPollAt), so the only
	// path that can apply its issue row is the cross-replica refresh. If the
	// armed mark was captured after the load returned, the refresh's
	// changed_at > mark filter drops the row and the card renders without
	// issue data.
	views := w.BoardCards([]sessions.Metadata{m, {
		SessionID: "sess-peer", Repo: "o/peer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 12,
	}})
	var card *hub.BoardCard
	for i := range views {
		if views[i].Repo == "o/peer" {
			card = &views[i]
		}
	}
	if card == nil {
		t.Fatalf("o/peer card missing: %+v", views)
	}
	if card.Issue == nil || card.Issue.Title != "Landed during hydration" {
		t.Fatalf("issue landed during hydration was missed by the incremental refresh (stale watermark): issue = %+v", card.Issue)
	}
}

// laggedClockBoardCacheStore emulates the DB-vs-app clock skew of the
// shared store: the watcher captures its high-water marks with the app
// clock (time.Now()), while the store's changed_at comes from the DB clock
// (now()), which lags the app clock by lag. A row committed at app time T
// therefore carries changed_at = T - lag, and the incremental filter
// (changed_at > since) only sees rows with app-time T > since + lag — the
// caller's since is shifted forward to emulate that. This is the #208
// failure mode: a peer's write committed just after the mark, but stamped
// numerically below it by the lagging DB clock, is invisible to every
// LoadBoardCacheSince call unless the mark carries a safety margin.
type laggedClockBoardCacheStore struct {
	*state.MemoryBoardCacheStore
	lag time.Duration
}

func (s *laggedClockBoardCacheStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*state.BoardCacheSnapshot, error) {
	if since.IsZero() {
		return s.MemoryBoardCacheStore.LoadBoardCacheSince(ctx, since)
	}
	return s.MemoryBoardCacheStore.LoadBoardCacheSince(ctx, since.Add(s.lag))
}

// TestBoardCacheRefreshOverlapsLaggedClockPeerWrite is the #208 regression
// test: a peer replica's upsert commits just after the replica's captured
// high-water mark, but its changed_at (DB clock lagging the app clock, here
// by 1s — within the boardCacheClockOverlap margin) lands numerically below
// the mark. Without the overlap margin the row fails changed_at > mark for
// this and every later incremental load, so the non-claiming replica serves
// the card stale until the row changes again. With the margin the row is
// re-read (idempotently) and applied.
func TestBoardCacheRefreshOverlapsLaggedClockPeerWrite(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-lag-peer", Repo: "o/lagpeer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 21,
	})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// DB clock 1s behind the app clock: a peer write committed right after
	// the first sweep's mark looks numerically older than the mark.
	st := &laggedClockBoardCacheStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore(), lag: time.Second}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	// Positive interval so the repos claimed by sweep 1 (both repos are
	// freshly registered and immediately due) are NOT due again in sweep 2:
	// a claimed repo is excluded from the cross-replica refresh's skip set,
	// and this test's target row (o/lagpeer) must go through that refresh.
	w := hub.NewTaskWatcher(srv, f, time.Minute, hub.WithBoardCache(st))

	w.PollOnce(context.Background()) // hydration + first refresh arms the watermark

	// A peer merge lands just after the mark.
	ctx := context.Background()
	data, _ := json.Marshal(hub.IssueInfo{Number: 21, Title: "Peer merge", State: "open"})
	if err := st.UpsertIssue(ctx, state.IssueCacheRecord{
		Repo: "o/lagpeer", Forge: "github", Number: 21, State: "open",
		Title: "Peer merge", Data: data,
	}); err != nil {
		t.Fatal(err)
	}

	w.PollOnce(context.Background())

	views := w.BoardCards([]sessions.Metadata{m, {
		SessionID: "sess-lag-peer", Repo: "o/lagpeer", SessionKind: sessions.KindSuggest,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 21,
	}})
	var card *hub.BoardCard
	for i := range views {
		if views[i].Repo == "o/lagpeer" {
			card = &views[i]
		}
	}
	if card == nil {
		t.Fatalf("o/lagpeer card missing: %+v", views)
	}
	if card.Issue == nil || card.Issue.Title != "Peer merge" {
		t.Fatalf("peer row with changed_at below the captured mark was skipped (missing clock-overlap margin): issue = %+v", card.Issue)
	}
}

// TestBoardCacheLoadFailOpen verifies a LoadBoardCache error degrades to
// today's cold-start behavior: the sweep fetches, resolves, and renders.
func TestBoardCacheLoadFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	st := &failingBoardCacheStore{loadErr: errors.New("boom")}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(st))
	w.PollOnce(context.Background())

	views := w.BoardCards([]sessions.Metadata{m})
	if len(views) != 1 || views[0].PR == nil || views[0].PR.Title != "merged PR" {
		t.Fatalf("cold-start board after load failure = %+v", views)
	}
	if views[0].Release == nil || views[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release chip = %+v, want v1.0.0 (normal cold-start crawl)", views[0].Release)
	}
	// Two load attempts per sweep: the one-shot cold-start hydration plus
	// the per-sweep cross-replica refresh; both must fail open.
	if st.loads != 2 {
		t.Fatalf("LoadBoardCache calls = %d, want 2 (hydration + cross-replica refresh)", st.loads)
	}
}

// TestBoardCacheUpsertFailOpen verifies Upsert* errors never fail or stall
// the sweep: the board still renders and the store was still invoked.
func TestBoardCacheUpsertFailOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	st := &failingBoardCacheStore{upsertErr: errors.New("write rejected")}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(st))
	w.PollOnce(context.Background())

	views := w.BoardCards([]sessions.Metadata{m})
	if len(views) != 1 || views[0].PR == nil {
		t.Fatalf("board after upsert failures = %+v", views)
	}
	if views[0].Release == nil || views[0].Release.Tag != "v1.0.0" {
		t.Fatalf("release chip = %+v, want v1.0.0", views[0].Release)
	}
	st.mu.Lock()
	upserts := st.upserts
	st.mu.Unlock()
	if upserts == 0 {
		t.Fatal("sweep performed no write-through upserts")
	}
}

// TestBoardCacheInvalidateWritesThroughClearedRelease verifies that a tag-set
// change which invalidates release resolutions is persisted to the board
// cache store: the cleared (no ReleaseTag, unresolved) row overwrites the
// stale resolved row, so warm hydration on the next startup cannot resurrect
// a stale chip and permanently skip re-resolution against the new tag set.
func TestBoardCacheInvalidateWritesThroughClearedRelease(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	m := boardCacheMeta()
	seedBoardMeta(t, store, m)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	cache := state.NewMemoryBoardCacheStore()
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, 0, hub.WithBoardCache(cache))
	w.PollOnce(context.Background())

	snap, err := cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 || snap.PRs[0].ReleaseTag != "v1.0.0" || !snap.PRs[0].ReleaseResolved {
		t.Fatalf("initial store rows = %+v, want one PR resolved to v1.0.0", snap.PRs)
	}

	// A tag added out of order (an older tag after known tags): the whole
	// repo's release cache is invalidated. Force the subsequent
	// re-resolution to fail (the new oldest tag's probe errors) so the sweep
	// cannot immediately re-resolve a fresh chip — the store row must end
	// the sweep cleared, not stale-resolved.
	f.mu.Lock()
	f.tags["o/r"] = []hub.BoardRelease{{Tag: "v1.0.0"}, {Tag: "v0.9.0"}, {Tag: "v0.8.0"}}
	f.tegs["tags:o/r"] = "etag-changed" // defeat the 304 so the new tag set is fetched
	f.compareErr["o/r#m1#v0.8.0"] = errors.New("compare boom")
	f.mu.Unlock()

	w.PollOnce(context.Background())

	snap, err = cache.LoadBoardCache(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.PRs) != 1 {
		t.Fatalf("store rows = %+v, want one PR", snap.PRs)
	}
	if snap.PRs[0].ReleaseTag != "" || snap.PRs[0].ReleaseResolved {
		t.Fatalf("store row after invalidation = tag %q resolved %v, want cleared (\"\"/false), not the stale chip",
			snap.PRs[0].ReleaseTag, snap.PRs[0].ReleaseResolved)
	}
}

// ---------- Horizontal peer work claiming ----------

// TestBoardPollTwoWatchersClaimSplit is the concurrency test for the shared
// BoardCacheStore claim path: two TaskWatcher replicas sharing one memory
// store race their PollOnce sweeps over the same due repos. Every repo must
// be polled exactly once across the two replicas (split, not duplicated),
// and an immediately-following tick must poll nothing (no double-poll within
// one interval). Must stay green under -race -shuffle=on.
func TestBoardPollTwoWatchersClaimSplit(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	repos := []string{"o/a", "o/b", "o/c", "o/d", "o/e", "o/f"}
	for i, repo := range repos {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID:   fmt.Sprintf("sess-claim-%d", i),
			Repo:        repo,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			UpdatedAt:   nowISO(),
			IssueNumber: 100 + i,
		})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	// One shared board cache store = the two replicas' shared claim queue.
	shared := state.NewMemoryBoardCacheStore()
	fa, fb := newFakeBoardFetcher(), newFakeBoardFetcher()
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared))
	wb := hub.NewTaskWatcher(srv, fb, time.Minute, hub.WithBoardCache(shared))

	countPerRepo := func(repo string) int {
		return fa.calls["open_issues:"+repo] + fb.calls["open_issues:"+repo]
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); wa.PollOnce(context.Background()) }()
	go func() { defer wg.Done(); wb.PollOnce(context.Background()) }()
	wg.Wait()

	// Every repo was polled exactly once across the two replicas: the
	// per-repo sweep work (open issues / tags / policy) is split, not
	// duplicated.
	for _, repo := range repos {
		if n := countPerRepo(repo); n != 1 {
			t.Errorf("repo %s polled %d times across two watchers, want exactly 1 (open_issues counts: fa=%d fb=%d)",
				repo, n, fa.calls["open_issues:"+repo], fb.calls["open_issues:"+repo])
		}
		for _, kind := range []string{"tags:", "policy:"} {
			if n := fa.calls[kind+repo] + fb.calls[kind+repo]; n != 1 {
				t.Errorf("repo %s %s fetched %d times, want exactly 1", repo, kind, n)
			}
		}
	}

	// An immediately-following tick polls nothing: the claim schedule
	// advanced every repo by the full interval.
	snapshot := func() int {
		n := 0
		for _, repo := range repos {
			for _, kind := range []string{"open_issues:", "tags:", "policy:"} {
				n += fa.calls[kind+repo] + fb.calls[kind+repo]
			}
		}
		return n
	}
	before := snapshot()
	wa.PollOnce(context.Background())
	wb.PollOnce(context.Background())
	if after := snapshot(); after != before {
		t.Fatalf("second tick issued %d more per-repo fetches, want 0 (no double-poll within one interval)", after-before)
	}
}

// TestBoardPollOrphanRepoStopsBeingClaimed is the orphan-repo case for claim
// scoping (the #202 regression): a repo row that exists in the shared store
// but in no replica's repo set (registered here directly, as a row left over
// from a config that no longer exists would be) must stop being claimed and
// GitHub-polled once its registration goes stale (> 2 poll intervals),
// instead of being polled forever. A repo that is still in a repo set keeps
// being re-registered and polled every interval.
func TestBoardPollOrphanRepoStopsBeingClaimed(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, sessions.Metadata{
		SessionID: "sess-keep", Repo: "o/keep", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 8,
	})
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	// An orphan row from a config that no longer exists: no watcher's repo
	// set contains o/orphan, so nothing will ever re-register it.
	if err := shared.RegisterRepos(context.Background(), []string{"o/orphan"}); err != nil {
		t.Fatal(err)
	}
	f := newFakeBoardFetcher()
	interval := 15 * time.Millisecond
	w := hub.NewTaskWatcher(srv, f, interval, hub.WithBoardCache(shared))

	// First sweep: o/keep is claimed from the repo set; o/orphan's fresh
	// registration is also due, so it is claimed and polled exactly once
	// (pre-fix behavior — after this point it must never be polled again).
	w.PollOnce(context.Background())
	if n := f.calls["open_issues:o/orphan"] + f.calls["open_issues:o/keep"]; n != 2 {
		t.Fatalf("first sweep polled %d repos, want 2 (one per due repo)", n)
	}

	// Outwait the registration freshness window (2 intervals) with margin,
	// so the orphan row is due but its registration is stale.
	time.Sleep(150 * time.Millisecond)

	w.PollOnce(context.Background())

	if n := f.calls["open_issues:o/orphan"]; n != 1 {
		t.Fatalf("orphan repo polled %d times total, want 1 (must stop being claimed once its registration goes stale)", n)
	}
	if n := f.calls["open_issues:o/keep"]; n != 2 {
		t.Fatalf("still-registered repo polled %d times total, want 2 (re-registered + claimed every interval)", n)
	}
}

// recordingBoardCacheStore wraps the memory store to record the high-water
// marks passed to LoadBoardCacheSince.
type recordingBoardCacheStore struct {
	*state.MemoryBoardCacheStore
	mu    sync.Mutex
	since []time.Time
}

func (r *recordingBoardCacheStore) LoadBoardCacheSince(ctx context.Context, since time.Time) (*state.BoardCacheSnapshot, error) {
	r.mu.Lock()
	r.since = append(r.since, since)
	r.mu.Unlock()
	return r.MemoryBoardCacheStore.LoadBoardCacheSince(ctx, since)
}

// TestBoardPollRefreshUsesIncrementalHighWater verifies the per-sweep
// cross-replica refresh goes through LoadBoardCacheSince with an advancing
// high-water mark: the first refresh after hydration starts from the mark
// hydration armed (non-zero), and each subsequent refresh starts from the
// mark captured by the previous one — steady-state cost is O(delta), not a
// full-table reload per sweep.
func TestBoardPollRefreshUsesIncrementalHighWater(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	seedBoardMeta(t, store, boardCacheMeta())
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	inner := state.NewMemoryBoardCacheStore()
	cache := &recordingBoardCacheStore{MemoryBoardCacheStore: inner}
	f := newFakeBoardFetcher()
	seedBoardCacheFetcher(f)
	w := hub.NewTaskWatcher(srv, f, time.Minute, hub.WithBoardCache(cache))

	w.PollOnce(context.Background())
	w.PollOnce(context.Background())

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if len(cache.since) != 2 {
		t.Fatalf("LoadBoardCacheSince calls = %d, want 2 (one per sweep refresh)", len(cache.since))
	}
	if cache.since[0].IsZero() {
		t.Fatal("first refresh used a zero watermark; hydration must arm the high-water mark")
	}
	if !cache.since[1].After(cache.since[0]) {
		t.Fatalf("second watermark %v not after first %v; the mark must advance each sweep", cache.since[1], cache.since[0])
	}
}

// TestBoardPollNonClaimedReplicaRefreshesFromStore covers the cross-replica
// serving path: when a replica claims nothing this tick (every repo owned by
// a peer), it must still re-read the shared board cache store so its board
// view does not freeze at the one-shot hydration snapshot. The peer's
// write-through must surface via BoardCards without any GitHub fetch.
func TestBoardPollNonClaimedReplicaRefreshesFromStore(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	meta := sessions.Metadata{
		SessionID: "sess-refresh", Repo: "o/r", SessionKind: sessions.KindPlanner,
		Status: sessions.StatusActive, UpdatedAt: nowISO(), IssueNumber: 42,
	}
	seedBoardMeta(t, store, meta)
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	shared := state.NewMemoryBoardCacheStore()
	fa := newFakeBoardFetcher()
	fa.issues["o/r#42"] = &hub.IssueInfo{Number: 42, Title: "v1", State: "open"}
	wa := hub.NewTaskWatcher(srv, fa, time.Minute, hub.WithBoardCache(shared))
	// First sweep: the single watcher claims o/r and fetches issue 42 (v1),
	// which the watcher writes through to the shared store.
	wa.PollOnce(context.Background())
	if got := wa.BoardCards([]sessions.Metadata{meta}); len(got) != 1 || got[0].Issue == nil || got[0].Issue.Title != "v1" {
		t.Fatalf("first sweep board = %+v, want issue title v1", got)
	}

	// A peer replica fetches an updated issue and writes it through to the
	// shared store (simulated directly here).
	rec := state.IssueCacheRecord{Repo: "o/r", Number: 42, FetchedAt: time.Now()}
	rec.Data, _ = json.Marshal(&hub.IssueInfo{Number: 42, Title: "v2", State: "open"})
	if err := shared.UpsertIssue(context.Background(), rec); err != nil {
		t.Fatalf("UpsertIssue: %v", err)
	}

	// Second sweep: o/r is not due (the interval has not elapsed), so this
	// replica claims nothing and must issue no GitHub fetch — but the
	// cross-replica refresh must apply the peer's write to its board view.
	fa.mu.Lock()
	before := fa.calls["issue:o/r#42"] + fa.calls["open_issues:o/r"] + fa.calls["tags:o/r"] + fa.calls["policy:o/r"]
	fa.mu.Unlock()
	wa.PollOnce(context.Background())
	fa.mu.Lock()
	after := fa.calls["issue:o/r#42"] + fa.calls["open_issues:o/r"] + fa.calls["tags:o/r"] + fa.calls["policy:o/r"]
	fa.mu.Unlock()
	if after != before {
		t.Fatalf("non-claiming sweep issued %d fetches, want 0", after-before)
	}
	got := wa.BoardCards([]sessions.Metadata{meta})
	if len(got) != 1 || got[0].Issue == nil || got[0].Issue.Title != "v2" {
		t.Fatalf("board after cross-replica refresh = %+v, want issue title v2 (refresh must re-read the shared store)", got)
	}
}

// registerFailingBoardStore fails RegisterRepos while delegating the rest of
// the interface to a real memory store: the schedule rows are never
// inserted, so ClaimDueRepo finds nothing due — exactly the silent-stall
// failure mode a RegisterRepos error must fail open against.
type registerFailingBoardStore struct {
	*state.MemoryBoardCacheStore
}

func (s *registerFailingBoardStore) RegisterRepos(context.Context, []string) error {
	return errors.New("register boom")
}

// TestClaimDueReposRegisterErrorFailsOpen verifies that a RegisterRepos
// failure degrades to duplicated sweeps (every discovered repo polled)
// instead of an empty claim set that skips every repo.
func TestClaimDueReposRegisterErrorFailsOpen(t *testing.T) {
	t.Parallel()
	store := newStore(t)
	repos := []string{"o/a", "o/b"}
	for i, repo := range repos {
		seedBoardMeta(t, store, sessions.Metadata{
			SessionID:   fmt.Sprintf("sess-regfail-%d", i),
			Repo:        repo,
			SessionKind: sessions.KindPlanner,
			Status:      sessions.StatusActive,
			UpdatedAt:   nowISO(),
			IssueNumber: 200 + i,
		})
	}
	spawner := &fakeSpawner{running: map[string]bool{}}
	srv := hub.NewServer(hub.Config{Store: store, Spawner: spawner})

	fa := newFakeBoardFetcher()
	w := hub.NewTaskWatcher(srv, fa, time.Minute,
		hub.WithBoardCache(&registerFailingBoardStore{MemoryBoardCacheStore: state.NewMemoryBoardCacheStore()}))
	w.PollOnce(context.Background())

	for _, repo := range repos {
		if n := fa.calls["open_issues:"+repo]; n != 1 {
			t.Errorf("repo %s open_issues fetched %d times after a RegisterRepos error, want 1 (claim must fail open)", repo, n)
		}
	}
}
