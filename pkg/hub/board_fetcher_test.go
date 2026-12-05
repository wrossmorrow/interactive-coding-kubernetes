package hub_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"encoding/json"
	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
	"net/http"
	"net/http/httptest"
)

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

// TestFetchIssueCapturesDependsOn verifies the already-fetched issue bodies
// feed parseIssueDependencies on both the single-issue and open-issue-list
// endpoints: same-repo "Depends on"/"Blocked by" refs land in DependsOn and
// cross-repo refs are ignored.
func TestFetchIssueCapturesDependsOn(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "/issues/10") {
			_, _ = w.Write([]byte(`{"number":10,"title":"Blocked","state":"open","html_url":"https://example/issue/10","body":"Depends on #12, #13 and blocked by other/repo#14\n\n` + "```" + `\nDepends on #99\n` + "```" + `"}`))
			return
		}
		_, _ = w.Write([]byte(`[{"number":12,"title":"Dep","state":"open","html_url":"https://example/issue/12","body":"Blocked by: #10"}]`))
	}))
	defer server.Close()

	fetcher := &hub.GitHubBoardFetcher{BaseURL: server.URL}
	info, _, _, err := fetcher.FetchIssue(context.Background(), "o/r", 10, "")
	if err != nil {
		t.Fatalf("FetchIssue err = %v", err)
	}
	if got, want := info.DependsOn, []int{12, 13}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("FetchIssue DependsOn = %v, want %v (fenced and cross-repo refs excluded)", got, want)
	}

	issues, _, _, err := fetcher.FetchOpenIssues(context.Background(), "o/r", "")
	if err != nil {
		t.Fatalf("FetchOpenIssues err = %v", err)
	}
	if len(issues) != 1 {
		t.Fatalf("issues = %d, want 1", len(issues))
	}
	if got := issues[0].DependsOn; len(got) != 1 || got[0] != 10 {
		t.Fatalf("FetchOpenIssues DependsOn = %v, want [10]", got)
	}
}
