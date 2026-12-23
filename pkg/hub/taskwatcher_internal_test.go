package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// aggregatePushRuns must consult only each workflow's newest run: GitHub
// retains the original failed record after a re-run, so an older failure
// must not pin the aggregate red once a superseding success exists.
func TestAggregatePushRunsSupersededFailureYieldsSuccess(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/ci.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success for superseded failure", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest run URL", mb.HTMLURL)
	}
}

// Different workflows: one workflow whose latest run fails ⇒ aggregate
// failure, regardless of other green workflows.
func TestAggregatePushRunsDifferentWorkflowsOneFailedLatestFails(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want completed/failure", mb)
	}
	if mb.HTMLURL != "https://example/run/1" {
		t.Fatalf("html_url = %q, want the failed workflow's run URL", mb.HTMLURL)
	}
}

// cancelled / action_required latest runs are non-failing; only
// failure/timed_out/stale count.
func TestAggregatePushRunsWaitingAndCancelledNotFailure(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "action_required", CreatedAt: "2026-08-01T10:05:00Z", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "cancelled", CreatedAt: "2026-08-01T10:06:00Z", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success for waiting/cancelled runs", mb)
	}
}

// An in-progress latest verdict yields in_progress regardless of other
// workflows.
func TestAggregatePushRunsInProgressLatestVerdict(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "in_progress", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "in_progress" {
		t.Fatalf("main_build = %+v, want in_progress", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest run URL", mb.HTMLURL)
	}
}

// Workflow identity falls back to name when path is absent.
func TestAggregatePushRunsKeysOnNameFallback(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", Name: "CI"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", Name: "CI"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success via name fallback", mb)
	}
}

// An empty push-run set yields nil (vacuously complete for cardTerminal).
func TestAggregatePushRunsEmptyReturnsNil(t *testing.T) {
	t.Parallel()
	if got := aggregatePushRuns(nil); got != nil {
		t.Fatalf("aggregatePushRuns = %+v, want nil", got)
	}
	if got := aggregatePushRuns([]ActionsRunInfo{}); got != nil {
		t.Fatalf("aggregatePushRuns = %+v, want nil for empty set", got)
	}
}

// Extra pagination pages must not double-count 304/404 outcomes: the HTTP
// layer's observeStatus only fires for extra 2xx pages, while 304/404 on any
// page are counted solely by the statsBoardFetcher wrapper via recordCall.
func TestSweepStatsPaginatedFetchCountsEachResponseOnce(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name            string
		extraPageStatus int // status returned for the rel="next" page
		fetch           func(t *testing.T, f *statsBoardFetcher, ctx context.Context) error
		wantFresh       int
		wantNotModified int
		wantNotFound    int
		wantErr         error
	}{
		{
			name:            "open issues: extra 404 counted once",
			extraPageStatus: http.StatusNotFound,
			fetch: func(t *testing.T, f *statsBoardFetcher, ctx context.Context) error {
				_, _, _, err := f.FetchOpenIssues(ctx, "o/r", "")
				return err
			},
			// The whole call fails with 404, so the wrapper records a single
			// notFound (not a fresh fetch); observeStatus must not add one.
			wantNotFound: 1,
			wantErr:      errHTTPNotFound,
		},
		{
			name:            "open issues: extra 2xx page counted as its own request",
			extraPageStatus: http.StatusOK,
			fetch: func(t *testing.T, f *statsBoardFetcher, ctx context.Context) error {
				_, _, _, err := f.FetchOpenIssues(ctx, "o/r", "")
				return err
			},
			wantFresh: 2, // wrapper counts the call, observeStatus counts the extra page
		},
		{
			name:            "tags: extra 404 counted once",
			extraPageStatus: http.StatusNotFound,
			fetch: func(t *testing.T, f *statsBoardFetcher, ctx context.Context) error {
				_, _, _, err := f.FetchTags(ctx, "o/r", "")
				return err
			},
			wantNotFound: 1,
			wantErr:      errHTTPNotFound,
		},
		{
			name:            "tags: extra 2xx page counted as its own request",
			extraPageStatus: http.StatusOK,
			fetch: func(t *testing.T, f *statsBoardFetcher, ctx context.Context) error {
				_, _, _, err := f.FetchTags(ctx, "o/r", "")
				return err
			},
			wantFresh: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var server *httptest.Server
			server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/next-page" && tc.extraPageStatus != http.StatusOK {
					w.WriteHeader(tc.extraPageStatus)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("ETag", "etag-A")
				if r.URL.Path != "/next-page" {
					w.Header().Set("Link", `<`+server.URL+`/next-page>; rel="next"`)
				}
				if strings.HasPrefix(r.URL.Path, "/repos/o/r/tags") {
					_, _ = w.Write([]byte(`[{"name":"v1.0.0"}]`))
					return
				}
				_, _ = w.Write([]byte(`[{"number":10,"title":"issue","state":"open"}]`))
			}))
			defer server.Close()

			stats := &sweepStats{minRemaining: -1, limit: -1}
			ctx := withBoardSweepStats(context.Background(), stats)
			f := &statsBoardFetcher{inner: &GitHubBoardFetcher{BaseURL: server.URL}}
			err := tc.fetch(t, f, ctx)
			switch {
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("err = %v, want errors.Is %v", err, tc.wantErr)
			case tc.wantErr == nil && err != nil:
				t.Fatalf("err = %v, want nil", err)
			}
			fresh, notModified, notFound, notFoundCached, _, _, _ := stats.snapshot()
			if fresh != tc.wantFresh || notModified != tc.wantNotModified || notFound != tc.wantNotFound {
				t.Fatalf("snapshot = fresh %d (want %d), notModified %d (want %d), notFound %d (want %d)",
					fresh, tc.wantFresh, notModified, tc.wantNotModified, notFound, tc.wantNotFound)
			}
			if notFoundCached != 0 {
				t.Fatalf("notFoundCached = %d, want 0", notFoundCached)
			}
		})
	}
}

// ---------- pruneUnreferencedLocked (stale SHA/PR cache eviction) ----------

// pruneFakeFetcher is a minimal always-fresh BoardFetcher for prune tests:
// every call with stored data returns it plus a fixed etag, so each sweep
// repopulates caches deterministically without etag bookkeeping.
type pruneFakeFetcher struct {
	pulls   map[string]*PullInfo
	files   map[string][]PullFileDetail
	reviews map[string][]PullReview
	issues  map[string]*IssueInfo
	checks  map[string][]CheckRunInfo
	runs    map[string][]ActionsRunInfo
	tags    map[string][]BoardRelease
}

func newPruneFakeFetcher() *pruneFakeFetcher {
	return &pruneFakeFetcher{
		pulls:   map[string]*PullInfo{},
		files:   map[string][]PullFileDetail{},
		reviews: map[string][]PullReview{},
		issues:  map[string]*IssueInfo{},
		checks:  map[string][]CheckRunInfo{},
		runs:    map[string][]ActionsRunInfo{},
		tags:    map[string][]BoardRelease{},
	}
}

func (f *pruneFakeFetcher) FetchPull(_ context.Context, repo string, pr int, _ string) (*PullInfo, string, bool, error) {
	return f.pulls[fmt.Sprintf("%s#%d", repo, pr)], "pull-etag", false, nil
}
func (f *pruneFakeFetcher) FetchPullFiles(_ context.Context, repo string, pr int, _ string) ([]PullFileDetail, string, bool, error) {
	return f.files[fmt.Sprintf("%s#%d", repo, pr)], "files-etag", false, nil
}
func (f *pruneFakeFetcher) FetchReviews(_ context.Context, repo string, pr int, _ string) ([]PullReview, string, bool, error) {
	return f.reviews[fmt.Sprintf("%s#%d", repo, pr)], "reviews-etag", false, nil
}
func (f *pruneFakeFetcher) FetchIssue(_ context.Context, repo string, issue int, _ string) (*IssueInfo, string, bool, error) {
	return f.issues[fmt.Sprintf("%s#%d", repo, issue)], "issue-etag", false, nil
}
func (f *pruneFakeFetcher) FetchCheckRuns(_ context.Context, repo string, sha string, _ string) ([]CheckRunInfo, string, bool, error) {
	return f.checks[fmt.Sprintf("%s#%s", repo, sha)], "checks-etag", false, nil
}
func (f *pruneFakeFetcher) FetchActionsRuns(_ context.Context, repo string, sha string, _ string) ([]ActionsRunInfo, string, bool, error) {
	return f.runs[fmt.Sprintf("%s#%s", repo, sha)], "runs-etag", false, nil
}
func (f *pruneFakeFetcher) FetchAutomergePolicy(_ context.Context, _ string, _ string) (*AutomergePolicy, string, bool, error) {
	// A policy is present so pollCard also fetches PR files.
	return &AutomergePolicy{}, "policy-etag", false, nil
}
func (f *pruneFakeFetcher) FetchTags(_ context.Context, repo string, _ string) ([]BoardRelease, string, bool, error) {
	return f.tags[repo], "tags-etag", false, nil
}
func (f *pruneFakeFetcher) FetchOpenIssues(_ context.Context, _ string, _ string) ([]IssueInfo, string, bool, error) {
	return nil, "open-issues-etag", false, nil
}
func (f *pruneFakeFetcher) FetchCompare(_ context.Context, _ string, _, _ string) (int, error) {
	return 0, nil
}
func (f *pruneFakeFetcher) FetchCompareCommits(context.Context, string, string, string) ([]string, bool, error) {
	return nil, false, nil
}

func newPruneTestServer(t *testing.T) (*Server, sessions.Store) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(Config{Store: store}), store
}

// dropIndexEntry simulates an out-of-band store deletion for the hub's
// metadata index: the entry disappears from the index exactly as a session
// deleted outside the hub process would (the test deletes the store object
// itself).
func dropIndexEntry(t *testing.T, srv *Server, id string) {
	t.Helper()
	dropper, ok := srv.state.(state.IndexDropper)
	if !ok {
		t.Fatalf("state store %T does not support index drops", srv.state)
	}
	dropper.DropFromIndex(id)
}

func seedPruneMeta(t *testing.T, store sessions.Store, m sessions.Metadata) {
	t.Helper()
	b, err := json.MarshalIndent(&m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(m.SessionID), append(b, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// Head-SHA rotation: when a card's PR head SHA changes between sweeps, the
// previous head's checksData entry and checks etag are orphaned and must be
// evicted, while the new head's entries stay.
func TestPollOncePrunesOrphanedHeadSHAChecks(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: time.Now().UTC().Format(time.RFC3339), PRNumber: 52})
	fetcher := newPruneFakeFetcher()
	fetcher.pulls["o/r#52"] = &PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "h1"}
	fetcher.checks["o/r#h1"] = []CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	w := NewTaskWatcher(srv, fetcher, 0)

	w.PollOnce(context.Background())
	if _, ok := w.checksData["o/r#h1"]; !ok {
		t.Fatalf("checksData missing o/r#h1 after first sweep: %+v", w.checksData)
	}
	if _, ok := w.etags["checks:o/r#h1"]; !ok {
		t.Fatalf("etags missing checks:o/r#h1 after first sweep: %+v", w.etags)
	}

	// Force-push: head rotates h1 -> h2.
	fetcher.pulls["o/r#52"] = &PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "h2"}
	fetcher.checks["o/r#h2"] = []CheckRunInfo{{Name: "build", Status: "in_progress"}}
	w.PollOnce(context.Background())

	if _, ok := w.checksData["o/r#h1"]; ok {
		t.Fatalf("orphaned checksData o/r#h1 survived prune: %+v", w.checksData)
	}
	if _, ok := w.etags["checks:o/r#h1"]; ok {
		t.Fatalf("orphaned etag checks:o/r#h1 survived prune: %+v", w.etags)
	}
	if _, ok := w.checksData["o/r#h2"]; !ok {
		t.Fatalf("checksData missing live o/r#h2 after prune: %+v", w.checksData)
	}
	if _, ok := w.etags["checks:o/r#h2"]; !ok {
		t.Fatalf("etags missing live checks:o/r#h2 after prune: %+v", w.etags)
	}
}

// Vanished card: when a session's metadata is deleted, the per-PR/per-SHA
// entries of its card are orphaned and must be evicted, while a surviving
// card's entries remain.
func TestPollOncePrunesVanishedCardEntries(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	now := time.Now().UTC().Format(time.RFC3339)
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 52, IssueNumber: 200})
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 53, IssueNumber: 201})
	fetcher := newPruneFakeFetcher()
	fetcher.pulls["o/r#52"] = &PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "h1"}
	fetcher.pulls["o/r#53"] = &PullInfo{Number: 53, State: "open", Base: "main", HeadSHA: "h2"}
	fetcher.issues["o/r#200"] = &IssueInfo{Number: 200, State: "open"}
	fetcher.issues["o/r#201"] = &IssueInfo{Number: 201, State: "open"}
	fetcher.files["o/r#52"] = []PullFileDetail{{Filename: "a.go"}}
	fetcher.files["o/r#53"] = []PullFileDetail{{Filename: "b.go"}}
	fetcher.reviews["o/r#52"] = []PullReview{{State: "APPROVED"}}
	fetcher.reviews["o/r#53"] = []PullReview{{State: "CHANGES_REQUESTED"}}
	fetcher.checks["o/r#h1"] = []CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.checks["o/r#h2"] = []CheckRunInfo{{Name: "build", Status: "in_progress"}}
	w := NewTaskWatcher(srv, fetcher, 0)

	w.PollOnce(context.Background())
	for _, key := range []string{"o/r#52", "o/r#53"} {
		if _, ok := w.filesData[key]; !ok {
			t.Fatalf("filesData missing %s after first sweep: %+v", key, w.filesData)
		}
		if _, ok := w.reviewsData[key]; !ok {
			t.Fatalf("reviewsData missing %s after first sweep: %+v", key, w.reviewsData)
		}
	}
	if _, ok := w.etags["pr:o/r#52"]; !ok {
		t.Fatalf("etags missing pr:o/r#52 after first sweep: %+v", w.etags)
	}
	if _, ok := w.prData["o/r#52"]; !ok {
		t.Fatalf("prData missing o/r#52 after first sweep: %+v", w.prData)
	}
	if _, ok := w.issueData["o/r#200"]; !ok {
		t.Fatalf("issueData missing o/r#200 after first sweep: %+v", w.issueData)
	}

	// Vanish sess-a the way an out-of-band store deletion would present to
	// the board: gone from the store and from the metadata index.
	if err := store.Delete(context.Background(), sessions.MetadataKey("sess-a")); err != nil {
		t.Fatal(err)
	}
	dropIndexEntry(t, srv, "sess-a")
	w.PollOnce(context.Background())

	for _, key := range []string{"pr:o/r#52", "files:o/r#52", "pr-reviews:o/r#52", "checks:o/r#h1", "issue:o/r#200"} {
		if _, ok := w.etags[key]; ok {
			t.Fatalf("orphaned etag %s survived prune: %+v", key, w.etags)
		}
	}
	if _, ok := w.prData["o/r#52"]; ok {
		t.Fatalf("orphaned prData o/r#52 survived prune: %+v", w.prData)
	}
	if _, ok := w.issueData["o/r#200"]; ok {
		t.Fatalf("orphaned issueData o/r#200 survived prune: %+v", w.issueData)
	}
	if _, ok := w.filesData["o/r#52"]; ok {
		t.Fatalf("orphaned filesData o/r#52 survived prune: %+v", w.filesData)
	}
	if _, ok := w.reviewsData["o/r#52"]; ok {
		t.Fatalf("orphaned reviewsData o/r#52 survived prune: %+v", w.reviewsData)
	}
	if _, ok := w.checksData["o/r#h1"]; ok {
		t.Fatalf("orphaned checksData o/r#h1 survived prune: %+v", w.checksData)
	}
	// Survivor keeps everything.
	for _, key := range []string{"o/r#53"} {
		if _, ok := w.filesData[key]; !ok {
			t.Fatalf("survivor filesData %s evicted: %+v", key, w.filesData)
		}
		if _, ok := w.reviewsData[key]; !ok {
			t.Fatalf("survivor reviewsData %s evicted: %+v", key, w.reviewsData)
		}
	}
	if _, ok := w.etags["pr:o/r#53"]; !ok {
		t.Fatalf("survivor etag pr:o/r#53 evicted: %+v", w.etags)
	}
	if _, ok := w.etags["files:o/r#53"]; !ok {
		t.Fatalf("survivor etag files:o/r#53 evicted: %+v", w.etags)
	}
	if _, ok := w.etags["pr-reviews:o/r#53"]; !ok {
		t.Fatalf("survivor etag pr-reviews:o/r#53 evicted: %+v", w.etags)
	}
	if _, ok := w.checksData["o/r#h2"]; !ok {
		t.Fatalf("survivor checksData o/r#h2 evicted: %+v", w.checksData)
	}
	if _, ok := w.etags["checks:o/r#h2"]; !ok {
		t.Fatalf("survivor etag checks:o/r#h2 evicted: %+v", w.etags)
	}
	if _, ok := w.prData["o/r#53"]; !ok {
		t.Fatalf("survivor prData o/r#53 evicted: %+v", w.prData)
	}
	if _, ok := w.issueData["o/r#201"]; !ok {
		t.Fatalf("survivor issueData o/r#201 evicted: %+v", w.issueData)
	}
}

// Terminal-card retention: a merged card stops being polled once terminal,
// but it still renders from cache, so its runsData / runsFetched / runs
// etag must survive the prune.
func TestPollOncePruneRetainsTerminalCardRunData(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-1", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: time.Now().UTC().Format(time.RFC3339), PRNumber: 52})
	fetcher := newPruneFakeFetcher()
	fetcher.pulls["o/r#52"] = &PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha", Base: "main", HeadSHA: "hsha"}
	fetcher.checks["o/r#hsha"] = []CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.runs["o/r#msha"] = []ActionsRunInfo{{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z"}}
	w := NewTaskWatcher(srv, fetcher, 0)

	w.PollOnce(context.Background())
	if len(w.terminal) == 0 {
		t.Fatal("card not terminal after first sweep")
	}
	w.PollOnce(context.Background())

	if _, ok := w.runsData["o/r#msha"]; !ok {
		t.Fatalf("terminal card runsData o/r#msha evicted: %+v", w.runsData)
	}
	if !w.runsFetched["o/r#msha"] {
		t.Fatalf("terminal card runsFetched o/r#msha evicted: %+v", w.runsFetched)
	}
	if _, ok := w.etags["runs:o/r#msha"]; !ok {
		t.Fatalf("terminal card etag runs:o/r#msha evicted: %+v", w.etags)
	}
	if _, ok := w.checksData["o/r#hsha"]; !ok {
		t.Fatalf("terminal card checksData o/r#hsha evicted: %+v", w.checksData)
	}
	if _, ok := w.prData["o/r#52"]; !ok {
		t.Fatalf("terminal card prData o/r#52 evicted: %+v", w.prData)
	}
}

// Release-cache prune: releaseData/releaseDone entries keyed by a vanished
// PR are evicted, while a surviving card's resolution stays (release chips
// for live cards must keep rendering).
func TestPollOncePruneEvictsVanishedCardReleaseCache(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	now := time.Now().UTC().Format(time.RFC3339)
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 52})
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 53})
	fetcher := newPruneFakeFetcher()
	fetcher.tags["o/r"] = []BoardRelease{{Tag: "v1.0.0", PublishedAt: "2026-08-01T09:00:00Z"}}
	fetcher.pulls["o/r#52"] = &PullInfo{Number: 52, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha1", Base: "main", HeadSHA: "h1"}
	fetcher.pulls["o/r#53"] = &PullInfo{Number: 53, State: "merged", Merged: true, MergedAt: "2026-08-01T10:00:00Z", MergeCommitSHA: "msha2", Base: "main", HeadSHA: "h2"}
	// FetchCompare returns behind_by=0: the single tag contains both merge
	// commits, so both cards resolve to a release chip on the first sweep.
	w := NewTaskWatcher(srv, fetcher, 0)

	ctx := context.Background()
	w.PollOnce(ctx)
	for _, key := range []string{"o/r#52", "o/r#53"} {
		if w.releaseData[key] == nil {
			t.Fatalf("releaseData missing %s after first sweep: %+v", key, w.releaseData)
		}
		if !w.releaseDone[key] {
			t.Fatalf("releaseDone missing %s after first sweep: %+v", key, w.releaseDone)
		}
	}

	// Vanish sess-a the way an out-of-band store deletion would present to
	// the board: gone from the store and from the metadata index.
	if err := store.Delete(ctx, sessions.MetadataKey("sess-a")); err != nil {
		t.Fatal(err)
	}
	dropIndexEntry(t, srv, "sess-a")
	w.PollOnce(ctx)

	if _, ok := w.releaseData["o/r#52"]; ok {
		t.Fatalf("orphaned releaseData o/r#52 survived prune: %+v", w.releaseData)
	}
	if _, ok := w.releaseDone["o/r#52"]; ok {
		t.Fatalf("orphaned releaseDone o/r#52 survived prune: %+v", w.releaseDone)
	}
	if w.releaseData["o/r#53"] == nil {
		t.Fatalf("survivor releaseData o/r#53 evicted: %+v", w.releaseData)
	}
	if !w.releaseDone["o/r#53"] {
		t.Fatalf("survivor releaseDone o/r#53 evicted: %+v", w.releaseDone)
	}
}

// Board idempotence: the rendered output for a surviving card must be
// byte-identical before and after a sweep whose effect on that card is only
// cache eviction (the vanished card's entries are pruned at the end of the
// sweep, after all fetches joined).
func TestPollOncePruneKeepsSurvivingCardOutputIdentical(t *testing.T) {
	t.Parallel()
	srv, store := newPruneTestServer(t)
	now := time.Now().UTC().Format(time.RFC3339)
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-a", Repo: "o/r", SessionKind: sessions.KindPlanner, Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 52})
	seedPruneMeta(t, store, sessions.Metadata{SessionID: "sess-b", Repo: "o/r", SessionKind: sessions.KindReview, Status: sessions.StatusPaused, UpdatedAt: now, PRNumber: 53})
	fetcher := newPruneFakeFetcher()
	fetcher.pulls["o/r#52"] = &PullInfo{Number: 52, State: "open", Base: "main", HeadSHA: "h1", Title: "A"}
	fetcher.pulls["o/r#53"] = &PullInfo{Number: 53, State: "open", Base: "main", HeadSHA: "h2", Title: "B"}
	fetcher.checks["o/r#h1"] = []CheckRunInfo{{Name: "build", Status: "completed", Conclusion: "success"}}
	fetcher.checks["o/r#h2"] = []CheckRunInfo{{Name: "build", Status: "in_progress"}}
	w := NewTaskWatcher(srv, fetcher, 0)

	ctx := context.Background()
	w.PollOnce(ctx)

	boardCardJSON := func(t *testing.T, prNum int) string {
		t.Helper()
		metas := srv.listSessionMetas(ctx)
		if metas == nil {
			t.Fatal("listSessionMetas returned nil")
		}
		cards, err := json.Marshal(w.BoardCards(srv.normalizeSessions(ctx, metas)))
		if err != nil {
			t.Fatal(err)
		}
		var raws []json.RawMessage
		if err := json.Unmarshal(cards, &raws); err != nil {
			t.Fatal(err)
		}
		for _, raw := range raws {
			var c BoardCard
			if err := json.Unmarshal(raw, &c); err != nil {
				t.Fatal(err)
			}
			if c.PRNumber == prNum {
				return string(raw)
			}
		}
		t.Fatalf("no card with PR %d on the board", prNum)
		return ""
	}

	before := boardCardJSON(t, 53)
	// Vanish sess-a the way an out-of-band store deletion would present to
	// the board: gone from the store and from the metadata index.
	if err := store.Delete(ctx, sessions.MetadataKey("sess-a")); err != nil {
		t.Fatal(err)
	}
	dropIndexEntry(t, srv, "sess-a")

	// Second sweep: the vanished card's entries are orphaned and pruned;
	// the surviving card must render identically.
	w.PollOnce(ctx)
	if after := boardCardJSON(t, 53); after != before {
		t.Fatalf("surviving card output changed after prune sweep:\nbefore: %s\nafter:  %s", before, after)
	}
}
