package hub

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
