package hub

// JobStore read-surface tests (issue #796, Phase 2.2): GET /api/tasks/{id}/jobs
// and GET /api/jobs — pure JobStore reads with the board surface's fail-open
// convention (unconfigured store → empty list) and the repo-scope 404 gate.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func newJobsAPIServer(t *testing.T, jobs state.JobStore) *Server {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return NewServer(Config{Store: store, Jobs: jobs})
}

func seedAPIJob(t *testing.T, jobs state.JobStore, id, taskID string, status state.JobStatus) {
	t.Helper()
	if _, err := jobs.CreateJob(context.Background(), &state.Job{
		ID:      id,
		Repo:    "o/r",
		TaskID:  taskID,
		Kind:    state.JobKindReview,
		Status:  status,
		Summary: "verdict: APPROVE",
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    "run-" + id,
			Attempt:  1,
			Workflow: ".github/workflows/agent-review.yml",
		},
	}); err != nil {
		t.Fatal(err)
	}
}

func decodeJobsPayload(t *testing.T, resp *http.Response) []state.Job {
	t.Helper()
	defer resp.Body.Close()
	var payload struct {
		Jobs []state.Job `json:"jobs"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatalf("decode jobs payload: %v", err)
	}
	return payload.Jobs
}

func TestListTaskJobsReturnsLedgerRows(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	seedAPIJob(t, jobs, "j-1", "task-1", state.JobStatusSucceeded)
	seedAPIJob(t, jobs, "j-2", "task-1", state.JobStatusFailed)
	seedAPIJob(t, jobs, "j-3", "task-other", state.JobStatusRunning)
	srv := newJobsAPIServer(t, jobs)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/api/tasks/task-1/jobs")
	if err != nil {
		t.Fatal(err)
	}
	got := decodeJobsPayload(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if len(got) != 2 || got[0].ID != "j-1" || got[1].ID != "j-2" {
		t.Fatalf("jobs = %+v, want j-1, j-2 (created_at ASC)", got)
	}

	// An unknown task id simply has no rows.
	resp2, err := http.Get(ts.URL + "/api/tasks/task-none/jobs")
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeJobsPayload(t, resp2); resp2.StatusCode != http.StatusOK || len(got) != 0 {
		t.Fatalf("unknown task: status = %d, jobs = %+v", resp2.StatusCode, got)
	}
}

func TestListTaskJobsStorelessFailOpen(t *testing.T) {
	t.Parallel()
	srv := newJobsAPIServer(t, nil) // no JobStore configured
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/api/tasks/task-1/jobs")
	if err != nil {
		t.Fatal(err)
	}
	got := decodeJobsPayload(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got == nil || len(got) != 0 {
		t.Fatalf("storeless: jobs = %+v, want empty non-nil list", got)
	}
}

func TestListJobsRepoScopedListing(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	seedAPIJob(t, jobs, "j-1", "", state.JobStatusSucceeded)
	srv := newJobsAPIServer(t, jobs)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	// repo is required.
	resp, err := http.Get(ts.URL + "/api/jobs")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing repo: status = %d, want 400", resp.StatusCode)
	}

	// The repo listing answers with the ledger rows.
	resp, err = http.Get(ts.URL + "/api/jobs?repo=o/r")
	if err != nil {
		t.Fatal(err)
	}
	got := decodeJobsPayload(t, resp)
	if resp.StatusCode != http.StatusOK || len(got) != 1 || got[0].ID != "j-1" {
		t.Fatalf("repo listing: status = %d, jobs = %+v", resp.StatusCode, got)
	}

	// Another repo simply has no rows.
	resp, err = http.Get(ts.URL + "/api/jobs?repo=elsewhere/repo")
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeJobsPayload(t, resp); resp.StatusCode != http.StatusOK || len(got) != 0 {
		t.Fatalf("other repo: status = %d, jobs = %+v", resp.StatusCode, got)
	}

	// A storeless hub fails open with an empty list.
	srv2 := newJobsAPIServer(t, nil)
	ts2 := httptest.NewServer(srv2.Routes())
	t.Cleanup(ts2.Close)
	resp, err = http.Get(ts2.URL + "/api/jobs?repo=o/r")
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeJobsPayload(t, resp); resp.StatusCode != http.StatusOK || got == nil || len(got) != 0 {
		t.Fatalf("storeless: status = %d, jobs = %+v", resp.StatusCode, got)
	}
}

// TestJobsAPIRepoScopeRefusal: with repo-scope enforcement on, a repo the
// caller may not read answers the existence-hiding 404 on the repo-scoped
// listing (the /api/tasks/resolve convention, issue #583); the per-task
// listing has no repo up front, so unreadable repos' rows are filtered out
// instead (the caller only ever sees rows for repos it may read).
func TestJobsAPIRepoScopeRefusal(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/r", PermRead)
	jobs := state.NewMemoryJobStore()
	seedAPIJob(t, jobs, "j-1", "task-1", state.JobStatusSucceeded)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{
		Store:      store,
		Jobs:       jobs,
		Spawner:    authzTestSpawner{},
		Auth:       AuthConfig{Mode: AuthModeProxyHeaders},
		Authorizer: authz,
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	get := func(url, user string) *http.Response {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Forwarded-User", user)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// Unreadable repo: 404 on the repo-scoped listing.
	resp := get(ts.URL+"/api/jobs?repo=secret/repo", "bob")
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unreadable repo: status = %d, want 404", resp.StatusCode)
	}
	// Per-task listing: the row's repo is unreadable, so bob sees no rows
	// (filtered, not leaked) with a 200.
	resp = get(ts.URL+"/api/tasks/task-1/jobs", "bob")
	got := decodeJobsPayload(t, resp)
	if resp.StatusCode != http.StatusOK || len(got) != 0 {
		t.Errorf("unreadable repo (per-task): status = %d, jobs = %+v", resp.StatusCode, got)
	}

	// Readable repo: the listing answers normally.
	resp = get(ts.URL+"/api/jobs?repo=o/r", "alice")
	got = decodeJobsPayload(t, resp)
	if resp.StatusCode != http.StatusOK || len(got) != 1 {
		t.Errorf("readable repo: status = %d, jobs = %+v", resp.StatusCode, got)
	}
}
