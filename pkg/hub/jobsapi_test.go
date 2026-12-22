// jobsapi_test.go covers the JobStore read surface (issue #795, Phase 2.1
// of docs/notes/job-store.md): GET /api/tasks/{id}/jobs (task execution
// history) and GET /api/jobs (repo-scoped listing with kind/status/limit
// params), including the route-policy gating (repo-scope read refusals and
// fail-open nil-store paths). The MCP get_session_progress enrichment is
// covered in mcp_test.go (TestMCPGetSessionProgressJobs).
package hub_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// jobsListMaxLimitTest mirrors the unexported hub.jobsListMaxLimit: the
// repo-scan window bound GET /api/jobs clamps to.
const jobsListMaxLimitTest = 200

// jobsAPIAuthorizer is a stub hub.RepoAuthorizer for the route-policy
// gating tests: fixed (user, owner/name) → permission verdicts, fail-closed
// for anything not seeded.
type jobsAPIAuthorizer struct {
	mu   sync.Mutex
	perm map[string]hub.RepoPermission
}

func (a *jobsAPIAuthorizer) set(user, repo string, p hub.RepoPermission) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.perm[user+"|"+repo] = p
}

func (a *jobsAPIAuthorizer) AuthorizeRepo(_ context.Context, username, owner, repo string) (hub.RepoPermission, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, ok := a.perm[username+"|"+owner+"/"+repo]
	if !ok {
		return hub.PermNone, false
	}
	return p, true
}

// newJobsAPIEnv builds a hub server with the given Job/Task stores.
func newJobsAPIEnv(t *testing.T, jobs state.JobStore, tasks state.TaskStore, authorizer hub.RepoAuthorizer) *hub.Server {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	cfg := hub.Config{
		Store:   store,
		Spawner: &fakeSpawner{running: map[string]bool{}},
		Jobs:    jobs,
		Tasks:   tasks,
	}
	if authorizer != nil {
		// Repo-scope enforcement tests ride proxy-header identity + a stub
		// authorizer (enforceAuthz on); the ungated tests stay in the
		// default "none" auth mode.
		cfg.Auth = hub.AuthConfig{Mode: hub.AuthModeProxyHeaders}
		cfg.Authorizer = authorizer
	}
	return hub.NewServer(cfg)
}

// seedAPIJob creates one job row (with an external ref when runID is set)
// and requires success.
func seedAPIJob(t *testing.T, jobs state.JobStore, in *state.Job) *state.Job {
	t.Helper()
	job, err := jobs.CreateJob(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// getJobsResponse decodes a jobs listing response.
type getJobsResponse struct {
	TaskID string      `json:"task_id"`
	Repo   string      `json:"repo"`
	Jobs   []state.Job `json:"jobs"`
	// Truncated is only set by GET /api/jobs.
	Truncated bool `json:"truncated"`
}

func getJobsJSON(t *testing.T, url string) (int, getJobsResponse) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload getJobsResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, payload
}

// TestListTaskJobsRoute drives GET /api/tasks/{id}/jobs: created_at-ASC
// execution history for the task, an empty list for a jobless task, 404s
// for an unknown task or a taskless hub, and an empty list when the JobStore
// is unconfigured (fail-open).
func TestListTaskJobsRoute(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	if err := tasks.CreateTask(context.Background(), &state.Task{
		ID: "t-jobs-1", Repo: "o/r", Title: "Jobs task", Status: state.TaskStatusSolving,
	}); err != nil {
		t.Fatal(err)
	}
	if err := tasks.CreateTask(context.Background(), &state.Task{
		ID: "t-jobs-empty", Repo: "o/r", Title: "No jobs", Status: state.TaskStatusQueued,
	}); err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", TaskID: "t-jobs-1", Kind: state.JobKindCI, Status: state.JobStatusFailed,
		Conclusion: "failure", Summary: "first attempt",
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "100", Attempt: 1},
		CreatedAt:   base, UpdatedAt: base,
	})
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", TaskID: "t-jobs-1", SessionID: "sess-a", Kind: state.JobKindSolve,
		Status: state.JobStatusSucceeded, Conclusion: "success",
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "101", Attempt: 1},
		CreatedAt:   base.Add(time.Minute), UpdatedAt: base.Add(time.Minute),
	})
	// A job for a different task must not leak into this task's history.
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", TaskID: "t-other", Kind: state.JobKindFix, Status: state.JobStatusRunning,
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "102", Attempt: 1},
		CreatedAt:   base.Add(2 * time.Minute), UpdatedAt: base.Add(2 * time.Minute),
	})

	srv := newJobsAPIEnv(t, jobs, tasks, nil)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	status, payload := getJobsJSON(t, ts.URL+"/api/tasks/t-jobs-1/jobs")
	if status != http.StatusOK || len(payload.Jobs) != 2 {
		t.Fatalf("task jobs: status = %d, payload = %+v", status, payload)
	}
	if payload.TaskID != "t-jobs-1" || payload.Repo != "o/r" {
		t.Errorf("task jobs header = %+v", payload)
	}
	// created_at ASC ordering; only this task's rows appear.
	if payload.Jobs[0].Summary != "first attempt" || payload.Jobs[1].SessionID != "sess-a" {
		t.Errorf("jobs not in created_at ASC order or leaked rows: %+v", payload.Jobs)
	}

	// Jobless task: an empty list, not 404.
	status, payload = getJobsJSON(t, ts.URL+"/api/tasks/t-jobs-empty/jobs")
	if status != http.StatusOK || payload.Jobs == nil || len(payload.Jobs) != 0 {
		t.Fatalf("jobless task: status = %d, payload = %+v", status, payload)
	}

	// Unknown task: 404.
	resp, err := http.Get(ts.URL + "/api/tasks/t-nope/jobs")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown task status = %d, want 404", resp.StatusCode)
	}

	// Taskless hub (no task store): 404 — the task cannot exist.
	srvNoTasks := newJobsAPIEnv(t, jobs, nil, nil)
	tsNoTasks := httptest.NewServer(srvNoTasks.Routes())
	t.Cleanup(tsNoTasks.Close)
	resp, err = http.Get(tsNoTasks.URL + "/api/tasks/t-jobs-1/jobs")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("taskless hub status = %d, want 404", resp.StatusCode)
	}

	// Jobless hub (no JobStore): fail-open empty list.
	srvNoJobs := newJobsAPIEnv(t, nil, tasks, nil)
	tsNoJobs := httptest.NewServer(srvNoJobs.Routes())
	t.Cleanup(tsNoJobs.Close)
	status, payload = getJobsJSON(t, tsNoJobs.URL+"/api/tasks/t-jobs-1/jobs")
	if status != http.StatusOK || payload.Jobs == nil || len(payload.Jobs) != 0 {
		t.Fatalf("no-jobstore: status = %d, payload = %+v", status, payload)
	}
}

// TestListTaskJobsRepoScopeRefusal pins the policyRepoRead gate: a caller
// without PermRead on the task's repo gets the existence-hiding 404; a
// readable repo lists normally.
func TestListTaskJobsRepoScopeRefusal(t *testing.T) {
	t.Parallel()
	authz := &jobsAPIAuthorizer{perm: map[string]hub.RepoPermission{}}
	authz.set("alice", "o/r", hub.PermRead)
	jobs := state.NewMemoryJobStore()
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	if err := tasks.CreateTask(context.Background(), &state.Task{
		ID: "t-scope", Repo: "o/r", Title: "Scoped", Status: state.TaskStatusSolving,
	}); err != nil {
		t.Fatal(err)
	}
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", TaskID: "t-scope", Kind: state.JobKindCI, Status: state.JobStatusRunning,
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "200", Attempt: 1},
	})

	srv := newJobsAPIEnv(t, jobs, tasks, authz)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/tasks/t-scope/jobs", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Forwarded-User", "bob") // no grant on o/r
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unreadable repo status = %d, want 404", resp.StatusCode)
	}

	req, err = http.NewRequest(http.MethodGet, ts.URL+"/api/tasks/t-scope/jobs", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Forwarded-User", "alice") // PermRead on o/r
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload getJobsResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || len(payload.Jobs) != 1 {
		t.Errorf("readable repo: status = %d, payload = %+v", resp.StatusCode, payload)
	}
}

// TestListJobsRepoRoute drives GET /api/jobs: newest-first listing, the
// kind/status filters, the limit + truncated flag, the missing-repo 400, and
// the fail-open nil-store path.
func TestListJobsRepoRoute(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", Kind: state.JobKindCI, Status: state.JobStatusFailed, Conclusion: "failure",
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "301", Attempt: 1},
		CreatedAt:   base, UpdatedAt: base,
	})
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", Kind: state.JobKindSolve, Status: state.JobStatusSucceeded, Conclusion: "success",
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "302", Attempt: 1},
		CreatedAt:   base.Add(time.Minute), UpdatedAt: base.Add(time.Minute),
	})
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", Kind: state.JobKindCI, Status: state.JobStatusRunning,
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "303", Attempt: 1},
		CreatedAt:   base.Add(2 * time.Minute), UpdatedAt: base.Add(2 * time.Minute),
	})
	seedAPIJob(t, jobs, &state.Job{
		Repo: "elsewhere/r", Kind: state.JobKindCI, Status: state.JobStatusRunning,
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "304", Attempt: 1},
		CreatedAt:   base.Add(3 * time.Minute), UpdatedAt: base.Add(3 * time.Minute),
	})

	srv := newJobsAPIEnv(t, jobs, nil, nil)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	baseURL := ts.URL + "/api/jobs"

	// Missing repo: 400.
	resp, err := http.Get(baseURL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("missing repo status = %d, want 400", resp.StatusCode)
	}

	// Unfiltered: newest-first, repo-scoped.
	status, payload := getJobsJSON(t, baseURL+"?repo=o/r")
	if status != http.StatusOK || len(payload.Jobs) != 3 {
		t.Fatalf("unfiltered: status = %d, payload = %+v", status, payload)
	}
	if payload.Jobs[0].ExternalRef.RunID != "303" || payload.Jobs[2].ExternalRef.RunID != "301" {
		t.Errorf("jobs not newest-first: %+v", payload.Jobs)
	}

	// Kind filter.
	status, payload = getJobsJSON(t, baseURL+"?repo=o/r&kind=ci")
	if status != http.StatusOK || len(payload.Jobs) != 2 {
		t.Fatalf("kind filter: status = %d, payload = %+v", status, payload)
	}
	for _, j := range payload.Jobs {
		if j.Kind != state.JobKindCI {
			t.Errorf("kind filter leaked %q row", j.Kind)
		}
	}

	// Status filter, combined with kind.
	status, payload = getJobsJSON(t, baseURL+"?repo=o/r&kind=ci&status=failed")
	if status != http.StatusOK || len(payload.Jobs) != 1 || payload.Jobs[0].ExternalRef.RunID != "301" {
		t.Fatalf("kind+status filters: status = %d, payload = %+v", status, payload)
	}

	// Unknown filter values match nothing (no error).
	status, payload = getJobsJSON(t, baseURL+"?repo=o/r&kind=bogus")
	if status != http.StatusOK || len(payload.Jobs) != 0 {
		t.Fatalf("unknown kind: status = %d, payload = %+v", status, payload)
	}

	// Limit + truncated flag.
	status, payload = getJobsJSON(t, baseURL+"?repo=o/r&limit=2")
	if status != http.StatusOK || len(payload.Jobs) != 2 || !payload.Truncated {
		t.Fatalf("limit: status = %d, payload = %+v", status, payload)
	}
	status, payload = getJobsJSON(t, baseURL+"?repo=o/r&limit=10")
	if status != http.StatusOK || len(payload.Jobs) != 3 || payload.Truncated {
		t.Fatalf("limit without truncation: status = %d, payload = %+v", status, payload)
	}

	// Invalid limit: 400.
	resp, err = http.Get(baseURL + "?repo=o/r&limit=0")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("invalid limit status = %d, want 400", resp.StatusCode)
	}

	// Readable repo with no rows: an empty list, not 404.
	status, payload = getJobsJSON(t, baseURL+"?repo=empty/repo")
	if status != http.StatusOK || payload.Jobs == nil || len(payload.Jobs) != 0 {
		t.Fatalf("empty repo: status = %d, payload = %+v", status, payload)
	}

	// Fail-open: no JobStore configured answers an empty list.
	srvNoJobs := newJobsAPIEnv(t, nil, nil, nil)
	tsNoJobs := httptest.NewServer(srvNoJobs.Routes())
	t.Cleanup(tsNoJobs.Close)
	status, payload = getJobsJSON(t, fmt.Sprintf("%s/api/jobs?repo=o/r", tsNoJobs.URL))
	if status != http.StatusOK || payload.Jobs == nil || len(payload.Jobs) != 0 {
		t.Fatalf("no-jobstore: status = %d, payload = %+v", status, payload)
	}
}

// TestListJobsRepoWindowSaturation pins the truncated saturation signal:
// the repo scan is bounded (newest-first) with a +1 probe, so when the
// window is exhausted the response reports truncated=true even when the
// kind/status filters match nothing inside the window. Callers can then
// distinguish "no jobs" from "matching jobs beyond the bounded window".
func TestListJobsRepoWindowSaturation(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// The single ci row is the OLDEST of jobsListMaxLimit+1 rows, so it
	// falls entirely outside the newest-first scan window.
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/sat", Kind: state.JobKindCI, Status: state.JobStatusFailed, Conclusion: "failure",
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "sat-ci", Attempt: 1},
		CreatedAt:   base, UpdatedAt: base,
	})
	for i := 1; i <= jobsListMaxLimitTest; i++ {
		at := base.Add(time.Duration(i+1) * time.Minute)
		seedAPIJob(t, jobs, &state.Job{
			Repo: "o/sat", Kind: state.JobKindSolve, Status: state.JobStatusSucceeded,
			ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: fmt.Sprintf("sat-%d", i), Attempt: 1},
			CreatedAt:   at, UpdatedAt: at,
		})
	}

	srv := newJobsAPIEnv(t, jobs, nil, nil)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	baseURL := ts.URL + "/api/jobs"

	// Filtered query whose only match sits beyond the window: an honest
	// empty list, but truncated=true (the window was saturated).
	status, payload := getJobsJSON(t, baseURL+"?repo=o/sat&kind=ci&limit=50")
	if status != http.StatusOK || len(payload.Jobs) != 0 || !payload.Truncated {
		t.Fatalf("saturated filtered query: status = %d, payload = %+v; want empty jobs with truncated=true", status, payload)
	}

	// Unfiltered on the same repo: the default caller limit cuts to 50 and
	// the window saturation is reported.
	status, payload = getJobsJSON(t, baseURL+"?repo=o/sat")
	if status != http.StatusOK || len(payload.Jobs) != 50 || !payload.Truncated {
		t.Fatalf("saturated unfiltered query: status = %d, jobs = %d, truncated = %v; want 50 jobs (default limit) with truncated=true", status, len(payload.Jobs), payload.Truncated)
	}
	// Unfiltered at the caller's max limit: the full bounded window comes
	// back (200 newest rows) and the +1 probe reports the saturation.
	status, payload = getJobsJSON(t, baseURL+"?repo=o/sat&limit=200")
	if status != http.StatusOK || len(payload.Jobs) != jobsListMaxLimitTest || !payload.Truncated {
		t.Fatalf("saturated max-limit query: status = %d, jobs = %d, truncated = %v; want %d jobs with truncated=true", status, len(payload.Jobs), payload.Truncated, jobsListMaxLimitTest)
	}
	for _, j := range payload.Jobs {
		if j.Kind == state.JobKindCI {
			t.Fatalf("the oldest ci row leaked past the scan window: %+v", j)
		}
	}

	// Small repo (no saturation): truncated stays false, even filtered.
	status, payload = getJobsJSON(t, baseURL+"?repo=o/r&kind=ci")
	if status != http.StatusOK || len(payload.Jobs) != 0 || payload.Truncated {
		t.Fatalf("unsaturated filtered query: status = %d, payload = %+v; want empty jobs with truncated=false", status, payload)
	}
}

// TestListJobsRepoScopeRefusal pins the policyRepoRead gate on GET
// /api/jobs: an unreadable repo answers the existence-hiding 404 even with
// rows in the store; a readable repo lists normally.
func TestListJobsRepoScopeRefusal(t *testing.T) {
	t.Parallel()
	authz := &jobsAPIAuthorizer{perm: map[string]hub.RepoPermission{}}
	authz.set("alice", "o/r", hub.PermRead)
	jobs := state.NewMemoryJobStore()
	seedAPIJob(t, jobs, &state.Job{
		Repo: "o/r", Kind: state.JobKindCI, Status: state.JobStatusRunning,
		ExternalRef: &state.JobExternalRef{Provider: "github_actions", RunID: "400", Attempt: 1},
	})

	srv := newJobsAPIEnv(t, jobs, nil, authz)
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	req, err := http.NewRequest(http.MethodGet, ts.URL+"/api/jobs?repo=o/r", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Forwarded-User", "bob") // no grant on o/r
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unreadable repo status = %d, want 404", resp.StatusCode)
	}

	req, err = http.NewRequest(http.MethodGet, ts.URL+"/api/jobs?repo=o/r", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Forwarded-User", "alice") // PermRead on o/r
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload getJobsResponse
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || len(payload.Jobs) != 1 {
		t.Errorf("readable repo: status = %d, payload = %+v", resp.StatusCode, payload)
	}
}
