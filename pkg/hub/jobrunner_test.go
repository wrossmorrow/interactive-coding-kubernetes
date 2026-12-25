package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newJobRunnerServer builds a board-actions server with an explicit JobStore
// (nil keeps the fail-open unconfigured path), mirroring
// newBoardActionsServerWithStore.
func newJobRunnerServer(t *testing.T, auth hub.AuthConfig, githubURL string, jobs state.JobStore) (*hub.Server, *sessions.DirStore) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return hub.NewServer(hub.Config{
		Store:            store,
		Spawner:          &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		Auth:             auth,
		GitHubAPIBaseURL: githubURL,
		Jobs:             jobs,
	}), store
}

func jobRunnerDispatchPath(workflow string) string {
	return "/repos/o/r/actions/workflows/" + workflow + "/dispatches"
}

func listJobRunnerRows(t *testing.T, jobs state.JobStore, repo string) []state.Job {
	t.Helper()
	rows, err := jobs.ListJobsByRepo(context.Background(), repo, 50)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// TestJobRunnerWorkflowDispatchWritesQueuedRow: the board workflow-dispatch
// endpoint routes through the JobRunner seam — identical dispatch POST — and
// persists a queued ledger row carrying the provider coordinates behind
// JobExternalRef (no run id yet: GitHub answers 204 with no run object).
func TestJobRunnerWorkflowDispatchWritesQueuedRow(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + jobRunnerDispatchPath("release.yml"): http.StatusNoContent}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	jobs := state.NewMemoryJobStore()
	srv, _ := newJobRunnerServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL, jobs)
	rec := boardPost(t, srv.Routes(), "/api/board/workflow-dispatches", map[string]any{
		"repo":     "o/r",
		"workflow": "release.yml",
		"ref":      "main",
		"inputs":   map[string]string{"version": "v1.0.0"},
	}, workflowDispatchHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}

	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != jobRunnerDispatchPath("release.yml") {
		t.Fatalf("unexpected upstream requests: %+v", reqs)
	}
	if reqs[0].Auth != "Bearer ghp_wf_test_token" {
		t.Fatalf("unexpected auth header: %q", reqs[0].Auth)
	}
	var payload struct {
		Ref    string            `json:"ref"`
		Inputs map[string]string `json:"inputs"`
	}
	if err := json.Unmarshal(reqs[0].Body, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Ref != "main" || payload.Inputs["version"] != "v1.0.0" {
		t.Fatalf("unexpected dispatch payload: %s", reqs[0].Body)
	}

	rows := listJobRunnerRows(t, jobs, "o/r")
	if len(rows) != 1 {
		t.Fatalf("job rows = %d, want 1", len(rows))
	}
	row := rows[0]
	// Issue #933/#960 parity: the board dispatch handler stamps a dispatch
	// carrying the release.yml contract's "version" input as a release cut —
	// Kind=release with the cut tag on ExternalRef.Tag, mirroring
	// Server.CutRelease's dispatch path.
	if row.Status != state.JobStatusQueued || row.Repo != "o/r" || row.Kind != state.JobKindRelease {
		t.Fatalf("unexpected job row: %+v", row)
	}
	if row.ExternalRef == nil || row.ExternalRef.Provider != string(state.JobProviderGitHubActions) ||
		row.ExternalRef.Workflow != "release.yml" || row.ExternalRef.RunID != "" {
		t.Fatalf("unexpected external ref: %+v", row.ExternalRef)
	}
	// Issue #926: the dispatch ref rides on the ledger row.
	if row.ExternalRef.Ref != "main" {
		t.Fatalf("ledger row ExternalRef.Ref = %q, want the dispatch ref main", row.ExternalRef.Ref)
	}
	// Issue #933: the version input's tag rides on the row.
	if row.ExternalRef.Tag != "v1.0.0" {
		t.Fatalf("ledger row ExternalRef.Tag = %q, want the cut tag v1.0.0", row.ExternalRef.Tag)
	}
}

// TestJobRunnerDispatchFailOpenWithoutJobStore: with no JobStore configured
// the dispatch still runs exactly as before the seam (same POST, same 201)
// and nothing is persisted.
func TestJobRunnerDispatchFailOpenWithoutJobStore(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + jobRunnerDispatchPath("release.yml"): http.StatusNoContent}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	srv, _ := newJobRunnerServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL, nil)
	rec := boardPost(t, srv.Routes(), "/api/board/workflow-dispatches", map[string]any{
		"repo":     "o/r",
		"workflow": "release.yml",
		"ref":      "main",
	}, workflowDispatchHeaders)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Path != jobRunnerDispatchPath("release.yml") {
		t.Fatalf("unexpected upstream requests: %+v", reqs)
	}
}

// TestJobRunnerCutReleaseWritesReleaseJob: the dispatch-aware CutRelease core
// routes its workflow dispatch through the seam and records a queued release
// job (kind release, detected workflow filename in the external ref).
func TestJobRunnerCutReleaseWritesReleaseJob(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET /repos/o/r/actions/workflows/release.yml": map[string]any{
				"name": "Release", "path": ".github/workflows/release.yml",
			},
		},
		PathStatus: map[string]int{"POST " + jobRunnerDispatchPath("release.yml"): http.StatusNoContent},
	}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	jobs := state.NewMemoryJobStore()
	srv, _ := newJobRunnerServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL, jobs)
	cut, err := srv.CutRelease(context.Background(), "app-token", hub.ReleaseRequest{
		Repo:            "o/r",
		TagName:         "v1.2.3",
		TargetCommitish: "main",
	})
	if err != nil {
		t.Fatalf("CutRelease: %v", err)
	}
	if !cut.Dispatched || cut.Workflow != "release.yml" {
		t.Fatalf("unexpected cut result: %+v", cut)
	}

	rows := listJobRunnerRows(t, jobs, "o/r")
	if len(rows) != 1 {
		t.Fatalf("job rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.Status != state.JobStatusQueued || row.Kind != state.JobKindRelease {
		t.Fatalf("unexpected job row: %+v", row)
	}
	if row.ExternalRef == nil || row.ExternalRef.Provider != string(state.JobProviderGitHubActions) ||
		row.ExternalRef.Workflow != "release.yml" {
		t.Fatalf("unexpected external ref: %+v", row.ExternalRef)
	}
	// Issue #926: the cut's dispatch ref rides on the ledger row.
	if row.ExternalRef.Ref != "main" {
		t.Fatalf("ledger row ExternalRef.Ref = %q, want the dispatch ref main", row.ExternalRef.Ref)
	}
}

// TestJobRunnerCancelRoutesSessionCancelEndpoint: POST /api/sessions/{id}/
// cancel runs the provider cancel through the seam (identical POST, user
// token, 202 accepted) and writes no ledger row — the terminal lifecycle
// transition belongs to the webhook/archive ingestion path.
func TestJobRunnerCancelRoutesSessionCancelEndpoint(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{PathStatus: map[string]int{"POST " + cancelPath: http.StatusAccepted}}
	ghServer := httptest.NewServer(gh)
	defer ghServer.Close()

	jobs := state.NewMemoryJobStore()
	srv, store := newJobRunnerServer(t, hub.AuthConfig{Mode: "proxy-headers"}, ghServer.URL, jobs)
	seedCancelSession(t, store, "ci-run-1", "", "owner/name", "12345", "")

	rec := boardPost(t, srv.Routes(), "/api/sessions/ci-run-1/cancel", nil, cancelHeaders)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != cancelPath {
		t.Fatalf("unexpected upstream requests: %+v", reqs)
	}
	if reqs[0].Auth != "Bearer ghp_test_token" {
		t.Fatalf("unexpected auth header: %q", reqs[0].Auth)
	}
	if rows := listJobRunnerRows(t, jobs, "owner/name"); len(rows) != 0 {
		t.Fatalf("cancel must not write ledger rows, got %+v", rows)
	}
}

// TestAutoRerunWritesJobAttemptRow: the auto-rerun evaluator routes its rerun
// POST through the seam and upserts the attempt row on the natural key
// (github_actions, repo, run_id, run_attempt+1), queued, classified from the
// session kind, with the session/task linkage stamped on the row.
func TestAutoRerunWritesJobAttemptRow(t *testing.T) {
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
	}}
	jobs := state.NewMemoryJobStore()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                  store,
		ArchiveSinkToken:       rerunArchiveSink,
		GitHubAPIBaseURL:       newRerunFakeGitHub(t, gh),
		GitHubAppTokenProvider: rerunTokenProvider{token: "app-token"},
		AutoRerunKinds:         []string{"review"},
		AutoRerunMaxAttempts:   2,
		Jobs:                   jobs,
	})
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})

	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("no rerun POST issued")
	}
	row, err := jobs.LookupByExternalRef(context.Background(),
		string(state.JobProviderGitHubActions), rerunRepo, rerunRunID, 2)
	if err != nil {
		t.Fatalf("attempt-2 job row not found: %v", err)
	}
	if row.Status != state.JobStatusQueued || row.Kind != state.JobKindReview || row.Repo != rerunRepo {
		t.Fatalf("unexpected job row: %+v", row)
	}
	// The rerun path uniquely has the session (and task) in hand, so the
	// ledger row must carry the linkage for join-free attribution.
	if row.SessionID != rerunSessionID {
		t.Fatalf("job row session linkage = %q, want %q", row.SessionID, rerunSessionID)
	}
	if row.TaskID != "" {
		t.Fatalf("job row task linkage = %q, want empty (no task on this session)", row.TaskID)
	}
	// The pre-seam claim/idempotency behavior is unchanged.
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt == "" {
		t.Fatalf("AutoRerunAt claim not recorded: %+v", meta)
	}
}

// TestJobKindForSessionMapping pins the session-kind → job-kind
// classification used by the rerun seam.
func TestJobKindForSessionMapping(t *testing.T) {
	t.Parallel()
	cases := map[string]state.JobKind{
		"review":        state.JobKindReview,
		"write-branch":  state.JobKindFix,
		"release-draft": state.JobKindRelease,
		"suggest":       state.JobKindOther,
		"interactive":   state.JobKindOther,
	}
	for kind, want := range cases {
		if got := hub.JobKindForSession(sessions.Kind(kind)); got != want {
			t.Errorf("jobKindForSession(%q) = %q, want %q", kind, got, want)
		}
	}
}
