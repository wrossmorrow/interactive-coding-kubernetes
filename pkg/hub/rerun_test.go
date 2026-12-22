package hub_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// rerunTokenProvider is a fixed hub.TokenProvider for the auto-rerun tests.
type rerunTokenProvider struct {
	token string
	err   error
}

func (p rerunTokenProvider) Token(context.Context) (string, error) { return p.token, p.err }

const (
	rerunSessionID = "ar-review-1234"
	rerunRepo      = "wrossmorrow/k8s-agents"
	rerunRunID     = "987654321"
)

var (
	rerunRunPath     = "/repos/" + rerunRepo + "/actions/runs/" + rerunRunID
	rerunRerunPath   = rerunRunPath + "/rerun"
	rerunArchiveSink = "sink-secret-token"
)

func newAutoRerunServer(t *testing.T, baseURL string, kinds []string, maxAttempts int) (*hub.Server, sessions.Store) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                  store,
		ArchiveSinkToken:       rerunArchiveSink,
		GitHubAPIBaseURL:       baseURL,
		GitHubAppTokenProvider: rerunTokenProvider{token: "app-token"},
		AutoRerunKinds:         kinds,
		AutoRerunMaxAttempts:   maxAttempts,
	})
	return srv, store
}

// newRerunFakeGitHub starts a fakeGitHub httptest server and registers its
// shutdown with the test.
func newRerunFakeGitHub(t *testing.T, gh *fakeGitHub) string {
	t.Helper()
	ghServer := httptest.NewServer(gh)
	t.Cleanup(ghServer.Close)
	return ghServer.URL
}

// seedSessionMetadata writes a metadata.json blob directly so a test can
// pre-date hub-owned state (e.g. an existing auto-rerun claim) before the
// archive POST arrives.
func seedSessionMetadata(t *testing.T, store sessions.Store, meta *sessions.Metadata) {
	t.Helper()
	data, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(context.Background(), sessions.MetadataKey(meta.SessionID), append(data, '\n'), sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

func readRerunStoredMetadata(t *testing.T, store sessions.Store, sessionID string) sessions.Metadata {
	t.Helper()
	data, err := store.Get(context.Background(), sessions.MetadataKey(sessionID))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(data, &meta); err != nil {
		t.Fatal(err)
	}
	return meta
}

// waitForAutoRerunRequest polls the fake GitHub for a recorded request.
func waitForAutoRerunRequest(t *testing.T, gh *fakeGitHub, method, path string) bool {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, r := range gh.recorded() {
			if r.Method == method && r.Path == path {
				return true
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

// noAutoRerunRequest asserts (after a short settle window) that the fake
// GitHub never saw the request.
func noAutoRerunRequest(t *testing.T, gh *fakeGitHub) {
	t.Helper()
	time.Sleep(300 * time.Millisecond)
	for _, r := range gh.recorded() {
		if r.Method == http.MethodPost && r.Path == rerunRerunPath {
			t.Fatalf("unexpected rerun POST %s (auth=%q)", r.Path, r.Auth)
		}
	}
}

func postAutoRerunArchive(t *testing.T, srv *hub.Server, extra map[string]any) {
	t.Helper()
	req := buildArchiveRequest(t, rerunArchiveSink, extra)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("archive POST: got %d, want 200 (body %s)", rec.Code, rec.Body.String())
	}
}

func TestAutoRerunEmptyVerdictTriggersRerun(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
	}}
	srv, store := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})

	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("no rerun POST issued for a verdict-less review archive")
	}
	for _, r := range gh.recorded() {
		if r.Auth != "Bearer app-token" {
			t.Fatalf("rerun/auth mismatch: got %q", r.Auth)
		}
	}
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt == "" {
		t.Fatalf("AutoRerunAt claim not recorded: %+v", meta)
	}
}

func TestAutoRerunNoTrigger(t *testing.T) {
	tests := []struct {
		name  string
		kinds []string
		extra map[string]any
	}{
		{
			name:  "verdict present, clean run",
			kinds: []string{"review"},
			extra: nil, // base metadata carries REQUEST_CHANGES
		},
		{
			name:  "kind not configured",
			kinds: []string{"review"},
			extra: map[string]any{"session_kind": "write-branch", "verdict": ""},
		},
		{
			name:  "non-numeric run_id",
			kinds: []string{"review"},
			extra: map[string]any{"verdict": "", "run_id": "not-a-number"},
		},
		{
			name:  "empty run_id",
			kinds: []string{"review"},
			extra: map[string]any{"verdict": "", "run_id": ""},
		},
		{
			name:  "active (non-terminal) archive",
			kinds: []string{"review"},
			extra: map[string]any{"verdict": "", "status": "active"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gh := &fakeGitHub{GETBodies: map[string]any{
				"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
			}}
			srv, store := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), tt.kinds, 2)
			postAutoRerunArchive(t, srv, tt.extra)
			noAutoRerunRequest(t, gh)
			meta := readRerunStoredMetadata(t, store, rerunSessionID)
			if meta.AutoRerunAt != "" {
				t.Fatalf("unexpected AutoRerunAt claim: %+v", meta)
			}
		})
	}
}

func TestAutoRerunErrorOrExitCodeTriggersRerun(t *testing.T) {
	tests := []struct {
		name  string
		extra map[string]any
	}{
		{name: "error set", extra: map[string]any{"error": "boom"}},
		{name: "non-zero exit code", extra: map[string]any{"exit_code": 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gh := &fakeGitHub{GETBodies: map[string]any{
				"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
			}}
			srv, _ := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
			// Base metadata has a verdict; only the error/exit code marks the
			// run as hard-failed.
			postAutoRerunArchive(t, srv, tt.extra)
			if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
				t.Fatalf("no rerun POST issued (%s)", tt.name)
			}
		})
	}
}

func TestAutoRerunAttemptCap(t *testing.T) {
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 2},
	}}
	srv, _ := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	if !waitForAutoRerunRequest(t, gh, http.MethodGet, rerunRunPath) {
		t.Fatal("run lookup never issued")
	}
	noAutoRerunRequest(t, gh)
}

func TestAutoRerunNotCompletedSkips(t *testing.T) {
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "in_progress", "run_attempt": 1},
	}}
	srv, _ := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	if !waitForAutoRerunRequest(t, gh, http.MethodGet, rerunRunPath) {
		t.Fatal("run lookup never issued")
	}
	noAutoRerunRequest(t, gh)
}

func TestAutoRerunConflictSkipsWithoutRetry(t *testing.T) {
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
		},
		PathStatus: map[string]int{
			"POST " + rerunRerunPath: http.StatusConflict,
		},
	}
	srv, store := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("rerun POST never issued")
	}
	// Let the settle window pass, then assert exactly one attempt (no storm).
	time.Sleep(300 * time.Millisecond)
	postCount := 0
	for _, r := range gh.recorded() {
		if r.Method == http.MethodPost && r.Path == rerunRerunPath {
			postCount++
		}
	}
	if postCount != 1 {
		t.Fatalf("rerun POST count = %d, want 1 (no retry storm)", postCount)
	}
	// The claim is stamped before firing and survives the 409.
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt == "" {
		t.Fatalf("AutoRerunAt claim not recorded: %+v", meta)
	}
}

func TestAutoRerunCancelledConclusionSkips(t *testing.T) {
	// A deliberately cancelled run (hub cancel endpoint or a workflow's
	// concurrency cancel-in-progress) must not look like a hard failure:
	// the authoritative GitHub-side conclusion gates the rerun.
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "conclusion": "cancelled", "run_attempt": 1},
	}}
	srv, store := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	if !waitForAutoRerunRequest(t, gh, http.MethodGet, rerunRunPath) {
		t.Fatal("run lookup never issued")
	}
	noAutoRerunRequest(t, gh)
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt != "" {
		t.Fatalf("unexpected AutoRerunAt claim for a cancelled run: %+v", meta)
	}
}

func TestAutoRerunNon409FailureReleasesClaim(t *testing.T) {
	// A transient (non-409) rerun POST failure must release the AutoRerunAt
	// claim: the POST never definitively fired, so the one allowed rerun
	// must not be silently consumed.
	gh := &fakeGitHub{
		GETBodies: map[string]any{
			"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
		},
		PathStatus: map[string]int{
			"POST " + rerunRerunPath: http.StatusInternalServerError,
		},
	}
	srv, store := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("rerun POST never issued")
	}
	// Let the claim-release settle, then assert the claim was cleared.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		meta := readRerunStoredMetadata(t, store, rerunSessionID)
		if meta.AutoRerunAt == "" {
			return // claim released
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("AutoRerunAt claim not released after a non-409 rerun failure")
}

func TestAutoRerunExistingClaimSkips(t *testing.T) {
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
	}}
	srv, store := newAutoRerunServer(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2)
	claim := "2026-01-01T00:00:00Z"
	seedSessionMetadata(t, store, &sessions.Metadata{
		SessionID:   rerunSessionID,
		SessionKind: sessions.KindReview,
		Status:      sessions.StatusActive,
		Repo:        rerunRepo,
		RunID:       rerunRunID,
		AutoRerunAt: claim,
	})
	// Terminal archive with a hard failure, but the session already carries
	// the hub-owned claim: the rerun must not fire again (idempotent under
	// repeated finalize), and the claim survives the archive update.
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	noAutoRerunRequest(t, gh)
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt != claim {
		t.Fatalf("AutoRerunAt claim not preserved: got %q, want %q", meta.AutoRerunAt, claim)
	}
}

// ---------- JobStore-first run lookups (issue #796) ----------

// newAutoRerunServerWithJobs is newAutoRerunServer with a configured JobStore:
// the auto-rerun evaluation reads run status/conclusion/attempt from the
// hub-owned ledger instead of the GitHub Actions REST lookup.
func newAutoRerunServerWithJobs(t *testing.T, baseURL string, kinds []string, maxAttempts int, jobs state.JobStore) (*hub.Server, sessions.Store) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:                  store,
		ArchiveSinkToken:       rerunArchiveSink,
		GitHubAPIBaseURL:       baseURL,
		GitHubAppTokenProvider: rerunTokenProvider{token: "app-token"},
		AutoRerunKinds:         kinds,
		AutoRerunMaxAttempts:   maxAttempts,
		Jobs:                   jobs,
	})
	return srv, store
}

// seedJobRow creates one JobStore row for the auto-rerun run.
func seedJobRow(t *testing.T, jobs state.JobStore, status state.JobStatus, attempt int) {
	t.Helper()
	if _, err := jobs.CreateJob(context.Background(), &state.Job{
		Repo:   rerunRepo,
		Kind:   state.JobKindReview,
		Status: status,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    rerunRunID,
			Attempt:  attempt,
		},
	}); err != nil {
		t.Fatal(err)
	}
}

// noAutoRerunRunLookup asserts the fake GitHub never saw the REST run-status
// GET — the JobStore answered the evaluation instead.
func noAutoRerunRunLookup(t *testing.T, gh *fakeGitHub) {
	t.Helper()
	for _, r := range gh.recorded() {
		if r.Method == http.MethodGet && r.Path == rerunRunPath {
			t.Fatalf("unexpected REST run lookup %s despite JobStore coverage", r.Path)
		}
	}
}

// TestAutoRerunJobStoreSkipsRunLookup: with a failed JobStore row for the
// run, the rerun fires straight from the ledger — no REST run-status GET.
func TestAutoRerunJobStoreSkipsRunLookup(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	jobs := state.NewMemoryJobStore()
	seedJobRow(t, jobs, state.JobStatusFailed, 1)
	srv, store := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})

	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("no rerun POST issued for a JobStore-failed review archive")
	}
	noAutoRerunRunLookup(t, gh)
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt == "" {
		t.Fatalf("AutoRerunAt claim not recorded: %+v", meta)
	}
}

// TestAutoRerunJobStoreCancelledSkips: a cancelled JobStore row is not a hard
// failure — no rerun, and still no REST lookup.
func TestAutoRerunJobStoreCancelledSkips(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	jobs := state.NewMemoryJobStore()
	seedJobRow(t, jobs, state.JobStatusCancelled, 1)
	srv, _ := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	noAutoRerunRequest(t, gh)
	noAutoRerunRunLookup(t, gh)
}

// TestAutoRerunJobStoreAttemptCap: the JobStore's latest attempt counts
// against the cap exactly like GitHub's run_attempt did.
func TestAutoRerunJobStoreAttemptCap(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	jobs := state.NewMemoryJobStore()
	seedJobRow(t, jobs, state.JobStatusFailed, 2) // already at the 2-attempt cap
	srv, _ := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})
	noAutoRerunRequest(t, gh)
	noAutoRerunRunLookup(t, gh)
}

// TestAutoRerunJobStoreBudgetUsesLatestAttempt: with exact-attempt matching
// (issue #809), the rerun attempt budget must still come from the run's
// *latest* attempt, not the session's own attempt: a re-finalized terminal
// archive for an older attempt (run_attempt=1) against a run already at the
// cap (attempt 2 failed) must not fire another rerun — the cap is run-level,
// matching the REST path's budget semantics.
func TestAutoRerunJobStoreBudgetUsesLatestAttempt(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	jobs := state.NewMemoryJobStore()
	seedJobRow(t, jobs, state.JobStatusFailed, 1) // session's own attempt: under the cap
	seedJobRow(t, jobs, state.JobStatusFailed, 2) // run's current attempt: at the cap
	srv, store := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": "", "run_attempt": 1})
	noAutoRerunRequest(t, gh)
	noAutoRerunRunLookup(t, gh)
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt != "" {
		t.Fatalf("unexpected AutoRerunAt claim past the run-level cap: %+v", meta)
	}
}

// TestAutoRerunJobStoreVerdictUsesExactAttempt: the status/conclusion verdict
// is read from the session's exact attempt row (issue #809): a cancelled
// attempt-1 archive skips the rerun even when a later attempt row exists
// below the cap.
func TestAutoRerunJobStoreVerdictUsesExactAttempt(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	jobs := state.NewMemoryJobStore()
	seedJobRow(t, jobs, state.JobStatusCancelled, 1) // the session's own attempt
	seedJobRow(t, jobs, state.JobStatusFailed, 2)    // below the 3-attempt cap
	srv, _ := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 3, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": "", "run_attempt": 1})
	noAutoRerunRequest(t, gh)
	noAutoRerunRunLookup(t, gh)
}

// TestAutoRerunJobStoreMissFallsBackToREST: with a configured JobStore that
// has no row for the run (uncovered repo), the REST run lookup stays the
// fail-open authority and the rerun fires from it.
func TestAutoRerunJobStoreMissFallsBackToREST(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
	}}
	jobs := state.NewMemoryJobStore() // configured, but empty for this run
	srv, store := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})

	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("no rerun POST issued via the REST fallback path")
	}
	sawRunLookup := false
	for _, r := range gh.recorded() {
		if r.Method == http.MethodGet && r.Path == rerunRunPath {
			sawRunLookup = true
		}
	}
	if !sawRunLookup {
		t.Fatal("REST run lookup missing on the JobStore-miss fallback path")
	}
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt == "" {
		t.Fatalf("AutoRerunAt claim not recorded: %+v", meta)
	}
}

// TestAutoRerunJobStoreNonTerminalFallsBackToREST: the covered JobStore row
// is still queued/running at decision time — the completed workflow_run
// webhook that flips it terminal lands strictly after the session's archive
// upload, so the ledger can legitimately read non-terminal exactly when the
// evaluation runs, and nothing re-evaluates the session afterwards. The
// non-terminal row must NOT be an authoritative skip: the REST lookup takes
// over and the one allowed rerun still fires (issue #804 review).
func TestAutoRerunJobStoreNonTerminalFallsBackToREST(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{GETBodies: map[string]any{
		"GET " + rerunRunPath: map[string]any{"status": "completed", "run_attempt": 1},
	}}
	jobs := state.NewMemoryJobStore()
	seedJobRow(t, jobs, state.JobStatusRunning, 1) // covered but non-terminal
	srv, store := newAutoRerunServerWithJobs(t, newRerunFakeGitHub(t, gh), []string{"review"}, 2, jobs)
	postAutoRerunArchive(t, srv, map[string]any{"verdict": ""})

	if !waitForAutoRerunRequest(t, gh, http.MethodPost, rerunRerunPath) {
		t.Fatal("no rerun POST issued for a non-terminal JobStore row; the evaluation was forfeited")
	}
	sawRunLookup := false
	for _, r := range gh.recorded() {
		if r.Method == http.MethodGet && r.Path == rerunRunPath {
			sawRunLookup = true
		}
	}
	if !sawRunLookup {
		t.Fatal("REST run lookup missing on the non-terminal fallback path")
	}
	meta := readRerunStoredMetadata(t, store, rerunSessionID)
	if meta.AutoRerunAt == "" {
		t.Fatalf("AutoRerunAt claim not recorded: %+v", meta)
	}
}
