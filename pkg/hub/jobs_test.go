// jobs_test.go covers the JobStore ingestion path end-to-end (issue #794,
// Phase 1.2): the webhook UpsertByExternalRef handler (idempotent across
// duplicate deliveries, immutable per attempt, monotonic status), and the
// archive-ingest enrichment — plus the fail-open nil-store paths. The
// unexported classifier/status mapping is covered in jobkind_internal_test.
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
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// ---------- Webhook ingestion ----------

// newJobWebhookEnv builds a webhook-wired hub server with the given stores
// and a TaskWatcher whose interval-0 poller never fires.
func newJobWebhookEnv(t *testing.T, jobs state.JobStore, tasks state.TaskStore) *hub.Server {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := hub.NewServer(hub.Config{
		Store:               store,
		Spawner:             &fakeSpawner{running: map[string]bool{}},
		GitHubWebhookSecret: webhookTestSecret,
		Jobs:                jobs,
		Tasks:               tasks,
	})
	w := hub.NewTaskWatcher(srv, newFakeBoardFetcher(), 0,
		hub.WithWebhookBroadcastDebounce(0), hub.WithBoardCache(state.NewMemoryBoardCacheStore()))
	srv.SetTaskWatcher(w)
	srv.SetGitHubWebhookHandler(w.HandleGitHubWebhookEvent)
	return srv
}

// postWorkflowRun drives a signed workflow_run delivery and requires a 200.
func postWorkflowRun(t *testing.T, srv *hub.Server, body string) {
	t.Helper()
	rec := postWebhook(srv, "workflow_run", "d-wfr", body, signBody(t, webhookTestSecret, body))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /webhooks/github workflow_run = %d, want 200: %s", rec.Code, rec.Body.String())
	}
}

// workflowRunBody is one workflow_run delivery payload for the review
// workflow on issue #7 (run id / attempt / action configurable).
func workflowRunBody(action, conclusion string, runID, attempt int) string {
	return `{"action":"` + action + `","workflow_run":{"id":` + strconv.Itoa(runID) +
		`,"name":"Agent Review","path":".github/workflows/agent-review.yml",` +
		`"run_attempt":` + strconv.Itoa(attempt) + `,"head_branch":"bot/issue-7","head_sha":"abc123",` +
		`"status":"` + action + `","conclusion":"` + conclusion +
		`","html_url":"https://github.com/o/r/actions/runs/` + strconv.Itoa(runID) + `"}` +
		`,"repository":{"full_name":"o/r"}}`
}

// k8sRepoWorkflowRunBody is workflowRunBody aimed at the archive payload's
// repo/run id (wrossmorrow/k8s-agents / 987654321) so a signed workflow_run
// delivery and POST /internal/archive operate on the same JobStore row.
func k8sRepoWorkflowRunBody(action, conclusion string) string {
	return `{"action":"` + action + `","workflow_run":{"id":987654321,` +
		`"name":"Agent Review","path":".github/workflows/agent-review.yml",` +
		`"run_attempt":1,"head_branch":"bot/issue-7","head_sha":"deadbeef",` +
		`"status":"` + action + `","conclusion":"` + conclusion +
		`","html_url":"https://github.com/o/r/actions/runs/987654321"},` +
		`"repository":{"full_name":"wrossmorrow/k8s-agents"}}`
}

// TestWebhookConclusionPrecedence covers the merge-side conclusion
// precedence (issue #794 review): the archive normally lands before the
// completed workflow_run webhook fires, so a provisional session outcome
// stamped by enrichment must yield to the webhook's authoritative GitHub
// conclusion — while a session verdict stays authoritative and a terminal
// webhook's first observation is never overwritten by a redelivery.
func TestWebhookConclusionPrecedence(t *testing.T) {
	t.Parallel()
	t.Run("session outcome yields to webhook conclusion", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()

		// queued, then the archive lands (no verdict, clean exit → the
		// provisional derived "success") — before the completed webhook.
		postWorkflowRun(t, srv, k8sRepoWorkflowRunBody("requested", ""))
		enrichSrv := hub.NewServer(hub.Config{Store: newStore(t), ArchiveSinkToken: "sink-token", Jobs: jobs})
		postArchive(t, enrichSrv, map[string]any{"verdict": "", "exit_code": 0, "error": ""})
		job, err := jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		if job.Conclusion != "success" || job.Status != state.JobStatusQueued {
			t.Fatalf("after enrich: conclusion %q status %q, want success/queued", job.Conclusion, job.Status)
		}

		// The completed webhook (concurrency cancellation) supersedes the
		// provisional outcome: conclusion "cancelled" lands, not a stale "success".
		postWorkflowRun(t, srv, k8sRepoWorkflowRunBody("completed", "cancelled"))
		job, err = jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status != state.JobStatusCancelled || job.Conclusion != "cancelled" {
			t.Fatalf("after completed(cancelled): status %q conclusion %q, want cancelled/cancelled", job.Status, job.Conclusion)
		}
	})
	t.Run("session verdict outranks webhook conclusion", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()

		postWorkflowRun(t, srv, k8sRepoWorkflowRunBody("requested", ""))
		enrichSrv := hub.NewServer(hub.Config{Store: newStore(t), ArchiveSinkToken: "sink-token", Jobs: jobs})
		postArchive(t, enrichSrv, nil) // verdict REQUEST_CHANGES
		job, err := jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		if job.Conclusion != "REQUEST_CHANGES" {
			t.Fatalf("after enrich: conclusion %q, want REQUEST_CHANGES", job.Conclusion)
		}

		// A successful workflow completion advances the status but must not
		// overwrite the review verdict.
		postWorkflowRun(t, srv, k8sRepoWorkflowRunBody("completed", "success"))
		job, err = jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		if job.Status != state.JobStatusSucceeded || job.Conclusion != "REQUEST_CHANGES" {
			t.Fatalf("after completed(success): status %q conclusion %q, want succeeded/REQUEST_CHANGES", job.Status, job.Conclusion)
		}

		// A terminal delivery's conclusion is first-observation-wins: a later
		// redelivery with a different conclusion never regresses it.
		postWorkflowRun(t, srv, k8sRepoWorkflowRunBody("completed", "failure"))
		job, err = jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		if job.Conclusion != "REQUEST_CHANGES" {
			t.Fatalf("terminal conclusion regressed on redelivery: %q", job.Conclusion)
		}
	})
}

// TestWebhookWorkflowRunJobIngest drives the full lifecycle for one run:
// queued → running → completed(failed), with a duplicate terminal delivery
// (idempotent, no regression) and a re-run attempt landing on its own row.
func TestWebhookWorkflowRunJobIngest(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	tasks := state.NewMemoryTaskStore()
	if err := tasks.CreateTask(context.Background(), &state.Task{
		Repo:        "o/r",
		Title:       "Stitch target",
		Status:      state.TaskStatusQueued,
		ExternalRef: &state.TaskExternalRef{Provider: "github", Number: 7},
	}); err != nil {
		t.Fatal(err)
	}
	stitched, err := tasks.LookupByIssueRef(context.Background(), "o/r", "github", 7)
	if err != nil {
		t.Fatal(err)
	}
	srv := newJobWebhookEnv(t, jobs, tasks)
	ctx := context.Background()

	// queued (attempt 1): the row is created with the stitched TaskID.
	postWorkflowRun(t, srv, workflowRunBody("requested", "", 100, 1))
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "100", 1)
	if err != nil {
		t.Fatalf("lookup attempt-1 job: %v", err)
	}
	if job.Kind != state.JobKindReview || job.Status != state.JobStatusQueued {
		t.Fatalf("job after requested = kind %q status %q, want review/queued", job.Kind, job.Status)
	}
	if job.TaskID != stitched.ID {
		t.Fatalf("job TaskID = %q, want the stitched task id %q", job.TaskID, stitched.ID)
	}
	if job.ExternalRef == nil || job.ExternalRef.Workflow != ".github/workflows/agent-review.yml" ||
		job.ExternalRef.URL == "" || job.ExternalRef.HeadSHA != "abc123" || job.ExternalRef.Attempt != 1 {
		t.Fatalf("job ExternalRef = %+v", job.ExternalRef)
	}
	// Issue #926: the trigger ref rides on the row.
	if job.ExternalRef.Ref != "bot/issue-7" {
		t.Fatalf("job ExternalRef.Ref = %q, want the head branch %q", job.ExternalRef.Ref, "bot/issue-7")
	}
	if job.StartedAt != nil {
		t.Fatalf("queued job must not carry started_at, got %v", job.StartedAt)
	}

	// running: the same row advances (started_at stamped once).
	postWorkflowRun(t, srv, workflowRunBody("in_progress", "", 100, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "100", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusRunning || job.StartedAt == nil || job.EndedAt != nil {
		t.Fatalf("job after in_progress = status %q started %v ended %v", job.Status, job.StartedAt, job.EndedAt)
	}
	startedAt := *job.StartedAt

	// completed(failure): terminal, with the conclusion recorded.
	postWorkflowRun(t, srv, workflowRunBody("completed", "failure", 100, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "100", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusFailed || job.Conclusion != "failure" || job.EndedAt == nil {
		t.Fatalf("job after completed = status %q conclusion %q ended %v", job.Status, job.Conclusion, job.EndedAt)
	}
	if !job.StartedAt.Equal(startedAt) {
		t.Fatalf("started_at drifted across deliveries: %v → %v", startedAt, *job.StartedAt)
	}

	// Duplicate terminal delivery with a different conclusion: the row is
	// unchanged (first terminal wins; no status regression).
	postWorkflowRun(t, srv, workflowRunBody("completed", "success", 100, 1))
	again, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "100", 1)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != state.JobStatusFailed || again.Conclusion != "failure" {
		t.Fatalf("duplicate delivery regressed job: status %q conclusion %q", again.Status, again.Conclusion)
	}

	// Re-run attempt 2 of the same run id: a distinct immutable row.
	postWorkflowRun(t, srv, workflowRunBody("completed", "success", 100, 2))
	second, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "100", 2)
	if err != nil {
		t.Fatalf("lookup attempt-2 job: %v", err)
	}
	if second.Status != state.JobStatusSucceeded || second.Conclusion != "success" || second.ID == job.ID {
		t.Fatalf("attempt-2 job = %+v (want succeeded, distinct from %s)", second, job.ID)
	}

	// The run owns exactly two attempt rows.
	if all, err := jobs.ListJobsByRepo(ctx, "o/r", 10); err != nil || len(all) != 2 {
		t.Fatalf("ListJobsByRepo = %d jobs (err %v), want 2", len(all), err)
	}
}

// TestWebhookWorkflowRunJobKinds covers classifier wiring through the
// webhook: glue and postponed-scope workflows create no rows, while a CI
// run does.
func TestWebhookWorkflowRunJobKinds(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()

	for _, path := range []string{"agent-sync-prs.yml", "agent-chain-issues.yml", "agent-automerge.yml", "containers.yml"} {
		postWorkflowRun(t, srv, `{"action":"completed","workflow_run":{"id":900,"name":"x","path":".github/workflows/`+
			path+`","run_attempt":1,"status":"completed","conclusion":"success"},"repository":{"full_name":"o/r"}}`)
	}
	if all, err := jobs.ListJobsByRepo(ctx, "o/r", 10); err != nil || len(all) != 0 {
		t.Fatalf("excluded workflows created %d jobs (err %v), want 0", len(all), err)
	}

	postWorkflowRun(t, srv, `{"action":"completed","workflow_run":{"id":901,"name":"CI","path":".github/workflows/ci.yml",`+
		`"run_attempt":1,"status":"completed","conclusion":"success"},"repository":{"full_name":"o/r"}}`)
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "901", 1)
	if err != nil {
		t.Fatalf("lookup CI job: %v", err)
	}
	if job.Kind != state.JobKindCI || job.Status != state.JobStatusSucceeded {
		t.Fatalf("CI job = kind %q status %q, want ci/succeeded", job.Kind, job.Status)
	}
}

// TestWebhookWorkflowRunRecordsTriggerRef (issue #926): the stored row's
// ExternalRef.Ref carries the head branch — the tag on a tag-push delivery,
// the branch name on a branch push.
func TestWebhookWorkflowRunRecordsTriggerRef(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()

	postWorkflowRun(t, srv, `{"action":"completed","workflow_run":{"id":910,"name":"Release","path":".github/workflows/release.yml","run_attempt":1,"head_branch":"v1.2.3","status":"completed","conclusion":"success"},"repository":{"full_name":"o/r"}}`)
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "910", 1)
	if err != nil {
		t.Fatalf("lookup tag-push job: %v", err)
	}
	if job.ExternalRef == nil || job.ExternalRef.Ref != "v1.2.3" {
		t.Fatalf("tag-push job ExternalRef.Ref = %+v, want ref v1.2.3", job.ExternalRef)
	}

	postWorkflowRun(t, srv, `{"action":"completed","workflow_run":{"id":911,"name":"x","path":".github/workflows/release.yml","run_attempt":1,"head_branch":"main","status":"completed","conclusion":"success"},"repository":{"full_name":"o/r"}}`)
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "911", 1)
	if err != nil {
		t.Fatalf("lookup branch-push job: %v", err)
	}
	if job.ExternalRef == nil || job.ExternalRef.Ref != "main" {
		t.Fatalf("branch-push job ExternalRef.Ref = %+v, want ref main", job.ExternalRef)
	}
}

// TestWebhookWorkflowRunDispatchContext (issue #926): a workflow_dispatch
// delivery is release context when its own ref is version-style, or when a
// hub-dispatched ledger row (queued, run-id-less, version-style recorded
// ref, same workflow) correlates — and stays untracked when neither holds
// (never guessed from timing or the workflow name).
func TestWebhookWorkflowRunDispatchContext(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()

	// Seed a hub-dispatched ledger row the way GitHubActionsRunner.Dispatch
	// writes it: queued, no run id, version-style recorded ref.
	if _, err := jobs.CreateJob(ctx, &state.Job{
		Repo:   "o/r",
		Kind:   state.JobKindRelease,
		Status: state.JobStatusQueued,
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions",
			Workflow: "containers.yml",
			Ref:      "v1.2.3",
		},
	}); err != nil {
		t.Fatal(err)
	}

	// Ref-less dispatch delivery for the correlated workflow: the catch-all
	// applies through the ledger row's recorded ref.
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":950,"name":"containers","path":".github/workflows/containers.yml","run_attempt":1,"head_branch":"","status":"requested","event":"workflow_dispatch"},"repository":{"full_name":"o/r"}}`)
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "950", 1)
	if err != nil {
		t.Fatalf("lookup correlated dispatch job: %v", err)
	}
	if job.Kind != state.JobKindRelease {
		t.Fatalf("correlated dispatch job = kind %q, want release", job.Kind)
	}

	// Payload ref version-style: release context without any ledger row.
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":951,"name":"publish","path":".github/workflows/publish.yml","run_attempt":1,"head_branch":"v9.9.9","status":"requested","event":"workflow_dispatch"},"repository":{"full_name":"o/r"}}`)
	if job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "951", 1); err != nil {
		t.Fatalf("lookup tag-ref dispatch job: %v", err)
	} else if job.Kind != state.JobKindRelease {
		t.Fatalf("tag-ref dispatch job = kind %q, want release", job.Kind)
	}

	// No correlation and no ref: untracked (no row).
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":952,"name":"mystery","path":".github/workflows/mystery.yml","run_attempt":1,"head_branch":"","status":"requested","event":"workflow_dispatch"},"repository":{"full_name":"o/r"}}`)
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":953,"name":"containers","path":".github/workflows/containers.yml","run_attempt":1,"head_branch":"main","status":"requested","event":"workflow_dispatch"},"repository":{"full_name":"o/r"}}`)
	for _, id := range []string{"952", "953"} {
		if _, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", id, 1); err == nil {
			t.Fatalf("run %s must stay untracked, got a job row", id)
		}
	}
}

// TestWebhookWorkflowRunDispatchCorrelationGuards (issue #926 review):
// the ledger-row correlation behind a ref-less workflow_dispatch delivery
// must never pin the run to an arbitrary newest match — ambiguous candidates
// (different version-style refs) leave the delivery unclassified, and
// candidates committed after the run's own creation time are later
// dispatches, not this run's parent.
func TestWebhookWorkflowRunDispatchCorrelationGuards(t *testing.T) {
	t.Parallel()
	seedDispatchRow := func(ctx context.Context, t *testing.T, jobs state.JobStore, ref string, created time.Time) {
		t.Helper()
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo:      "o/r",
			Kind:      state.JobKindRelease,
			Status:    state.JobStatusQueued,
			CreatedAt: created,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions",
				Workflow: "containers.yml",
				Ref:      ref,
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	// dispatchBody is a ref-less workflow_dispatch delivery for the
	// correlated workflow, with an explicit run creation time.
	dispatchBody := func(runID int, created string) string {
		return `{"action":"requested","workflow_run":{"id":` + strconv.Itoa(runID) +
			`,"name":"containers","path":".github/workflows/containers.yml",` +
			`"run_attempt":1,"head_branch":"","status":"requested","event":"workflow_dispatch",` +
			`"created_at":"` + created + `"},"repository":{"full_name":"o/r"}}`
	}
	created := time.Now().UTC()

	t.Run("ambiguous candidates stay unclassified", func(t *testing.T) {
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()
		// Two outstanding queued rows for the same repo+workflow with
		// different version-style refs: indistinguishable — newest-wins
		// would mis-pin one cut to the other's tag.
		seedDispatchRow(ctx, t, jobs, "v1.2.3", created.Add(-time.Minute))
		seedDispatchRow(ctx, t, jobs, "v2.0.0", created)
		postWorkflowRun(t, srv, dispatchBody(960, created.Add(-30*time.Second).Format(time.RFC3339)))
		if _, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "960", 1); err == nil {
			t.Fatal("ambiguous dispatch correlation must stay untracked, got a job row")
		}
	})

	t.Run("same-ref candidates still correlate", func(t *testing.T) {
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()
		// Duplicate rows for one ref resolve unambiguously: the delivery
		// is release context via that ref.
		seedDispatchRow(ctx, t, jobs, "v1.2.3", created.Add(-time.Minute))
		seedDispatchRow(ctx, t, jobs, "v1.2.3", created)
		postWorkflowRun(t, srv, dispatchBody(961, created.Format(time.RFC3339)))
		job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "961", 1)
		if err != nil {
			t.Fatalf("same-ref dispatch correlation: %v", err)
		}
		if job.Kind != state.JobKindRelease {
			t.Fatalf("same-ref correlated dispatch job = kind %q, want release", job.Kind)
		}
	})

	t.Run("ledger row after the run does not correlate", func(t *testing.T) {
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()
		// The delivery's run was created an hour ago; the only candidate
		// ledger row was committed since (a later dispatch). It is not this
		// run's parent, so the delivery stays untracked.
		seedDispatchRow(ctx, t, jobs, "v3.0.0", created)
		postWorkflowRun(t, srv, dispatchBody(962, created.Add(-time.Hour).Format(time.RFC3339)))
		if _, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "962", 1); err == nil {
			t.Fatal("post-run ledger row must not correlate, got a job row")
		}
		// The same candidate correlates a run created after it.
		postWorkflowRun(t, srv, dispatchBody(963, created.Add(time.Minute).Format(time.RFC3339)))
		job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "963", 1)
		if err != nil {
			t.Fatalf("pre-run ledger row correlation: %v", err)
		}
		if job.Kind != state.JobKindRelease {
			t.Fatalf("time-bounded dispatch job = kind %q, want release", job.Kind)
		}
	})

	t.Run("tag recorded on the Tag field correlates", func(t *testing.T) {
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()
		// The dispatch-cut shape (issue #933): the cut tag rides on
		// ExternalRef.Tag while Ref keeps the dispatch ref (main). The
		// correlation reads the Tag and the delivery enters release context.
		if _, err := jobs.CreateJob(ctx, &state.Job{
			Repo:      "o/r",
			Kind:      state.JobKindRelease,
			Status:    state.JobStatusQueued,
			CreatedAt: created.Add(-time.Minute),
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions",
				Workflow: "containers.yml",
				Ref:      "main",
				Tag:      "v1.2.3",
			},
		}); err != nil {
			t.Fatal(err)
		}
		postWorkflowRun(t, srv, dispatchBody(964, created.Format(time.RFC3339)))
		job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "964", 1)
		if err != nil {
			t.Fatalf("Tag-field dispatch correlation: %v", err)
		}
		if job.Kind != state.JobKindRelease {
			t.Fatalf("Tag-field correlated dispatch job = kind %q, want release", job.Kind)
		}
	})

	t.Run("name-only delivery cannot pin an unrelated queued row", func(t *testing.T) {
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		ctx := context.Background()
		// The workflow filter is mandatory (issue #933): a delivery with no
		// path (name "publish" instead) must never pin the repo's only
		// outstanding queued version-ref row for a DIFFERENT workflow
		// (containers.yml) — before the filter was mandatory, the empty
		// delivery target skipped the comparison and pinned it.
		seedDispatchRow(ctx, t, jobs, "v1.2.3", created.Add(-time.Minute))
		nameOnlyBody := `{"action":"requested","workflow_run":{"id":965,` +
			`"name":"publish","run_attempt":1,"head_branch":"","status":"requested",` +
			`"event":"workflow_dispatch","created_at":"` + created.Format(time.RFC3339) +
			`"},"repository":{"full_name":"o/r"}}`
		postWorkflowRun(t, srv, nameOnlyBody)
		if _, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "965", 1); err == nil {
			t.Fatal("a name-only delivery must not pin an unrelated queued row, got a job row")
		}
	})
}

// TestWebhookWorkflowRunAdoptsDispatchPlaceholder covers the issue #933
// placeholder link: a workflow_dispatch delivery that matches exactly one
// outstanding queued, run-id-less placeholder for the same repo+workflow
// adopts it (the delivery's run id is stamped onto the placeholder), so the
// row stays a single one across deliveries instead of a phantom queued row
// beside a separate webhook row. Later deliveries upsert the adopted row;
// the dispatch-recorded metadata (Ref, Tag) survives.
func TestWebhookWorkflowRunAdoptsDispatchPlaceholder(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()
	now := time.Now().UTC()
	seeded, err := jobs.CreateJob(ctx, &state.Job{
		Repo:      "o/r",
		Kind:      state.JobKindRelease,
		Status:    state.JobStatusQueued,
		CreatedAt: now.Add(-time.Minute),
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions",
			Workflow: "release.yml",
			Ref:      "trunk",
			Tag:      "v1.2.3",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The queued delivery for the dispatched run: adopts the placeholder.
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":970,"name":"Release",`+
		`"path":".github/workflows/release.yml","run_attempt":1,"head_branch":"trunk",`+
		`"status":"requested","event":"workflow_dispatch","created_at":"`+now.Format(time.RFC3339)+
		`"},"repository":{"full_name":"o/r"}}`)
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "970", 1)
	if err != nil {
		t.Fatalf("the queued delivery did not adopt the placeholder: %v", err)
	}
	if job.ID != seeded.ID {
		t.Fatalf("run 970 resolved to job %s, want the seeded placeholder %s", job.ID, seeded.ID)
	}
	if job.Status != state.JobStatusQueued {
		t.Fatalf("adopted job status = %q, want queued", job.Status)
	}
	if job.ExternalRef == nil || job.ExternalRef.Ref != "trunk" || job.ExternalRef.Tag != "v1.2.3" {
		t.Fatalf("adoption lost the dispatch metadata: %+v", job.ExternalRef)
	}
	// Issue #945: the adopting delivery's run creation time is recorded on
	// the row so a mis-attributed adoption is diagnosable.
	if job.ExternalRef == nil || job.ExternalRef.AdoptedAt != now.Format(time.RFC3339) {
		t.Fatalf("adopted job AdoptedAt = %q, want the delivery timestamp %q", job.ExternalRef.AdoptedAt, now.Format(time.RFC3339))
	}
	// No phantom row beside the adopted one: the repo still holds exactly
	// one ledger row, and the run owns exactly that row.
	all, err := jobs.ListJobsByRepo(ctx, "o/r", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 || all[0].ID != seeded.ID {
		t.Fatalf("repo holds %d job rows after adoption, want exactly the adopted placeholder", len(all))
	}
	// A later delivery upserts the same row (terminal status + conclusion).
	postWorkflowRun(t, srv, `{"action":"completed","workflow_run":{"id":970,"name":"Release",`+
		`"path":".github/workflows/release.yml","run_attempt":1,"head_branch":"trunk",`+
		`"status":"completed","conclusion":"success"},"repository":{"full_name":"o/r"}}`)
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "970", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.ID != seeded.ID || job.Status != state.JobStatusSucceeded || job.Conclusion != "success" {
		t.Fatalf("later delivery = job %s %q/%q, want the adopted row succeeded/success", job.ID, job.Status, job.Conclusion)
	}
	rows, err := jobs.ListJobsByRun(ctx, "github_actions", "o/r", "970")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("run 970 owns %d rows, want the single adopted row (no reaper phantom)", len(rows))
	}
}

// TestWebhookWorkflowRunAdoptsPlaceholderRefGuard covers the issue #933
// re-review tightening: a workflow_dispatch delivery that carries a
// non-empty head_branch never adopts a placeholder recorded on a *different*
// ref — an unrelated manual dispatch of the same workflow (an operator
// hotfix from the GitHub UI, no hub ledger row) cannot bind an outstanding
// cut placeholder to its run and become tag-attributable evidence for the
// wrong release. A ref-less delivery (the ordinary ref-less hub dispatch
// shape) is unaffected: the filter only applies when the payload carries a
// ref, so the normal adoption path keeps working.
func TestWebhookWorkflowRunAdoptsPlaceholderRefGuard(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()
	now := time.Now().UTC()
	seeded, err := jobs.CreateJob(ctx, &state.Job{
		Repo:      "o/r",
		Kind:      state.JobKindRelease,
		Status:    state.JobStatusQueued,
		CreatedAt: now.Add(-time.Minute),
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions",
			Workflow: "release.yml",
			Ref:      "trunk",
			Tag:      "v1.2.3",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Unrelated manual dispatch of release.yml on a different ref, delivered
	// before the cut's own run: the placeholder must not be stamped.
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":971,"name":"Release",`+
		`"path":".github/workflows/release.yml","run_attempt":1,"head_branch":"hotfix-branch",`+
		`"status":"requested","event":"workflow_dispatch","created_at":"`+now.Format(time.RFC3339)+
		`"},"repository":{"full_name":"o/r"}}`)
	fresh, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "971", 1)
	if err != nil {
		t.Fatalf("mismatched-ref delivery created no row of its own: %v", err)
	}
	if fresh.ID == seeded.ID {
		t.Fatal("the mismatched-ref delivery adopted the placeholder: it must stay a separate row")
	}
	all, err := jobs.ListJobsByRepo(ctx, "o/r", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range all {
		if j.ID == seeded.ID && (j.ExternalRef == nil || j.ExternalRef.RunID != "") {
			t.Fatalf("placeholder was adopted by the mismatched-ref delivery: %+v", j.ExternalRef)
		}
	}
	// The cut's own ref-less delivery still adopts the placeholder (the
	// filter only applies when the payload carries a ref).
	postWorkflowRun(t, srv, `{"action":"requested","workflow_run":{"id":972,"name":"Release",`+
		`"path":".github/workflows/release.yml","run_attempt":1,`+
		`"status":"requested","event":"workflow_dispatch","created_at":"`+now.Format(time.RFC3339)+
		`"},"repository":{"full_name":"o/r"}}`)
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "972", 1)
	if err != nil {
		t.Fatalf("the ref-less delivery did not adopt the placeholder: %v", err)
	}
	if job.ID != seeded.ID || job.ExternalRef == nil || job.ExternalRef.Tag != "v1.2.3" {
		t.Fatalf("ref-less adoption = job %s %+v, want the seeded placeholder with its Tag", job.ID, job.ExternalRef)
	}
}

// TestWebhookWorkflowRunAdoptsDispatchEvidenceGuard covers the issue #945
// hardening of the #933 adoption heuristic: a lone candidate is not enough
// to stamp a placeholder — the delivery must carry evidence that identifies
// its run. Two dispatches of the same workflow+ref (a manual re-cut of a
// cut tag from the GitHub UI, a ref-less delivery whose head-sha
// contradicts the placeholder's) never adopt, two outstanding candidates
// leave the placeholder unadopted (logged, never guessed), and matching
// head-sha evidence adopts with the delivery timestamp recorded.
func TestWebhookWorkflowRunAdoptsDispatchEvidenceGuard(t *testing.T) {
	t.Parallel()
	seedPlaceholder := func(t *testing.T, jobs state.JobStore, ref, tag, headSHA string, created time.Time) *state.Job {
		t.Helper()
		job, err := jobs.CreateJob(context.Background(), &state.Job{
			Repo:      "o/r",
			Kind:      state.JobKindRelease,
			Status:    state.JobStatusQueued,
			CreatedAt: created,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions",
				Workflow: "release.yml",
				Ref:      ref,
				Tag:      tag,
				HeadSHA:  headSHA,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	dispatchBody := func(runID int, headBranch, headSHA string, created time.Time) string {
		return `{"action":"requested","workflow_run":{"id":` + strconv.Itoa(runID) +
			`,"name":"Release","path":".github/workflows/release.yml",` +
			`"run_attempt":1,"head_branch":"` + headBranch + `","head_sha":"` + headSHA + `",` +
			`"status":"requested","event":"workflow_dispatch","created_at":"` + created.Format(time.RFC3339) +
			`"},"repository":{"full_name":"o/r"}}`
	}
	unadopted := func(t *testing.T, jobs state.JobStore, seeded *state.Job) {
		t.Helper()
		fresh, err := jobs.GetJob(context.Background(), seeded.ID)
		if err != nil {
			t.Fatal(err)
		}
		if fresh.ExternalRef != nil && fresh.ExternalRef.RunID != "" {
			t.Fatalf("placeholder was adopted: %+v", fresh.ExternalRef)
		}
	}

	t.Run("same-workflow same-ref manual dispatch does not adopt", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		now := time.Now().UTC()
		// The cut's placeholder, committed an hour ago, dispatch ref "trunk".
		seeded := seedPlaceholder(t, jobs, "trunk", "v1.2.3", "", now.Add(-time.Hour))
		// A manual dispatch of the same workflow on the same ref, delivered
		// an hour after the placeholder: it cannot be the placeholder's run
		// (the hub committed the row at dispatch time, ~at the run's
		// creation), so the adoption is refused and the delivery gets its own
		// row at best.
		postWorkflowRun(t, srv, dispatchBody(975, "trunk", "", now))
		unadopted(t, jobs, seeded)
	})

	t.Run("ref-less delivery with contradicting head-sha does not adopt", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		now := time.Now().UTC()
		seeded := seedPlaceholder(t, jobs, "", "v1.2.3", "aaa111", now.Add(-time.Minute))
		// Ref-less delivery (the ordinary hub dispatch shape) whose head-sha
		// contradicts the placeholder's recorded head-sha: different runs of
		// the same workflow — never adopts.
		postWorkflowRun(t, srv, dispatchBody(976, "", "bbb222", now))
		unadopted(t, jobs, seeded)
		fresh, err := jobs.LookupByExternalRef(context.Background(), "github_actions", "o/r", "976", 1)
		if err != nil || fresh.ID == seeded.ID {
			t.Fatalf("ref-less delivery = job %v (err %v), want its own row", fresh.ID, err)
		}
	})

	t.Run("matching head-sha adopts and stamps the delivery timestamp", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		now := time.Now().UTC()
		seeded := seedPlaceholder(t, jobs, "", "v1.2.3", "aaa111", now.Add(-time.Minute))
		postWorkflowRun(t, srv, dispatchBody(977, "", "aaa111", now))
		job, err := jobs.LookupByExternalRef(context.Background(), "github_actions", "o/r", "977", 1)
		if err != nil {
			t.Fatalf("the matching-head-sha delivery did not adopt the placeholder: %v", err)
		}
		if job.ID != seeded.ID {
			t.Fatalf("run 977 resolved to job %s, want the seeded placeholder %s", job.ID, seeded.ID)
		}
		if job.ExternalRef == nil || job.ExternalRef.RunID != "977" || job.ExternalRef.AdoptedAt != now.Format(time.RFC3339) {
			t.Fatalf("adoption record = %+v, want run 977 adopted at %s", job.ExternalRef, now.Format(time.RFC3339))
		}
	})

	t.Run("two outstanding candidates leave the placeholder unadopted", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		srv := newJobWebhookEnv(t, jobs, nil)
		now := time.Now().UTC()
		first := seedPlaceholder(t, jobs, "", "v1.2.3", "", now.Add(-time.Minute))
		second := seedPlaceholder(t, jobs, "", "v1.2.3", "", now)
		// Ref-less delivery, no sha evidence, two indistinguishable
		// outstanding placeholders: the adoption stays refused (logged) and
		// the delivery resolves its own row through the tag correlation.
		postWorkflowRun(t, srv, dispatchBody(978, "", "", now))
		unadopted(t, jobs, first)
		unadopted(t, jobs, second)
		if _, err := jobs.LookupByExternalRef(context.Background(), "github_actions", "o/r", "978", 1); err != nil {
			t.Fatalf("the ambiguous delivery lost its own row: %v", err)
		}
	})
}

// TestWebhookWorkflowRunSkippedRuns covers the gated no-op handling
// (issue #822): a completed/skipped delivery with no prior lifecycle
// observation creates no Job row, while skipped/neutral completions of an
// existing row end as the non-failure cancelled status (never failed).
func TestWebhookWorkflowRunSkippedRuns(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()

	// Gated no-op: a completed/skipped delivery for a run whose queued /
	// in_progress deliveries were never ingested drops without a row.
	postWorkflowRun(t, srv, workflowRunBody("completed", "skipped", 200, 1))
	if all, err := jobs.ListJobsByRun(ctx, "github_actions", "o/r", "200"); err != nil || len(all) != 0 {
		t.Fatalf("skipped no-op run created %d jobs (err %v), want 0", len(all), err)
	}

	// Existing queued placeholder + completed/neutral: the row ends as
	// cancelled (non-failure), with the conclusion stamped.
	postWorkflowRun(t, srv, workflowRunBody("requested", "", 201, 1))
	postWorkflowRun(t, srv, workflowRunBody("completed", "neutral", 201, 1))
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "201", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusCancelled {
		t.Fatalf("job after completed(neutral) = status %q, want cancelled", job.Status)
	}
	if job.Conclusion != "neutral" || job.EndedAt == nil {
		t.Fatalf("job after completed(neutral): conclusion %q ended %v, want neutral/stamped", job.Conclusion, job.EndedAt)
	}

	// Existing row + completed/skipped: same non-failure terminal, never failed.
	postWorkflowRun(t, srv, workflowRunBody("in_progress", "", 202, 1))
	postWorkflowRun(t, srv, workflowRunBody("completed", "skipped", 202, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "202", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusCancelled || job.Conclusion != "skipped" {
		t.Fatalf("job after completed(skipped) = status %q conclusion %q, want cancelled/skipped", job.Status, job.Conclusion)
	}
}

// TestWebhookWorkflowRunJobFailOpen verifies the nil-JobStore path: the
// delivery is acknowledged 200 and nothing else changes (local DirStore /
// dev mode).
func TestWebhookWorkflowRunJobFailOpen(t *testing.T) {
	t.Parallel()
	srv := newJobWebhookEnv(t, nil, nil)
	postWorkflowRun(t, srv, workflowRunBody("completed", "success", 42, 1))
}

// ---------- Archive enrichment ----------

// postArchive drives POST /internal/archive with the standard review-session
// payload (repo wrossmorrow/k8s-agents, run_id 987654321) and requires 200.
func postArchive(t *testing.T, srv *hub.Server, extra map[string]any) {
	t.Helper()
	req := buildArchiveRequest(t, "sink-token", extra)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /internal/archive = %d: %s", rec.Code, rec.Body.String())
	}
}

// seedJob inserts a running job row for the archive enrichment tests.
func seedJob(t *testing.T, jobs state.JobStore, runID string, attempt int) *state.Job {
	t.Helper()
	now := time.Now().UTC()
	seed := &state.Job{
		Repo:   "wrossmorrow/k8s-agents",
		Kind:   state.JobKindReview,
		Status: state.JobStatusRunning,
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions",
			RunID:    runID,
			Attempt:  attempt,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	job, err := jobs.UpsertByExternalRef(context.Background(), seed,
		func(existing, incoming *state.Job) (*state.Job, error) {
			if existing == nil {
				return incoming, nil
			}
			return existing, nil
		})
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// TestArchiveEnrichesJobRow drives POST /internal/archive over seeded job
// rows and asserts the session linkage + verdict enrichment, the
// latest-attempt fallback, the verdict-less failure derivation, and the
// fail-open paths.
func TestArchiveEnrichesJobRow(t *testing.T) {
	t.Parallel()
	t.Run("verdict from archive", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		// Seed attempt 3 only: the archive payload carries no run_attempt,
		// so enrichment must fall back to the latest attempt.
		seeded := seedJob(t, jobs, "987654321", 3)
		srv := hub.NewServer(hub.Config{
			Store:            newStore(t),
			ArchiveSinkToken: "sink-token",
			Jobs:             jobs,
		})
		postArchive(t, srv, nil)
		job, err := jobs.GetJob(context.Background(), seeded.ID)
		if err != nil {
			t.Fatal(err)
		}
		if job.SessionID != "ar-review-1234" {
			t.Fatalf("job SessionID = %q, want ar-review-1234", job.SessionID)
		}
		if job.Conclusion != "REQUEST_CHANGES" {
			t.Fatalf("job Conclusion = %q, want REQUEST_CHANGES", job.Conclusion)
		}
		if job.Status != state.JobStatusRunning {
			t.Fatalf("job Status = %q, want the untouched running status", job.Status)
		}
	})
	t.Run("exact attempt enrichment when run_attempt is set", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		seedJob(t, jobs, "987654321", 1)
		seedJob(t, jobs, "987654321", 2)
		srv := hub.NewServer(hub.Config{
			Store:            newStore(t),
			ArchiveSinkToken: "sink-token",
			Jobs:             jobs,
		})
		// The archive names attempt 1: enrichment must stamp the attempt-1
		// row even though an attempt-2 (latest) row exists.
		postArchive(t, srv, map[string]any{"run_attempt": 1})
		ctx := context.Background()
		first, err := jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		if first.SessionID != "ar-review-1234" || first.Conclusion != "REQUEST_CHANGES" {
			t.Fatalf("attempt-1 job session/conclusion = %q/%q, want ar-review-1234/REQUEST_CHANGES", first.SessionID, first.Conclusion)
		}
		// Re-fetch the attempt-2 row: the store hands out detached copies on
		// every read, so a seed-time snapshot cannot observe a later stamp.
		second, err := jobs.LookupByExternalRef(ctx, "github_actions", "wrossmorrow/k8s-agents", "987654321", 2)
		if err != nil {
			t.Fatal(err)
		}
		if second.SessionID != "" || second.Conclusion != "" {
			t.Fatalf("attempt-2 job stamped with session/conclusion %q/%q, want empty", second.SessionID, second.Conclusion)
		}
	})
	t.Run("failure derivation without verdict", func(t *testing.T) {
		t.Parallel()
		jobs := state.NewMemoryJobStore()
		seeded := seedJob(t, jobs, "987654321", 1)
		srv := hub.NewServer(hub.Config{
			Store:            newStore(t),
			ArchiveSinkToken: "sink-token",
			Jobs:             jobs,
		})
		postArchive(t, srv, map[string]any{"verdict": "", "error": "boom", "exit_code": 1})
		job, err := jobs.GetJob(context.Background(), seeded.ID)
		if err != nil {
			t.Fatal(err)
		}
		// The failure reason lands on Error (not Summary), and the default
		// plain-text transcript carries no structured agent-response summary.
		if job.Conclusion != "failure" || job.Error != "boom" || job.Summary != "" {
			t.Fatalf("job conclusion/error/summary = %q/%q/%q, want failure/boom/empty", job.Conclusion, job.Error, job.Summary)
		}
	})
	t.Run("fail-open without job store or matching run", func(t *testing.T) {
		t.Parallel()
		// No Jobs store: the archive still succeeds.
		srv := hub.NewServer(hub.Config{
			Store:            newStore(t),
			ArchiveSinkToken: "sink-token",
		})
		postArchive(t, srv, nil)
		// With a store but no matching run id: still 200, no row touched.
		jobs := state.NewMemoryJobStore()
		srv2 := hub.NewServer(hub.Config{
			Store:            newStore(t),
			ArchiveSinkToken: "sink-token",
			Jobs:             jobs,
		})
		postArchive(t, srv2, nil)
		if all, err := jobs.ListJobsByRepo(context.Background(), "wrossmorrow/k8s-agents", 10); err != nil || len(all) != 0 {
			t.Fatalf("unmatched archive created %d jobs (err %v), want 0", len(all), err)
		}
	})
}

// ---------- Structured summary / error split (issue #825) ----------

// postArchiveWithTranscript is postArchive with a custom transcript JSONL:
// the archived final assistant message is whatever the test supplies.
func postArchiveWithTranscript(t *testing.T, srv *hub.Server, extra map[string]any, transcriptJSONL string) {
	t.Helper()
	req := buildArchiveRequestWithSessionIDAndTranscript(t, "sink-token", "ar-review-1234", extra, transcriptJSONL)
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /internal/archive = %d: %s", rec.Code, rec.Body.String())
	}
}

// assistantMessage builds one pi transcript record with the given assistant
// message text (properly JSON-escaped).
func assistantMessage(text string) string {
	line, err := json.Marshal(map[string]any{
		"type":    "message",
		"message": map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": text}}},
	})
	if err != nil {
		panic(err)
	}
	return string(line) + "\n"
}

// TestArchiveJobSummaryAndError drives the archive-enrichment Summary/Error
// split (issue #825): Job.Summary carries the parsed "summary" of the final
// assistant message's structured agent response (review verdict or author
// status shapes, bare or fenced), while Job.Error carries meta.Error; every
// non-structured transcript fails open to an empty Summary.
func TestArchiveJobSummaryAndError(t *testing.T) {
	t.Parallel()
	enrichEnv := func(t *testing.T) (*hub.Server, state.JobStore) {
		t.Helper()
		jobs := state.NewMemoryJobStore()
		seedJob(t, jobs, "987654321", 1)
		return hub.NewServer(hub.Config{
			Store:            newStore(t),
			ArchiveSinkToken: "sink-token",
			Jobs:             jobs,
		}), jobs
	}
	latestJob := func(t *testing.T, jobs state.JobStore) *state.Job {
		t.Helper()
		job, err := jobs.LookupByExternalRef(context.Background(), "github_actions", "wrossmorrow/k8s-agents", "987654321", 1)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}

	cases := []struct {
		name       string
		extra      map[string]any
		transcript string
		wantSum    string
		wantErr    string
	}{
		{
			name:       "review verdict summary",
			transcript: assistantMessage(`{"verdict":"APPROVE","summary":"Clean diff, one nit"}`),
			wantSum:    "Clean diff, one nit",
		},
		{
			name:       "author status summary",
			transcript: assistantMessage(`{"status":"COMPLETED","summary":"PR ready for review"}`),
			wantSum:    "PR ready for review",
		},
		{
			name:       "fenced json summary with prose",
			transcript: assistantMessage("Here is my review:\n```json\n{\"verdict\":\"REQUEST_CHANGES\",\"summary\":\"Two bugs found\"}\n```"),
			wantSum:    "Two bugs found",
		},
		{
			name:       "error without structured summary",
			extra:      map[string]any{"error": "boom", "verdict": "", "exit_code": 1},
			transcript: assistantMessage("Found 2 issues."),
			wantErr:    "boom",
		},
		{
			name:       "summary without verdict or status key",
			transcript: assistantMessage(`{"summary":"no verdict here"}`),
		},
		{
			name:       "plain text final message",
			transcript: assistantMessage("All done."),
			wantErr:    "timeout",
			extra:      map[string]any{"error": "timeout", "verdict": "", "exit_code": 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, jobs := enrichEnv(t)
			postArchiveWithTranscript(t, srv, tc.extra, tc.transcript)
			job := latestJob(t, jobs)
			if job.Summary != tc.wantSum {
				t.Fatalf("job Summary = %q, want %q", job.Summary, tc.wantSum)
			}
			if job.Error != tc.wantErr {
				t.Fatalf("job Error = %q, want %q", job.Error, tc.wantErr)
			}
		})
	}

	t.Run("summary capped on a rune boundary", func(t *testing.T) {
		t.Parallel()
		srv, jobs := enrichEnv(t)
		long := strings.Repeat("\u00e9", 3000) // 3000 two-byte runes = 6000 bytes
		postArchiveWithTranscript(t, srv, nil, assistantMessage(`{"verdict":"APPROVE","summary":"`+long+`"}`))
		job := latestJob(t, jobs)
		if len(job.Summary) != 2<<10 {
			t.Fatalf("job Summary length = %d, want %d", len(job.Summary), 2<<10)
		}
		if utf8.RuneCountInString(job.Summary) != (2<<10)/2 {
			t.Fatalf("capped Summary split a rune: %q", job.Summary)
		}
	})
}

// ---------- Stale queued-job reaper (issue #831) ----------

// TestStaleQueuedJobReaper drives ReapStaleQueuedJobs: a queued Job row
// with no lifecycle observation past the grace window (the out-of-order
// webhook failure mode where the run's terminal observation was consumed
// by a vetoed create) ends cancelled with the distinguishing stale_queued
// conclusion and an end time, while rows inside the window and rows past
// queued are untouched. A second sweep is a no-op, a provisional
// session-outcome conclusion (archive enrichment) is retired to the marker
// while an authoritative verdict conclusion is preserved, and a nil
// JobStore fails open.
func TestStaleQueuedJobReaper(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	ctx := context.Background()
	now := time.Now().UTC()
	seed := func(runID string, status state.JobStatus, updated time.Time) *state.Job {
		job, err := jobs.CreateJob(ctx, &state.Job{
			Repo:   "o/r",
			Kind:   state.JobKindReview,
			Status: status,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions", RunID: runID, Attempt: 1,
			},
			CreatedAt: updated.Add(-time.Hour),
			UpdatedAt: updated,
		})
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	stale := seed("777", state.JobStatusQueued, now.Add(-time.Hour))
	fresh := seed("778", state.JobStatusQueued, now)
	running := seed("779", state.JobStatusRunning, now.Add(-time.Hour))

	srv := hub.NewServer(hub.Config{Store: newStore(t), Jobs: jobs})
	n, err := srv.ReapStaleQueuedJobs(ctx)
	if err != nil || n != 1 {
		t.Fatalf("ReapStaleQueuedJobs = (%d, %v), want (1, nil)", n, err)
	}
	got, err := jobs.GetJob(ctx, stale.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != state.JobStatusCancelled || got.Conclusion != "stale_queued" || got.EndedAt == nil {
		t.Fatalf("reaped job = status %q conclusion %q ended %v, want cancelled/stale_queued/stamped",
			got.Status, got.Conclusion, got.EndedAt)
	}
	// Rows inside the grace window and rows past queued are untouched.
	if freshGot, err := jobs.GetJob(ctx, fresh.ID); err != nil || freshGot.Status != state.JobStatusQueued {
		t.Fatalf("fresh queued job = %+v (err %v), want untouched queued", freshGot, err)
	}
	if runGot, err := jobs.GetJob(ctx, running.ID); err != nil || runGot.Status != state.JobStatusRunning {
		t.Fatalf("running job = %+v (err %v), want untouched running", runGot, err)
	}

	// Second sweep: nothing stale remains.
	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 0 {
		t.Fatalf("second ReapStaleQueuedJobs = (%d, %v), want (0, nil)", n, err)
	}

	// A provisional session-outcome conclusion (archive enrichment that
	// landed on the queued row) is retired to the marker like an empty
	// conclusion — the row stays re-openable — while an authoritative
	// verdict conclusion is preserved as-is. The verdict-preserved shape is
	// deliberately terminal (state.JobIsStaleReaped keys on the marker
	// alone): a cancelled verdict row is indistinguishable from a genuine
	// webhook terminal delivery on a verdict-bearing row.
	sessionOutcome, err := jobs.CreateJob(ctx, &state.Job{
		Repo:       "o/r",
		Kind:       state.JobKindReview,
		Status:     state.JobStatusQueued,
		Conclusion: "success",
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions", RunID: "780", Attempt: 1,
		},
		CreatedAt: now.Add(-2 * time.Hour),
		UpdatedAt: now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	verdictRow, err := jobs.CreateJob(ctx, &state.Job{
		Repo:       "o/r",
		Kind:       state.JobKindReview,
		Status:     state.JobStatusQueued,
		Conclusion: "APPROVE",
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions", RunID: "781", Attempt: 1,
		},
		CreatedAt: now.Add(-2 * time.Hour),
		UpdatedAt: now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 2 {
		t.Fatalf("third ReapStaleQueuedJobs = (%d, %v), want (2, nil)", n, err)
	}
	sessionGot, err := jobs.GetJob(ctx, sessionOutcome.ID)
	if err != nil {
		t.Fatal(err)
	}
	if sessionGot.Status != state.JobStatusCancelled || sessionGot.Conclusion != "stale_queued" {
		t.Fatalf("reaped enriched job = status %q conclusion %q, want cancelled/stale_queued (provisional outcome retired to the marker)",
			sessionGot.Status, sessionGot.Conclusion)
	}
	verdictGot, err := jobs.GetJob(ctx, verdictRow.ID)
	if err != nil {
		t.Fatal(err)
	}
	if verdictGot.Status != state.JobStatusCancelled || verdictGot.Conclusion != "APPROVE" || state.JobIsStaleReaped(verdictGot) {
		t.Fatalf("reaped verdict job = status %q conclusion %q (reaped %v), want cancelled/APPROVE (verdict preserved, terminal — not reaper-reopenable)",
			verdictGot.Status, verdictGot.Conclusion, state.JobIsStaleReaped(verdictGot))
	}

	// Fail-open: no JobStore configured, the sweep is a no-op.
	nilSrv := hub.NewServer(hub.Config{Store: newStore(t)})
	if n, err := nilSrv.ReapStaleQueuedJobs(ctx); err != nil || n != 0 {
		t.Fatalf("nil-store ReapStaleQueuedJobs = (%d, %v), want (0, nil)", n, err)
	}
}

// TestStaleQueuedReaperLateDeliveryReopens covers the issue #831 review
// finding: a reaper cancellation is a provisional close, not a terminal
// observation. A genuinely long-queued run whose lifecycle deliveries land
// after the 30m reap must re-open the row: a late completed delivery records
// the run's real status/conclusion (even failure — never a permanently
// misreported cancelled/stale_queued row), a late non-terminal delivery
// re-opens the run with the provisional marker retired, a late
// completed/skipped delivery replaces the marker with the real skipped
// outcome, and a verdict conclusion survives the reaper as an immutable
// terminal observation (the reaper preserves it; provisionalness is keyed
// on the marker alone, so no late delivery can re-open the row).
func TestStaleQueuedReaperLateDeliveryReopens(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	srv := newJobWebhookEnv(t, jobs, nil)
	ctx := context.Background()

	seedStale := func(runID int) {
		job, err := jobs.CreateJob(ctx, &state.Job{
			Repo:   "o/r",
			Kind:   state.JobKindReview,
			Status: state.JobStatusQueued,
			ExternalRef: &state.JobExternalRef{
				Provider: "github_actions", RunID: strconv.Itoa(runID), Attempt: 1,
			},
			CreatedAt: time.Now().UTC().Add(-time.Hour),
			UpdatedAt: time.Now().UTC().Add(-time.Hour),
		})
		if err != nil {
			t.Fatal(err)
		}
		if job.Status != state.JobStatusQueued {
			t.Fatalf("seed job status = %q", job.Status)
		}
	}

	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 0 {
		t.Fatalf("ReapStaleQueuedJobs on empty store = (%d, %v), want (0, nil)", n, err)
	}

	// A late completed/failure delivery re-opens the reaped row with the
	// run's real outcome: failed/failure, not cancelled/stale_queued.
	seedStale(400)
	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 1 {
		t.Fatalf("ReapStaleQueuedJobs = (%d, %v), want (1, nil)", n, err)
	}
	postWorkflowRun(t, srv, workflowRunBody("completed", "failure", 400, 1))
	job, err := jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "400", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusFailed || job.Conclusion != "failure" || job.EndedAt == nil {
		t.Fatalf("re-opened job = status %q conclusion %q ended %v, want failed/failure/stamped",
			job.Status, job.Conclusion, job.EndedAt)
	}

	// A late in_progress delivery re-opens the run to running with the
	// provisional marker retired (ended_at cleared) — the terminal webhook
	// can still land afterwards.
	seedStale(401)
	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 1 {
		t.Fatalf("ReapStaleQueuedJobs = (%d, %v), want (1, nil)", n, err)
	}
	postWorkflowRun(t, srv, workflowRunBody("in_progress", "", 401, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "401", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusRunning || job.Conclusion != "" || job.EndedAt != nil {
		t.Fatalf("re-opened job = status %q conclusion %q ended %v, want running/empty/nil",
			job.Status, job.Conclusion, job.EndedAt)
	}
	// ... and the terminal delivery then completes the reopened row.
	postWorkflowRun(t, srv, workflowRunBody("completed", "success", 401, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "401", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusSucceeded || job.Conclusion != "success" || job.EndedAt == nil {
		t.Fatalf("re-opened job after completion = status %q conclusion %q, want succeeded/success",
			job.Status, job.Conclusion)
	}

	// A late completed/skipped delivery replaces the marker with the real
	// skipped outcome (a non-failure terminal, never stale_queued).
	seedStale(402)
	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 1 {
		t.Fatalf("ReapStaleQueuedJobs = (%d, %v), want (1, nil)", n, err)
	}
	postWorkflowRun(t, srv, workflowRunBody("completed", "skipped", 402, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "402", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusCancelled || job.Conclusion != "skipped" {
		t.Fatalf("re-opened job = status %q conclusion %q, want cancelled/skipped",
			job.Status, job.Conclusion)
	}

	// A verdict conclusion survives the reaper (authoritative) and the row
	// stays terminal: a cancelled verdict row is indistinguishable from a
	// genuine webhook terminal delivery on a verdict-bearing row, so no
	// late delivery re-opens it — the monotonic guard refuses the upsert
	// and the verdict stays.
	if _, err := jobs.CreateJob(ctx, &state.Job{
		Repo:       "o/r",
		Kind:       state.JobKindReview,
		Status:     state.JobStatusQueued,
		Conclusion: "APPROVE",
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions", RunID: "403", Attempt: 1,
		},
		CreatedAt: time.Now().UTC().Add(-time.Hour),
		UpdatedAt: time.Now().UTC().Add(-time.Hour),
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := srv.ReapStaleQueuedJobs(ctx); err != nil || n != 1 {
		t.Fatalf("ReapStaleQueuedJobs = (%d, %v), want (1, nil)", n, err)
	}
	postWorkflowRun(t, srv, workflowRunBody("completed", "success", 403, 1))
	job, err = jobs.LookupByExternalRef(ctx, "github_actions", "o/r", "403", 1)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != state.JobStatusCancelled || job.Conclusion != "APPROVE" || job.EndedAt == nil {
		t.Fatalf("verdict-preserved job after late terminal delivery = status %q conclusion %q ended %v, want unchanged cancelled/APPROVE/stamped",
			job.Status, job.Conclusion, job.EndedAt)
	}
}
