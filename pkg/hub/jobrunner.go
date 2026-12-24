// jobrunner.go defines the provider-agnostic JobRunner execution seam
// (issue #797, Phase 3.1 of docs/notes/job-store.md): the abstraction that
// keeps execution dispatch, re-runs, and cancels — plus the ledger writes
// they produce — behind one interface, so executors beyond GitHub Actions
// (Tekton PipelineRun, K8s Job, local runners) can plug in later without
// touching TaskStore, Slack, or the UI.
//
// Contract:
//
//   - Dispatch starts an execution and persists its ledger row in one call.
//     The returned *state.Job is already stored (status queued) when a
//     JobStore is configured; a ledger write failure never fails the call
//     (the provider action already landed — it is logged and the call
//     succeeds with a nil job), and a nil JobStore is the fail-open
//     unconfigured path: the provider call still runs exactly as before the
//     seam, no row is written, and the call returns (nil, nil).
//   - Cancel asks the provider to stop a running execution. It never
//     mutates ledger rows: terminal lifecycle transitions (succeeded /
//     failed / cancelled) belong to the webhook/archive ingestion path
//     (Phase 1.2), so a deliberately cancelled run's final archive can
//     still reconcile its row.
//
// Placeholder lifecycle (issues #933/#945): a workflow_dispatch ledger row
// is written run-id-less (GitHub answers 204 with no run object). The
// workflow_run webhook path adopts it — when a delivery leaves exactly one
// outstanding queued, run-id-less placeholder for the same repo+workflow
// AND carries evidence identifying its run (matching head-sha when both
// sides have one; the row committed within dispatchCorrelationSkew of the
// run's creation time — never an earlier dispatch of the same
// workflow+ref), the delivery stamps its run id plus the delivery
// timestamp (ExternalRef.AdoptedAt) onto the placeholder
// (jobs.go adoptDispatchPlaceholder) and later deliveries upsert that one
// row. Ambiguous candidates or contradicting evidence refuse the adoption
// (logged, placeholder stays unadopted); if no delivery adopts a
// placeholder (an untracked workflow, a refused match, a lost webhook),
// the stale-queued reaper (ReapStaleQueuedJobs) reclaims it like any other
// row GitHub never advanced past queued.
//
// Provider specifics stay behind state.JobExternalRef (JSONB): no schema
// churn when a new provider lands. GitHub Actions runs key their rows on
// (github_actions, repo, run_id, attempt) — GitHub reuses the run id across
// re-runs while incrementing run_attempt; Tekton and Kubernetes give every
// retry a distinct id, so their runners store it in RunID with Attempt 1.
//
// Adding an executor (extension point — deliberately not implemented in
// this phase): implement JobRunner. Dispatch validates the spec, performs
// the provider create call, and persists the queued row through the hub's
// JobStore (UpsertByExternalRef when the provider answers with execution
// coordinates; CreateJob when it does not — GitHub Actions'
// workflow_dispatch answers 204 with no run object, so the run id is linked
// to the row later by the workflow_run webhook path). Cancel performs the
// provider stop call and must preserve the provider's error status so
// callers keep mapping 409/404 themselves. Call sites never change: they
// build a JobSpec and hand it to the runner the Server constructs for them.
package hub

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// JobSpec is the provider-agnostic description of an execution to dispatch
// (JobRunner.Dispatch). Workflow/Ref/Inputs map to GitHub Actions'
// workflow_dispatch (workflow filename, git ref, event inputs) and to the
// obvious Tekton/K8s analogues (Pipeline name, params). RerunRunID switches
// the dispatch into re-run mode for providers that re-run an existing
// execution id (GitHub Actions: POST .../runs/{run_id}/rerun); Attempt is
// the 1-based attempt the re-run produces (the row's natural key).
type JobSpec struct {
	Repo      string // owner/name
	Kind      state.JobKind
	Workflow  string            // provider workflow/pipeline name or path (may be empty)
	Ref       string            // git ref to execute on
	Tag       string            // release tag the dispatch cuts (CutRelease dispatch mode); recorded on the row, not sent to the provider
	Inputs    map[string]string // provider inputs/params
	TaskID    string            // optional TaskStore link stamped on the row
	SessionID string            // optional session link stamped on the row
	URL       string            // optional human-facing execution URL
	HeadSHA   string            // optional head commit SHA
	// RerunRunID, when non-empty, dispatches a re-run of the referenced
	// execution instead of a fresh workflow dispatch.
	RerunRunID string
	// Attempt is the 1-based attempt the dispatched execution belongs to
	// (re-run mode; the row's natural key. Clamped to >= 1).
	Attempt int
}

// JobCancelRef identifies an execution to cancel: the repo plus the
// provider external ref pinning it (GitHub Actions: the run id; the attempt
// is irrelevant to cancel — the provider cancels the whole run).
type JobCancelRef struct {
	Repo string
	Ref  *state.JobExternalRef
}

// JobRunner is the provider-agnostic execution seam: Dispatch starts an
// execution and returns its persisted ledger row (status queued), Cancel
// stops a running execution. See the package comment for the contract and
// the extension point for non-GitHub executors.
type JobRunner interface {
	Dispatch(ctx context.Context, spec JobSpec) (*state.Job, error)
	Cancel(ctx context.Context, ref JobCancelRef) error
}

// GitHubActionsRunner is the JobRunner implementation for GitHub Actions
// (provider #1): it performs the exact API calls the pre-seam call sites
// made — workflow_dispatch POSTs, run re-run POSTs, and run cancel POSTs —
// through the Server's shared GitHub request helper (same token handling,
// redaction, and error semantics), so existing behavior and idempotency are
// preserved byte-for-byte. Ledger writes go through the Server's JobStore
// and are fail-open: a nil store skips them, a write error is logged and
// never fails the dispatch (the provider action already landed).
type GitHubActionsRunner struct {
	srv   *Server
	token string
}

// compile-time proof that GitHubActionsRunner implements the seam.
var _ JobRunner = (*GitHubActionsRunner)(nil)

// githubJobRunner builds the GitHub Actions runner bound to the given API
// token (the caller's user token on the board/session surfaces, the hub's
// GitHub App installation token on the auto-rerun path — exactly the token
// each pre-seam call site used).
func (s *Server) githubJobRunner(token string) JobRunner {
	return &GitHubActionsRunner{srv: s, token: token}
}

// Dispatch implements JobRunner: a workflow_dispatch when the spec names a
// workflow, a run re-run when spec.RerunRunID is set. The ledger row is
// written only after the provider call succeeded.
func (r *GitHubActionsRunner) Dispatch(ctx context.Context, spec JobSpec) (*state.Job, error) {
	if spec.Repo == "" {
		return nil, errors.New("jobrunner: dispatch requires a repo")
	}
	if spec.RerunRunID != "" {
		return r.dispatchRerun(ctx, spec)
	}
	return r.dispatchWorkflow(ctx, spec)
}

// dispatchWorkflow POSTs the workflow_dispatch event (the exact call the
// board dispatch handler and CutRelease made pre-seam: GitHub answers 204
// No Content with no run object) and persists a queued ledger row. The row
// carries no RunID yet — the run appears asynchronously, and the
// workflow_run webhook path (Phase 1.2) links the external ref to it.
func (r *GitHubActionsRunner) dispatchWorkflow(ctx context.Context, spec JobSpec) (*state.Job, error) {
	payload := struct {
		Ref    string            `json:"ref"`
		Inputs map[string]string `json:"inputs"`
	}{Ref: spec.Ref, Inputs: spec.Inputs}
	// GitHub answers 204 No Content: pass nil as out so no response body
	// is decoded (unchanged pre-seam behavior).
	err := r.srv.githubPost(ctx, r.token,
		r.srv.githubPath(spec.Repo, "actions", "workflows", spec.Workflow, "dispatches"), payload, nil)
	if err != nil {
		return nil, err
	}
	if r.srv.jobs == nil {
		return nil, nil // fail-open: no ledger configured
	}
	job := &state.Job{
		Repo:      spec.Repo,
		TaskID:    spec.TaskID,
		SessionID: spec.SessionID,
		Kind:      spec.Kind,
		Status:    state.JobStatusQueued,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			Attempt:  1,
			Workflow: spec.Workflow,
			URL:      spec.URL,
			HeadSHA:  spec.HeadSHA,
			// Issue #926: the dispatch ref rides on the ledger row — GitHub
			// answers 204 with no run object, so the queued row starts
			// run-id-less. Issue #933: the run-id-less placeholder is
			// adopted by the workflow_run webhook path (a delivery that
			// is the evidence-gated match for the placeholder stamps its
			// run id onto the row, and later deliveries upsert the same
			// row), so this comment documents the link rather than a
			// separate webhook row.
			Ref: strings.TrimSpace(spec.Ref),
			// Issue #933: the release tag the dispatch cuts (CutRelease's
			// req.TagName) rides in Tag — distinct from Ref, which keeps
			// meaning the git ref the run executes on. This is what makes a
			// dispatch-cut release tag-attributable to the release watch.
			Tag: strings.TrimSpace(spec.Tag),
		},
	}
	// No run id yet (204, no run object): CreateJob — the row joins the
	// natural key once the workflow_run webhook links the run (Phase 1.2).
	row, err := r.srv.jobs.CreateJob(ctx, job)
	if err != nil {
		log.Printf("jobrunner: ledger write failed for %s %s workflow %s: %v", job.Repo, job.Kind, spec.Workflow, err)
		return nil, nil
	}
	return row, nil
}

// dispatchRerun POSTs the run re-run (the exact call evalAutoRerun made
// pre-seam: POST /repos/{repo}/actions/runs/{run_id}/rerun, nil response
// decoding so a lost/garbled body can never turn a landed re-run into a
// caller-visible failure) and upserts the attempt's ledger row keyed on
// (github_actions, repo, run_id, attempt) — GitHub reuses the run id across
// re-runs, so the caller supplies the new attempt number it already knows
// from the authoritative run lookup.
func (r *GitHubActionsRunner) dispatchRerun(ctx context.Context, spec JobSpec) (*state.Job, error) {
	err := r.srv.githubPost(ctx, r.token,
		r.srv.githubPath(spec.Repo, "actions", "runs", spec.RerunRunID, "rerun"), nil, nil)
	if err != nil {
		return nil, err
	}
	if r.srv.jobs == nil {
		return nil, nil // fail-open: no ledger configured
	}
	attempt := spec.Attempt
	if attempt < 1 {
		attempt = 1
	}
	job := &state.Job{
		Repo:      spec.Repo,
		TaskID:    spec.TaskID,
		SessionID: spec.SessionID,
		Kind:      spec.Kind,
		Status:    state.JobStatusQueued,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    spec.RerunRunID,
			Attempt:  attempt,
			Workflow: spec.Workflow,
			URL:      spec.URL,
			HeadSHA:  spec.HeadSHA,
			Ref:      strings.TrimSpace(spec.Ref),
		},
	}
	// Natural key (github_actions, repo, run_id, attempt): an idempotent
	// upsert; a repeated re-run of the same attempt keeps the stored row
	// untouched — the provider owns the lifecycle and the webhook/archive
	// ingestion path moves rows forward.
	row, err := r.srv.jobs.UpsertByExternalRef(ctx, job, func(existing, incoming *state.Job) (*state.Job, error) {
		if existing == nil {
			return incoming, nil // absent key: create the queued placeholder
		}
		return existing, nil
	})
	if err != nil {
		log.Printf("jobrunner: ledger write failed for %s %s run %s attempt %d: %v",
			job.Repo, job.Kind, job.ExternalRef.RunID, job.ExternalRef.Attempt, err)
		return nil, nil // fail-open: the rerun already landed
	}
	return row, nil
}

// Cancel implements JobRunner: POST .../runs/{run_id}/cancel (the exact call
// handleCancelSession made pre-seam, 202 accepted / 409 already-finished,
// with the provider error passed through verbatim so callers keep mapping
// statuses). It deliberately writes no ledger row: the terminal lifecycle
// transition belongs to the webhook/archive ingestion path, and a cancelled
// run's final archive still has to reconcile its row.
func (r *GitHubActionsRunner) Cancel(ctx context.Context, ref JobCancelRef) error {
	if ref.Ref == nil || ref.Ref.RunID == "" {
		return errors.New("jobrunner: cancel requires an external ref with a run id")
	}
	if ref.Repo == "" {
		return errors.New("jobrunner: cancel requires a repo")
	}
	if p := ref.Ref.Provider; p != "" && p != string(state.JobProviderGitHubActions) {
		return fmt.Errorf("jobrunner: %q executions cannot be cancelled by the GitHub Actions runner", p)
	}
	return r.srv.githubPost(ctx, r.token,
		r.srv.githubPath(ref.Repo, "actions", "runs", ref.Ref.RunID, "cancel"), nil, nil)
}

// JobKindForSession maps an automated session kind onto its execution
// ledger kind for the dispatch paths that re-run or cancel agent sessions
// (the single classification table docs/notes/job-store.md calls for: an
// unmapped kind is JobKindOther rather than a guessed bucket).
func JobKindForSession(k sessions.Kind) state.JobKind {
	switch k {
	case sessions.KindWriteBranch:
		return state.JobKindFix
	case sessions.KindReview:
		return state.JobKindReview
	case sessions.KindReleaseDraft:
		return state.JobKindRelease
	default:
		return state.JobKindOther
	}
}
