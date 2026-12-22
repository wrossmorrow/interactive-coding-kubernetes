// jobs.go holds the JobStore ingestion path (issue #794, Phase 1.2 of
// docs/notes/job-store.md): the two existing write paths — workflow_run
// webhooks and /internal/archive ingests — persisted as provider-agnostic
// Job rows via JobStore.UpsertByExternalRef. A nil JobStore (local DirStore /
// dev mode) is the fail-open unconfigured path: both paths proceed unchanged
// with zero regressions.
package hub

import (
	"context"
	"errors"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// webhookJobRun ingests one workflow_run delivery into the JobStore: the
// job row is keyed on the provider natural key (github_actions, repo, run
// id, attempt), so duplicate GitHub redeliveries upsert idempotently and
// re-run attempts (which reuse the run id while incrementing run_attempt)
// each own an immutable row. TaskID resolution is best-effort through the
// bot/issue-<N> head-branch stitch; the monotonic status guard is enforced
// by the store (mergeWorkflowRunJob only advances forward). Fail-open: a
// nil JobStore, an unclassified workflow, or a store error never affects
// the webhook acknowledgment or the board write-through.
func (w *TaskWatcher) webhookJobRun(ctx context.Context, wr *GitHubWebhookWorkflowRun) {
	if wr == nil || w.hub == nil || w.hub.jobs == nil {
		return // fail-open: JobStore unconfigured (local DirStore / dev mode)
	}
	kind, ok := classifyWorkflowKind(wr.Path, wr.Name)
	if !ok {
		return // housekeeping glue / postponed scope: no Job row
	}
	repo := strings.TrimSpace(wr.Repo.FullName)
	if repo == "" || wr.ID <= 0 {
		return
	}
	status, ok := workflowRunJobStatus(wr.Action, wr.Status, wr.Conclusion)
	if !ok {
		return
	}
	attempt := wr.RunAttempt
	if attempt < 1 {
		attempt = 1 // GitHub always sends run_attempt; defend against absent
	}
	now := time.Now().UTC()
	workflow := strings.TrimSpace(wr.Path)
	if workflow == "" {
		workflow = strings.TrimSpace(wr.Name)
	}
	job := &state.Job{
		Repo:   repo,
		Kind:   kind,
		Status: status,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    strconv.FormatInt(wr.ID, 10),
			Attempt:  attempt,
			Workflow: workflow,
			URL:      strings.TrimSpace(wr.HTMLURL),
			HeadSHA:  strings.TrimSpace(wr.HeadSHA),
		},
	}
	if status != state.JobStatusQueued {
		started := now
		job.StartedAt = &started
	}
	if jobStatusIsTerminal(status) {
		ended := now
		job.EndedAt = &ended
		job.Conclusion = strings.TrimSpace(wr.Conclusion)
	}
	if id, ok := w.resolveJobTaskID(ctx, repo, wr.HeadBranch); ok && id != "" {
		job.TaskID = id
	}
	if _, err := w.hub.jobs.UpsertByExternalRef(ctx, job, mergeWorkflowRunJob); err != nil {
		log.Printf("job ingest: upsert workflow run %s run %s attempt %d: %v", repo, job.ExternalRef.RunID, attempt, err)
	}
}

// mergeWorkflowRunJob folds an incoming workflow_run delivery into the
// stored job for the same natural key: the status only advances (the first
// terminal observation wins — the store's monotonic guard rejects any
// regression, and a repeated identical delivery is an idempotent no-op),
// timestamps keep their first observation, and metadata fields are filled
// from whichever payload carries them. The one field with precedence rules
// is Conclusion: see the merge block below.
func mergeWorkflowRunJob(existing, incoming *state.Job) (*state.Job, error) {
	out := *existing
	// The stored status before this delivery merges in: a non-terminal stored
	// status with a non-empty conclusion means the conclusion came from
	// archive enrichment (webhookJobRun only stamps conclusions on terminal
	// deliveries), so it is session-derived and subject to the precedence
	// rule below.
	storedStatus := existing.Status
	if jobStatusRankOf(incoming.Status) > jobStatusRankOf(existing.Status) {
		out.Status = incoming.Status
	}
	if out.StartedAt == nil {
		out.StartedAt = incoming.StartedAt
	}
	if out.EndedAt == nil {
		out.EndedAt = incoming.EndedAt
	}
	// Conclusion precedence (issue #794 review): the archive normally lands
	// BEFORE the completed workflow_run webhook fires (agentrunner uploads at
	// the end of the agent step, ahead of the run's remaining steps), so a
	// non-terminal row usually carries a conclusion already stamped by
	// enrichArchivedSessionJob. When the incoming delivery carries a
	// conclusion (terminal webhooks only), it wins over that session-derived
	// fill — a provisional session outcome ("success"/"failure" derived from
	// the session's exit code/error) is not the workflow's authoritative
	// outcome (a post-archive step failure or a concurrency cancellation
	// would otherwise be discarded forever) — while a session verdict stays
	// authoritative over the workflow conclusion. Conclusions already
	// recorded on a terminal row (first terminal observation wins) and every
	// non-outcome stored value are never overwritten.
	if incoming.Conclusion != "" {
		if out.Conclusion == "" || (!jobStatusIsTerminal(storedStatus) && isSessionOutcomeConclusion(out.Conclusion)) {
			out.Conclusion = incoming.Conclusion
		}
	}
	if out.SessionID == "" {
		out.SessionID = incoming.SessionID
	}
	if out.TaskID == "" {
		out.TaskID = incoming.TaskID
	}
	if out.Kind == "" {
		out.Kind = incoming.Kind
	}
	if out.ExternalRef != nil && incoming.ExternalRef != nil {
		ref := *out.ExternalRef
		if ref.URL == "" {
			ref.URL = incoming.ExternalRef.URL
		}
		if ref.HeadSHA == "" {
			ref.HeadSHA = incoming.ExternalRef.HeadSHA
		}
		out.ExternalRef = &ref
	}
	return &out, nil
}

// resolveJobTaskID stitches a workflow run's head branch to its Task through
// the bot/issue-<N> convention and the (repo, issue) task reverse lookup the
// PR lifecycle shares (resolveTaskForPR). A run whose head branch does not
// stitch (a solve dispatch runs on the default branch) resolves to no task —
// the archive-enrich path stamps TaskID from the session linkage instead.
func (w *TaskWatcher) resolveJobTaskID(ctx context.Context, repo, headBranch string) (string, bool) {
	if w.hub == nil || w.hub.tasks == nil {
		return "", false
	}
	m := branchIssueRegex.FindStringSubmatch(strings.TrimSpace(headBranch))
	if m == nil {
		return "", false
	}
	number, err := strconv.Atoi(m[1])
	if err != nil || number <= 0 {
		return "", false
	}
	task, terr := w.hub.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, number)
	if terr != nil {
		if !errors.Is(terr, state.ErrTaskNotFound) {
			log.Printf("job ingest: lookup task for %s issue #%d: %v", repo, number, terr)
		}
		return "", false
	}
	return task.ID, true
}

// enrichArchivedSessionJob stamps the workflow-run job row for an archived
// session (issue #794): when the session's run_id matches a JobStore row
// (github_actions, latest attempt — sessions.Metadata carries no run_attempt
// yet), the session linkage (SessionID, TaskID) and the bottom-line verdict
// (Conclusion, Summary) are recorded on the matching Job. Best-effort and
// fail-open: a nil store, a missing run id/repo, or no matching row leave
// the archive path unchanged; stored values are only filled when empty. A
// verdict (meta.Verdict) is authoritative against later webhook conclusions;
// a derived success/failure outcome is provisional and is superseded when
// the completed workflow_run webhook lands (see mergeWorkflowRunJob).
func (s *Server) enrichArchivedSessionJob(ctx context.Context, meta *sessions.Metadata) {
	if s == nil || s.jobs == nil || meta == nil {
		return
	}
	runID := strings.TrimSpace(meta.RunID)
	repo := strings.TrimSpace(meta.Repo)
	if runID == "" || repo == "" {
		return
	}
	job, err := s.jobs.LookupByExternalRef(ctx, string(state.JobProviderGitHubActions), repo, runID, 0)
	if err != nil {
		if !errors.Is(err, state.ErrJobNotFound) {
			log.Printf("job ingest: lookup job for session %s run %s: %v", meta.SessionID, runID, err)
		}
		return
	}
	conclusion := strings.TrimSpace(meta.Verdict)
	if conclusion == "" {
		switch {
		case meta.ExitCode != 0 || strings.TrimSpace(meta.Error) != "":
			conclusion = "failure"
		default:
			conclusion = "success"
		}
	}
	summary := strings.TrimSpace(meta.Error)
	taskID := strings.TrimSpace(meta.TaskID)
	sessionID := strings.TrimSpace(meta.SessionID)
	if _, uerr := s.jobs.UpdateJob(ctx, job.ID, func(j *state.Job) (*state.Job, error) {
		if j.SessionID == "" {
			j.SessionID = sessionID
		}
		if j.TaskID == "" {
			j.TaskID = taskID
		}
		// Fill only when empty: in the abnormal ordering where a terminal
		// webhook delivery landed before the archive, GitHub's conclusion is
		// kept (the merge-side precedence in mergeWorkflowRunJob handles the
		// normal ordering — archive first, completed webhook after — where the
		// webhook supersedes a provisional session outcome but never a verdict).
		if j.Conclusion == "" {
			j.Conclusion = conclusion
		}
		if j.Summary == "" {
			j.Summary = summary
		}
		return j, nil
	}); uerr != nil {
		log.Printf("job ingest: enrich job %s for session %s: %v", job.ID, sessionID, uerr)
	}
}
