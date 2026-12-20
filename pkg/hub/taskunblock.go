package hub

// Hub-native auto-unblock of queued tasks when their last dependency
// reaches done (issue #733): today, tasks queued at submission (mode queue,
// or solve mode with unresolved deps) carry the "queued-solve" GitHub label
// and rely entirely on the external chain workflow
// (.github/workflows/agent-chain-issues.yml) to dispatch /solve once their
// dependencies close — GitHub-side "Depends on:" scraping again, which the
// TaskStore dependency graph (task_dependencies join table) was built to
// replace natively.
//
// On the done transition (the issue-close lifecycle, markTaskDoneForIssue)
// this hook enumerates the done task's dependents via
// TaskStore.ListDependents; for each dependent still queued, it re-checks
// ALL of its non-abandoned dependencies are done (a fresh
// ListDependencies per dependent — never counted on the single transition),
// and when so dispatches:
//
//   - posts /solve on the dependent's ExternalRef issue (postSolveComment);
//   - CAS queued → solving inside UpdateTask (never from other statuses),
//     so the webhook + poll double-detection and any retry are idempotent;
//   - records the dispatch in the session's SubmittedDrafts ledger
//     (recordSubmittedDraft, solve flag) so the ledger and task row agree.
//
// Flag-gated (--tasks-auto-unblock, default off): the external chain
// workflow remains the active dispatcher until an operator flips it — with
// the flag off, behavior is unchanged. Retiring the workflow is a separate
// human follow-up (.github/** is automerge-blocked).
//
// Best-effort/fail-open like the rest of the task pipeline: a GitHub or
// store failure logs and leaves the task queued for the next observation;
// it never blocks the webhook/poll path. The "queued" status lie
// (QueueLabelFailed marks a task queued even when the label never landed)
// is self-correcting here: dispatching a never-dispatched task when its
// deps close is the desired heal, and the CAS guard makes re-entry safe.

import (
	"context"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// unblockDependentsOnDone runs after a task transitioned to done (issue
// #733): every queued dependent whose non-abandoned dependencies are all
// done now is dispatched (see the file header). Called from
// markTaskDoneForIssue only on an actual queued/solving/in_review → done
// transition, so repeat close signals never re-enter. No-op with the flag
// off (cfg.TasksAutoUnblock).
func (s *Server) unblockDependentsOnDone(ctx context.Context, doneTask *state.Task) {
	if s == nil || s.tasks == nil || !s.tasksAutoUnblock {
		return
	}
	if doneTask == nil || doneTask.ID == "" {
		return
	}
	dependents, err := s.tasks.ListDependents(ctx, doneTask.ID)
	if err != nil {
		log.Printf("task auto-unblock: list dependents of task %s: %v", doneTask.ID, err)
		return
	}
	for i := range dependents {
		dep := dependents[i]
		if dep.Status != state.TaskStatusQueued {
			continue
		}
		// Re-check the full dependency set per dependent (do not count on
		// the single done transition): any non-abandoned dependency still
		// not done keeps the dependent queued. taskDispatchBlockers fails
		// open (nil on a store error), matching the #732 gate semantics.
		if blockers := s.taskDispatchBlockers(ctx, dep.ID); len(blockers) > 0 {
			continue
		}
		s.dispatchUnblockedTask(ctx, dep)
	}
}

// dispatchUnblockedTask posts /solve on the queued dependent's issue and
// CAS-flips it queued → solving, then records the dispatch in the session's
// submission ledger. Fail-open at every step (logged, task stays queued for
// the next observation). The CAS is the idempotency guard: a concurrent
// observation (webhook + poll) or a retry that lost the race to the status
// flip leaves the task solving and this call a no-op; the queued-solve
// label's original dispatch intent is what this heals.
func (s *Server) dispatchUnblockedTask(ctx context.Context, dep state.Task) {
	repo := strings.TrimSpace(dep.Repo)
	if repo == "" || dep.ExternalRef == nil || dep.ExternalRef.Number <= 0 {
		// A queued task without an issue to dispatch on: anomalous (the
		// task-backed submission always writes external_ref with the
		// created issue) — leave it for the submit path, not this hook.
		log.Printf("task auto-unblock: queued task %s has no linked issue; skipping dispatch", dep.ID)
		return
	}
	if s.githubAppTokenProvider == nil {
		log.Printf("task auto-unblock: no GitHub App token provider; cannot dispatch task %s", dep.ID)
		return
	}
	tok, err := s.githubAppTokenProvider.Token(ctx)
	if err != nil {
		log.Printf("task auto-unblock: mint token for task %s: %v", dep.ID, err)
		return
	}
	if err := s.postSolveComment(ctx, tok, repo, dep.ExternalRef.Number); err != nil {
		log.Printf("task auto-unblock: post /solve on %s#%d (task %s): %v", repo, dep.ExternalRef.Number, dep.ID, err)
		return
	}
	updated, err := s.tasks.UpdateTask(ctx, dep.ID, func(t *state.Task) (*state.Task, error) {
		if t == nil || t.Status != state.TaskStatusQueued {
			// CAS: never dispatch-flip from any other status.
			return nil, nil
		}
		t.Status = state.TaskStatusSolving
		return t, nil
	})
	if err != nil {
		log.Printf("task auto-unblock: advance task %s queued → solving: %v", dep.ID, err)
		return
	}
	if updated == nil {
		// Lost the CAS race (a concurrent observation advanced the task):
		// the other path owns the transition; nothing to record here.
		log.Printf("task auto-unblock: task %s no longer queued; dispatch already owned elsewhere", dep.ID)
		return
	}
	s.recordSubmittedDraft(ctx, dep.PlannerSessionID, dep.Title, dep.ExternalRef.Number, dep.ExternalRef.URL, true, false)
	log.Printf("task auto-unblock: task %s solving (%s#%d deps done)", dep.ID, repo, dep.ExternalRef.Number)
}
