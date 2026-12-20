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
//   - CAS queued → solving inside UpdateTask FIRST (never from other
//     statuses): the claim is the exactly-once guard — concurrent
//     observations (webhook + poll, or two blockers' close deliveries
//     observed together) all reach the dependent, but only the CAS winner
//     ever posts;
//   - posts /solve on the dependent's ExternalRef issue (postSolveComment);
//     a post failure best-effort reverts the claim (CAS solving → queued,
//     on a context detached from the request so a canceled webhook delivery
//     cannot block the rollback) so a later observation can retry — the done
//     transition that fired this hook is one-shot;
//   - records the dispatch in the session's SubmittedDrafts ledger
//     (recordSubmittedDraft, solve flag) so the ledger and task row agree.
//
// Flag-gated (--tasks-auto-unblock, default off): the external chain
// workflow remains the active dispatcher until an operator flips it — with
// the flag off, behavior is unchanged. Retiring the workflow is a separate
// human follow-up (.github/** is automerge-blocked).
//
// Failure semantics differ from the user-initiated #732 gate on purpose:
// that gate fails open (a human asked for the dispatch), while this hook is
// unattended, so an UNKNOWN dependency state fails CLOSED — a
// ListDependencies error logs (flagging the stranded-queued case: no future
// done transition will re-fire this dependent) and leaves the task queued
// rather than dispatching blind. A GitHub failure after the claim reverts
// the claim as above. Nothing here blocks the webhook/poll path: every
// failure logs and returns. The "queued" status lie (QueueLabelFailed marks
// a task queued even when the label never landed) is self-correcting here:
// dispatching a never-dispatched task when its deps close is the desired
// heal, and the CAS guard makes re-entry safe.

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
		// not done keeps the dependent queued. Unlike the user-initiated
		// #732 gate (taskDispatchBlockers, fail open), this unattended
		// hook FAILS CLOSED: a store error leaves the task queued instead
		// of dispatching on unknown dependency state.
		blockers, err := s.taskDispatchBlockersErr(ctx, dep.ID)
		if err != nil {
			log.Printf("task auto-unblock: dependency state for task %s unknown (%v); leaving it queued — note no future done transition will re-fire it", dep.ID, err)
			continue
		}
		if len(blockers) > 0 {
			continue
		}
		s.dispatchUnblockedTask(ctx, dep)
	}
}

// dispatchUnblockedTask claims the queued dependent (CAS queued → solving)
// and only then posts /solve on its issue, recording the dispatch in the
// session's submission ledger. Claim-first is the exactly-once guard: two
// blockers' closes landing concurrently (webhook + poll, or two webhook
// deliveries) can both pass the all-deps-done check, but only the CAS
// winner posts — a loser here never reaches the comment. A post failure
// best-effort reverts the claim (revertUnblockedClaim) so a later
// observation can retry; the queued-solve label's original dispatch intent
// is what this heals.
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
	// Claim first, side effects second: CAS queued → solving before any
	// post, so a concurrent racer that loses the flip never posts /solve.
	updated, err := s.tasks.UpdateTask(ctx, dep.ID, func(t *state.Task) (*state.Task, error) {
		if t == nil || t.Status != state.TaskStatusQueued {
			// CAS: never claim from any other status.
			return nil, nil
		}
		t.Status = state.TaskStatusSolving
		return t, nil
	})
	if err != nil {
		log.Printf("task auto-unblock: claim task %s queued → solving: %v", dep.ID, err)
		return
	}
	if updated == nil {
		// Lost the CAS race (a concurrent observation advanced the task):
		// the other path owns the dispatch and its comment.
		log.Printf("task auto-unblock: task %s no longer queued; dispatch already owned elsewhere", dep.ID)
		return
	}
	if err := s.postSolveComment(ctx, tok, repo, dep.ExternalRef.Number); err != nil {
		// Claimed but not dispatched: revert so a later observation can
		// retry — the done transition that fired this hook is one-shot.
		log.Printf("task auto-unblock: post /solve on %s#%d (task %s): %v; reverting to queued for retry", repo, dep.ExternalRef.Number, dep.ID, err)
		// The revert must NOT ride the request-scoped ctx: a canceled webhook
		// delivery (GitHub's 10s budget exceeded while the API is slow) is
		// exactly what makes the post above fail, and a ctx-honoring store
		// (Postgres pool) would reject the rollback too — stranding the task
		// in solving with no dispatch. WithoutCancel bounds the work with the
		// GitHub/state clients' own timeouts instead.
		s.revertUnblockedClaim(context.WithoutCancel(ctx), dep.ID)
		return
	}
	// Same detachment for the ledger write: a post that landed must not be
	// lost from the ledger because the request ctx died right after.
	s.recordSubmittedDraft(context.WithoutCancel(ctx), dep.PlannerSessionID, dep.Title, dep.ExternalRef.Number, dep.ExternalRef.URL, true, false)
	log.Printf("task auto-unblock: task %s solving (%s#%d deps done)", dep.ID, repo, dep.ExternalRef.Number)
}

// revertUnblockedClaim best-effort undoes a dispatchUnblockedTask claim
// after a failed /solve post: CAS solving → queued so a later observation
// can retry the dispatch. A failure here is logged, not acted on further —
// the task sits in solving with no dispatch and the log line is the signal.
func (s *Server) revertUnblockedClaim(ctx context.Context, taskID string) {
	updated, err := s.tasks.UpdateTask(ctx, taskID, func(t *state.Task) (*state.Task, error) {
		if t == nil || t.Status != state.TaskStatusSolving {
			// CAS: only revert this hook's own claim.
			return nil, nil
		}
		t.Status = state.TaskStatusQueued
		return t, nil
	})
	if err != nil {
		log.Printf("task auto-unblock: revert task %s solving → queued: %v", taskID, err)
		return
	}
	if updated == nil {
		log.Printf("task auto-unblock: task %s not solving; claim already moved on, nothing to revert", taskID)
	}
}
