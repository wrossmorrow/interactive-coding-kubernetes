package hub

// Task lifecycle transitions keyed on GitHub issue close (issue #728):
// when a repo's issue closes, its task advances to done. The submit
// pipeline (pkg/hub/tasksubmit.go, issue #698) drives draft → submitted →
// queued/solving; this file closes the loop the other way — the terminal
// signal Phase 2's dependency-gating / auto-unblocking work keys on.
//
// Scope: done is driven strictly by the issue close. GitHub closes linked
// issues on merge of a "Closes #N" PR (and the external chain workflow keys
// on state_reason == completed), so a merged PR whose issue stays open
// leaves the task in in_review — acceptable, the UI surfaces it.
//
// Both detection seams are wired (webhook "closed" delivery, poll open →
// closed flip) and both are best-effort and fail-open: a store hiccup is
// logged and skipped, mirroring setTaskSubmission. The transition itself
// carries a CAS guard inside UpdateTask, so a duplicate detection (webhook
// + poll observing the same close, or a redelivery) is a no-op and an
// abandoned task is never resurrected.

import (
	"context"
	"errors"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// markTaskDoneForIssue resolves (repo, issueNumber) to its task via the
// store's reverse lookup (ExternalRef provider github, the same provider
// the task-backed submission writes) and advances the task to done when it
// is in a dispatched state (queued / solving / in_review). The transition
// runs as a CAS-guarded UpdateTask: abandoned and done tasks are rejected
// (the update is a no-op), so repeat close signals are cheap no-ops and an
// abandoned task is never resurrected. Fail-open: a store failure is logged
// and skipped, never propagated — the close detection itself (webhook
// cache, poll sweep) must not fail on the task bookkeeping.
func (s *Server) markTaskDoneForIssue(ctx context.Context, repo string, issueNumber int) {
	if s == nil || s.tasks == nil {
		return
	}
	repo = strings.TrimSpace(repo)
	if repo == "" || issueNumber <= 0 {
		return
	}
	task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, issueNumber)
	if err != nil {
		if !errors.Is(err, state.ErrTaskNotFound) {
			log.Printf("task lifecycle: lookup task for %s#%d: %v", repo, issueNumber, err)
		}
		return
	}
	updated, err := s.tasks.UpdateTask(ctx, task.ID, func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, nil
		}
		switch t.Status {
		case state.TaskStatusQueued, state.TaskStatusSolving, state.TaskStatusInReview:
			t.Status = state.TaskStatusDone
			return t, nil
		default:
			// Terminal (done) or abandoned (never resurrect) — and a
			// pre-dispatch task has no issue-close work to account for.
			return nil, nil
		}
	})
	if err != nil {
		log.Printf("task lifecycle: mark task %s done (%s#%d closed): %v", task.ID, repo, issueNumber, err)
		return
	}
	if updated != nil {
		log.Printf("task lifecycle: task %s done (%s#%d closed)", task.ID, repo, issueNumber)
	}
}

// resolveTaskIDForIssue resolves (repo, issueNumber) to its task via the
// store's reverse lookup (ExternalRef provider github — the same lookup and
// provider markTaskDoneForIssue uses) and returns the task id with an ok
// flag. It powers the session ↔ task linkage stamp (issue #730): archive
// ingest and the settings "Link Issue" path stamp TaskID on sessions whose
// issue belongs to a task. ok distinguishes the two failure-ish outcomes so
// a transient store hiccup never clobbers a good stamp: a genuine miss (no
// task owns the pair — the common case, legacy sessions have no task) and
// input no-ops return ("", true), letting callers clear the stamp; a store
// failure is logged and returns ("", false), telling callers to keep the
// existing stamp. Never propagated to HTTP responses: the linkage is
// advisory.
//
// Callers run this inside session-state Update transactions (archive
// ingest, settings link/retarget), so the Postgres task store is wired with
// its own connection pool (cmd/session-hub/store.go, state.
// NewDedicatedPostgresTaskStore) — a lookup sharing the state pool would
// acquire a second connection per in-flight tx and could starve it.
func (s *Server) resolveTaskIDForIssue(ctx context.Context, repo string, issueNumber int) (string, bool) {
	if s == nil || s.tasks == nil {
		// No task store configured: deterministic no-op, not a failure.
		return "", true
	}
	repo = strings.TrimSpace(repo)
	if repo == "" || issueNumber <= 0 {
		// Unlink (0) and empty inputs are genuine clears, not lookup failures.
		return "", true
	}
	task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, issueNumber)
	if err != nil {
		if errors.Is(err, state.ErrTaskNotFound) {
			return "", true
		}
		log.Printf("task linkage: lookup task for %s#%d: %v", repo, issueNumber, err)
		return "", false
	}
	return task.ID, true
}

// issueClosedTransition reports whether prev → next is an open → closed
// flip for the poll path (which has no webhook action): the cached state
// was not closed and the fresh fetch is. The first-seen case (prev == nil,
// e.g. a hub restart into an already-closed issue) is deliberately
// excluded — the webhook "closed" delivery covers real closes, and a poll
// flip only fires on an observed transition, so a restart does not retro-
// actively mark pre-existing closes.
func issueClosedTransition(prev, next *IssueInfo) bool {
	if prev == nil || next == nil {
		return false
	}
	return !strings.EqualFold(strings.TrimSpace(prev.State), "closed") &&
		strings.EqualFold(strings.TrimSpace(next.State), "closed")
}
