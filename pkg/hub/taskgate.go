package hub

// Hub-native dependency gating on hub-initiated solve dispatch (issue
// #732): nothing may stop a human typing /solve on GitHub — that comment is
// consumed by the runner repo's workflow, not the hub — but every
// hub-initiated /solve dispatch must check that the task's internal
// dependency tasks have FINISHED (status done), not merely been created.
//
// Scope: the gate applies to POST /api/board/solve (handleBoardSolve) and
// the reuse/re-dispatch branch of the task submit pipeline
// (submitTaskDrafts in solve mode). It does NOT touch the first-batch
// behavior of submitTaskDrafts: within one submission batch, deps that were
// just created still satisfy dispatch ordering (taskDepsSatisfied) — they
// cannot be done yet — so gating applies only to dispatches AFTER creation.
//
// The gate reads Task statuses only (TaskStore.ListDependencies): no extra
// GitHub calls. It rides on the lifecycle statuses from "Task lifecycle:
// mark tasks done when their linked GitHub issue closes" (tasklifecycle.go,
// issue #728). Fail open everywhere tasks are absent: no task store, no
// task matching the issue, or a store hiccup all allow the dispatch — the
// gate must never break taskless/legacy sessions.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// taskDispatchBlockers returns the internal dependency tasks of taskID that
// are not done yet — the blockers of a hub-initiated /solve dispatch.
// Abandoned blockers are satisfied: mirroring taskDepsSatisfied, "abandonment
// means do-not-submit; an abandoned blocker imposes no ordering constraint".
//
// Fail open: a store error is logged and yields no blockers, so a store
// hiccup never wedges a dispatch the way an unfinished dependency should.
func (s *Server) taskDispatchBlockers(ctx context.Context, taskID string) []state.Task {
	if s == nil || s.tasks == nil {
		return nil
	}
	deps, err := s.tasks.ListDependencies(ctx, taskID)
	if err != nil {
		log.Printf("task dispatch gate: list dependencies of task %s: %v", taskID, err)
		return nil
	}
	var blockers []state.Task
	for _, d := range deps {
		if d.Status == state.TaskStatusDone || d.Status == state.TaskStatusAbandoned {
			continue
		}
		blockers = append(blockers, d)
	}
	return blockers
}

// taskSolveGateForIssue is the handleBoardSolve entry point: resolve
// (repo, issueNumber) to its task via the store's reverse lookup and return
// the blocking dependencies of that task (empty = dispatch allowed).
// Fail-open at every absence: no task store, no task matching the issue, or
// a store failure keeps today's behavior (issue #732).
func (s *Server) taskSolveGateForIssue(ctx context.Context, repo string, issueNumber int) []state.Task {
	if s == nil || s.tasks == nil {
		return nil
	}
	task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, issueNumber)
	if err != nil {
		if !errors.Is(err, state.ErrTaskNotFound) {
			log.Printf("task dispatch gate: lookup task for %s#%d: %v", repo, issueNumber, err)
		}
		return nil
	}
	return s.taskDispatchBlockers(ctx, task.ID)
}

// formatDispatchBlockers renders the blocking tasks for a 409 body or a
// submission result: "<id> (\"<title>\", <status>)" per blocker, in
// ListDependencies order.
func formatDispatchBlockers(blockers []state.Task) string {
	parts := make([]string, 0, len(blockers))
	for _, b := range blockers {
		parts = append(parts, fmt.Sprintf("%s (%q, %s)", b.ID, strings.TrimSpace(b.Title), b.Status))
	}
	return strings.Join(parts, ", ")
}
