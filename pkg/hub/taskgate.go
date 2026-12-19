package hub

// Hub-native dependency gating on hub-initiated solve dispatch (issue #732):
// nothing may stop a human typing /solve on GitHub, but every hub-initiated
// /solve dispatch (POST /api/board/solve and the solve-mode re-dispatch branch
// of submitTaskDrafts) must check that the task's internal dependency tasks
// are FINISHED (status done), not merely created. First-batch creations keep
// the taskDepsSatisfied ordering: deps just created cannot be done yet.
//
// The gate reads Task statuses only (no extra GitHub calls) and fails open
// everywhere tasks are absent, so it never breaks taskless/legacy sessions.

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// taskDispatchBlockers returns the internal dependency tasks of taskID that
// are not done yet. Abandoned blockers are satisfied (taskDepsSatisfied's
// invariant); a store error is logged and yields no blockers (fail open).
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
// (repo, issueNumber) to its task and return its blocking dependencies
// (empty = dispatch allowed). Fail open on every absence (issue #732).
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

// formatDispatchBlockers renders the blockers for a 409 body or a
// submission result: "<id> (\"<title>\", <status>)" per blocker.
func formatDispatchBlockers(blockers []state.Task) string {
	parts := make([]string, 0, len(blockers))
	for _, b := range blockers {
		parts = append(parts, fmt.Sprintf("%s (%q, %s)", b.ID, strings.TrimSpace(b.Title), b.Status))
	}
	return strings.Join(parts, ", ")
}
