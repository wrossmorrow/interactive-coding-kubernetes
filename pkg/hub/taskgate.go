package hub

// Hub-native dependency gating on hub-initiated solve dispatch (issue #732):
// nothing may stop a human typing /solve on GitHub, but every hub-initiated
// /solve dispatch (POST /api/board/solve and BOTH solve-mode branches of
// submitTaskDrafts — first dispatch and re-dispatch) must check that the
// task's internal dependency tasks are FINISHED (status done), not merely
// created. First-batch creations keep the taskDepsSatisfied ordering for
// deps whose /solve this batch dispatched: they cannot be done yet. Deps that
// predate the batch (submitted earlier, still solving/queued) block both
// branches, so the gate cannot be sidestepped by submitting the dependent
// task in a later batch.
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

// taskCreateDispatchBlockers is taskDispatchBlockers for the first-dispatch
// (create) branch of submitTaskDrafts: same blockers, minus deps this batch
// newly created and solve-dispatched (createdDispatchedInBatch holds their
// task ids). That is the documented first-batch carve-out — a dep issue just
// dispatched cannot be done yet, and taskDepsSatisfied already orders the
// batch. The carve-out applies strictly to deps newly created in this batch;
// deps that were queued, blocked, or predate the batch (still not done) DO
// block, closing the sidestep where a dependent task would otherwise be
// dispatched while its dep is queued behind an even earlier task. The reuse/
// re-dispatch branch never calls this (no in-batch carve-out): the gate
// applies to every dispatch after creation.
func (s *Server) taskCreateDispatchBlockers(ctx context.Context, taskID string, createdDispatchedInBatch map[string]struct{}) []state.Task {
	blockers := s.taskDispatchBlockers(ctx, taskID)
	if len(createdDispatchedInBatch) == 0 {
		return blockers
	}
	filtered := make([]state.Task, 0, len(blockers))
	for _, b := range blockers {
		if _, inBatch := createdDispatchedInBatch[b.ID]; inBatch {
			continue
		}
		filtered = append(filtered, b)
	}
	return filtered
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
