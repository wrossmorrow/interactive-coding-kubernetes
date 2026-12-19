package hub

// Hub-native dependency gating tests (issue #732): the dispatch-readiness
// predicate over Task statuses, the solve-mode re-dispatch gate in
// submitTaskDrafts, and the first-batch invariant (deps created within the
// same submission batch still satisfy dispatch ordering).

import (
	"context"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// TestTaskDispatchGateSolvingBlockerBlocks: the predicate blocks on every
// non-done, non-abandoned internal dependency status and lets done/
// abandoned blockers through (abandonment means do-not-submit; an abandoned
// blocker imposes no ordering constraint).
func TestTaskDispatchGateSolvingBlockerBlocks(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, _, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskRow(t, tasks, "task-done", "sess-gate", "Done dep", "d")
	seedTaskRow(t, tasks, "task-abandoned", "sess-gate", "Abandoned dep", "a")
	seedTaskRow(t, tasks, "task-solving", "sess-gate", "Solving dep", "s")
	seedTaskRow(t, tasks, "task-target", "sess-gate", "Target", "t")
	wireTaskDep(t, tasks, "task-target", "task-done")
	wireTaskDep(t, tasks, "task-target", "task-abandoned")
	wireTaskDep(t, tasks, "task-target", "task-solving")

	setStatus := func(id string, status state.TaskStatus) {
		if _, err := tasks.UpdateTask(context.Background(), id, func(tk *state.Task) (*state.Task, error) {
			tk.Status = status
			return tk, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	setStatus("task-done", state.TaskStatusDone)
	setStatus("task-abandoned", state.TaskStatusAbandoned)
	setStatus("task-solving", state.TaskStatusSolving)

	blockers := srv.taskDispatchBlockers(context.Background(), "task-target")
	if len(blockers) != 1 || blockers[0].ID != "task-solving" {
		t.Fatalf("blockers = %+v, want only task-solving", blockers)
	}
	// A dependency-free task is always dispatch-ready.
	if got := srv.taskDispatchBlockers(context.Background(), "task-done"); len(got) != 0 {
		t.Fatalf("blockers of a dependency-free task = %+v, want none", got)
	}
	if msg := formatDispatchBlockers(blockers); !strings.Contains(msg, "task-solving") || !strings.Contains(msg, "solving") {
		t.Fatalf("formatDispatchBlockers = %q, want id + status", msg)
	}
}

// TestSubmitTasksSolveRedispatchBlockedByUndoneDep: the solve-mode reuse
// branch refuses to re-post /solve for a task whose internal dependency is
// not done — the block is reported in the submission result (no batch
// error), and the dispatch proceeds once the dependency advances to done.
func TestSubmitTasksSolveRedispatchBlockedByUndoneDep(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-redispatch")
	seedTaskRow(t, tasks, "task-dep", "sess-redispatch", "Dep", "## Problem\nD.")
	seedTaskRow(t, tasks, "task-target", "sess-redispatch", "Target", "## Problem\nT.")
	wireTaskDep(t, tasks, "task-target", "task-dep")

	// Create-only submission: both issues exist, neither dispatched.
	if _, err := srv.SubmitTasks(context.Background(), "sess-redispatch", "", nil); err != nil {
		t.Fatal(err)
	}
	if len(gh.issues) != 2 {
		t.Fatalf("created %d issues, want 2", len(gh.issues))
	}
	if len(gh.comments) != 0 {
		t.Fatalf("create-only submission posted %d comments, want 0", len(gh.comments))
	}

	// Solve submission: the dep task is dispatched (no deps of its own),
	// but the target's re-dispatch is gated — its dep is only submitted,
	// not done — and the block rides in the submission result.
	subs, err := srv.SubmitTasks(context.Background(), "sess-redispatch", PlannerDraftModeSolve, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 {
		t.Fatalf("subs = %+v, want 2", subs)
	}
	var targetSub, depSub *PlannerDraftSubmission
	for i := range subs {
		switch subs[i].Title {
		case "Target":
			targetSub = &subs[i]
		case "Dep":
			depSub = &subs[i]
		}
	}
	if depSub == nil || !depSub.Solve {
		t.Fatalf("dep sub = %+v, want /solve dispatched", depSub)
	}
	if targetSub == nil || targetSub.Solve || targetSub.BlockedBy == "" || !strings.Contains(targetSub.BlockedBy, "task-dep") {
		t.Fatalf("target sub = %+v, want a blocked result listing task-dep", targetSub)
	}
	// Only the dep issue got a /solve comment; the target issue has none.
	if len(gh.comments) != 1 {
		t.Fatalf("comments = %+v, want /solve only on the dep issue", gh.comments)
	}
	if got := getTaskRow(t, tasks, "task-target").Status; got != state.TaskStatusSubmitted {
		t.Fatalf("target status = %q, want submitted (re-dispatch was gated)", got)
	}

	// The dependency closes (issue #728 lifecycle): the next solve
	// submission re-dispatches the target through the same reuse branch.
	if _, err := tasks.UpdateTask(context.Background(), "task-dep", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusDone
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}
	subs, err = srv.SubmitTasks(context.Background(), "sess-redispatch", PlannerDraftModeSolve, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range subs {
		if subs[i].Title == "Target" && (!subs[i].Solve || subs[i].BlockedBy != "") {
			t.Fatalf("target sub after dep done = %+v, want /solve dispatched and unblocked", subs[i])
		}
	}
	if got := getTaskRow(t, tasks, "task-target").Status; got != state.TaskStatusSolving {
		t.Fatalf("target status after dep done = %q, want solving", got)
	}
	if total := len(gh.comments); total != 2 {
		t.Fatalf("comments = %+v, want /solve on both issues", gh.comments)
	}
}

// TestSubmitTasksSolveRedispatchAbandonedDepNotBlocked: an abandoned
// dependency imposes no ordering constraint — the gated re-dispatch goes
// through (taskDepsSatisfied's invariant, issue #732).
func TestSubmitTasksSolveRedispatchAbandonedDepNotBlocked(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-abandon-gate")
	seedTaskRow(t, tasks, "task-dep", "sess-abandon-gate", "Dep", "## Problem\nD.")
	seedTaskRow(t, tasks, "task-target", "sess-abandon-gate", "Target", "## Problem\nT.")
	wireTaskDep(t, tasks, "task-target", "task-dep")

	// Create-only submission of the target alone (the dep is abandoned
	// below, so the chain stays create-only for the target).
	if _, err := srv.SubmitTasks(context.Background(), "sess-abandon-gate", "", []string{"task-target"}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.UpdateTask(context.Background(), "task-dep", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusAbandoned
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}

	subs, err := srv.SubmitTasks(context.Background(), "sess-abandon-gate", PlannerDraftModeSolve, nil)
	if err != nil {
		t.Fatal(err)
	}
	for i := range subs {
		if subs[i].Title == "Target" && (!subs[i].Solve || subs[i].BlockedBy != "") {
			t.Fatalf("target sub with abandoned dep = %+v, want /solve dispatched", subs[i])
		}
	}
	if got := getTaskRow(t, tasks, "task-target").Status; got != state.TaskStatusSolving {
		t.Fatalf("target status with abandoned dep = %q, want solving", got)
	}
}

// TestSubmitTasksFirstBatchSolveNotGated: within one submission batch, a
// dependency that was just created still satisfies dispatch ordering (it
// cannot be done yet) — the gate applies to dispatches after creation, not
// the first batch (issue #732's scope boundary).
func TestSubmitTasksFirstBatchSolveNotGated(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-firstbatch")
	seedTaskRow(t, tasks, "task-a", "sess-firstbatch", "A", "## Problem\nA.")
	seedTaskRow(t, tasks, "task-b", "sess-firstbatch", "B", "## Problem\nB.")
	wireTaskDep(t, tasks, "task-b", "task-a")

	subs, err := srv.SubmitTasks(context.Background(), "sess-firstbatch", PlannerDraftModeSolve, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 {
		t.Fatalf("subs = %+v, want 2", subs)
	}
	for _, sub := range subs {
		if !sub.Solve || sub.BlockedBy != "" {
			t.Fatalf("first-batch sub %q = %+v, want /solve dispatched and unblocked", sub.Title, sub)
		}
	}
}
