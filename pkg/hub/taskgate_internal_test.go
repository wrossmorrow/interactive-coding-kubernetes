package hub

// Hub-native dependency gating tests (issue #732): the dispatch-readiness
// predicate, the solve-mode re-dispatch gate in submitTaskDrafts, and the
// first-batch invariant (deps created within the batch still satisfy
// dispatch ordering).

import (
	"context"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// TestTaskDispatchGateSolvingBlockerBlocks: the predicate blocks on every non-done,
// non-abandoned dependency status and lets done/abandoned blockers through.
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
// not done — the block rides in the submission result — and the dispatch
// proceeds once the dependency advances to done.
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

	// Solve submission: the dep task is dispatched (no deps of its own), but the
	// target's re-dispatch is gated (its dep is only submitted, not done).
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

	// The dependency closes (issue #728 lifecycle): the next solve submission re-dispatches.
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
// through.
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

// TestSubmitTasksFirstDispatchSolveBlockedByEarlierBatchDep: the create
// branch's first /solve dispatch is gated too — a dependency submitted in an
// earlier batch (external_ref set, still solving) blocks the dependent task's
// first dispatch even though taskDepsSatisfied resolves it to an issue
// number. The dependent issue is created and queued with the blockers
// surfaced; once the dep advances to done, a solve re-submit dispatches it.
// (Without the gate this is the sidestep: the gate could be bypassed by
// never having the dependent task already submitted.)
func TestSubmitTasksFirstDispatchSolveBlockedByEarlierBatchDep(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-crossbatch")
	seedTaskRow(t, tasks, "task-dep", "sess-crossbatch", "Dep", "## Problem\nD.")
	seedTaskRow(t, tasks, "task-target", "sess-crossbatch", "Target", "## Problem\nT.")
	wireTaskDep(t, tasks, "task-target", "task-dep")

	// Batch 1: only the dep is submitted and solved (the dependent task is
	// not submitted yet, so batch 2 exercises the first-dispatch branch).
	if _, err := srv.SubmitTasks(context.Background(), "sess-crossbatch", PlannerDraftModeSolve, []string{"task-dep"}); err != nil {
		t.Fatal(err)
	}
	if got := getTaskRow(t, tasks, "task-dep").Status; got != state.TaskStatusSolving {
		t.Fatalf("dep status after batch 1 = %q, want solving", got)
	}

	// Batch 2: the dependent task is first submitted in solve mode. Its dep
	// resolves to an issue number (external_ref seed), but the dep is not
	// done, so /solve must NOT be posted: the issue is queued instead and
	// the submission reports the blocker.
	subs, err := srv.SubmitTasks(context.Background(), "sess-crossbatch", PlannerDraftModeSolve, []string{"task-target"})
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 {
		t.Fatalf("subs = %+v, want 1", subs)
	}
	sub := subs[0]
	if sub.Title != "Target" || sub.Solve || !sub.Queued || sub.BlockedBy == "" || !strings.Contains(sub.BlockedBy, "task-dep") {
		t.Fatalf("target sub = %+v, want queued with BlockedBy listing task-dep", sub)
	}
	// The dep issue (#1) carries the batch-1 /solve comment; the target
	// issue (#2) must have no /solve comment, only the queued-solve label.
	if len(gh.comments[1]) != 1 {
		t.Fatalf("dep issue comments = %+v, want one /solve comment", gh.comments[1])
	}
	if len(gh.comments[sub.IssueNumber]) != 0 {
		t.Fatalf("target issue comments = %+v, want none (gate blocked /solve)", gh.comments[sub.IssueNumber])
	}
	if len(gh.labels[sub.IssueNumber]) != 1 {
		t.Fatalf("target issue labels = %+v, want the queued-solve label", gh.labels[sub.IssueNumber])
	}
	if got := getTaskRow(t, tasks, "task-target").Status; got != state.TaskStatusQueued {
		t.Fatalf("target status = %q, want queued (first dispatch was gated)", got)
	}

	// The dep closes: the solve re-submit (reuse branch) dispatches /solve.
	if _, err := tasks.UpdateTask(context.Background(), "task-dep", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusDone
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}
	subs, err = srv.SubmitTasks(context.Background(), "sess-crossbatch", PlannerDraftModeSolve, []string{"task-target"})
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || !subs[0].Solve || subs[0].BlockedBy != "" {
		t.Fatalf("target sub after dep done = %+v, want /solve dispatched and unblocked", subs[0])
	}
	if got := getTaskRow(t, tasks, "task-target").Status; got != state.TaskStatusSolving {
		t.Fatalf("target status after dep done = %q, want solving", got)
	}
}

// TestSubmitTasksFirstBatchSolveNotGated: within one submission batch, a
// dependency that was just created still satisfies dispatch ordering — the
// gate applies to dispatches after creation, not the first batch.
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

// TestSubmitTasksQueuedDepNotCarvedOutFromBatch: a batch [A, B] with the
// chain B → A → Z (Z a pre-existing undone dep) must NOT let B dispatch:
// A is gated behind Z and queued, so A is not solve-dispatched and must not
// join the first-batch carve-out. Both A and B stay queued with BlockedBy
// set; only actually-dispatched in-batch deps are carved out.
func TestSubmitTasksQueuedDepNotCarvedOutFromBatch(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-chain")
	seedTaskRow(t, tasks, "task-z", "sess-chain", "Z", "## Problem\nZ.")
	seedTaskRow(t, tasks, "task-a", "sess-chain", "A", "## Problem\nA.")
	seedTaskRow(t, tasks, "task-b", "sess-chain", "B", "## Problem\nB.")
	wireTaskDep(t, tasks, "task-a", "task-z")
	wireTaskDep(t, tasks, "task-b", "task-a")
	// Z predates the batch: already dispatched (solving) with an issue ref.
	if _, err := tasks.UpdateTask(context.Background(), "task-z", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusSolving
		tk.ExternalRef = &state.TaskExternalRef{Provider: "github", Number: 42, URL: "https://github.com/o/r/issues/42"}
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}

	subs, err := srv.SubmitTasks(context.Background(), "sess-chain", PlannerDraftModeSolve, []string{"task-a", "task-b"})
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 {
		t.Fatalf("subs = %+v, want 2", subs)
	}
	byTitle := map[string]PlannerDraftSubmission{}
	for _, sub := range subs {
		byTitle[sub.Title] = sub
	}
	a, b := byTitle["A"], byTitle["B"]
	if a.Solve || !a.Queued || !strings.Contains(a.BlockedBy, "task-z") {
		t.Fatalf("A sub = %+v, want queued blocked by task-z", a)
	}
	if b.Solve || !b.Queued || !strings.Contains(b.BlockedBy, "task-a") {
		t.Fatalf("B sub = %+v, want queued blocked by task-a (A is queued, not dispatched)", b)
	}
	for _, id := range []string{"task-a", "task-b"} {
		if got := getTaskRow(t, tasks, id).Status; got != state.TaskStatusQueued {
			t.Fatalf("%s status = %q, want queued", id, got)
		}
	}
	if len(gh.comments) != 0 {
		t.Fatalf("comments = %+v, want none (both tasks gated)", gh.comments)
	}
}
