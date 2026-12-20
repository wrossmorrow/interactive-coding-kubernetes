package hub

// Auto-unblock tests (issue #733): on the done transition (issue close),
// queued dependents whose non-abandoned dependencies are all done get
// /solve dispatched exactly once — including when two blockers' closes land
// concurrently (claim-first CAS), while unfinished blockers keep them
// queued, abandoned blockers count as satisfied, a store error on the
// dependency check fails CLOSED (no dispatch on unknown state), a failed
// /solve post reverts the claim, and the flag off is a no-op.

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// seedUnblockTask creates a task row for the auto-unblock fixtures at the
// given status, with an ExternalRef on issue `number` of o/r (the shape the
// task-backed submission writes for a dispatched task).
func seedUnblockTask(t *testing.T, tasks *state.MemoryTaskStore, id, session, title string, number int, status state.TaskStatus) {
	t.Helper()
	task := seedTaskRow(t, tasks, id, session, title, "body")
	if _, err := tasks.UpdateTask(context.Background(), task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = status
		cur.ExternalRef = &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   number,
			URL:      "https://github.com/o/r/issues/" + strconv.Itoa(number),
		}
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// unblockFixture builds a server + watcher with the auto-unblock flag as
// given. The blocker task owns issue #9; the dependent (queued, issue #2)
// depends on it; the planner session o/r exists for the ledger record.
func unblockFixture(t *testing.T, flagOn bool) (*Server, *TaskWatcher, *pruneFakeFetcher, *draftFakeGH, *state.MemoryTaskStore) {
	t.Helper()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	srv.tasksAutoUnblock = flagOn
	seedTaskSession(t, store, "sess-unblock")
	seedUnblockTask(t, tasks, "task-blocker", "sess-unblock", "Blocker", 9, state.TaskStatusSolving)
	seedUnblockTask(t, tasks, "task-dep", "sess-unblock", "Dep", 2, state.TaskStatusQueued)
	wireTaskDep(t, tasks, "task-dep", "task-blocker")
	fetcher := newPruneFakeFetcher()
	return srv, NewTaskWatcher(srv, fetcher, 0), fetcher, gh, tasks
}

func unblockComments(t *testing.T, gh *draftFakeGH, n int) []string {
	t.Helper()
	gh.mu.Lock()
	defer gh.mu.Unlock()
	return gh.comments[n]
}

func loadUnblockMeta(t *testing.T, srv *Server) *sessions.Metadata {
	t.Helper()
	meta, err := srv.state.Get(context.Background(), "sess-unblock")
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

// TestAutoUnblockDispatchesExactlyOnceAcrossSeams: with the flag on, the
// webhook close dispatches /solve on the queued dependent (issue #2) and
// flips it queued → solving once; the poll observing the same close is a
// no-op (the task is already done and the dependent already solving), so
// exactly one /solve comment lands. The dispatch is recorded in the
// session's SubmittedDrafts ledger with the solve flag.
func TestAutoUnblockDispatchesExactlyOnceAcrossSeams(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, fetcher, gh, tasks := unblockFixture(t, true)

	// Seed the poll watcher's cache at open so the later fetch is a real
	// open → closed flip (the poll double-detection seam).
	fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "open", Title: "Blocker"}
	if !w.fetchIssue(ctx, "o/r", 9) {
		t.Fatal("first fetchIssue must report a change")
	}

	// Webhook close: the lifecycle done transition fires the unblock.
	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status = %q, want solving", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
	}

	// Ledger agrees: the dependent's queued-solve ledger entry gains the
	// solve flag (queuedDispatched preserved — the label may have landed).
	meta := loadUnblockMeta(t, srv)
	if len(meta.SubmittedDrafts) != 1 {
		t.Fatalf("SubmittedDrafts = %+v, want one entry", meta.SubmittedDrafts)
	}
	if d := meta.SubmittedDrafts[0]; d.IssueNumber != 2 || !d.SolveDispatched {
		t.Fatalf("ledger entry = %+v, want issue #2 with SolveDispatched", d)
	}

	// Poll observes the same close: no second dispatch.
	fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "closed", Title: "Blocker"}
	w.fetchIssue(ctx, "o/r", 9)
	if got := unblockComments(t, gh, 2); len(got) != 1 {
		t.Fatalf("comments on issue #2 after poll seam = %v, want still exactly one", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after poll seam = %q, want solving", got)
	}
}

// TestAutoUnblockStaysQueuedWithAnotherOpenBlocker: a dependent with a
// second unfinished blocker stays queued (no /solve) when the first blocker
// closes, and only dispatches when the last one closes.
func TestAutoUnblockStaysQueuedWithAnotherOpenBlocker(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)
	// Second blocker on the dependent: solving, issue #10.
	seedUnblockTask(t, tasks, "task-blocker2", "sess-unblock", "Blocker2", 10, state.TaskStatusSolving)
	// SetDependencies replaces the set: re-wire with BOTH blockers.
	if err := tasks.SetDependencies(ctx, "task-dep", []string{"task-blocker", "task-blocker2"}); err != nil {
		t.Fatal(err)
	}

	// Close the first blocker: dependent must stay queued.
	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status with an open blocker = %q, want queued", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 with an open blocker = %v, want none", got)
	}

	// Close the last blocker: now it dispatches.
	w.webhookIssue(ctx, closedIssueWebhook(10))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after last blocker closed = %q, want solving", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
	}
}

// TestAutoUnblockAbandonedBlockerCountsAsSatisfied: an abandoned blocker
// imposes no constraint (taskDepsSatisfied's invariant); closing the one
// live blocker dispatches the dependent.
func TestAutoUnblockAbandonedBlockerCountsAsSatisfied(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)
	// An abandoned blocker with no issue at all.
	task := seedTaskRow(t, tasks, "task-dead", "sess-unblock", "Dead", "body")
	if _, err := tasks.UpdateTask(ctx, task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusAbandoned
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	// SetDependencies replaces the set: re-wire with BOTH blockers.
	if err := tasks.SetDependencies(ctx, "task-dep", []string{"task-blocker", "task-dead"}); err != nil {
		t.Fatal(err)
	}

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status = %q, want solving (abandoned blocker satisfied)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
	}
}

// TestAutoUnblockFlagOffIsNoop: with the flag off (default), the done
// transition leaves queued dependents alone — the external chain workflow
// remains the only dispatcher.
func TestAutoUnblockFlagOffIsNoop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, false)

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status with flag off = %q, want queued (unchanged behavior)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 with flag off = %v, want none", got)
	}
}

// TestAutoUnblockNeverFlipsNonQueuedDependents: the CAS guard only fires
// queued → solving — a dependent already solving (or submitted) is left
// untouched by the done transition, with no /solve posted.
func TestAutoUnblockNeverFlipsNonQueuedDependents(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)
	if _, err := tasks.UpdateTask(ctx, "task-dep", func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusSolving
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status = %q, want solving (untouched)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 for a non-queued dependent = %v, want none", got)
	}
}

// failDepsStore wraps a TaskStore with an injectable ListDependencies
// failure (the fail-closed store-error test).
type failDepsStore struct {
	state.TaskStore
	fail bool
}

func (f *failDepsStore) ListDependencies(ctx context.Context, taskID string) ([]state.Task, error) {
	if f.fail {
		return nil, errors.New("store unavailable")
	}
	return f.TaskStore.ListDependencies(ctx, taskID)
}

// TestAutoUnblockConcurrentBlockerClosesDispatchOnce: two blockers' close
// signals land concurrently (two webhook deliveries, each CAS-guarding
// only its own row) — both unblock passes can observe the dependent queued
// with all deps done. The claim-first CAS in dispatchUnblockedTask must
// still admit exactly one /solve comment and one queued → solving flip.
func TestAutoUnblockConcurrentBlockerClosesDispatchOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)
	seedUnblockTask(t, tasks, "task-blocker2", "sess-unblock", "Blocker2", 10, state.TaskStatusSolving)
	if err := tasks.SetDependencies(ctx, "task-dep", []string{"task-blocker", "task-blocker2"}); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); w.webhookIssue(ctx, closedIssueWebhook(9)) }()
	go func() { defer wg.Done(); w.webhookIssue(ctx, closedIssueWebhook(10)) }()
	wg.Wait()

	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status = %q, want solving", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve (claim-first CAS)", got)
	}
}

// TestAutoUnblockRevertsToQueuedOnPostFailure: the dispatch claim (queued →
// solving) happens BEFORE the /solve post; when the post fails, the claim
// is best-effort reverted to queued so a later observation can retry — the
// task must not be left stuck in solving with no dispatch, and no ledger
// solve flag may be recorded for a post that never landed.
func TestAutoUnblockRevertsToQueuedOnPostFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, _, gh, tasks := unblockFixture(t, true)
	gh.commentErrs = 1 // the /solve comment POST fails once (500)

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status after failed /solve post = %q, want queued (claim reverted for retry)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 after a failed post = %v, want none", got)
	}
	for _, d := range loadUnblockMeta(t, srv).SubmittedDrafts {
		if d.IssueNumber == 2 && d.SolveDispatched {
			t.Fatalf("ledger entry %+v records SolveDispatched for a post that failed", d)
		}
	}
}

// TestAutoUnblockFailsClosedOnDependencyStoreError: the unattended hook
// differs from the user-initiated #732 gate on store errors — a
// ListDependencies failure leaves the dependent QUEUED (no dispatch on
// unknown dependency state), and once the store is healthy again the next
// done transition dispatches it normally.
func TestAutoUnblockFailsClosedOnDependencyStoreError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)
	fs := &failDepsStore{TaskStore: tasks}
	w.hub.tasks = fs
	seedUnblockTask(t, tasks, "task-blocker2", "sess-unblock", "Blocker2", 10, state.TaskStatusSolving)
	if err := tasks.SetDependencies(ctx, "task-dep", []string{"task-blocker", "task-blocker2"}); err != nil {
		t.Fatal(err)
	}

	// Store error on the dependency check: no dispatch, even though the
	// blocker's own done transition succeeded.
	fs.fail = true
	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status on dependency-store error = %q, want queued (fail closed)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 on dependency-store error = %v, want none", got)
	}

	// Store healthy again: closing the last blocker dispatches.
	fs.fail = false
	w.webhookIssue(ctx, closedIssueWebhook(10))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after recovery = %q, want solving", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 after recovery = %v, want exactly one /solve", got)
	}
}
