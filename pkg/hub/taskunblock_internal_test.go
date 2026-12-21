package hub

// Auto-unblock tests (issue #733): on the done transition (issue close),
// queued dependents whose non-abandoned dependencies are all done get
// /solve dispatched exactly once — including when two blockers' closes land
// concurrently (claim-first CAS), while unfinished blockers keep them
// queued, abandoned blockers count as satisfied, a store error on the
// dependency check fails CLOSED (no dispatch on unknown state), the inline
// post retry rides out a transient failure and canceled deliveries (on a
// request-detached ctx, against a ctx-aware store), an exhausted retry
// loop reverts the claim (and never records the ledger solve flag), a
// close with state_reason != completed never dispatches (the
// agent-chain-issues.yml gate, #743 review), and the flag off is a no-op.

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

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
	// Keep the inline post retry fast in tests (default is ~1.25s spread).
	srv.unblockPostBackoffs = []time.Duration{time.Millisecond}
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
	fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "closed", StateReason: "completed", Title: "Blocker"}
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
// solving) happens BEFORE the /solve post; when every inline retry of the
// post fails, the claim is reverted to queued (the STRANDED log is the
// operator's re-trigger signal), and no ledger solve flag may be recorded
// for a post that never landed.
func TestAutoUnblockRevertsToQueuedOnPostFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, _, gh, tasks := unblockFixture(t, true)
	// Fail more comment POSTs than the retry loop attempts (1 + backoffs):
	// every attempt fails, so the claim reverts instead of dispatching.
	gh.commentErrs = 10

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status after failed /solve post = %q, want queued (claim reverted; STRANDED log is the re-trigger signal)", got)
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

// cancelStrictTaskStore simulates a ctx-aware task store backend (the real
// PostgresTaskStore's pool.Acquire/Query honor the caller's ctx): an
// already-cancelled ctx aborts the update instead of succeeding like the
// memory store does.
type cancelStrictTaskStore struct {
	state.TaskStore
}

// captureUpdateCtxStateStore records every ctx handed to Update so a test
// can prove the caller's ctx was detached: after the test cancels the
// request ctx, a context.WithoutCancel-derived ctx still reports Err() ==
// nil while the request ctx itself would report context.Canceled.
type captureUpdateCtxStateStore struct {
	state.SessionStateStore
	mu      sync.Mutex
	updates []context.Context
}

func (c *captureUpdateCtxStateStore) Update(ctx context.Context, id string, fn func(*sessions.Metadata) (*sessions.Metadata, error)) (*sessions.Metadata, error) {
	c.mu.Lock()
	c.updates = append(c.updates, ctx)
	c.mu.Unlock()
	return c.SessionStateStore.Update(ctx, id, fn)
}

// lastCtx returns the ctx of the most recent Update call.
func (c *captureUpdateCtxStateStore) lastCtx() context.Context {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.updates) == 0 {
		return nil
	}
	return c.updates[len(c.updates)-1]
}

func (c cancelStrictTaskStore) UpdateTask(ctx context.Context, id string, fn func(*state.Task) (*state.Task, error)) (*state.Task, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return c.TaskStore.UpdateTask(ctx, id, fn)
}

// unblockCancelFixture builds the auto-unblock fixture with a ctx-aware
// task store and a GitHub fake whose comment POSTs invoke onComment (with
// phase "pre" before serving and "post" after) — the hook for canceling
// the request ctx immediately around the /solve post.
func unblockCancelFixture(t *testing.T, onComment func(phase string)) (*Server, *TaskWatcher, *draftFakeGH, *state.MemoryTaskStore) {
	t.Helper()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	base := gh.handler()
	wrapped := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rest := strings.Split(strings.Trim(r.URL.Path, "/"), "/")[3:]
		if r.Method == http.MethodPost && len(rest) == 3 && rest[0] == "issues" && rest[2] == "comments" {
			if onComment != nil {
				onComment("pre")
			}
			base.ServeHTTP(w, r)
			if onComment != nil {
				onComment("post")
			}
			return
		}
		base.ServeHTTP(w, r)
	})
	srv, store, tasks := newTaskSubmitServer(t, wrapped)
	srv.tasksAutoUnblock = true
	srv.unblockPostBackoffs = []time.Duration{time.Millisecond}
	srv.tasks = cancelStrictTaskStore{tasks}
	seedTaskSession(t, store, "sess-unblock")
	seedUnblockTask(t, tasks, "task-blocker", "sess-unblock", "Blocker", 9, state.TaskStatusSolving)
	seedUnblockTask(t, tasks, "task-dep", "sess-unblock", "Dep", 2, state.TaskStatusQueued)
	wireTaskDep(t, tasks, "task-dep", "task-blocker")
	return srv, NewTaskWatcher(srv, newPruneFakeFetcher(), 0), gh, tasks
}

// TestAutoUnblockRevertsClaimDespiteRequestContextCancel pins the review
// fix: when the webhook delivery's ctx is canceled mid-dispatch (the post
// fails because GitHub's API is slow / the delivery budget expired), the
// claim rollback must run on a ctx DETACHED from the request — otherwise a
// ctx-aware store (Postgres) rejects the solving → queued revert too and
// the task is stranded in solving with no /solve posted and no future
// done transition able to re-fire it.
func TestAutoUnblockRevertsClaimDespiteRequestContextCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The /solve POST fails on every attempt (deterministically, like a
	// persistently slow-API 500) and the delivery ctx is canceled before
	// the fake returns its response, so the hub observes a canceled request
	// ctx by the time the retry loop and revert run — the revert must still
	// land on the detached ctx.
	_, w, gh, tasks := unblockCancelFixture(t, func(phase string) {
		if phase == "post" {
			cancel()
		}
	})
	gh.commentErrs = 10 // every /solve attempt fails (500)

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status after canceled delivery = %q, want queued (revert detached from request ctx)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 = %v, want none (post failed on canceled ctx)", got)
	}
}

// TestAutoUnblockLedgerWriteDetachedFromRequestContext: the SubmittedDrafts
// ledger write must run on a ctx DETACHED from the request: the /solve
// comment exists, so the ledger and the task row must agree even when the
// delivery dies right after the post lands. Proven by capturing the ctx
// handed to the state store's Update and verifying it survives cancellation
// of the request ctx (an attached ctx would carry the cancellation).
func TestAutoUnblockLedgerWriteDetachedFromRequestContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv, w, _, tasks := unblockCancelFixture(t, nil)
	cap := &captureUpdateCtxStateStore{SessionStateStore: srv.state}
	srv.state = cap

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status = %q, want solving", got)
	}
	meta := loadUnblockMeta(t, srv)
	var found bool
	for _, d := range meta.SubmittedDrafts {
		if d.IssueNumber == 2 && d.SolveDispatched {
			found = true
		}
	}
	if !found {
		t.Fatalf("SubmittedDrafts = %+v, want an issue #2 entry with SolveDispatched", meta.SubmittedDrafts)
	}

	// The ledger write's ctx must be detached: canceling the request ctx
	// (delivery dropped after the post landed) must not poison it.
	cancel()
	ledgerCtx := cap.lastCtx()
	if ledgerCtx == nil {
		t.Fatal("no state.Update observed for the ledger write")
	}
	if err := ledgerCtx.Err(); err != nil {
		t.Fatalf("ledger write ctx err = %v, want nil (must be detached from request ctx)", err)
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

// TestAutoUnblockRetriesPostInlineOnTransientFailure pins the #743-review
// fix: the hook fires only on the one-shot done transition, so a transient
// GitHub failure must be retried in-request rather than stranding the
// queued dependent. The first /solve POST fails (500); the retry loop's
// second attempt lands — the dependent ends solving with exactly one
// comment and the ledger solve flag.
func TestAutoUnblockRetriesPostInlineOnTransientFailure(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, w, _, gh, tasks := unblockFixture(t, true)
	gh.commentErrs = 1 // first attempt 500; the inline retry lands

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after transient post failures = %q, want solving (inline retry)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
	}
	var found bool
	for _, d := range loadUnblockMeta(t, srv).SubmittedDrafts {
		if d.IssueNumber == 2 && d.SolveDispatched {
			found = true
		}
	}
	if !found {
		t.Fatal("ledger entry for issue #2 missing SolveDispatched after retried post")
	}
}

// TestAutoUnblockPostRetrySurvivesRequestContextCancel: the retry loop
// rides a request-DETACHED ctx — a delivery canceled mid-dispatch (the
// fake cancels around the first, failing post) must not abort the retries:
// a canceled webhook delivery is exactly the transient failure the loop
// exists to absorb, so the second attempt still lands and the dependent
// dispatches despite the dead request ctx.
func TestAutoUnblockPostRetrySurvivesRequestContextCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, w, gh, tasks := unblockCancelFixture(t, func(phase string) {
		if phase == "post" {
			cancel()
		}
	})
	gh.commentErrs = 1 // first attempt fails; the delivery dies around it

	w.webhookIssue(ctx, closedIssueWebhook(9))
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after canceled delivery = %q, want solving (retried on detached ctx)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
	}
}

// TestAutoUnblockNotPlannedCloseDoesNotDispatch pins the #743-review gate:
// a blocker closed as "not_planned" still flips the task done (the issue
// did close), but the auto-unblock does NOT dispatch its dependents —
// parity with the agent-chain-issues.yml workflow's state_reason gate, so
// flipping --tasks-auto-unblock never authorizes work on a rejected or
// abandoned dependency.
func TestAutoUnblockNotPlannedCloseDoesNotDispatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, reason := range []string{"not_planned", "duplicate", ""} {
		t.Run("state_reason="+reason, func(t *testing.T) {
			t.Parallel()
			_, w, _, gh, tasks := unblockFixture(t, true)
			closed := closedIssueWebhook(9)
			closed.StateReason = reason
			w.webhookIssue(ctx, closed)
			if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
				t.Fatalf("blocker status = %q, want done (the close still completes the task)", got)
			}
			if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
				t.Fatalf("dependent status on %q close = %q, want queued (gate holds)", reason, got)
			}
			if got := unblockComments(t, gh, 2); len(got) != 0 {
				t.Fatalf("comments on issue #2 on %q close = %v, want none", reason, got)
			}
		})
	}
}

// TestAutoUnblockAfterPRMergeCompletedCloseDispatchesOnce pins the #769
// review regression: for a "Closes #N" PR, the merge (markTaskDoneForPR)
// frequently lands before GitHub's issue close (markTaskDoneForIssue) is
// observed. The merge path deliberately skips the #733 auto-unblock, so the
// completed close arriving on the ALREADY-done task must still run the
// unblock — otherwise the queued dependent is stranded forever. Repeat
// close signals must not double-dispatch (the claim-first CAS guard).
func TestAutoUnblockAfterPRMergeCompletedCloseDispatchesOnce(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)

	// The PR merge lands first: the blocker task flips done via the PR path
	// (no /solve — the merge path never auto-unblocks).
	w.hub.markTaskDoneForPR(ctx, "o/r", 77, &PullInfo{
		Number: 77, State: "closed", Merged: true, MergeCommitSHA: "sha",
		Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z",
	})
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status after PR merge = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status after PR merge = %q, want queued (merge never unblocks)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 after PR merge = %v, want none", got)
	}

	// The completed issue close lands afterwards: the task is already done,
	// but the #733 auto-unblock must still fire here — exactly once.
	closed := closedIssueWebhook(9) // StateReason: "completed"
	w.webhookIssue(ctx, closed)
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after late completed close = %q, want solving", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 || got[0] != "/solve" {
		t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
	}

	// A repeat close signal: the claim CAS guards — no second dispatch.
	w.webhookIssue(ctx, closed)
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusSolving {
		t.Fatalf("dependent status after repeat close = %q, want solving", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 1 {
		t.Fatalf("comments on issue #2 after repeat close = %v, want still exactly one", got)
	}
}

// TestAutoUnblockAfterPRMergeNotPlannedCloseDoesNotDispatch is the gate
// side of the same #769 review fix: the merge-beats-close compensation only
// applies to a completed close — a blocker already done via the PR path and
// then closed as not_planned keeps its dependents queued.
func TestAutoUnblockAfterPRMergeNotPlannedCloseDoesNotDispatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	_, w, _, gh, tasks := unblockFixture(t, true)

	w.hub.markTaskDoneForPR(ctx, "o/r", 77, &PullInfo{
		Number: 77, State: "closed", Merged: true, MergeCommitSHA: "sha",
		Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z",
	})

	closed := closedIssueWebhook(9)
	closed.StateReason = "not_planned"
	w.webhookIssue(ctx, closed)
	if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
		t.Fatalf("blocker status = %q, want done", got)
	}
	if got := lifecycleStatus(t, tasks, "task-dep"); got != state.TaskStatusQueued {
		t.Fatalf("dependent status on not_planned close = %q, want queued (gate holds)", got)
	}
	if got := unblockComments(t, gh, 2); len(got) != 0 {
		t.Fatalf("comments on issue #2 on not_planned close = %v, want none", got)
	}
}

// TestAutoUnblockPollSeamHonorsStateReason: the poll fetch carries
// state_reason through IssueInfo (board_fetcher parses it), so the poll
// detection seam applies the same gate: a poll-observed completed close
// dispatches the dependent, a poll-observed not_planned close does not.
func TestAutoUnblockPollSeamHonorsStateReason(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		reason     string
		wantStatus state.TaskStatus
		wantSolve  bool
	}{
		{"completed close dispatches", "completed", state.TaskStatusSolving, true},
		{"not_planned close does not", "not_planned", state.TaskStatusQueued, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, w, fetcher, gh, tasks := unblockFixture(t, true)
			fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "open", Title: "Blocker"}
			w.fetchIssue(ctx, "o/r", 9)

			fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "closed", StateReason: tc.reason, Title: "Blocker"}
			w.fetchIssue(ctx, "o/r", 9)
			if got := lifecycleStatus(t, tasks, "task-blocker"); got != state.TaskStatusDone {
				t.Fatalf("blocker status = %q, want done", got)
			}
			if got := lifecycleStatus(t, tasks, "task-dep"); got != tc.wantStatus {
				t.Fatalf("dependent status on poll %q close = %q, want %q", tc.reason, got, tc.wantStatus)
			}
			got := unblockComments(t, gh, 2)
			if tc.wantSolve {
				if len(got) != 1 || got[0] != "/solve" {
					t.Fatalf("comments on issue #2 = %v, want exactly one /solve", got)
				}
			} else if len(got) != 0 {
				t.Fatalf("comments on issue #2 on %q close = %v, want none", tc.reason, got)
			}
		})
	}
}
