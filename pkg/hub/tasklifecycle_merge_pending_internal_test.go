package hub

// Pending merged-PR retry tests (#769 review): markTaskDoneForPR reports a
// transient TaskStore failure as a definitive miss would, so the first
// merge observation on the poll seam queues the (repo, prNumber) key in
// TaskWatcher.pendingTaskMerges and the next PollOnce sweep re-attempts it
// until it settles — a PR-keyed task has no issue-close compensation path,
// and the cached Merged=true record suppresses every later webhook/poll
// re-detection.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// flakyTaskStore wraps a TaskStore, failing the first nFail UpdateTask calls
// with a transient error (everything else delegates to the wrapped store).
type flakyTaskStore struct {
	state.TaskStore
	mu    sync.Mutex
	nFail int
}

func (s *flakyTaskStore) UpdateTask(ctx context.Context, id string, fn func(*state.Task) (*state.Task, error)) (*state.Task, error) {
	s.mu.Lock()
	if s.nFail > 0 {
		s.nFail--
		s.mu.Unlock()
		return nil, errors.New("transient store blip")
	}
	s.mu.Unlock()
	return s.TaskStore.UpdateTask(ctx, id, fn)
}

// flakyLookupTaskStore wraps a TaskStore, failing LookupByIssueRef with a
// transient (non-NotFound) error for one specific issue number — the
// stitch-probe blip the #769 lookup-threading review pins (everything else
// delegates to the wrapped store).
type flakyLookupTaskStore struct {
	state.TaskStore
	mu    sync.Mutex
	issue int // issue number whose lookup fails; 0 disables
}

func (s *flakyLookupTaskStore) LookupByIssueRef(ctx context.Context, repo, provider string, issueNumber int) (*state.Task, error) {
	s.mu.Lock()
	fail := s.issue != 0 && issueNumber == s.issue
	s.mu.Unlock()
	if fail {
		return nil, errors.New("transient lookup blip")
	}
	return s.TaskStore.LookupByIssueRef(ctx, repo, provider, issueNumber)
}

// TestMergedPRDoneRetriedAfterTransientStoreError pins the #769 review
// retry: a transient UpdateTask failure on the first merged-PR observation
// must not strand the PR-keyed task — the watcher queues the key and the
// next poll sweep completes the transition and clears the pending set.
func TestMergedPRDoneRetriedAfterTransientStoreError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	// A live session carrying the PR so the card is poll-eligible.
	seedPruneMeta(t, store, sessions.Metadata{
		SessionID:   "sess-mr",
		Repo:        "o/r",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
		PRNumber:    77,
	})
	// The PR-keyed task (the lazy-mint shape: ExternalRef.Number is the PR
	// number, so the PR-number reverse lookup finds it directly).
	task := seedTaskRow(t, tasks, "task-pr", "", "pr-keyed task", "body")
	if _, err := tasks.UpdateTask(ctx, task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusSolving
		cur.ExternalRef = &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   77,
			URL:      "https://github.com/o/r/pull/77",
		}
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	fetcher := newPruneFakeFetcher()
	fetcher.pulls["o/r#77"] = &PullInfo{
		Number: 77, State: "closed", Merged: true, MergedAt: "2026-01-01T00:00:00Z",
		MergeCommitSHA: "msha", Head: "bot/issue-9", Base: "main", UpdatedAt: "2026-01-01T00:00:00Z",
	}
	w := NewTaskWatcher(srv, fetcher, 0)

	// First observation (first-seen merged PR → the poll self-heal fires the
	// transition): the store blip fails the done write, so the task stays
	// solving and the key lands in the pending set.
	flaky := &flakyTaskStore{TaskStore: tasks, nFail: 1}
	srv.tasks = flaky
	w.PollOnce(ctx)
	if got := lifecycleStatus(t, tasks, "task-pr"); got != state.TaskStatusSolving {
		t.Fatalf("status after failed transition = %q, want solving (write never applied)", got)
	}
	w.mu.Lock()
	pending := w.pendingTaskMerges["o/r#77"]
	w.mu.Unlock()
	if !pending {
		t.Fatal("o/r#77 missing from pendingTaskMerges after the transient store error")
	}

	// Next sweep: the pending key re-attempts and settles; pending clears.
	w.PollOnce(ctx)
	if got := lifecycleStatus(t, tasks, "task-pr"); got != state.TaskStatusDone {
		t.Fatalf("status after retry sweep = %q, want done", got)
	}
	w.mu.Lock()
	_, stillPending := w.pendingTaskMerges["o/r#77"]
	w.mu.Unlock()
	if stillPending {
		t.Fatal("o/r#77 still pending after the retry settled")
	}
}

// TestMergedPRDoneRetriedAcrossRestart pins the #769 review follow-up: the
// pending set is process-local, but the merged PR record it belongs to is
// persisted to the shared board cache (and re-hydrated at boot with the
// merged watermark). A hub restart between a transient markTaskDoneForPR
// failure and the next PollOnce must not strand the PR-keyed task: warm
// hydration re-enqueues every restored Merged pair into pendingTaskMerges,
// so the first sweep after the restart re-attempts (and settles) the
// transition even though no merge is observed again.
func TestMergedPRDoneRetriedAcrossRestart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedPruneMeta(t, store, sessions.Metadata{
		SessionID:   "sess-mr-restart",
		Repo:        "o/r",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
		PRNumber:    77,
	})
	task := seedTaskRow(t, tasks, "task-pr-rs", "", "pr-keyed task", "body")
	if _, err := tasks.UpdateTask(ctx, task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusSolving
		cur.ExternalRef = &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   77,
			URL:      "https://github.com/o/r/pull/77",
		}
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Shared board-cache store: the restarted watcher warm-hydrates from the
	// rows the pre-restart watcher wrote through.
	boardCache := state.NewMemoryBoardCacheStore()

	// Pre-restart watcher: the first merged-PR observation hits a transient
	// TaskStore failure, so the done write never lands and the pending key is
	// queued in-process. The merged record itself is persisted by the sweep's
	// write-through — the evidence that survives the restart.
	fetcherA := newPruneFakeFetcher()
	fetcherA.pulls["o/r#77"] = &PullInfo{
		Number: 77, State: "closed", Merged: true, MergedAt: "2026-01-01T00:00:00Z",
		MergeCommitSHA: "msha", Head: "bot/issue-9", Base: "main", UpdatedAt: "2026-01-01T00:00:00Z",
	}
	wa := NewTaskWatcher(srv, fetcherA, 0, WithBoardCache(boardCache))
	srv.tasks = &flakyTaskStore{TaskStore: tasks, nFail: 1}
	wa.PollOnce(ctx)
	if got := lifecycleStatus(t, tasks, "task-pr-rs"); got != state.TaskStatusSolving {
		t.Fatalf("status after failed transition = %q, want solving (write never applied)", got)
	}
	// The pre-restart watcher (and its pending set) now dies — simulating a
	// deploy/OOMKill mid-retry — and the task store recovers.
	srv.tasks = tasks

	// Post-restart watcher: warm hydration must restore the pending key from
	// the persisted merged record alone.
	fetcherB := newPruneFakeFetcher()
	fetcherB.pulls["o/r#77"] = fetcherA.pulls["o/r#77"]
	wb := NewTaskWatcher(srv, fetcherB, 0, WithBoardCache(boardCache))
	if !wb.hydrateBoardCache(ctx) {
		t.Fatal("warm hydration did not report a change (persisted merged record not restored?)")
	}
	wb.mu.Lock()
	pending := wb.pendingTaskMerges["o/r#77"]
	wb.mu.Unlock()
	if !pending {
		t.Fatal("o/r#77 not re-enqueued into pendingTaskMerges at hydrate time (restarted mid-retry would strand it)")
	}

	// The first sweep after the restart re-attempts the transition and
	// settles it, even though no merge is observed again (prev != nil,
	// watermark already fired).
	wb.PollOnce(ctx)
	if got := lifecycleStatus(t, tasks, "task-pr-rs"); got != state.TaskStatusDone {
		t.Fatalf("status after restart retry sweep = %q, want done", got)
	}
	wb.mu.Lock()
	_, stillPending := wb.pendingTaskMerges["o/r#77"]
	wb.mu.Unlock()
	if stillPending {
		t.Fatal("o/r#77 still pending after the restart retry settled")
	}
}

// TestMergedPRDoneRetriedAfterTransientLookupBlip pins the #769 review
// lookup-threading fix: a transient LookupByIssueRef error on resolveTaskForPR's
// stitch probe is indistinguishable from a clean miss inside the closure, so
// the probe threads a transient flag out and the final miss settles as
// inconclusive (ok=false) — markTaskDoneForPR reports transient and the
// pendingTaskMerges retry queues the key instead of stranding the issue-keyed
// task (which has no issue-close compensation path for a keyword-less merge).
func TestMergedPRDoneRetriedAfterTransientLookupBlip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	// A live session carrying the PR so the card is poll-eligible, but with
	// no issue number — the session scan must not resolve the PR, leaving
	// the (blipping) stitch lookup as the only resolution source.
	seedPruneMeta(t, store, sessions.Metadata{
		SessionID:   "sess-mr-blip",
		Repo:        "o/r",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		UpdatedAt:   time.Now().UTC().Format(time.RFC3339),
		PRNumber:    77,
	})
	// Issue-keyed task owning issue #9: the bot/issue-9 head-branch stitch
	// is the only source that can resolve PR #77 back to it.
	task := seedLifecycleTask(t, tasks, "task-blip", state.TaskStatusSolving)
	if task == nil {
		t.Fatal("seedLifecycleTask returned no task")
	}
	fetcher := newPruneFakeFetcher()
	fetcher.pulls["o/r#77"] = &PullInfo{
		Number: 77, State: "closed", Merged: true, MergedAt: "2026-01-01T00:00:00Z",
		MergeCommitSHA: "msha", Head: "bot/issue-9", Base: "main", UpdatedAt: "2026-01-01T00:00:00Z",
	}
	w := NewTaskWatcher(srv, fetcher, 0)

	// First observation: the stitch probe (issue #9) blips, the session scan
	// has no issue number to resolve, and the miss must settle as
	// inconclusive — the task stays solving and the key queues for retry.
	srv.tasks = &flakyLookupTaskStore{TaskStore: tasks, issue: 9}
	w.PollOnce(ctx)
	if got := lifecycleStatus(t, tasks, "task-blip"); got != state.TaskStatusSolving {
		t.Fatalf("status after blipped lookup = %q, want solving (transition never applied)", got)
	}
	w.mu.Lock()
	pending := w.pendingTaskMerges["o/r#77"]
	w.mu.Unlock()
	if !pending {
		t.Fatal("o/r#77 missing from pendingTaskMerges after the transient lookup blip (the miss settled as a definitive)")
	}

	// Next sweep with the store recovered: the pending key re-attempts and
	// settles; pending clears.
	srv.tasks = tasks
	w.PollOnce(ctx)
	if got := lifecycleStatus(t, tasks, "task-blip"); got != state.TaskStatusDone {
		t.Fatalf("status after retry sweep = %q, want done", got)
	}
	w.mu.Lock()
	_, stillPending := w.pendingTaskMerges["o/r#77"]
	w.mu.Unlock()
	if stillPending {
		t.Fatal("o/r#77 still pending after the retry settled")
	}
}
