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
