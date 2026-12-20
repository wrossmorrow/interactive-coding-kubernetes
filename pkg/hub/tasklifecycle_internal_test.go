package hub

// Issue-close task lifecycle tests (issue #728): both detection seams —
// the webhook "closed" delivery (webhookIssue) and the poll open → closed
// flip (fetchIssue) — transition the owning task to done, ignore abandoned
// tasks, and no-op on repeat signals.

import (
	"context"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// seedLifecycleTask creates a submitted+dispatched task owning issue #9 of
// o/r (the ExternalRef shape the task-backed submission writes) at the
// given status.
func seedLifecycleTask(t *testing.T, tasks *state.MemoryTaskStore, id string, status state.TaskStatus) *state.Task {
	t.Helper()
	task := seedTaskRow(t, tasks, id, "sess-life", "lifecycle task "+id, "body")
	if _, err := tasks.UpdateTask(context.Background(), task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = status
		cur.ExternalRef = &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   9,
			URL:      "https://github.com/o/r/issues/9",
		}
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	return getTaskPtr(t, tasks, task.ID)
}

func getTaskPtr(t *testing.T, tasks *state.MemoryTaskStore, id string) *state.Task {
	t.Helper()
	task, err := tasks.GetTask(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return task
}

func lifecycleStatus(t *testing.T, tasks *state.MemoryTaskStore, id string) state.TaskStatus {
	t.Helper()
	return getTaskPtr(t, tasks, id).Status
}

func lifecycleWatcher(t *testing.T) (*TaskWatcher, *pruneFakeFetcher, *state.MemoryTaskStore) {
	t.Helper()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	fetcher := newPruneFakeFetcher()
	w := NewTaskWatcher(srv, fetcher, 0)
	return w, fetcher, tasks
}

func closedIssueWebhook(number int) *GitHubWebhookIssue {
	return &GitHubWebhookIssue{
		Action:      "closed",
		Number:      number,
		State:       "closed",
		StateReason: "completed", // the #733 auto-unblock gate keys on this
		Repo:        GitHubWebhookRepo{FullName: "o/r"},
	}
}

// TestIssueCloseSatisfiedDependencies pins the #743-review gate: only a
// "completed" close satisfies a dependent's dependency (matching the
// agent-chain-issues.yml workflow), case-insensitively and trim-tolerant;
// not_planned/duplicate closes and an empty reason do not.
func TestIssueCloseSatisfiedDependencies(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reason string
		want   bool
	}{
		{"completed", true},
		{"COMPLETED", true},
		{" completed ", true},
		{"not_planned", false},
		{"duplicate", false},
		{"reopened", false},
		{"", false},
		{"garbage", false},
	} {
		if got := issueCloseSatisfiedDependencies(tc.reason); got != tc.want {
			t.Fatalf("issueCloseSatisfiedDependencies(%q) = %v, want %v", tc.reason, got, tc.want)
		}
	}
}

// TestTaskLifecycleWebhookClosedMarksDone drives the webhook "closed"
// delivery for a solving task: the task flips to done, a repeat delivery
// is a no-op, and abandoned/done-adjacent guards hold.
func TestTaskLifecycleWebhookClosedMarksDone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		id         string
		from       state.TaskStatus
		wantStatus state.TaskStatus
	}{
		{"solving advances to done", "tc-solving", state.TaskStatusSolving, state.TaskStatusDone},
		{"in_review advances to done", "tc-review", state.TaskStatusInReview, state.TaskStatusDone},
		{"queued advances to done", "tc-queued", state.TaskStatusQueued, state.TaskStatusDone},
		{"abandoned is never resurrected", "tc-abandoned", state.TaskStatusAbandoned, state.TaskStatusAbandoned},
		{"done stays done", "tc-done", state.TaskStatusDone, state.TaskStatusDone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			w, _, tasks := lifecycleWatcher(t)
			seedLifecycleTask(t, tasks, tc.id, tc.from)

			w.webhookIssue(ctx, closedIssueWebhook(9))
			if got := lifecycleStatus(t, tasks, tc.id); got != tc.wantStatus {
				t.Fatalf("status after webhook close = %q, want %q", got, tc.wantStatus)
			}

			// Repeat close delivery: no-op in both directions.
			w.webhookIssue(ctx, closedIssueWebhook(9))
			if got := lifecycleStatus(t, tasks, tc.id); got != tc.wantStatus {
				t.Fatalf("status after repeat webhook close = %q, want %q", got, tc.wantStatus)
			}
		})
	}
}

// TestTaskLifecycleWebhookClosedUnlinkedIssueIsNoop: a close for an issue
// no task owns leaves the store untouched (and does not fail).
func TestTaskLifecycleWebhookClosedUnlinkedIssueIsNoop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w, _, tasks := lifecycleWatcher(t)
	seedLifecycleTask(t, tasks, "tc-unlinked", state.TaskStatusSolving)
	w.webhookIssue(ctx, closedIssueWebhook(1234))
	if got := lifecycleStatus(t, tasks, "tc-unlinked"); got != state.TaskStatusSolving {
		t.Fatalf("unlinked close mutated an unrelated task: %q", got)
	}
}

// TestTaskLifecycleWebhookLateClosedStaleGuard covers the out-of-order
// GitHub delivery edge (review of #736): a "labeled"/"edited" event
// delivered after the issue closed caches State=closed at T1, then the
// late "closed" delivery arrives at T0 (older). The stale guard drops the
// payload, but the close lifecycle signal must still fire when the newer
// cached state is also closed (known-terminal, not reopened) — otherwise
// the task sits in solving/in_review forever with no other path to done.
// The signal must NOT fire when the newer cached state is open (reopen).
func TestTaskLifecycleWebhookLateClosedStaleGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("late closed delivery over closed cache still marks done", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedLifecycleTask(t, tasks, "ooc-stale-closed", state.TaskStatusSolving)
		// Newer cached state: already closed via a later event (T1).
		w.mu.Lock()
		w.issueData["o/r#9"] = &IssueInfo{Number: 9, State: "closed", Title: "linked issue", UpdatedAt: "2026-01-02T00:00:00Z"}
		w.mu.Unlock()

		late := closedIssueWebhook(9)
		late.UpdatedAt = "2026-01-01T00:00:00Z" // older than the cached T1
		w.webhookIssue(ctx, late)
		if got := lifecycleStatus(t, tasks, "ooc-stale-closed"); got != state.TaskStatusDone {
			t.Fatalf("late closed delivery dropped the close signal: status = %q, want done", got)
		}
	})

	t.Run("late closed delivery over reopened cache is a no-op", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedLifecycleTask(t, tasks, "ooc-stale-open", state.TaskStatusSolving)
		// Newer cached state: reopened (open at T1).
		w.mu.Lock()
		w.issueData["o/r#9"] = &IssueInfo{Number: 9, State: "open", Title: "linked issue", UpdatedAt: "2026-01-02T00:00:00Z"}
		w.mu.Unlock()

		late := closedIssueWebhook(9)
		late.UpdatedAt = "2026-01-01T00:00:00Z" // older than the cached T1
		w.webhookIssue(ctx, late)
		if got := lifecycleStatus(t, tasks, "ooc-stale-open"); got != state.TaskStatusSolving {
			t.Fatalf("late closed delivery fired on a reopened issue: status = %q, want solving", got)
		}
	})
}

// TestTaskLifecyclePollFlipMarksDone drives the poll seam (fetchIssue): the
// first-seen open issue is not a transition; the cached open → fetched
// closed flip marks the owning task done; the repeat sweep is a no-op; and
// abandoned tasks are ignored.
func TestTaskLifecyclePollFlipMarksDone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		id         string
		from       state.TaskStatus
		wantStatus state.TaskStatus
	}{
		{"solving flips to done", "pl-solving", state.TaskStatusSolving, state.TaskStatusDone},
		{"abandoned is never resurrected", "pl-abandoned", state.TaskStatusAbandoned, state.TaskStatusAbandoned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, fetcher, tasks := lifecycleWatcher(t)
			fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "open", Title: "linked issue"}
			seedLifecycleTask(t, tasks, tc.id, tc.from)

			// First-seen open: seeds the cache, no transition signal.
			if w.fetchIssue(ctx, "o/r", 9) == false {
				t.Fatal("first fetchIssue must report a change")
			}
			if got := lifecycleStatus(t, tasks, tc.id); got != tc.from {
				t.Fatalf("first-seen open flipped status: %q", got)
			}

			// Open → closed flip: the transition fires.
			fetcher.issues["o/r#9"] = &IssueInfo{Number: 9, State: "closed", Title: "linked issue"}
			w.fetchIssue(ctx, "o/r", 9)
			if got := lifecycleStatus(t, tasks, tc.id); got != tc.wantStatus {
				t.Fatalf("status after poll close flip = %q, want %q", got, tc.wantStatus)
			}

			// Repeat sweep on the settled closed state: no-op.
			w.fetchIssue(ctx, "o/r", 9)
			if got := lifecycleStatus(t, tasks, tc.id); got != tc.wantStatus {
				t.Fatalf("status after repeat poll sweep = %q, want %q", got, tc.wantStatus)
			}
		})
	}
}

// TestIssueClosedTransition pins the poll-flip predicate: only a cached
// non-closed → fetched closed flip is a transition; first-seen (nil prev),
// reopen, and already-closed pairs are not.
func TestIssueClosedTransition(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		prev *IssueInfo
		next *IssueInfo
		want bool
	}{
		{"open to closed", &IssueInfo{State: "open"}, &IssueInfo{State: "closed"}, true},
		{"empty state to closed", &IssueInfo{}, &IssueInfo{State: "closed"}, true},
		{"closed to open", &IssueInfo{State: "closed"}, &IssueInfo{State: "open"}, false},
		{"closed to closed", &IssueInfo{State: "closed"}, &IssueInfo{State: "closed"}, false},
		{"open to open", &IssueInfo{State: "open"}, &IssueInfo{State: "open"}, false},
		{"first seen closed", nil, &IssueInfo{State: "closed"}, false},
		{"last seen open", &IssueInfo{State: "open"}, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := issueClosedTransition(tc.prev, tc.next); got != tc.want {
				t.Fatalf("issueClosedTransition(%+v, %+v) = %v, want %v", tc.prev, tc.next, got, tc.want)
			}
		})
	}
}
