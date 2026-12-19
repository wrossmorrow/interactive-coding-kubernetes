package slackbot

// Task-backed reaction tests (issue #699): the reacted draft message is
// resolved through the hub's task_notifications receipts (no draftseam
// ordinal/fingerprint), acts on the durable task row, and the seam-key
// path stays as the fallback for zero-task sessions.

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// fakeTaskResolver resolves (or misses) notification receipts for the
// reaction handler.
type fakeTaskResolver struct {
	mu     sync.Mutex
	task   *state.Task
	err    error
	calls  []string
	taskID string // optional: resolve by message id instead of the fixed task
}

func (f *fakeTaskResolver) LookupTaskByNotification(_ context.Context, provider, targetID, messageID string) (*state.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, provider+" "+targetID+" "+messageID)
	if f.err != nil {
		return nil, f.err
	}
	if f.task != nil {
		return f.task, nil
	}
	return nil, state.ErrTaskNotFound
}

func (f *fakeTaskResolver) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

// fakeTaskSubmitter records SubmitTask calls and returns canned
// submissions.
type fakeTaskSubmitter struct {
	mu    sync.Mutex
	subs  []hub.PlannerDraftSubmission
	err   error
	calls []struct{ taskID, mode string }
}

func (f *fakeTaskSubmitter) SubmitTask(_ context.Context, taskID, mode string) ([]hub.PlannerDraftSubmission, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, struct{ taskID, mode string }{taskID, mode})
	return f.subs, f.err
}

func (f *fakeTaskSubmitter) snapshot() []struct{ taskID, mode string } {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]struct{ taskID, mode string }(nil), f.calls...)
}

// taskDraft builds the task a reacted task-backed draft message resolves
// to (session sess-9; the seam-thread store has NO key for 444.555, so a
// task path resolution proves the receipt lookup ran).
func taskDraft() *state.Task {
	return &state.Task{
		ID:               "01a0-0000-7000-8000-0000000000aa",
		Repo:             "o/r",
		Title:            "Task One",
		Status:           state.TaskStatusDraft,
		PlannerSessionID: "sess-9",
	}
}

// TestTaskReactionCreateIssue: 👍 on a receipt-backed draft message
// submits THAT task by id (mode "") — no seam key, no draft registry
// read — and posts the runSubmit summary shape in the message's thread.
func TestTaskReactionCreateIssue(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	resolver := &fakeTaskResolver{task: taskDraft()}
	submitter := &fakeTaskSubmitter{subs: []hub.PlannerDraftSubmission{
		{Title: "Task One", IssueNumber: 5, HTMLURL: "https://github.com/o/r/issues/5"},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.TaskNotifications = resolver
		c.TaskSubmitter = submitter
	})
	driveReaction(t, l, "e-task-plus", "+1")
	waitFor(t, "task submission", func() bool { return len(submitter.snapshot()) == 1 })
	calls := submitter.snapshot()
	if calls[0].taskID != taskDraft().ID || calls[0].mode != "" {
		t.Fatalf("SubmitTask call = %+v, want task %s / mode \"\"", calls[0], taskDraft().ID)
	}
	if got := resolver.snapshot(); len(got) != 1 || got[0] != "slack C1 444.555" {
		t.Fatalf("resolver calls = %v, want [slack C1 444.555]", got)
	}
	waitFor(t, "summary reply in draft thread", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "✓ #5 Task One") &&
				strings.Contains(p.Text, "github.com/o/r/issues/5")
		}
		return false
	})
}

// TestTaskReactionCreateAndSolveMode: ✅ submits the task with mode solve.
func TestTaskReactionCreateAndSolveMode(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	submitter := &fakeTaskSubmitter{subs: []hub.PlannerDraftSubmission{
		{Title: "Task One", IssueNumber: 5, HTMLURL: "https://github.com/o/r/issues/5", Solve: true},
	}}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.TaskNotifications = &fakeTaskResolver{task: taskDraft()}
		c.TaskSubmitter = submitter
	})
	driveReaction(t, l, "e-task-check", "white_check_mark")
	waitFor(t, "task solve submission", func() bool { return len(submitter.snapshot()) == 1 })
	if calls := submitter.snapshot(); calls[0].mode != hub.PlannerDraftModeSolve {
		t.Fatalf("SubmitTask mode = %q, want solve", calls[0].mode)
	}
}

// TestTaskReactionRequestFeedback: ✖ prompts the owning planner session
// with the task title; the task submitter is never called.
func TestTaskReactionRequestFeedback(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	disp := &fakeDispatch{}
	submitter := &fakeTaskSubmitter{}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", disp, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.TaskNotifications = &fakeTaskResolver{task: taskDraft()}
		c.TaskSubmitter = submitter
	})
	driveReaction(t, l, "e-task-x", "x")
	waitFor(t, "planner feedback prompt", func() bool {
		_, prompts := disp.snapshot()
		return len(prompts) == 1
	})
	_, prompts := disp.snapshot()
	if prompts[0].id != "sess-9" {
		t.Fatalf("feedback prompt session = %q, want sess-9", prompts[0].id)
	}
	if !strings.Contains(prompts[0].prompt, "Task One") || !strings.Contains(prompts[0].prompt, "needs feedback") {
		t.Fatalf("feedback prompt = %q, want the task title and a needs-feedback ask", prompts[0].prompt)
	}
	if len(submitter.snapshot()) != 0 {
		t.Fatalf("feedback reaction called the task submitter: %+v", submitter.snapshot())
	}
	waitFor(t, "acknowledgment in draft thread", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "needs-feedback")
		}
		return false
	})
}

// TestTaskReactionFallsBackToSeamKey: an unmatched receipt
// (state.ErrTaskNotFound — a zero-task/legacy session) falls through to
// the pre-#699 seam-key path unchanged.
func TestTaskReactionFallsBackToSeamKey(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	selector := &fakeSelector{subs: []hub.PlannerDraftSubmission{
		{Title: "Fix widget race", IssueNumber: 2, HTMLURL: "https://github.com/o/r/issues/2"},
	}}
	resolver := &fakeTaskResolver{err: state.ErrTaskNotFound}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, seamThreads(t), &fakeTokens{}, "U1", func(c *Config) {
		c.TaskNotifications = resolver
		c.DraftSelector = selector
		c.DraftRegistry = &fakeDraftReader{drafts: threeDrafts()}
	})
	driveReaction(t, l, "e-task-fallback", "+1")
	waitFor(t, "legacy seam submission", func() bool { return selector.numCalls() == 1 })
	calls := selector.snapshot()
	if calls[0].id != "sess-9" || len(calls[0].indices) != 1 || calls[0].indices[0] != 1 {
		t.Fatalf("fallback SubmitPlannerDraftsSelected call = %+v, want sess-9/[1]", calls[0])
	}
	if len(resolver.snapshot()) != 1 {
		t.Fatalf("resolver calls = %v, want exactly the one lookup", resolver.snapshot())
	}
}

// TestTaskReactionNilSubmitter: a receipt-resolved task without a wired
// TaskSubmitter gets an in-thread error and stays inert.
func TestTaskReactionNilSubmitter(t *testing.T) {
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.TaskNotifications = &fakeTaskResolver{task: taskDraft()}
	})
	driveReaction(t, l, "e-task-nil-sub", "+1")
	waitFor(t, "task submitter error reply", func() bool {
		for _, p := range slack.snapshot() {
			return p.ThreadTS == "444.555" && strings.Contains(p.Text, "task submission surface")
		}
		return false
	})
}

// TestTaskReactionPermWriteDenial: with repo-scope enforcement on, a
// reactor without PermWrite on the session's repo (the actual write
// target) gets an in-thread denial and the task submitter is never called
// (same gate as the seam path).
func TestTaskReactionPermWriteDenial(t *testing.T) {
	az := &fakeAuthorizer{perm: hub.PermNone, ok: false}
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	submitter := &fakeTaskSubmitter{}
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.UserMap = "U1:alice"
		c.Authorizer = az
		c.TaskNotifications = &fakeTaskResolver{task: taskDraft()}
		c.TaskSubmitter = submitter
		c.SessionRepo = func(_ context.Context, id string) (string, bool) { return "o/r", true }
	})
	driveReaction(t, l, "e-task-deny", "+1")
	waitFor(t, "repo denial", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "not authorized for o/r") {
				return true
			}
		}
		return false
	})
	if len(submitter.snapshot()) != 0 {
		t.Fatalf("denied task reaction called the submitter: %+v", submitter.snapshot())
	}
	// The gate authorizes on the session's repo (o/r here — the repo the
	// submit pipeline actually writes to), not the task row's.
	if got := az.snapshot(); len(got) != 1 || !strings.Contains(got[0], "o/r") {
		t.Fatalf("authorizer calls = %v, want one on o/r", got)
	}
}

// TestTaskReactionAuthorizesOnSessionRepo: when the task row's repo differs
// from its session's repo, the gate must authorize the SESSION's repo —
// submitTasksEntry/submitTaskDrafts create the issue in meta.Repo
// regardless of the task row's repo, so the gate must cover the repo the
// privileged write actually lands in (issue #713 review).
func TestTaskReactionAuthorizesOnSessionRepo(t *testing.T) {
	az := &fakeAuthorizer{perm: hub.PermNone, ok: false}
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	submitter := &fakeTaskSubmitter{}
	task := taskDraft()
	task.Repo = "task/repo" // deliberately different from the session's repo
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.UserMap = "U1:alice"
		c.Authorizer = az
		c.TaskNotifications = &fakeTaskResolver{task: task}
		c.TaskSubmitter = submitter
		c.SessionRepo = func(_ context.Context, id string) (string, bool) { return "sess/repo", true }
	})
	driveReaction(t, l, "e-task-sessrepo", "+1")
	waitFor(t, "session-repo denial", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "not authorized for sess/repo") {
				return true
			}
		}
		return false
	})
	if len(submitter.snapshot()) != 0 {
		t.Fatalf("denied task reaction called the submitter: %+v", submitter.snapshot())
	}
	got := az.snapshot()
	if len(got) != 1 || !strings.Contains(got[0], "sess/repo") {
		t.Fatalf("authorizer calls = %v, want one on the session repo sess/repo (the write target), not task/repo", got)
	}
}

// TestTaskReactionRepoGateFallsBackToTaskRepo: when the session repo cannot
// be resolved, the gate falls back to the task row's repo (issue #713
// review fallback direction).
func TestTaskReactionRepoGateFallsBackToTaskRepo(t *testing.T) {
	az := &fakeAuthorizer{perm: hub.PermNone, ok: false}
	slack := &slackFake{}
	srv := newFakeServer(t, slack)
	submitter := &fakeTaskSubmitter{}
	task := taskDraft() // Repo "o/r", session sess-9
	l := newTestListenerCfg(t, srv.URL, "http://unused.invalid", &fakeDispatch{}, newMemThreads(), &fakeTokens{}, "U1", func(c *Config) {
		c.UserMap = "U1:alice"
		c.Authorizer = az
		c.TaskNotifications = &fakeTaskResolver{task: task}
		c.TaskSubmitter = submitter
		c.SessionRepo = func(_ context.Context, id string) (string, bool) { return "", false }
	})
	driveReaction(t, l, "e-task-fallbackrepo", "+1")
	waitFor(t, "task-repo fallback denial", func() bool {
		for _, p := range slack.snapshot() {
			if p.ThreadTS == "444.555" && strings.Contains(p.Text, "not authorized for o/r") {
				return true
			}
		}
		return false
	})
	if len(submitter.snapshot()) != 0 {
		t.Fatalf("denied task reaction called the submitter: %+v", submitter.snapshot())
	}
	if got := az.snapshot(); len(got) != 1 || !strings.Contains(got[0], "o/r") {
		t.Fatalf("authorizer calls = %v, want one on the task repo o/r", got)
	}
}
