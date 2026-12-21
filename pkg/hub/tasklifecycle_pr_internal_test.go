package hub

// PR-open task lifecycle tests (issue #729): both detection seams — the
// webhook "opened"/"ready_for_review" deliveries (webhookPullRequest) and
// the poll draft → ready flip (fetchPR) — record the PR number on the
// owning task's ExternalRef and flip submitted/queued/solving → in_review
// exactly once, leave terminal and unresolvable tasks alone, and no-op on
// repeat delivery from the other seam.

import (
	"context"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// seedTaskWithIssue creates a task owning issue #9 of o/r at the given
// status (the ExternalRef shape the task-backed submission writes).
func seedTaskWithIssue(t *testing.T, tasks *state.MemoryTaskStore, id string, status state.TaskStatus) *state.Task {
	t.Helper()
	task := seedTaskRow(t, tasks, id, "sess-pr-"+id, "pr lifecycle task "+id, "body")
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

// seedLinkedSession persists a session auto-linked to prNumber and working
// issue issueNumber (the hub-owned linkage pkg/hub/ingest.go records).
func seedLinkedSession(t *testing.T, srv *Server, id, repo string, prNumber, issueNumber int) {
	t.Helper()
	if err := srv.state.Save(context.Background(), &sessions.Metadata{
		SessionID:    id,
		SessionKind:  sessions.KindInteractive,
		Status:       sessions.StatusActive,
		Repo:         repo,
		PRNumber:     prNumber,
		IssueNumber:  issueNumber,
		PRAutoLinked: true,
	}); err != nil {
		t.Fatal(err)
	}
}

// openedPRWebhook builds a pull_request "opened" payload for o/r#77.
func openedPRWebhook(head string) *GitHubWebhookPullRequest {
	pr := &GitHubWebhookPullRequest{
		Action:    "opened",
		Number:    77,
		Title:     "solve it",
		State:     "open",
		Body:      "Closes #9",
		UpdatedAt: "2026-01-01T00:00:00Z",
		HTMLURL:   "https://github.com/o/r/pull/77",
	}
	pr.Base.Ref = "main"
	pr.Head.Ref = head
	pr.Head.SHA = "sha77"
	pr.Repo.FullName = "o/r"
	return pr
}

func prTaskState(t *testing.T, tasks *state.MemoryTaskStore, id string) (*state.Task, state.TaskStatus, int) {
	t.Helper()
	task := getTaskPtr(t, tasks, id)
	prNumber := 0
	if task.ExternalRef != nil {
		prNumber = task.ExternalRef.PRNumber
	}
	return task, task.Status, prNumber
}

// TestPRReviewTransitionCAS pins the pure CAS predicate both seams share:
// the PR is recorded (issue linkage preserved) and a submitted/queued/solving
// task advances; terminal, unlinked, and already-recorded tasks are
// untouched.
func TestPRReviewTransitionCAS(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		task       func() *state.Task
		wantApply  bool
		wantStatus state.TaskStatus
		wantPR     int
	}{
		{
			name:       "solving advances",
			task:       func() *state.Task { return prCASBase(state.TaskStatusSolving) },
			wantApply:  true,
			wantStatus: state.TaskStatusInReview,
			wantPR:     77,
		},
		{
			name:       "queued advances",
			task:       func() *state.Task { return prCASBase(state.TaskStatusQueued) },
			wantApply:  true,
			wantStatus: state.TaskStatusInReview,
			wantPR:     77,
		},
		{
			name:       "submitted advances",
			task:       func() *state.Task { return prCASBase(state.TaskStatusSubmitted) },
			wantApply:  true,
			wantStatus: state.TaskStatusInReview,
			wantPR:     77,
		},
		{
			name:       "in_review is a no-op only when already recorded",
			task:       func() *state.Task { return prCASBase(state.TaskStatusInReview) },
			wantApply:  true,
			wantStatus: state.TaskStatusInReview,
			wantPR:     77,
		},
		{
			name: "already recorded pr is a no-op",
			task: func() *state.Task {
				tsk := prCASBase(state.TaskStatusInReview)
				tsk.ExternalRef.PRNumber = 77
				return tsk
			},
			wantApply:  false,
			wantStatus: state.TaskStatusInReview,
			wantPR:     77,
		},
		{
			name:       "abandoned is never touched",
			task:       func() *state.Task { return prCASBase(state.TaskStatusAbandoned) },
			wantApply:  false,
			wantStatus: state.TaskStatusAbandoned,
			wantPR:     0,
		},
		{
			name:       "done is never touched",
			task:       func() *state.Task { return prCASBase(state.TaskStatusDone) },
			wantApply:  false,
			wantStatus: state.TaskStatusDone,
			wantPR:     0,
		},
		{
			name:       "unsubmitted draft has no ExternalRef",
			task:       func() *state.Task { return &state.Task{Status: state.TaskStatusSolving} },
			wantApply:  false,
			wantStatus: state.TaskStatusSolving,
			wantPR:     0,
		},
		{
			name:       "non-positive pr number is rejected",
			task:       func() *state.Task { return prCASBase(state.TaskStatusSolving) },
			wantApply:  false,
			wantStatus: state.TaskStatusSolving,
			wantPR:     0,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tsk := tc.task()
			prNumber := 77
			if tc.name == "non-positive pr number is rejected" {
				prNumber = 0
			}
			got := applyPRReviewTransition(tsk, prNumber)
			if got != tc.wantApply {
				t.Fatalf("applyPRReviewTransition = %v, want %v", got, tc.wantApply)
			}
			if tsk.Status != tc.wantStatus {
				t.Errorf("status = %q, want %q", tsk.Status, tc.wantStatus)
			}
			if tsk.ExternalRef != nil && tsk.ExternalRef.PRNumber != tc.wantPR {
				t.Errorf("PRNumber = %d, want %d", tsk.ExternalRef.PRNumber, tc.wantPR)
			}
			// The issue linkage is never rewritten.
			if tsk.ExternalRef != nil && (tsk.ExternalRef.Provider != "github" || tsk.ExternalRef.Number != 9) {
				t.Errorf("ExternalRef = %+v, want the issue linkage preserved", tsk.ExternalRef)
			}
		})
	}
}

func prCASBase(status state.TaskStatus) *state.Task {
	return &state.Task{
		Status: status,
		ExternalRef: &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   9,
			URL:      "https://github.com/o/r/issues/9",
		},
	}
}

// TestPRTransitionWebhookOpened drives the webhook seam: the "opened"
// delivery of a bot/issue-9 PR records PR #77 on the task and flips it to
// in_review (from solving, queued, or submitted); a repeat delivery and a
// ready_for_review redelivery are no-ops; abandoned/done tasks are
// untouched; and a PR with no resolvable issue leaves the task solving.
func TestPRTransitionWebhookOpened(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		id         string
		from       state.TaskStatus
		wantStatus state.TaskStatus
		wantPR     int
	}{
		{"solving advances to in_review", "pr-wh-solving", state.TaskStatusSolving, state.TaskStatusInReview, 77},
		{"queued advances to in_review", "pr-wh-queued", state.TaskStatusQueued, state.TaskStatusInReview, 77},
		{"submitted advances to in_review", "pr-wh-submitted", state.TaskStatusSubmitted, state.TaskStatusInReview, 77},
		{"abandoned is never resurrected", "pr-wh-abandoned", state.TaskStatusAbandoned, state.TaskStatusAbandoned, 0},
		{"done stays done", "pr-wh-done", state.TaskStatusDone, state.TaskStatusDone, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, _, tasks := lifecycleWatcher(t)
			seedTaskWithIssue(t, tasks, tc.id, tc.from)

			w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9"))
			_, gotStatus, gotPR := prTaskState(t, tasks, tc.id)
			if gotStatus != tc.wantStatus || gotPR != tc.wantPR {
				t.Fatalf("after webhook open = (%q, pr %d), want (%q, pr %d)", gotStatus, gotPR, tc.wantStatus, tc.wantPR)
			}

			// Repeat delivery: the watermark-independent CAS makes it a no-op.
			w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9"))
			_, gotStatus, gotPR = prTaskState(t, tasks, tc.id)
			if gotStatus != tc.wantStatus || gotPR != tc.wantPR {
				t.Fatalf("after repeat webhook open = (%q, pr %d), want (%q, pr %d)", gotStatus, gotPR, tc.wantStatus, tc.wantPR)
			}
		})
	}
}

// TestPRTransitionWebhookDraftThenReady: a draft PR's "opened" delivery is
// not yet up for review; the ready_for_review flip carries the signal, and
// a redelivery is a no-op.
func TestPRTransitionWebhookDraftThenReady(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w, _, tasks := lifecycleWatcher(t)
	seedTaskWithIssue(t, tasks, "pr-wh-draft", state.TaskStatusSolving)

	draft := openedPRWebhook("bot/issue-9")
	draft.Draft = true
	w.webhookPullRequest(ctx, draft)
	if task := getTaskPtr(t, tasks, "pr-wh-draft"); task.Status != state.TaskStatusSolving || task.ExternalRef.PRNumber != 0 {
		t.Fatalf("draft open must not mark the task in review: %+v", task)
	}

	ready := openedPRWebhook("bot/issue-9")
	ready.Action = "ready_for_review"
	ready.UpdatedAt = "2026-01-01T00:01:00Z"
	w.webhookPullRequest(ctx, ready)
	task := getTaskPtr(t, tasks, "pr-wh-draft")
	if task.Status != state.TaskStatusInReview || task.ExternalRef.PRNumber != 77 {
		t.Fatalf("after ready_for_review = (%q, pr %d), want (in_review, 77)", task.Status, task.ExternalRef.PRNumber)
	}

	w.webhookPullRequest(ctx, ready)
	task = getTaskPtr(t, tasks, "pr-wh-draft")
	if task.Status != state.TaskStatusInReview || task.ExternalRef.PRNumber != 77 {
		t.Fatalf("repeat ready_for_review changed the task: %+v", task)
	}
}

// TestPRTransitionWebhookUnresolvablePR: a PR whose head branch and body
// stitch nothing and no session links it leaves every task solving.
func TestPRTransitionWebhookUnresolvablePR(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w, _, tasks := lifecycleWatcher(t)
	seedTaskWithIssue(t, tasks, "pr-wh-orphan", state.TaskStatusSolving)

	orphan := openedPRWebhook("bot/issue-4242")
	orphan.Body = "unrelated body"
	w.webhookPullRequest(ctx, orphan)
	if got := lifecycleStatus(t, tasks, "pr-wh-orphan"); got != state.TaskStatusSolving {
		t.Fatalf("unresolvable PR mutated the task: %q", got)
	}
}

// TestPRTransitionResolvesViaSessionLink: with no head-branch/body stitch
// (a human-renamed branch and a body without a closing keyword), the PR is
// still resolved through the auto-linked session's issue number.
func TestPRTransitionResolvesViaSessionLink(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w, _, tasks := lifecycleWatcher(t)
	seedTaskWithIssue(t, tasks, "pr-sess", state.TaskStatusSolving)
	seedLinkedSession(t, w.hub, "sess-solve-1", "o/r", 77, 9)

	pr := openedPRWebhook("renamed-branch")
	pr.Body = "please review"
	w.webhookPullRequest(ctx, pr)
	task := getTaskPtr(t, tasks, "pr-sess")
	if task.Status != state.TaskStatusInReview || task.ExternalRef.PRNumber != 77 {
		t.Fatalf("session-linked PR did not mark the task in review: %+v", task)
	}
}

// TestPRTransitionPollFlip: the poll seam (fetchPR) records the PR and flips
// submitted/queued/solving → in_review on the draft → ready flip, no-ops on
// the repeat sweep, and is a safe no-op when the webhook already announced
// the open.
func TestPRTransitionPollFlip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		id         string
		from       state.TaskStatus
		wantStatus state.TaskStatus
	}{
		{"solving flips to in_review", "pr-pl-solving", state.TaskStatusSolving, state.TaskStatusInReview},
		{"queued flips to in_review", "pr-pl-queued", state.TaskStatusQueued, state.TaskStatusInReview},
		{"abandoned is never resurrected", "pr-pl-abandoned", state.TaskStatusAbandoned, state.TaskStatusAbandoned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, fetcher, tasks := lifecycleWatcher(t)
			seedTaskWithIssue(t, tasks, tc.id, tc.from)
			draft := &PullInfo{Number: 77, State: "open", Draft: true, Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z"}
			fetcher.pulls["o/r#77"] = draft
			// First fetch seeds the cache (no transition: prev == nil).
			w.fetchPR(ctx, "o/r", 77)
			if got := lifecycleStatus(t, tasks, tc.id); got != tc.from {
				t.Fatalf("first-seen PR flipped the status: %q", got)
			}

			// Draft → ready flip: the transition fires.
			fetcher.pulls["o/r#77"] = &PullInfo{Number: 77, State: "open", Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:05:00Z"}
			w.fetchPR(ctx, "o/r", 77)
			task := getTaskPtr(t, tasks, tc.id)
			wantPR := 0
			if tc.wantStatus == state.TaskStatusInReview {
				wantPR = 77
			}
			if task.Status != tc.wantStatus || task.ExternalRef.PRNumber != wantPR {
				t.Fatalf("after poll flip = (%q, pr %d), want (%q, pr %d)", task.Status, task.ExternalRef.PRNumber, tc.wantStatus, wantPR)
			}

			// Repeat sweep on the settled state: no-op.
			w.fetchPR(ctx, "o/r", 77)
			task = getTaskPtr(t, tasks, tc.id)
			if task.Status != tc.wantStatus || task.ExternalRef.PRNumber != wantPR {
				t.Fatalf("repeat poll sweep changed the task: %+v", task)
			}
		})
	}
}

// TestPRTransitionPollFirstSeenSelfHeal: the lost-webhook backstop — a
// first-seen poll observation (prev == nil, so no draft → ready flip is
// possible) of an open non-draft PR fires the task signal even without any
// webhook delivery, so a missed "opened" webhook cannot leave the task in
// solving forever. A first-seen merged PR fires the (CAS-guarded) done
// transition the same way; a first-seen draft fires neither.
func TestPRTransitionPollFirstSeenSelfHeal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		info       *PullInfo
		wantStatus state.TaskStatus
		wantPR     int
	}{
		{
			name:       "first-seen open non-draft fires",
			info:       &PullInfo{Number: 77, State: "open", Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z"},
			wantStatus: state.TaskStatusInReview,
			wantPR:     77,
		},
		{
			name:       "first-seen draft does not fire",
			info:       &PullInfo{Number: 77, State: "open", Draft: true, Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z"},
			wantStatus: state.TaskStatusSolving,
			wantPR:     0,
		},
		{
			name:       "first-seen merged fires the done transition",
			info:       &PullInfo{Number: 77, State: "closed", Merged: true, MergeCommitSHA: "sha", Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z"},
			wantStatus: state.TaskStatusDone,
			wantPR:     0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, fetcher, tasks := lifecycleWatcher(t)
			seedTaskWithIssue(t, tasks, "pr-heal-"+tc.name, state.TaskStatusSolving)
			fetcher.pulls["o/r#77"] = tc.info
			w.fetchPR(ctx, "o/r", 77)
			task := getTaskPtr(t, tasks, "pr-heal-"+tc.name)
			if task.Status != tc.wantStatus || task.ExternalRef.PRNumber != tc.wantPR {
				t.Fatalf("after first-seen fetch = (%q, pr %d), want (%q, pr %d)",
					task.Status, task.ExternalRef.PRNumber, tc.wantStatus, tc.wantPR)
			}
		})
	}
}

// TestPRTransitionWebhookStaleSelfHeal: the stale-cache guard drops an
// out-of-order "opened" delivery (the poller already cached a newer record),
// so the regular task signal never runs — but the cached record shows the
// PR is up for review, so the CAS-guarded signal still fires from the cache
// and the transition self-heals. A cached draft does not fire; the
// ready_for_review action fires the same way.
func TestPRTransitionWebhookStaleSelfHeal(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		action     string
		cached     *PullInfo
		wantReview bool
	}{
		{
			name:   "stale opened with a cached open record fires",
			action: "opened",
			cached: &PullInfo{Number: 77, State: "open", Head: "bot/issue-9", Base: "main", Body: "Closes #9",
				HTMLURL: "https://github.com/o/r/pull/77", UpdatedAt: "2026-01-01T00:02:00Z"},
			wantReview: true,
		},
		{
			name:   "stale opened with a cached draft does not fire",
			action: "opened",
			cached: &PullInfo{Number: 77, State: "open", Draft: true, Head: "bot/issue-9",
				UpdatedAt: "2026-01-01T00:02:00Z"},
			wantReview: false,
		},
		{
			name:   "stale ready_for_review with a cached open record fires",
			action: "ready_for_review",
			cached: &PullInfo{Number: 77, State: "open", Head: "bot/issue-9", Base: "main", Body: "Closes #9",
				HTMLURL: "https://github.com/o/r/pull/77", UpdatedAt: "2026-01-01T00:02:00Z"},
			wantReview: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			w, _, tasks := lifecycleWatcher(t)
			id := "pr-stale-" + tc.name
			seedTaskWithIssue(t, tasks, id, state.TaskStatusSolving)
			// Seed the newer cached record the poller would have observed.
			w.prData["o/r#77"] = tc.cached

			pr := openedPRWebhook("bot/issue-9")
			pr.Action = tc.action
			// The payload is strictly older than the cached record, so the
			// stale guard drops it — the self-heal must come from the cache.
			w.webhookPullRequest(ctx, pr)

			task := getTaskPtr(t, tasks, id)
			wantStatus, wantPR := state.TaskStatusSolving, 0
			if tc.wantReview {
				wantStatus, wantPR = state.TaskStatusInReview, 77
			}
			if task.Status != wantStatus || task.ExternalRef.PRNumber != wantPR {
				t.Fatalf("after stale %s = (%q, pr %d), want (%q, pr %d)",
					tc.action, task.Status, task.ExternalRef.PRNumber, wantStatus, wantPR)
			}
		})
	}
}

// TestPRTransitionStitchMissFallsBackToSessionLink: a head-branch stitch
// that resolves to an issue with no task does not shadow the session
// metadata fallback — the renamed-body-free PR still resolves through the
// auto-linked session's issue number.
func TestPRTransitionStitchMissFallsBackToSessionLink(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w, _, tasks := lifecycleWatcher(t)
	seedTaskWithIssue(t, tasks, "pr-fallback", state.TaskStatusSolving)
	seedLinkedSession(t, w.hub, "sess-fallback", "o/r", 77, 9)

	pr := openedPRWebhook("bot/issue-999") // stitch → issue 999, which has no task
	pr.Body = "Closes #999"
	w.webhookPullRequest(ctx, pr)
	task := getTaskPtr(t, tasks, "pr-fallback")
	if task.Status != state.TaskStatusInReview || task.ExternalRef.PRNumber != 77 {
		t.Fatalf("stitch miss did not fall back to the session link: %+v", task)
	}
}

// TestPRTransitionResubmittedIssuePrefersLiveTask: a resubmitted issue (an
// earlier task abandoned or done, a newer live task solving) records the PR
// on the live task — LookupByIssueRef prefers the non-terminal task over
// the terminal predecessor (review feedback on #739).
func TestPRTransitionResubmittedIssuePrefersLiveTask(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, terminal := range []state.TaskStatus{state.TaskStatusAbandoned, state.TaskStatusDone} {
		t.Run(string(terminal), func(t *testing.T) {
			t.Parallel()
			w, _, tasks := lifecycleWatcher(t)
			seed := func(id string, status state.TaskStatus, createdAt time.Time) {
				t.Helper()
				err := tasks.CreateTask(ctx, &state.Task{
					ID: id, Repo: "o/r", Title: "t " + id, Status: status,
					PlannerSessionID: "sess-" + id,
					ExternalRef: &state.TaskExternalRef{
						Provider: taskSubmitExternalProvider,
						Number:   9,
						URL:      "https://github.com/o/r/issues/9",
					},
					CreatedAt: createdAt,
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			// The terminal predecessor is the older task; the live resubmit is
			// younger, so a created_at-ordered lookup alone would miss it.
			seed("pr-resub-dead", terminal, time.Unix(1699999000, 0).UTC())
			seed("pr-resub-live", state.TaskStatusSolving, time.Unix(1700001000, 0).UTC())

			w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9"))

			dead := getTaskPtr(t, tasks, "pr-resub-dead")
			if dead.Status != terminal || dead.ExternalRef.PRNumber != 0 {
				t.Fatalf("terminal predecessor was mutated: %+v", dead)
			}
			live := getTaskPtr(t, tasks, "pr-resub-live")
			if live.Status != state.TaskStatusInReview || live.ExternalRef.PRNumber != 77 {
				t.Fatalf("live task did not take the signal: %+v", live)
			}
		})
	}
}

// TestPRTransitionWebhookThenPollIsIdempotent: the double-detection path —
// a webhook "opened" delivery followed by the poll flip of the same PR (and
// the reverse order) — records the PR exactly once.
func TestPRTransitionWebhookThenPollIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w, fetcher, tasks := lifecycleWatcher(t)
	seedTaskWithIssue(t, tasks, "pr-both", state.TaskStatusSolving)

	fetcher.pulls["o/r#77"] = &PullInfo{Number: 77, State: "open", Draft: true, Head: "bot/issue-9", UpdatedAt: "2026-01-01T00:00:00Z"}
	w.fetchPR(ctx, "o/r", 77) // seeds the cache with the draft
	w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9"))
	w.fetchPR(ctx, "o/r", 77)                                 // draft → ready flip
	w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9")) // redelivery

	task := getTaskPtr(t, tasks, "pr-both")
	if task.Status != state.TaskStatusInReview || task.ExternalRef.PRNumber != 77 {
		t.Fatalf("webhook+poll double detection = (%q, pr %d), want (in_review, 77)", task.Status, task.ExternalRef.PRNumber)
	}
	if task.ExternalRef.Number != 9 || task.ExternalRef.Provider != taskSubmitExternalProvider {
		t.Fatalf("issue linkage was clobbered: %+v", task.ExternalRef)
	}
}
