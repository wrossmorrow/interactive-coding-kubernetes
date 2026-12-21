package hub

// Lazy Task-creation tests (issue #768): the shared ensureTaskForPair
// helper (idempotency, per-pair serialization, fail-closed lookup errors),
// the legacy transcript submission path's Task rows, and the merged-PR done
// transition on both detection seams.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newTaskAutoServer is newDraftSubmitServer with a wired MemoryTaskStore
// (returned so tests can assert the lazily-created rows).
func newTaskAutoServer(t *testing.T, gh http.Handler) (*Server, sessions.Store, *state.MemoryTaskStore) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	srv := NewServer(Config{
		Store:                  store,
		Tasks:                  tasks,
		GitHubAPIBaseURL:       "http://unused.invalid", // replaced by ghSrv in tests that need it
		GitHubAppTokenProvider: draftFakeTokens{},
	})
	if gh != nil {
		ghSrv := httptest.NewServer(gh)
		t.Cleanup(ghSrv.Close)
		srv.githubAPIBaseURL = strings.TrimRight(ghSrv.URL, "/")
	}
	return srv, store, tasks
}

// TestEnsureTaskForPairIdempotentAndConcurrent: repeated and concurrent
// ensures of the same (repo, number) converge on exactly one row and one id
// (issue #768): the per-pair serialization plus the CreateTaskIfAbsent id
// guard make duplicate ingests cheap no-ops.
func TestEnsureTaskForPairIdempotentAndConcurrent(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	ctx := context.Background()
	spec := autoTaskSpec{Title: "externally filed", URL: "https://github.com/o/r/issues/5", Status: state.TaskStatusSolving}

	id1, ok := srv.ensureTaskForPair(ctx, "o/r", 5, spec)
	if !ok || id1 == "" {
		t.Fatalf("first ensure = (%q, %v), want an id", id1, ok)
	}
	id2, ok := srv.ensureTaskForPair(ctx, "o/r", 5, spec)
	if !ok || id2 != id1 {
		t.Fatalf("repeat ensure = (%q, %v), want the same id %q", id2, ok, id1)
	}

	// Concurrent creators: every goroutine must converge on the one row.
	const racers = 8
	ids := make([]string, racers)
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, _ := srv.ensureTaskForPair(ctx, "o/r", 6, autoTaskSpec{Title: "raced", Status: state.TaskStatusSolving})
			ids[i] = got
		}()
	}
	wg.Wait()
	for i, id := range ids {
		if id != ids[0] || id == "" {
			t.Fatalf("racer %d id = %q, want the shared id %q", i, id, ids[0])
		}
	}
	rows, err := tasks.ListTasks(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2 (one per pair, no duplicates): %+v", len(rows), rows)
	}
}

// TestEnsureTaskForPairLookupErrorFailClosed: a task-store hiccup must never
// be treated as a miss (which would double-create): the ensure reports
// ("", false) and no row is written (issue #768, erringTaskStore discipline
// from the archive linkage stamp).
func TestEnsureTaskForPairLookupErrorFailClosed(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	srv.tasks = erringTaskStore{tasks}
	id, ok := srv.ensureTaskForPair(context.Background(), "o/r", 9, autoTaskSpec{Title: "x", Status: state.TaskStatusSolving})
	if ok || id != "" {
		t.Fatalf("ensure with erroring store = (%q, %v), want (\"\", false)", id, ok)
	}
	rows, err := tasks.ListTasks(context.Background(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("lookup error created %d rows, want 0", len(rows))
	}
	// A nil task store is a deterministic no-op, not a failure.
	srv2, _, _ := newTaskSubmitServer(t, nil)
	srv2.tasks = nil
	if id, ok := srv2.ensureTaskForPair(context.Background(), "o/r", 9, autoTaskSpec{Status: state.TaskStatusSolving}); ok || id != "" {
		t.Fatalf("ensure with nil store = (%q, %v), want (\"\", false)", id, ok)
	}
}

// TestSubmitPlannerDraftsLegacyPathCreatesTaskRows: the zero-task transcript
// fallback mints a Task row per created issue with the mode-matching status
// (issue #768), and never stamps the planner session (#738 rule).
func TestSubmitPlannerDraftsLegacyPathCreatesTaskRows(t *testing.T) {
	t.Parallel()
	const draftText = "Here is the draft:\n\nTitle: Bare draft\n## Problem\nBody text.\n"
	for _, tc := range []struct {
		mode string
		want state.TaskStatus
	}{
		{"", state.TaskStatusSubmitted},
		{PlannerDraftModeSolve, state.TaskStatusSolving},
		{PlannerDraftModeQueue, state.TaskStatusQueued},
	} {
		t.Run("mode "+tc.mode, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
			srv, store, tasks := newTaskAutoServer(t, gh.handler())
			seedPlannerDraftSession(t, store, "sess-legacy", draftText)

			subs, err := srv.SubmitPlannerDrafts(ctx, "sess-legacy", tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			if len(subs) != 1 {
				t.Fatalf("subs = %+v, want 1", subs)
			}
			task, err := tasks.LookupByIssueRef(ctx, "o/r", taskSubmitExternalProvider, subs[0].IssueNumber)
			if err != nil {
				t.Fatalf("no task row for the legacy transcript issue: %v", err)
			}
			if task.Status != tc.want {
				t.Fatalf("task status = %q, want %q", task.Status, tc.want)
			}
			if task.PlannerSessionID != "sess-legacy" || task.Title != "Bare draft" {
				t.Fatalf("task = %+v, want planner sess-legacy titled \"Bare draft\"", task)
			}
			// #738 rule: the planner session is never stamped.
			meta, err := store.Get(ctx, sessions.MetadataKey("sess-legacy"))
			if err != nil {
				t.Fatal(err)
			}
			var m sessions.Metadata
			if err := json.Unmarshal(meta, &m); err != nil {
				t.Fatal(err)
			}
			if m.TaskID != "" {
				t.Fatalf("planner session TaskID = %q, want \"\" (#738 rule)", m.TaskID)
			}
		})
	}
}

// mergedPRWebhook builds a merged "closed" pull_request payload for o/r#77
// (newer than the openedPRWebhook cache entry, so the stale guard passes).
func mergedPRWebhook() *GitHubWebhookPullRequest {
	pr := openedPRWebhook("bot/issue-9")
	pr.Action = "closed"
	pr.State = "closed"
	pr.Merged = true
	pr.MergedAt = "2026-01-01T00:10:00Z"
	pr.UpdatedAt = "2026-01-01T00:10:00Z"
	return pr
}

// seedPRKeyedTask creates a PR-keyed task (PR-only work: ExternalRef.Number
// is the PR number, the taskbackfill.go convention) at the given status.
func seedPRKeyedTask(t *testing.T, tasks *state.MemoryTaskStore, id string, status state.TaskStatus) {
	t.Helper()
	task := &state.Task{
		ID:     id,
		Repo:   "o/r",
		Title:  "PR-only work",
		Status: status,
		ExternalRef: &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   77,
			URL:      "https://github.com/o/r/pull/77",
			PRNumber: 77,
		},
	}
	if err := tasks.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
}

// TestPRMergeMarksTaskDone: the merged-PR transition (issue #768) advances
// PR-keyed and issue-keyed tasks to done on both detection seams, never
// resurrects abandoned tasks, and repeat merge signals are no-ops. Issue
// close remains the primary done driver; this covers PR-only work and
// merged-with-open-issue cases.
func TestPRMergeMarksTaskDone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("webhook seam: PR-keyed row", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedPRKeyedTask(t, tasks, "pm-prkeyed", state.TaskStatusInReview)
		// Cache an open prev first so the merge is an observed transition.
		w.webhookPullRequest(ctx, openedPRWebhook("renamed-branch"))
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-prkeyed"); got != state.TaskStatusDone {
			t.Fatalf("after merge = %q, want done", got)
		}
		// Repeat merge delivery: cheap no-op.
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-prkeyed"); got != state.TaskStatusDone {
			t.Fatalf("after repeat merge = %q, want done", got)
		}
	})

	t.Run("webhook seam: issue-keyed row via stitch", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedTaskWithIssue(t, tasks, "pm-issued", state.TaskStatusInReview)
		w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9"))
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-issued"); got != state.TaskStatusDone {
			t.Fatalf("after merge = %q, want done", got)
		}
	})

	t.Run("webhook seam: abandoned is never resurrected", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedPRKeyedTask(t, tasks, "pm-abandoned", state.TaskStatusAbandoned)
		w.webhookPullRequest(ctx, openedPRWebhook("renamed-branch"))
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-abandoned"); got != state.TaskStatusAbandoned {
			t.Fatalf("after merge = %q, want abandoned", got)
		}
	})

	t.Run("poll seam", func(t *testing.T) {
		t.Parallel()
		w, fetcher, tasks := lifecycleWatcher(t)
		seedPRKeyedTask(t, tasks, "pm-poll", state.TaskStatusInReview)
		fetcher.pulls["o/r#77"] = &PullInfo{Number: 77, State: "open", Head: "renamed-branch", UpdatedAt: "2026-01-01T00:00:00Z"}
		w.fetchPR(ctx, "o/r", 77)
		if got := lifecycleStatus(t, tasks, "pm-poll"); got != state.TaskStatusInReview {
			t.Fatalf("first-seen open flipped the status: %q", got)
		}
		fetcher.pulls["o/r#77"] = &PullInfo{Number: 77, State: "closed", Merged: true, MergedAt: "2026-01-01T00:10:00Z", UpdatedAt: "2026-01-01T00:10:00Z"}
		w.fetchPR(ctx, "o/r", 77)
		if got := lifecycleStatus(t, tasks, "pm-poll"); got != state.TaskStatusDone {
			t.Fatalf("after merge poll flip = %q, want done", got)
		}
		// Repeat sweep on the settled state: no-op.
		w.fetchPR(ctx, "o/r", 77)
		if got := lifecycleStatus(t, tasks, "pm-poll"); got != state.TaskStatusDone {
			t.Fatalf("after repeat poll sweep = %q, want done", got)
		}
	})
}
