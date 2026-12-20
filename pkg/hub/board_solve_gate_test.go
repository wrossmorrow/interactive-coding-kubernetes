package hub_test

// POST /api/board/solve dependency-gating tests (issue #732): a solve of an
// issue whose task has unfinished non-abandoned deps is a 409 listing the
// blockers; abandoned/done blockers and taskless issues pass through.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newBoardSolveGateServer wires a board-actions server plus a TaskStore.
func newBoardSolveGateServer(t *testing.T, gh http.Handler) (*hub.Server, *state.MemoryTaskStore, *sessions.DirStore) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	githubURL := "http://unused.invalid"
	if gh != nil {
		ghSrv := httptest.NewServer(gh)
		t.Cleanup(ghSrv.Close)
		githubURL = ghSrv.URL
	}
	srv := hub.NewServer(hub.Config{
		Store:            store,
		Tasks:            tasks,
		Spawner:          &fakeSpawner{endpoint: "http://127.0.0.1:9999", running: map[string]bool{}},
		Auth:             hub.AuthConfig{Mode: "proxy-headers"},
		GitHubAPIBaseURL: githubURL,
	})
	return srv, tasks, store
}

// seedGateTask creates one task with a github external ref in owner/name.
func seedGateTask(t *testing.T, tasks *state.MemoryTaskStore, id, title string, number int, status state.TaskStatus) {
	t.Helper()
	task := &state.Task{
		ID:          id,
		Repo:        "owner/name",
		Title:       title,
		Status:      status,
		ExternalRef: &state.TaskExternalRef{Provider: "github", Number: number, URL: "https://github.com/owner/name/issues/" + strconv.Itoa(number)},
	}
	if err := tasks.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
}

// TestBoardSolveGatedByUndoneTaskDep: solving the issue whose task depends on
// an unfinished task is a 409 listing the blocker; once the dep is done it succeeds.
func TestBoardSolveGatedByUndoneTaskDep(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"html_url": "https://github.com/owner/name/issues/7#issuecomment-1"}}
	srv, tasks, _ := newBoardSolveGateServer(t, gh)
	h := srv.Routes()
	seedGateTask(t, tasks, "task-blocker", "Blocker", 1, state.TaskStatusSolving)
	seedGateTask(t, tasks, "task-target", "Target", 7, state.TaskStatusSolving)
	if err := tasks.SetDependencies(context.Background(), "task-target", []string{"task-blocker"}); err != nil {
		t.Fatal(err)
	}

	headers := map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Access-Token": "ghp_test_token"}
	body := map[string]any{"repo": "owner/name", "issue_number": 7}
	rec := boardPost(t, h, "/api/board/solve", body, headers)
	if rec.Code != http.StatusConflict {
		t.Fatalf("blocked solve status = %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}
	out := rec.Body.String()
	for _, want := range []string{"task-blocker", "Blocker", "solving"} {
		if !strings.Contains(out, want) {
			t.Fatalf("409 body %q does not mention blocker %q", out, want)
		}
	}
	if reqs := gh.recorded(); len(reqs) != 0 {
		t.Fatalf("blocked solve posted %d GitHub requests, want 0", len(reqs))
	}

	// The dependency closes (issue #728): the solve now dispatches.
	if _, err := tasks.UpdateTask(context.Background(), "task-blocker", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusDone
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}
	rec = boardPost(t, h, "/api/board/solve", body, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("solve after dep done status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Path != "/repos/owner/name/issues/7/comments" {
		t.Fatalf("requests after dep done = %+v, want one /solve comment on #7", reqs)
	}
}

// TestBoardSolveGateAbandonedAndTasklessFailOpen: an abandoned dep imposes no
// ordering constraint (201), and an issue with no matching task fails open (201).
func TestBoardSolveGateAbandonedAndTasklessFailOpen(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"html_url": "https://github.com/owner/name/issues/7#issuecomment-1"}}
	srv, tasks, _ := newBoardSolveGateServer(t, gh)
	h := srv.Routes()
	seedGateTask(t, tasks, "task-blocker", "Blocker", 1, state.TaskStatusSolving)
	seedGateTask(t, tasks, "task-target", "Target", 7, state.TaskStatusSolving)
	if err := tasks.SetDependencies(context.Background(), "task-target", []string{"task-blocker"}); err != nil {
		t.Fatal(err)
	}
	if _, err := tasks.UpdateTask(context.Background(), "task-blocker", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusAbandoned
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}

	headers := map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Access-Token": "ghp_test_token"}
	// Abandoned blocker: satisfied, dispatch proceeds.
	rec := boardPost(t, h, "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 7}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("solve with abandoned blocker status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	// Taskless issue (no matching task): fail open.
	rec = boardPost(t, h, "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 99}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("taskless solve status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	if reqs := gh.recorded(); len(reqs) != 2 {
		t.Fatalf("requests = %+v, want one comment per allowed solve", reqs)
	}
}

// TestBoardSolveResumeExemptFromGate: resuming an already-admitted run
// (resume_run_id) skips the dependency gate — the board keeps Resume WIP
// enabled for runs dispatched under the first-batch carve-out — while a
// fresh solve stays gated.
func TestBoardSolveResumeExemptFromGate(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{Body: map[string]any{"html_url": "https://github.com/owner/name/issues/7#issuecomment-1"}}
	srv, tasks, _ := newBoardSolveGateServer(t, gh)
	h := srv.Routes()
	seedGateTask(t, tasks, "task-blocker", "Blocker", 1, state.TaskStatusSolving)
	seedGateTask(t, tasks, "task-target", "Target", 7, state.TaskStatusSolving)
	if err := tasks.SetDependencies(context.Background(), "task-target", []string{"task-blocker"}); err != nil {
		t.Fatal(err)
	}

	headers := map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Access-Token": "ghp_test_token"}
	// A fresh solve is still gated by the undone dep.
	rec := boardPost(t, h, "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 7}, headers)
	if rec.Code != http.StatusConflict {
		t.Fatalf("fresh solve status = %d, want 409 (body=%s)", rec.Code, rec.Body.String())
	}
	// Resuming the admitted run goes through despite the undone dep.
	rec = boardPost(t, h, "/api/board/solve", map[string]any{"repo": "owner/name", "issue_number": 7, "resume_run_id": "123"}, headers)
	if rec.Code != http.StatusCreated {
		t.Fatalf("resume solve status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
	}
	reqs := gh.recorded()
	if len(reqs) != 1 || reqs[0].Path != "/repos/owner/name/issues/7/comments" || !strings.Contains(string(reqs[0].Body), "/solve resume 123") {
		t.Fatalf("requests = %+v, want one \"/solve resume 123\" comment on #7", reqs)
	}
}
