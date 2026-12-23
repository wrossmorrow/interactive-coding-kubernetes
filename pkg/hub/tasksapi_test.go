package hub

// Browser task-API tests (issue #699): the Submit modal's
// GET/POST /api/sessions/{id}/tasks* routes and the internal
// notification-receipt resolution the Slack listener calls.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestHandleGetSessionTasksRoute: lists a session's tasks (created_at
// order), answers an empty list for a zero-task session, and 404s an
// unknown session (same existence-hiding contract as /transcript).
func TestHandleGetSessionTasksRoute(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskSession(t, store, "sess-tasks-a")
	seedTaskSession(t, store, "sess-tasks-empty")
	seedTaskRow(t, tasks, "t-1", "sess-tasks-a", "Task One", "body one")
	seedTaskRow(t, tasks, "t-2", "sess-tasks-a", "Task Two", "body two")
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/api/sessions/sess-tasks-a/tasks")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET tasks status = %d, want 200", resp.StatusCode)
	}
	var payload struct {
		SessionID string       `json:"sessionId"`
		Tasks     []state.Task `json:"tasks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if payload.SessionID != "sess-tasks-a" || len(payload.Tasks) != 2 {
		t.Fatalf("payload = %+v", payload)
	}
	if payload.Tasks[0].Title != "Task One" || payload.Tasks[1].Title != "Task Two" {
		t.Errorf("tasks not in created_at order: %+v", payload.Tasks)
	}

	// Zero-task session: an empty list, not 404.
	resp, err = http.Get(ts.URL + "/api/sessions/sess-tasks-empty/tasks")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty tasks status = %d, want 200", resp.StatusCode)
	}
	var emptyPayload struct {
		Tasks *[]state.Task `json:"tasks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&emptyPayload); err != nil {
		t.Fatal(err)
	}
	if emptyPayload.Tasks == nil || len(*emptyPayload.Tasks) != 0 {
		t.Errorf("empty tasks payload = %+v, want []", emptyPayload.Tasks)
	}

	// Unknown session: 404.
	resp, err = http.Get(ts.URL + "/api/sessions/sess-nope/tasks")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown session status = %d, want 404", resp.StatusCode)
	}
}

// TestHandleGetSessionTasksExposesCreatedBy: the session task list
// embeds state.Task, so the created_by attribution field (issue #873)
// rides along in the wire payload under its snake_case tag.
func TestHandleGetSessionTasksExposesCreatedBy(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskSession(t, store, "sess-tasks-attr")
	if err := tasks.CreateTask(context.Background(), &state.Task{
		ID:               "t-attr",
		Repo:             "o/r",
		Title:            "Attributed task",
		Body:             "body",
		Status:           state.TaskStatusDraft,
		PlannerSessionID: "sess-tasks-attr",
		CreatedBy:        "octocat",
	}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	resp, err := http.Get(ts.URL + "/api/sessions/sess-tasks-attr/tasks")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET tasks status = %d, want 200", resp.StatusCode)
	}
	var raw map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	var tasksOut []map[string]any
	if err := json.Unmarshal(raw["tasks"], &tasksOut); err != nil {
		t.Fatal(err)
	}
	if len(tasksOut) != 1 {
		t.Fatalf("tasks = %+v, want 1 row", tasksOut)
	}
	if got := tasksOut[0]["created_by"]; got != "octocat" {
		t.Errorf("created_by = %v, want %q", got, "octocat")
	}
}

// TestHandleGetSessionTasksIncludesNonAbandonedDeps verifies that
// GET /api/sessions/{id}/tasks includes depends_on_task_ids for native
// dependencies and omits abandoned ones.
func TestHandleGetSessionTasksIncludesNonAbandonedDeps(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskSession(t, store, "sess-tasks-deps")
	seedTaskRow(t, tasks, "td-base", "sess-tasks-deps", "Base", "b")
	seedTaskRow(t, tasks, "td-ab", "sess-tasks-deps", "Abandoned", "a")
	seedTaskRow(t, tasks, "td-child", "sess-tasks-deps", "Child", "c")
	if err := tasks.SetDependencies(context.Background(), "td-child", []string{"td-base", "td-ab"}); err != nil {
		t.Fatal(err)
	}
	abandonTaskRow(t, tasks, "td-ab")

	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/api/sessions/sess-tasks-deps/tasks")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET tasks status = %d, want 200", resp.StatusCode)
	}
	var payload struct {
		Tasks []struct {
			ID               string   `json:"id"`
			DependsOnTaskIDs []string `json:"depends_on_task_ids"`
		} `json:"tasks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	var childDeps []string
	for _, tk := range payload.Tasks {
		if tk.ID == "td-child" {
			childDeps = tk.DependsOnTaskIDs
		}
	}
	if len(childDeps) != 1 || childDeps[0] != "td-base" {
		t.Fatalf("td-child depends_on_task_ids = %v, want [td-base]", childDeps)
	}
}

// TestUpdateTaskDraftOnly: the inline-edit contract — drafts are editable,
// submitted/closed tasks are not (errTaskNotEditable), foreign-session
// tasks and unknown ids report state.ErrTaskNotFound, and a blank title
// is rejected.
func TestUpdateTaskDraftOnly(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskSession(t, store, "sess-edit")
	seedTaskRow(t, tasks, "t-edit-1", "sess-edit", "Old title", "old body")

	updated, err := srv.UpdateTask(context.Background(), "sess-edit", "t-edit-1", "New title", "new body")
	if err != nil {
		t.Fatal(err)
	}
	if updated.Title != "New title" || updated.Body != "new body" {
		t.Errorf("updated = %+v", updated)
	}

	// A submitted task is not editable.
	if _, err := tasks.UpdateTask(context.Background(), "t-edit-1", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusSubmitted
		tk.ExternalRef = &state.TaskExternalRef{Provider: "github", Number: 7, URL: "https://github.com/o/r/issues/7"}
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.UpdateTask(context.Background(), "sess-edit", "t-edit-1", "Sneaky", ""); !errors.Is(err, errTaskNotEditable) {
		t.Errorf("submitted task update error = %v, want errTaskNotEditable", err)
	}

	// Foreign session / unknown id: ErrTaskNotFound.
	if _, err := srv.UpdateTask(context.Background(), "other-session", "t-edit-1", "X", ""); !errors.Is(err, state.ErrTaskNotFound) {
		t.Errorf("foreign session error = %v, want ErrTaskNotFound", err)
	}
	if _, err := srv.UpdateTask(context.Background(), "sess-edit", "t-nope", "X", ""); !errors.Is(err, state.ErrTaskNotFound) {
		t.Errorf("unknown id error = %v, want ErrTaskNotFound", err)
	}
	// Blank title rejected.
	if _, err := srv.UpdateTask(context.Background(), "sess-edit", "t-edit-1", "  ", ""); err == nil {
		t.Error("blank title accepted, want error")
	}
}

// TestHandleUpdateSessionTaskRoute: the POST route edits a draft task and
// maps 404/409/400 the same way as the unit contract.
func TestHandleUpdateSessionTaskRoute(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskSession(t, store, "sess-route-edit")
	seedTaskRow(t, tasks, "t-route-1", "sess-route-edit", "Route title", "")
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	body := `{"title":"Route title v2","body":"edited body"}`
	resp, err := http.Post(ts.URL+"/api/sessions/sess-route-edit/tasks/t-route-1", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT-ish status = %d, want 200", resp.StatusCode)
	}
	row := getTaskRow(t, tasks, "t-route-1")
	if row.Title != "Route title v2" || row.Body != "edited body" {
		t.Errorf("stored row = %+v", row)
	}

	// Unknown task: 404.
	resp, err = http.Post(ts.URL+"/api/sessions/sess-route-edit/tasks/t-nope", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown task status = %d, want 404", resp.StatusCode)
	}

	// Submitted task: 409.
	if _, err := tasks.UpdateTask(context.Background(), "t-route-1", func(tk *state.Task) (*state.Task, error) {
		tk.Status = state.TaskStatusSubmitted
		return tk, nil
	}); err != nil {
		t.Fatal(err)
	}
	resp, err = http.Post(ts.URL+"/api/sessions/sess-route-edit/tasks/t-route-1", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Errorf("submitted task status = %d, want 409", resp.StatusCode)
	}
}

// TestHandleBatchSubmitSessionTasksRoute: the browser submit route drives
// the task-backed pipeline — an explicit task_ids subset submits just
// that task.
func TestHandleBatchSubmitSessionTasksRoute(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-batch")
	seedTaskRow(t, tasks, "t-batch-1", "sess-batch", "Batch One", "body one")
	seedTaskRow(t, tasks, "t-batch-2", "sess-batch", "Batch Two", "body two")
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	resp, err := http.Post(ts.URL+"/api/sessions/sess-batch/tasks/submit", "application/json",
		strings.NewReader(`{"task_ids":["t-batch-2"]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("batch submit status = %d, want 200", resp.StatusCode)
	}
	var payload struct {
		Success     bool                     `json:"success"`
		Submissions []PlannerDraftSubmission `json:"submissions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Success || len(payload.Submissions) != 1 || payload.Submissions[0].Title != "Batch Two" {
		t.Errorf("batch submit payload = %+v", payload)
	}
	// Only the selected task advanced; the other stays draft.
	if row := getTaskRow(t, tasks, "t-batch-1"); row.Status != state.TaskStatusDraft {
		t.Errorf("unselected task status = %s, want draft", row.Status)
	}
	if row := getTaskRow(t, tasks, "t-batch-2"); row.Status != state.TaskStatusSubmitted || row.ExternalRef == nil {
		t.Errorf("selected task = %+v, want submitted with external_ref", row)
	}
}

// TestHandleBatchSubmitSessionTasksEmptyListSubmitsAll: an explicit empty
// task_ids list behaves like an absent field and submits every task, per
// the route's documented contract (issue #713 review — an empty list used
// to fall through to "no tasks selected for submission" mapped to 502).
func TestHandleBatchSubmitSessionTasksEmptyListSubmitsAll(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-batch-empty")
	seedTaskRow(t, tasks, "t-be-1", "sess-batch-empty", "Empty One", "body one")
	seedTaskRow(t, tasks, "t-be-2", "sess-batch-empty", "Empty Two", "body two")
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	resp, err := http.Post(ts.URL+"/api/sessions/sess-batch-empty/tasks/submit", "application/json",
		strings.NewReader(`{"task_ids":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("empty-list batch submit status = %d, want 200", resp.StatusCode)
	}
	var payload struct {
		Success     bool                     `json:"success"`
		Submissions []PlannerDraftSubmission `json:"submissions"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Success || len(payload.Submissions) != 2 {
		t.Fatalf("empty-list batch submit payload = %+v, want both tasks submitted", payload)
	}
	for _, id := range []string{"t-be-1", "t-be-2"} {
		if row := getTaskRow(t, tasks, id); row.Status != state.TaskStatusSubmitted || row.ExternalRef == nil {
			t.Errorf("task %s = %+v, want submitted with external_ref", id, row)
		}
	}
}

// TestTaskByNotificationRoute: the internal receipt-resolution route
// answers a recorded notification with its task, 404s unknown receipts,
// and requires the internal dispatch bearer.
func TestTaskByNotificationRoute(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	srv.internalDispatchToken = "dispatch-secret"
	seedTaskSession(t, store, "sess-notif")
	seedTaskRow(t, tasks, "t-notif-1", "sess-notif", "Notif Task", "")
	if err := tasks.RecordNotification(context.Background(), "t-notif-1", "slack", "C1", "111.222"); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.InternalRoutes())
	t.Cleanup(ts.Close)

	get := func(path, bearer string) (*http.Response, error) {
		req, err := http.NewRequest(http.MethodGet, ts.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		}
		return http.DefaultClient.Do(req)
	}

	resp, err := get("/internal/tasks/by-notification?provider=slack&target=C1&message=111.222", "dispatch-secret")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resolve status = %d, want 200", resp.StatusCode)
	}
	var payload struct {
		Success bool       `json:"success"`
		Task    state.Task `json:"task"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if !payload.Success || payload.Task.ID != "t-notif-1" {
		t.Errorf("resolve payload = %+v", payload)
	}

	resp, err = get("/internal/tasks/by-notification?provider=slack&target=C1&message=999.999", "dispatch-secret")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unknown receipt status = %d, want 404", resp.StatusCode)
	}

	resp, err = get("/internal/tasks/by-notification?provider=slack&target=C1&message=111.222", "")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusNotFound {
		t.Errorf("unauthenticated status = %d, want 401/404", resp.StatusCode)
	}
}

// --- GET /api/tasks/resolve (issue #748) ---

// resolveTaskPayload decodes the resolve route's response.
type resolveTaskPayload struct {
	Tasks []taskResolveSummary `json:"tasks"`
}

// seedResolveTask persists a fully-specified Task row for the resolve tests.
func seedResolveTask(t *testing.T, s *state.MemoryTaskStore, task *state.Task) {
	t.Helper()
	if err := s.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
}

func resolveTasksGet(t *testing.T, url string) (int, resolveTaskPayload) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload resolveTaskPayload
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, payload
}

// TestResolveTasksByIDAndNumber: task_ids resolve through GetTask and
// numbers resolve through LookupByIssueRef; the summary projection carries
// the chip fields without the body, and unknown ids/numbers are absent.
func TestResolveTasksByIDAndNumber(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	seedResolveTask(t, tasks, &state.Task{
		ID:     "t-resolve-1",
		Repo:   "o/r",
		Title:  "Backfilled task",
		Body:   "body must not leak",
		Status: state.TaskStatusSubmitted,
		// PlannerSessionID "" is the legacy-backfill no-planner sentinel.
		// CreatedBy attributes the row (issue #873): the resolve projection
		// exposes it so the board/UI can render task creators.
		CreatedBy: "octocat",
		ExternalRef: &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   42,
			URL:      "https://github.com/o/r/issues/42",
		},
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	base := ts.URL + "/api/tasks/resolve"

	// By task id: the row resolves with the summary projection.
	status, payload := resolveTasksGet(t, base+"?repo=o/r&task_ids=t-resolve-1")
	if status != http.StatusOK || len(payload.Tasks) != 1 {
		t.Fatalf("by id: status = %d, payload = %+v", status, payload)
	}
	got := payload.Tasks[0]
	if got.ID != "t-resolve-1" || got.Repo != "o/r" || got.Status != state.TaskStatusSubmitted ||
		got.Title != "Backfilled task" || got.PlannerSessionID != "" || got.CreatedBy != "octocat" ||
		got.ExternalRef == nil || got.ExternalRef.Number != 42 {
		t.Errorf("by id: summary = %+v", got)
	}

	// By issue number: the same row through LookupByIssueRef.
	status, payload = resolveTasksGet(t, base+"?repo=o/r&numbers=42")
	if status != http.StatusOK || len(payload.Tasks) != 1 || payload.Tasks[0].ID != "t-resolve-1" {
		t.Fatalf("by number: status = %d, payload = %+v", status, payload)
	}

	// Unknown ids/numbers are absent, not errors.
	status, payload = resolveTasksGet(t, base+"?repo=o/r&task_ids=t-nope&numbers=99")
	if status != http.StatusOK || len(payload.Tasks) != 0 {
		t.Fatalf("unknown refs: status = %d, payload = %+v", status, payload)
	}

	// Invalid number tokens degrade gracefully (no 500).
	status, payload = resolveTasksGet(t, base+"?repo=o/r&numbers=abc,0,-3")
	if status != http.StatusOK || len(payload.Tasks) != 0 {
		t.Fatalf("invalid numbers: status = %d, payload = %+v", status, payload)
	}

	// Missing repo is a 400.
	resp, err := http.Get(base + "?task_ids=t-resolve-1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("missing repo status = %d, want 400", resp.StatusCode)
	}
}

// TestResolveTasksDedupe: a row matched through both task_ids and numbers
// (or twice within one list) appears exactly once.
func TestResolveTasksDedupe(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	seedResolveTask(t, tasks, &state.Task{
		ID:               "t-resolve-dup",
		Repo:             "o/r",
		Title:            "Deduped",
		Status:           state.TaskStatusDone,
		PlannerSessionID: "sess-backfill",
		ExternalRef:      &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: 7},
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	base := ts.URL + "/api/tasks/resolve"

	status, payload := resolveTasksGet(t, base+"?repo=o/r&task_ids=t-resolve-dup,t-resolve-dup&numbers=7")
	if status != http.StatusOK || len(payload.Tasks) != 1 {
		t.Fatalf("dedupe: status = %d, payload = %+v", status, payload)
	}
	if payload.Tasks[0].ID != "t-resolve-dup" || payload.Tasks[0].PlannerSessionID != "sess-backfill" {
		t.Errorf("dedupe row = %+v", payload.Tasks[0])
	}
}

// TestResolveTasksCrossRepoExclusion: a task id whose row belongs to a
// different repo is excluded from the repo-scoped response.
func TestResolveTasksCrossRepoExclusion(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	seedResolveTask(t, tasks, &state.Task{ID: "t-own", Repo: "o/r", Title: "Own", Status: state.TaskStatusQueued})
	seedResolveTask(t, tasks, &state.Task{
		ID:          "t-other",
		Repo:        "elsewhere/repo",
		Title:       "Other repo",
		Status:      state.TaskStatusQueued,
		ExternalRef: &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: 42},
	})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	base := ts.URL + "/api/tasks/resolve"

	// The other repo's task id is not served under o/r ...
	status, payload := resolveTasksGet(t, base+"?repo=o/r&task_ids=t-other")
	if status != http.StatusOK || len(payload.Tasks) != 0 {
		t.Fatalf("cross-repo id: status = %d, payload = %+v", status, payload)
	}
	// ... and its issue number does not resolve via LookupByIssueRef on o/r
	// either (the store lookup is repo-scoped).
	status, payload = resolveTasksGet(t, base+"?repo=o/r&numbers=42")
	if status != http.StatusOK || len(payload.Tasks) != 0 {
		t.Fatalf("cross-repo number: status = %d, payload = %+v", status, payload)
	}
	// The row is still visible under its own repo.
	status, payload = resolveTasksGet(t, base+"?repo=elsewhere/repo&task_ids=t-other")
	if status != http.StatusOK || len(payload.Tasks) != 1 || payload.Tasks[0].ID != "t-other" {
		t.Fatalf("own-repo lookup: status = %d, payload = %+v", status, payload)
	}
}

// TestResolveTasksRepoScopeRefusal: with repo-scope enforcement on, a repo
// the caller may not read answers the existence-hiding 404; a readable repo
// resolves normally.
func TestResolveTasksRepoScopeRefusal(t *testing.T) {
	t.Parallel()
	authz := newAuthzFakeAuthorizer()
	authz.set("alice", "o/r", PermRead)
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	srv := NewServer(Config{
		Store:      store,
		Tasks:      tasks,
		Spawner:    authzTestSpawner{},
		Auth:       AuthConfig{Mode: AuthModeProxyHeaders},
		Authorizer: authz,
	})
	seedResolveTask(t, tasks, &state.Task{ID: "t-scope", Repo: "o/r", Title: "Scoped", Status: state.TaskStatusSolving})
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)
	url := ts.URL + "/api/tasks/resolve?repo=o/r&task_ids=t-scope"

	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Forwarded-User", "bob") // no grant on o/r
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("unreadable repo status = %d, want 404", resp.StatusCode)
	}

	req, err = http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Forwarded-User", "alice") // PermRead on o/r
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var payload resolveTaskPayload
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || len(payload.Tasks) != 1 || payload.Tasks[0].ID != "t-scope" {
		t.Errorf("readable repo: status = %d, payload = %+v", resp.StatusCode, payload)
	}
}

// TestResolveTasksStorelessFailOpen: a hub without a task store answers
// {"tasks": []} instead of erroring — the board surface's fail-open rule.
func TestResolveTasksStorelessFailOpen(t *testing.T) {
	t.Parallel()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store}) // no Tasks store
	ts := httptest.NewServer(srv.Routes())
	t.Cleanup(ts.Close)

	status, payload := resolveTasksGet(t, ts.URL+"/api/tasks/resolve?repo=o/r&task_ids=t-any&numbers=1")
	if status != http.StatusOK || payload.Tasks == nil || len(payload.Tasks) != 0 {
		t.Fatalf("storeless: status = %d, payload = %+v", status, payload)
	}
}
