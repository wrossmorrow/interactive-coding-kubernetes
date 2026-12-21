package hub

// Task-backed submission tests (issue #698): native dependency ordering
// over the TaskStore join table, cycle rejection, queued + rewrite
// behavior for unsatisfiable dependencies, external_ref/status
// transitions, and the zero-tasks legacy fallback.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newTaskSubmitServer is newDraftSubmitServer with a wired MemoryTaskStore
// (returned so tests can seed task rows directly).
func newTaskSubmitServer(t *testing.T, gh http.Handler) (*Server, sessions.Store, *state.MemoryTaskStore) {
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

func seedTaskSession(t *testing.T, store sessions.Store, id string) {
	t.Helper()
	meta := sessions.Metadata{
		SessionID:   id,
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "o/r",
	}
	b, _ := json.Marshal(meta)
	if err := store.Put(context.Background(), sessions.MetadataKey(id), b, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}
}

// seedTaskRow creates one draft task (deterministic created_at ordering by
// the task id's suffix). Dependencies must already exist: wire them with
// wireTaskDep after all rows are created.
func seedTaskRow(t *testing.T, s *state.MemoryTaskStore, id, session, title, body string) *state.Task {
	t.Helper()
	var n int
	for _, c := range id {
		n = n*31 + int(c)
	}
	task := &state.Task{
		ID:               id,
		Repo:             "o/r",
		Title:            title,
		Body:             body,
		Status:           state.TaskStatusDraft,
		PlannerSessionID: session,
		CreatedAt:        time.Unix(1700000000+int64(n%1000), 0).UTC(),
	}
	if err := s.CreateTask(context.Background(), task); err != nil {
		t.Fatal(err)
	}
	return task
}

// wireTaskDep joins dep onto task's join-table dependency set.
func wireTaskDep(t *testing.T, s *state.MemoryTaskStore, taskID, dep string) {
	t.Helper()
	if err := s.SetDependencies(context.Background(), taskID, []string{dep}); err != nil {
		t.Fatal(err)
	}
}

func getTaskRow(t *testing.T, s *state.MemoryTaskStore, id string) state.Task {
	t.Helper()
	task, err := s.GetTask(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return *task
}

// TestSubmitTasksOrdersByNativeDependenciesAndRewrites: the transcript
// order is irrelevant — the join table drives creation order (dependencies
// first) and each created body rewrites "Depends on: <title>" to the real
// "Depends on #N".
func TestSubmitTasksOrdersByNativeDependenciesAndRewrites(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-topo")
	// Grandchild is created FIRST but depends on Child, which depends on
	// Base: topological order must be Base, Child, Grandchild.
	seedTaskRow(t, tasks, "task-grandchild", "sess-topo", "Grandchild", "Depends on: Child\n\n## Problem\nGC.")
	seedTaskRow(t, tasks, "task-child", "sess-topo", "Child", "Depends on: Base\n\n## Problem\nC.")
	seedTaskRow(t, tasks, "task-base", "sess-topo", "Base", "## Problem\nB.")
	wireTaskDep(t, tasks, "task-grandchild", "task-child")
	wireTaskDep(t, tasks, "task-child", "task-base")

	subs, err := srv.SubmitTasks(context.Background(), "sess-topo", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 3 {
		t.Fatalf("subs = %+v, want 3", subs)
	}
	if gh.issues[0].Title != "Base" || gh.issues[1].Title != "Child" || gh.issues[2].Title != "Grandchild" {
		t.Fatalf("creation order = %+v, want Base, Child, Grandchild", gh.issues)
	}
	if !strings.Contains(gh.issues[1].Body, "Depends on #1") || strings.Contains(gh.issues[1].Body, "Depends on: Base") {
		t.Fatalf("Child body = %q, want Depends on #1", gh.issues[1].Body)
	}
	if !strings.Contains(gh.issues[2].Body, "Depends on #2") || strings.Contains(gh.issues[2].Body, "Depends on: Child") {
		t.Fatalf("Grandchild body = %q, want Depends on #2", gh.issues[2].Body)
	}
	// Mode "" advances every task to submitted with its external_ref.
	for _, id := range []string{"task-base", "task-child", "task-grandchild"} {
		task := getTaskRow(t, tasks, id)
		if task.Status != state.TaskStatusSubmitted {
			t.Fatalf("task %s status = %q, want submitted", id, task.Status)
		}
		if task.ExternalRef == nil || task.ExternalRef.Provider != "github" || task.ExternalRef.Number <= 0 || !strings.Contains(task.ExternalRef.URL, "github.com/o/r/issues/") {
			t.Fatalf("task %s external_ref = %+v, want a github ref", id, task.ExternalRef)
		}
	}
}

// TestSubmitTasksRejectsCycles: a dependency cycle among the selected tasks
// fails closed before any GitHub call (defensive — the write layer rejects
// cycles, but a corrupted store must never half-submit).
func TestSubmitTasksRejectsCycles(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-cycle")
	seedTaskRow(t, tasks, "task-a", "sess-cycle", "A", "a")
	seedTaskRow(t, tasks, "task-b", "sess-cycle", "B", "b")
	wireTaskDep(t, tasks, "task-a", "task-b")
	wireTaskDep(t, tasks, "task-b", "task-a")

	_, err := srv.SubmitTasks(context.Background(), "sess-cycle", PlannerDraftModeSolve, nil)
	if err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("cycle submit err = %v, want a cycle error", err)
	}
	if len(gh.issues) != 0 {
		t.Fatalf("cycle submit created %d issues, want 0", len(gh.issues))
	}
}

// TestSubmitTasksSolveModeQueuesUnsatisfiedDeps: in solve mode, tasks whose
// dependencies are satisfied get the /solve dispatch; a task with a still
// unresolvable dependency (an external title nobody in this session's
// ledger created) is queued instead — no /solve, the queued-solve label is
// applied, and its status advances to queued.
func TestSubmitTasksSolveModeQueuesUnsatisfiedDeps(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-deps")
	seedTaskRow(t, tasks, "task-solvable", "sess-deps", "Solvable", "## Problem\nS.")
	stuck := seedTaskRow(t, tasks, "task-stuck", "sess-deps", "Stuck", "Depends on: Ghost dep\n\n## Problem\nK.")
	if _, err := tasks.UpdateTask(context.Background(), stuck.ID, func(task *state.Task) (*state.Task, error) {
		task.ExternalDependsOn = []string{"Ghost dep"}
		return task, nil
	}); err != nil {
		t.Fatal(err)
	}

	subs, err := srv.SubmitTasks(context.Background(), "sess-deps", PlannerDraftModeSolve, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 2 {
		t.Fatalf("subs = %+v, want 2", subs)
	}
	byTitle := map[string]PlannerDraftSubmission{}
	for _, sub := range subs {
		byTitle[sub.Title] = sub
	}
	if !byTitle["Solvable"].Solve || byTitle["Stuck"].Solve {
		t.Fatalf("subs = %+v, want only Solvable solved", subs)
	}
	if !byTitle["Stuck"].Queued || byTitle["Stuck"].QueueLabelFailed {
		t.Fatalf("stuck sub = %+v, want queued with the label applied", byTitle["Stuck"])
	}
	// Only the solvable task got a /solve comment; the stuck one got the
	// queued-solve label instead.
	if len(gh.comments) != 1 || len(gh.comments[byTitle["Solvable"].IssueNumber]) != 1 {
		t.Fatalf("comments = %+v, want /solve only on the solvable issue", gh.comments)
	}
	if len(gh.labels[byTitle["Stuck"].IssueNumber]) != 1 {
		t.Fatalf("labels = %+v, want queued-solve on the stuck issue", gh.labels)
	}
	if got := getTaskRow(t, tasks, "task-solvable").Status; got != state.TaskStatusSolving {
		t.Fatalf("solvable status = %q, want solving", got)
	}
	if got := getTaskRow(t, tasks, "task-stuck").Status; got != state.TaskStatusQueued {
		t.Fatalf("stuck status = %q, want queued", got)
	}
}

// TestSubmitTasksExternalRefStatusAndLedger: a solve-mode submission of a
// dependency-free task sets external_ref, advances to solving, keeps the
// hub-owned SubmittedDrafts ledger write, and links the issue to the
// session (the reaction/UI paths keep working during the transition).
func TestSubmitTasksExternalRefStatusAndLedger(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-ref")
	seedTaskRow(t, tasks, "task-one", "sess-ref", "One issue", "## Problem\nO.")

	subs, err := srv.SubmitTasks(context.Background(), "sess-ref", PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 1 || !subs[0].Solve {
		t.Fatalf("subs = %+v err = %v", subs, err)
	}
	task := getTaskRow(t, tasks, "task-one")
	if task.Status != state.TaskStatusSolving {
		t.Fatalf("status = %q, want solving", task.Status)
	}
	if task.ExternalRef == nil || task.ExternalRef.Provider != "github" || task.ExternalRef.Number != subs[0].IssueNumber || task.ExternalRef.URL != subs[0].HTMLURL {
		t.Fatalf("external_ref = %+v, want the created issue", task.ExternalRef)
	}
	meta := loadTaskTestMeta(t, store, "sess-ref")
	if len(meta.SubmittedDrafts) != 1 || meta.SubmittedDrafts[0].Title != "One issue" || !meta.SubmittedDrafts[0].SolveDispatched {
		t.Fatalf("ledger = %+v, want one solve-dispatched entry", meta.SubmittedDrafts)
	}
	if len(meta.IssueRefs) != 1 || len(meta.IssueNumbers) != 1 {
		t.Fatalf("links = refs %v numbers %v", meta.IssueRefs, meta.IssueNumbers)
	}
}

func loadTaskTestMeta(t *testing.T, store sessions.Store, id string) sessions.Metadata {
	t.Helper()
	b, err := store.Get(context.Background(), sessions.MetadataKey(id))
	if err != nil {
		t.Fatal(err)
	}
	var meta sessions.Metadata
	if err := json.Unmarshal(b, &meta); err != nil {
		t.Fatal(err)
	}
	return meta
}

// TestSubmitTasksRetryReusesSubmittedIssues: a retried submission reports
// the already-created issues as reused without re-creating or re-dispatching
// them (the task's external_ref is the durable dedupe key).
func TestSubmitTasksRetryReusesSubmittedIssues(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-retry-tasks")
	seedTaskRow(t, tasks, "task-r", "sess-retry-tasks", "Retry issue", "## Problem\nR.")

	if _, err := srv.SubmitTasks(context.Background(), "sess-retry-tasks", PlannerDraftModeSolve, nil); err != nil {
		t.Fatal(err)
	}
	subs, err := srv.SubmitTasks(context.Background(), "sess-retry-tasks", PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 1 || !subs[0].Reused {
		t.Fatalf("retry subs = %+v err = %v, want a reused submission", subs, err)
	}
	if len(gh.issues) != 1 || len(gh.comments) != 1 {
		t.Fatalf("retry created %d issues / %d comment sets, want 1/1", len(gh.issues), len(gh.comments))
	}
	if got := getTaskRow(t, tasks, "task-r").Status; got != state.TaskStatusSolving {
		t.Fatalf("status = %q, want solving", got)
	}
}

// TestSubmitTasksTaskIDsSubsetAndErrors: the task_ids subset submits only
// the selected tasks (unknown ids fail before anything is created), and the
// single-task SubmitTask path targets exactly one task.
func TestSubmitTasksTaskIDsSubsetAndErrors(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-subset")
	seedTaskRow(t, tasks, "task-1", "sess-subset", "First", "1.")
	seedTaskRow(t, tasks, "task-2", "sess-subset", "Second", "2.")
	seedTaskRow(t, tasks, "task-3", "sess-subset", "Third", "3.")

	if _, err := srv.SubmitTasks(context.Background(), "sess-subset", "", []string{"task-nope"}); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("unknown task id err = %v, want a not-found error", err)
	}
	if len(gh.issues) != 0 {
		t.Fatalf("unknown task id created %d issues, want 0", len(gh.issues))
	}
	subs, err := srv.SubmitTasks(context.Background(), "sess-subset", "", []string{"task-2"})
	if err != nil || len(subs) != 1 || subs[0].Title != "Second" {
		t.Fatalf("subset subs = %+v err = %v, want only Second", subs, err)
	}
	if got := getTaskRow(t, tasks, "task-1").Status; got != state.TaskStatusDraft {
		t.Fatalf("task-1 status = %q, want untouched draft", got)
	}
	if got := getTaskRow(t, tasks, "task-3").Status; got != state.TaskStatusDraft {
		t.Fatalf("task-3 status = %q, want untouched draft", got)
	}

	// Single-task submission: task-3 alone, via SubmitTask.
	single, err := srv.SubmitTask(context.Background(), "task-3", "")
	if err != nil || len(single) != 1 || single[0].Title != "Third" {
		t.Fatalf("single subs = %+v err = %v, want only Third", single, err)
	}
	if got := getTaskRow(t, tasks, "task-3").Status; got != state.TaskStatusSubmitted {
		t.Fatalf("task-3 status = %q, want submitted", got)
	}
	if _, err := srv.SubmitTask(context.Background(), "task-ghost", ""); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("unknown SubmitTask err = %v, want a not-found error", err)
	}
	if _, err := srv.SubmitTask(context.Background(), "task-3", "bogus"); err == nil || !strings.Contains(err.Error(), "invalid submit mode") {
		t.Fatalf("bad-mode SubmitTask err = %v, want an invalid-mode error", err)
	}
}

// TestSubmitTasksZeroTasksFallsBackToLegacyTranscript: a session with zero
// TaskStore tasks submits through the transcript HTML-marker path exactly
// as before (also with no store wired at all).
func TestSubmitTasksZeroTasksFallsBackToLegacyTranscript(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, _ := newTaskSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-legacy-tasks", draftChainText())

	subs, err := srv.SubmitTasks(context.Background(), "sess-legacy-tasks", PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 2 {
		t.Fatalf("fallback subs = %+v err = %v, want the 2 transcript drafts", subs, err)
	}
	if gh.issues[0].Title != "Child issue" || gh.issues[1].Title != "Parent issue" {
		t.Fatalf("fallback creation order = %+v, want the transcript draft order", gh.issues)
	}

	// Same fallback when no task store is wired at all.
	srvNoStore, storeNoStore := newDraftSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, storeNoStore, "sess-legacy-nostore", draftChainText())
	if subs, err := srvNoStore.SubmitTasks(context.Background(), "sess-legacy-nostore", "", nil); err != nil || len(subs) != 2 {
		t.Fatalf("no-store fallback subs = %+v err = %v, want the 2 transcript drafts", subs, err)
	}

	// Explicit task_ids on a taskless session fail closed instead of
	// falling through to the transcript fallback (which would create every
	// transcript draft the caller never addressed): the request is rejected
	// before any GitHub call. A fresh session: the fallback submission above
	// now lazily mints Task rows for the transcript's issues (issue #768),
	// so sess-legacy-tasks is no longer taskless.
	seedPlannerDraftSession(t, store, "sess-legacy-taskless", draftChainText())
	issuesBefore := len(gh.issues)
	for _, ids := range [][]string{{"task-nope"}, {}} {
		if _, err := srv.SubmitTasks(context.Background(), "sess-legacy-taskless", PlannerDraftModeSolve, ids); err == nil || !strings.Contains(err.Error(), "no tasks") {
			t.Fatalf("explicit-ids taskless err = %v, want a no-tasks error", err)
		}
	}
	if len(gh.issues) != issuesBefore {
		t.Fatalf("explicit-ids taskless submit created %d issues, want 0", len(gh.issues)-issuesBefore)
	}
}

// TestSubmitTasksSameTitleOneBatchDispatchesOnce: two same-titled tasks in
// one batch — the second takes the reuse branch and the dispatch follow-up
// (/solve comment in solve mode, queued-solve label in queue mode) is
// applied exactly once, never re-posted onto the just-created issue.
func TestSubmitTasksSameTitleOneBatchDispatchesOnce(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-dup")
	seedTaskRow(t, tasks, "task-dup-a", "sess-dup", "Duplicate title", "A.")
	seedTaskRow(t, tasks, "task-dup-b", "sess-dup", "Duplicate title", "B.")

	subs, err := srv.SubmitTasks(context.Background(), "sess-dup", PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 2 {
		t.Fatalf("solve-mode subs = %+v err = %v", subs, err)
	}
	if len(gh.issues) != 1 {
		t.Fatalf("created %d issues, want 1 (same-title reuse within one batch)", len(gh.issues))
	}
	if n := len(gh.comments[1]); n != 1 {
		t.Fatalf("issue #1 got %d comments, want exactly 1 /solve (no double dispatch)", n)
	}

	// Queue-mode variant: the queued-solve label is applied exactly once.
	gh2 := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv2, store2, tasks2 := newTaskSubmitServer(t, gh2.handler())
	seedTaskSession(t, store2, "sess-dup-q")
	seedTaskRow(t, tasks2, "task-dq-a", "sess-dup-q", "Queued dup", "A.")
	seedTaskRow(t, tasks2, "task-dq-b", "sess-dup-q", "Queued dup", "B.")
	if _, err := srv2.SubmitTasks(context.Background(), "sess-dup-q", PlannerDraftModeQueue, nil); err != nil {
		t.Fatal(err)
	}
	if len(gh2.issues) != 1 {
		t.Fatalf("created %d issues, want 1", len(gh2.issues))
	}
	if n := len(gh2.labels[1]); n != 1 {
		t.Fatalf("issue #1 got %d label applications, want exactly 1", n)
	}
}

// TestDispatchTaskPathID: the ServeMux-bypass fallback parses the real
// /internal/tasks/{id}/submit route shape (4 segments) and nothing else.
func TestDispatchTaskPathID(t *testing.T) {
	t.Parallel()
	if got := dispatchTaskPathID("/internal/tasks/task-9/submit"); got != "task-9" {
		t.Fatalf("dispatchTaskPathID = %q, want task-9", got)
	}
	if got := dispatchTaskPathID("internal/tasks/a-b-c/submit"); got != "a-b-c" {
		t.Fatalf("untrimmed dispatchTaskPathID = %q, want a-b-c", got)
	}
	if got := dispatchTaskPathID("/internal/tasks/task-9"); got != "" {
		t.Fatalf("3-segment path = %q, want empty", got)
	}
	if got := dispatchTaskPathID("/internal/sessions/sess-1/tasks/submit"); got != "" {
		t.Fatalf("sessions path = %q, want empty (dispatchPathID's shape)", got)
	}
}

// TestTasksWinOverTranscriptDrafts: when tasks exist, they win for the
// session — the legacy entry points (SubmitPlannerDrafts and the verified
// seam) submit the task rows and never mix in the transcript drafts.
func TestTasksWinOverTranscriptDrafts(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-wins", draftChainText())
	seedTaskRow(t, tasks, "task-w", "sess-wins", "Task-backed issue", "## Problem\nT.")

	subs, err := srv.SubmitPlannerDrafts(context.Background(), "sess-wins", "")
	if err != nil || len(subs) != 1 || subs[0].Title != "Task-backed issue" {
		t.Fatalf("legacy-entrypoint subs = %+v err = %v, want the task row", subs, err)
	}
	for _, issue := range gh.issues {
		if issue.Title == "Child issue" || issue.Title == "Parent issue" {
			t.Fatalf("transcript draft leaked into the task-backed submission: %+v", gh.issues)
		}
	}

	// The verified seam addresses the task list: a mismatched fingerprint
	// fails closed, the matching one submits the selected task, and
	// out-of-range indices fail before any GitHub call.
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(context.Background(), "sess-wins", "", []int{0}, map[int]string{0: draftseam.TitleFingerprint("Wrong")}); err == nil || !strings.Contains(err.Error(), "re-drafted") {
		t.Fatalf("mismatch err = %v, want a re-drafted refusal", err)
	}
	if _, err := srv.SubmitPlannerDraftsSelectedVerified(context.Background(), "sess-wins", "", []int{5}, map[int]string{5: draftseam.TitleFingerprint("Task-backed issue")}); err == nil || !strings.Contains(err.Error(), "out of range") {
		t.Fatalf("out-of-range err = %v, want an out-of-range error", err)
	}
	if len(gh.issues) != 1 {
		t.Fatalf("issues = %d, want only the first submission", len(gh.issues))
	}
}

// TestPlannerTasksListsAllStatusesAndUnknownSession covers the read
// listing: all statuses in created order, an unknown session is an error,
// and a session without tasks yields an empty list.
func TestPlannerTasksListsAllStatusesAndUnknownSession(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-list")
	seedTaskRow(t, tasks, "task-l1", "sess-list", "L1", "1.")
	seedTaskRow(t, tasks, "task-l2", "sess-list", "L2", "2.")

	list, err := srv.PlannerTasks(context.Background(), "sess-list")
	if err != nil || len(list) != 2 {
		t.Fatalf("PlannerTasks = %+v err = %v, want 2 tasks", list, err)
	}
	if _, err := srv.PlannerTasks(context.Background(), "sess-unknown"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("unknown session err = %v, want a not-found error", err)
	}
	if _, err := srv.PlannerTasks(context.Background(), "  "); err == nil {
		t.Fatal("empty session id must error")
	}
	// A session with no tasks yields an empty list (the fallback signal).
	seedTaskSession(t, store, "sess-empty")
	list, err = srv.PlannerTasks(context.Background(), "sess-empty")
	if err != nil || len(list) != 0 {
		t.Fatalf("empty PlannerTasks = %+v err = %v, want empty", list, err)
	}
}

// abandonTaskRow flips a seeded draft task to status abandoned (the state
// the abandon_draft MCP tool writes).
func abandonTaskRow(t *testing.T, s *state.MemoryTaskStore, id string) {
	t.Helper()
	if _, err := s.UpdateTask(context.Background(), id, func(task *state.Task) (*state.Task, error) {
		task.Status = state.TaskStatusAbandoned
		return task, nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestSubmitTasksSkipsAbandonedDrafts: abandoned drafts are never filed as
// GitHub issues on any task-backed path — full-batch, explicit task_ids,
// single-task SubmitTask, and the legacy transcript seam all exclude them.
func TestSubmitTasksSkipsAbandonedDrafts(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-abandon")
	seedTaskRow(t, tasks, "task-ab-1", "sess-abandon", "Keep one", "1.")
	seedTaskRow(t, tasks, "task-ab-2", "sess-abandon", "Dropped", "2.")
	seedTaskRow(t, tasks, "task-ab-3", "sess-abandon", "Keep two", "3.")
	abandonTaskRow(t, tasks, "task-ab-2")

	// Full batch (taskIDs == nil): only the two non-abandoned drafts become
	// issues; the abandoned row stays abandoned with no external_ref.
	subs, err := srv.SubmitTasks(context.Background(), "sess-abandon", "", nil)
	if err != nil || len(subs) != 2 {
		t.Fatalf("full-batch subs = %+v err = %v, want only the 2 non-abandoned drafts", subs, err)
	}
	if len(gh.issues) != 2 || gh.issues[0].Title != "Keep one" || gh.issues[1].Title != "Keep two" {
		t.Fatalf("issues = %+v, want Keep one + Keep two", gh.issues)
	}
	ab := getTaskRow(t, tasks, "task-ab-2")
	if ab.Status != state.TaskStatusAbandoned || ab.ExternalRef != nil {
		t.Fatalf("abandoned task after full submit = %+v, want still abandoned with no external_ref", ab)
	}

	// Explicit task_ids: listing an abandoned id is a no-op for that task
	// (the already-submitted sibling is reported via the reuse branch, no
	// new issue is created).
	subs, err = srv.SubmitTasks(context.Background(), "sess-abandon", "", []string{"task-ab-1", "task-ab-2"})
	if err != nil || len(subs) != 1 || subs[0].Title != "Keep one" {
		t.Fatalf("explicit subs = %+v err = %v, want only Keep one", subs, err)
	}
	if len(gh.issues) != 2 {
		t.Fatalf("issues = %d, want 2 (explicit submit must not create anything new)", len(gh.issues))
	}

	// Explicit task_ids naming only abandoned drafts fail before any GitHub
	// call; single SubmitTask on an abandoned task likewise refuses.
	if _, err := srv.SubmitTasks(context.Background(), "sess-abandon", "", []string{"task-ab-2"}); err == nil || !strings.Contains(err.Error(), "no tasks selected") {
		t.Fatalf("abandoned-only explicit err = %v, want a no-tasks-selected error", err)
	}
	if _, err := srv.SubmitTask(context.Background(), "task-ab-2", ""); err == nil || !strings.Contains(err.Error(), "no tasks selected") {
		t.Fatalf("abandoned SubmitTask err = %v, want a no-tasks-selected error", err)
	}
	if len(gh.issues) != 2 {
		t.Fatalf("issues = %d, want 2 (refusals must create nothing)", len(gh.issues))
	}

	// Legacy transcript seam: the verified seam's abandoned selection is
	// filtered out (indices/fingerprints stay verified against the full
	// task list, so abandoning a draft never shifts the caller's indices).
	gh2 := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv2, store2, tasks2 := newTaskSubmitServer(t, gh2.handler())
	seedTaskSession(t, store2, "sess-abandon-seam")
	seedTaskRow(t, tasks2, "task-seam-1", "sess-abandon-seam", "Seam one", "1.")
	seedTaskRow(t, tasks2, "task-seam-2", "sess-abandon-seam", "Seam dropped", "2.")
	abandonTaskRow(t, tasks2, "task-seam-2")
	// Locate the abandoned task's list index (fingerprint-checked below).
	var droppedIdx int
	for i, task := range mustListTasks(t, srv2, "sess-abandon-seam") {
		if task.ID == "task-seam-2" {
			droppedIdx = i
		}
	}
	// Seam submission naming only the abandoned draft: filtered to an empty
	// selection, it fails before any GitHub call.
	if _, err := srv2.SubmitPlannerDraftsSelectedVerified(context.Background(), "sess-abandon-seam", "", []int{droppedIdx}, map[int]string{droppedIdx: draftseam.TitleFingerprint("Seam dropped")}); err == nil {
		t.Fatal("seam submit of only the abandoned draft must fail, want an error")
	}
	if len(gh2.issues) != 0 {
		t.Fatalf("seam submit created %d issues, want 0", len(gh2.issues))
	}
	// Seam submission of the surviving draft still works.
	var keepIdx int
	for i, task := range mustListTasks(t, srv2, "sess-abandon-seam") {
		if task.ID == "task-seam-1" {
			keepIdx = i
		}
	}
	subs, err = srv2.SubmitPlannerDraftsSelectedVerified(context.Background(), "sess-abandon-seam", "", []int{keepIdx}, map[int]string{keepIdx: draftseam.TitleFingerprint("Seam one")})
	if err != nil || len(subs) != 1 || subs[0].Title != "Seam one" {
		t.Fatalf("seam subs = %+v err = %v, want only Seam one", subs, err)
	}
}

// TestSubmitTasksSolveModeAbandonedDepResolves: in solve mode, a task whose
// only internal dependency is an abandoned draft dispatches immediately —
// the abandoned draft is never filed, so its title can never enter the
// resolution map, and treating that as "unsatisfied" would stall the task
// on a queued-solve label forever (abandonment means do-not-submit: an
// abandoned blocker imposes no ordering constraint).
func TestSubmitTasksSolveModeAbandonedDepResolves(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-abandon-dep")
	seedTaskRow(t, tasks, "task-ad-base", "sess-abandon-dep", "Abandoned base", "## Problem\nA.")
	seedTaskRow(t, tasks, "task-ad-dep", "sess-abandon-dep", "Dependent", "## Problem\nD.")
	wireTaskDep(t, tasks, "task-ad-dep", "task-ad-base")
	abandonTaskRow(t, tasks, "task-ad-base")

	subs, err := srv.SubmitTasks(context.Background(), "sess-abandon-dep", PlannerDraftModeSolve, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 || subs[0].Title != "Dependent" || !subs[0].Solve || subs[0].Queued {
		t.Fatalf("subs = %+v, want only Dependent solved (abandoned dep must not stall it)", subs)
	}
	if len(gh.issues) != 1 || gh.issues[0].Title != "Dependent" {
		t.Fatalf("issues = %+v, want only Dependent filed", gh.issues)
	}
	if n := len(gh.comments[subs[0].IssueNumber]); n != 1 {
		t.Fatalf("issue #%d got %d comments, want exactly 1 /solve", subs[0].IssueNumber, n)
	}
	if len(gh.labels) != 0 {
		t.Fatalf("labels = %+v, want no queued-solve label (deps satisfied)", gh.labels)
	}
	if got := getTaskRow(t, tasks, "task-ad-dep").Status; got != state.TaskStatusSolving {
		t.Fatalf("dependent status = %q, want solving", got)
	}
	ab := getTaskRow(t, tasks, "task-ad-base")
	if ab.Status != state.TaskStatusAbandoned || ab.ExternalRef != nil {
		t.Fatalf("abandoned task after solve submit = %+v, want still abandoned with no external_ref", ab)
	}
}

// TestSubmitTasksInjectsNativeDependsOn: native task_dependencies rows must
// produce "Depends on #<n>" lines on created GitHub issues even when task.Body
// has no "Depends on:" text — for batch submit, sequential single-task submit,
// and without duplicating an existing "Depends on: <title>" line. Abandoned
// dependencies are skipped.
func TestSubmitTasksInjectsNativeDependsOn(t *testing.T) {
	t.Parallel()
	t.Run("batch_submit_synthesizes_line", func(t *testing.T) {
		t.Parallel()
		gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
		srv, store, tasks := newTaskSubmitServer(t, gh.handler())
		seedTaskSession(t, store, "sess-dep-inj-batch")
		seedTaskRow(t, tasks, "dep-inj-base", "sess-dep-inj-batch", "Base task", "## Problem\nBase.")
		seedTaskRow(t, tasks, "dep-inj-child", "sess-dep-inj-batch", "Child task", "## Problem\nChild.")
		wireTaskDep(t, tasks, "dep-inj-child", "dep-inj-base")

		subs, err := srv.SubmitTasks(context.Background(), "sess-dep-inj-batch", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		if len(subs) != 2 || len(gh.issues) != 2 {
			t.Fatalf("subs = %+v, issues = %+v, want 2", subs, gh.issues)
		}
		wantPrefix := "Depends on #1\n\n## Problem\nChild."
		if gh.issues[1].Body != wantPrefix {
			t.Fatalf("child body = %q, want %q", gh.issues[1].Body, wantPrefix)
		}
	})

	t.Run("sequential_single_task_submit_uses_external_ref", func(t *testing.T) {
		t.Parallel()
		gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
		srv, store, tasks := newTaskSubmitServer(t, gh.handler())
		seedTaskSession(t, store, "sess-dep-inj-seq")
		seedTaskRow(t, tasks, "dep-seq-base", "sess-dep-inj-seq", "Base seq", "## Problem\nBase.")
		seedTaskRow(t, tasks, "dep-seq-child", "sess-dep-inj-seq", "Child seq", "## Problem\nChild.")
		wireTaskDep(t, tasks, "dep-seq-child", "dep-seq-base")

		if _, err := srv.SubmitTasks(context.Background(), "sess-dep-inj-seq", "", []string{"dep-seq-base"}); err != nil {
			t.Fatal(err)
		}
		if _, err := srv.SubmitTasks(context.Background(), "sess-dep-inj-seq", "", []string{"dep-seq-child"}); err != nil {
			t.Fatal(err)
		}
		if len(gh.issues) != 2 {
			t.Fatalf("issues = %+v, want 2", gh.issues)
		}
		want := "Depends on #1\n\n## Problem\nChild."
		if gh.issues[1].Body != want {
			t.Fatalf("child body = %q, want %q", gh.issues[1].Body, want)
		}
	})

	t.Run("no_duplicate_when_body_already_references_dep", func(t *testing.T) {
		t.Parallel()
		gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
		srv, store, tasks := newTaskSubmitServer(t, gh.handler())
		seedTaskSession(t, store, "sess-dep-inj-dedup")
		seedTaskRow(t, tasks, "dep-dd-base", "sess-dep-inj-dedup", "Base dedup", "## Problem\nBase.")
		seedTaskRow(t, tasks, "dep-dd-child", "sess-dep-inj-dedup", "Child dedup", "Depends on: Base dedup\n\n## Problem\nChild.")
		wireTaskDep(t, tasks, "dep-dd-child", "dep-dd-base")

		if _, err := srv.SubmitTasks(context.Background(), "sess-dep-inj-dedup", "", nil); err != nil {
			t.Fatal(err)
		}
		if got := strings.Count(gh.issues[1].Body, "Depends on #1"); got != 1 {
			t.Fatalf("child body = %q, want exactly 1 'Depends on #1', got %d", gh.issues[1].Body, got)
		}
	})

	t.Run("abandoned_dep_is_skipped", func(t *testing.T) {
		t.Parallel()
		gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
		srv, store, tasks := newTaskSubmitServer(t, gh.handler())
		seedTaskSession(t, store, "sess-dep-inj-ab")
		seedTaskRow(t, tasks, "dep-ab-base", "sess-dep-inj-ab", "Abandoned dep", "## Problem\nA.")
		seedTaskRow(t, tasks, "dep-ab-child", "sess-dep-inj-ab", "Child ab", "## Problem\nChild.")
		wireTaskDep(t, tasks, "dep-ab-child", "dep-ab-base")
		abandonTaskRow(t, tasks, "dep-ab-base")

		if _, err := srv.SubmitTasks(context.Background(), "sess-dep-inj-ab", "", nil); err != nil {
			t.Fatal(err)
		}
		if len(gh.issues) != 1 || strings.Contains(gh.issues[0].Body, "Depends on") {
			t.Fatalf("issues = %+v, want single issue with no Depends on line", gh.issues)
		}
	})
}

// mustListTasks is PlannerTasks with a fatal assertion.
func mustListTasks(t *testing.T, srv *Server, sessionID string) []state.Task {
	t.Helper()
	list, err := srv.PlannerTasks(context.Background(), sessionID)
	if err != nil {
		t.Fatal(err)
	}
	return list
}

// TestSetTaskSubmissionDoesNotDowngradeLaterStatus (issue #763 review): the
// status write is non-downgrading. A task advanced to in_review by the
// PR-open seam (applyPRReviewTransition) must not regress to
// submitted/queued/solving when a submission retry re-writes the status,
// and terminal done/abandoned tasks (e.g. backfilled done tasks with no
// submission-ledger entry, or abandoned drafts) must never flip back to a
// pre-dispatch status on re-submit. The normal pre-dispatch transitions
// (draft → submitted → queued/solving) still apply.
func TestSetTaskSubmissionDoesNotDowngradeLaterStatus(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		from  state.TaskStatus
		write state.TaskStatus
		want  state.TaskStatus
	}{
		{"submitted keeps in_review", state.TaskStatusInReview, state.TaskStatusSubmitted, state.TaskStatusInReview},
		{"queued keeps in_review", state.TaskStatusInReview, state.TaskStatusQueued, state.TaskStatusInReview},
		{"solving keeps in_review", state.TaskStatusInReview, state.TaskStatusSolving, state.TaskStatusInReview},
		{"in_review keeps in_review", state.TaskStatusInReview, state.TaskStatusInReview, state.TaskStatusInReview},
		{"submitted keeps done", state.TaskStatusDone, state.TaskStatusSubmitted, state.TaskStatusDone},
		{"queued keeps done", state.TaskStatusDone, state.TaskStatusQueued, state.TaskStatusDone},
		{"solving keeps done", state.TaskStatusDone, state.TaskStatusSolving, state.TaskStatusDone},
		{"submitted keeps abandoned", state.TaskStatusAbandoned, state.TaskStatusSubmitted, state.TaskStatusAbandoned},
		{"solving keeps abandoned", state.TaskStatusAbandoned, state.TaskStatusSolving, state.TaskStatusAbandoned},
		{"draft advances to submitted", state.TaskStatusDraft, state.TaskStatusSubmitted, state.TaskStatusSubmitted},
		{"submitted advances to queued", state.TaskStatusSubmitted, state.TaskStatusQueued, state.TaskStatusQueued},
		{"queued advances to solving", state.TaskStatusQueued, state.TaskStatusSolving, state.TaskStatusSolving},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _, tasks := newTaskSubmitServer(t, nil)
			task := &state.Task{ID: "ts-status-" + tc.name, Repo: "o/r", Title: tc.name, Status: tc.from}
			if err := tasks.CreateTask(ctx, task); err != nil {
				t.Fatal(err)
			}
			srv.setTaskSubmission(ctx, task.ID, nil, tc.write)
			if got := getTaskRow(t, tasks, task.ID).Status; got != tc.want {
				t.Fatalf("status = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestSetTaskSubmissionRetryKeepsInReviewWithRefWrite: the retry shape from
// the review — a task in in_review (PR already opened) gets a submission
// write that also carries the external_ref: the ref is written as usual
// but the status write must not downgrade in_review to solving.
func TestSetTaskSubmissionRetryKeepsInReviewWithRefWrite(t *testing.T) {
	ctx := context.Background()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	task := &state.Task{ID: "ts-retry", Repo: "o/r", Title: "retry", Status: state.TaskStatusInReview}
	if err := tasks.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	ref := &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: 42, URL: "https://github.com/o/r/issues/42"}
	srv.setTaskSubmission(ctx, task.ID, ref, state.TaskStatusSolving)
	got := getTaskRow(t, tasks, task.ID)
	if got.Status != state.TaskStatusInReview {
		t.Fatalf("status = %q, want in_review (must not downgrade on retry)", got.Status)
	}
	if got.ExternalRef == nil || got.ExternalRef.Number != 42 || got.ExternalRef.URL != ref.URL {
		t.Fatalf("external_ref = %+v, want %+v", got.ExternalRef, ref)
	}
}

// TestSetTaskSubmissionRetryKeepsDoneWithRefWrite: the backfilled-done-task
// shape from the review — a done task with no submission-ledger entry gets a
// submission write (as if re-submitted through the reuse branch): the ref is
// written as usual but the status write must not downgrade done back to a
// pre-dispatch status.
func TestSetTaskSubmissionRetryKeepsDoneWithRefWrite(t *testing.T) {
	ctx := context.Background()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	task := &state.Task{ID: "ts-done-retry", Repo: "o/r", Title: "backfilled done", Status: state.TaskStatusDone}
	if err := tasks.CreateTask(ctx, task); err != nil {
		t.Fatal(err)
	}
	ref := &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: 41, URL: "https://github.com/o/r/issues/41"}
	srv.setTaskSubmission(ctx, task.ID, ref, state.TaskStatusSolving)
	got := getTaskRow(t, tasks, task.ID)
	if got.Status != state.TaskStatusDone {
		t.Fatalf("status = %q, want done (must not downgrade on re-submit)", got.Status)
	}
	if got.ExternalRef == nil || got.ExternalRef.Number != 41 {
		t.Fatalf("external_ref = %+v, want number 41", got.ExternalRef)
	}
}

// TestSubmitTasksDoneTasksNotReDispatched: the dispatch-side half of the
// non-downgrade defect class — a backfilled done task (external_ref set, no
// submission-ledger entry) is still selected for submission, but the reuse
// branch must not re-dispatch on its closed issue: solve mode must not post
// /solve and queue mode must not re-apply the queued-solve label. The status
// stays done in both modes, and the reused submission still reports the
// task's existing issue.
func TestSubmitTasksDoneTasksNotReDispatched(t *testing.T) {
	t.Parallel()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskSubmitServer(t, gh.handler())
	seedTaskSession(t, store, "sess-done-noredispatch")
	done := seedTaskRow(t, tasks, "task-done", "sess-done-noredispatch", "Done issue", "## Problem\nD.")
	if _, err := tasks.UpdateTask(context.Background(), done.ID, func(task *state.Task) (*state.Task, error) {
		task.Status = state.TaskStatusDone
		task.ExternalRef = &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: 77, URL: "https://github.com/o/r/issues/77"}
		return task, nil
	}); err != nil {
		t.Fatal(err)
	}

	// Solve mode: the done task is reported as reused with no /solve on its
	// closed issue, and its status stays done.
	subs, err := srv.SubmitTasks(context.Background(), "sess-done-noredispatch", PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 1 || !subs[0].Reused {
		t.Fatalf("solve subs = %+v err = %v, want one reused submission", subs, err)
	}
	if subs[0].IssueNumber != 77 || subs[0].Solve {
		t.Fatalf("solve sub = %+v, want reused issue #77 with no solve dispatch", subs[0])
	}
	if len(gh.comments) != 0 {
		t.Fatalf("comments = %+v, want no /solve on a done task's closed issue", gh.comments)
	}
	if got := getTaskRow(t, tasks, done.ID).Status; got != state.TaskStatusDone {
		t.Fatalf("status = %q, want done", got)
	}

	// Queue mode: the queued-solve label is not re-applied either, and the
	// status still stays done.
	subs, err = srv.SubmitTasks(context.Background(), "sess-done-noredispatch", PlannerDraftModeQueue, nil)
	if err != nil || len(subs) != 1 || !subs[0].Reused || subs[0].Queued {
		t.Fatalf("queue subs = %+v err = %v, want a reused submission with no queued dispatch", subs, err)
	}
	if len(gh.labels) != 0 {
		t.Fatalf("labels = %+v, want no queued-solve label on a done task's closed issue", gh.labels)
	}
	if got := getTaskRow(t, tasks, done.ID).Status; got != state.TaskStatusDone {
		t.Fatalf("status = %q, want done", got)
	}

	// Sanity: a non-done task with the same shape still re-dispatches in
	// solve mode (the gate is scoped to done, not to the reuse branch itself).
	live := seedTaskRow(t, tasks, "task-live", "sess-done-noredispatch", "Live issue", "## Problem\nL.")
	if _, err := tasks.UpdateTask(context.Background(), live.ID, func(task *state.Task) (*state.Task, error) {
		task.Status = state.TaskStatusSubmitted
		task.ExternalRef = &state.TaskExternalRef{Provider: taskSubmitExternalProvider, Number: 78, URL: "https://github.com/o/r/issues/78"}
		return task, nil
	}); err != nil {
		t.Fatal(err)
	}
	subs, err = srv.SubmitTasks(context.Background(), "sess-done-noredispatch", PlannerDraftModeSolve, nil)
	if err != nil || len(subs) != 2 {
		t.Fatalf("mixed subs = %+v err = %v, want 2 submissions", subs, err)
	}
	byNum := map[int]PlannerDraftSubmission{}
	for _, sub := range subs {
		byNum[sub.IssueNumber] = sub
	}
	if !byNum[78].Solve {
		t.Fatalf("sub for #78 = %+v, want solve re-dispatch for the non-done task", byNum[78])
	}
	if byNum[77].Solve {
		t.Fatalf("sub for #77 = %+v, want no solve re-dispatch for the done task", byNum[77])
	}
	if len(gh.comments[78]) != 1 {
		t.Fatalf("comments for #78 = %v, want one /solve", gh.comments[78])
	}
}
