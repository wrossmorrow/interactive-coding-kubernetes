package hub

// Task-linkage stamping tests (issue #730): sessions.Metadata.TaskID is
// stamped by the hub via the (repo, issue) → task reverse lookup — at
// archive record creation and on the settings "Link Issue" path — and is
// hub-owned across daemon flushes (mergeHubMetadata preserves it).

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// TestMergeHubMetadataPreservesTaskID verifies the hub-owned task linkage
// (issue #730): a daemon flush that never carries task_id must not detach a
// session from its stamped task, mirroring IssueNumber preservation.
func TestMergeHubMetadataPreservesTaskID(t *testing.T) {
	t.Parallel()
	existing := &sessions.Metadata{
		SessionID: "sess-tasklink-1",
		TaskID:    "task-abc",
		Status:    sessions.StatusActive,
	}
	flush := &sessions.Metadata{
		SessionID: "sess-tasklink-1",
		Status:    sessions.StatusPaused,
	}
	mergeHubMetadata(flush, existing, false)
	if flush.TaskID != "task-abc" {
		t.Fatalf("merged TaskID = %q, want task-abc (a flush without task_id must preserve the stamped task)", flush.TaskID)
	}
	if flush.Status != sessions.StatusPaused {
		t.Fatalf("merged Status = %q, want paused (daemon-driven transitions still win)", flush.Status)
	}
}

// seedTaskForIssue creates an o/r task owning issue #9 through the exact
// ExternalRef shape the task-backed submission writes (the shape
// LookupByIssueRef scans), so the linkage reverse lookup matches.
func seedTaskForIssue(t *testing.T, tasks *state.MemoryTaskStore, id string) *state.Task {
	t.Helper()
	task := seedTaskRow(t, tasks, id, "sess-life", "task for issue 9", "body")
	if _, err := tasks.UpdateTask(context.Background(), task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Status = state.TaskStatusSolving
		cur.ExternalRef = &state.TaskExternalRef{
			Provider: taskSubmitExternalProvider,
			Number:   9,
			URL:      "https://github.com/o/r/issues/9",
		}
		return cur, nil
	}); err != nil {
		t.Fatal(err)
	}
	return task
}

// TestResolveTaskIDForIssue covers the fail-open reverse lookup that powers
// the linkage stamp: match, wrong-repo miss, unmatched issue miss, and the
// no-task-store no-op.
func TestResolveTaskIDForIssue(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	seedTaskForIssue(t, tasks, "task-link-1")
	ctx := context.Background()

	if got, err := srv.resolveTaskIDForIssue(ctx, "o/r", 9); err != nil || got != "task-link-1" {
		t.Fatalf("resolveTaskIDForIssue(o/r, 9) = (%q, %v), want (task-link-1, nil)", got, err)
	}
	if got, err := srv.resolveTaskIDForIssue(ctx, "other/r", 9); err != nil || got != "" {
		t.Fatalf("resolveTaskIDForIssue(other/r, 9) = (%q, %v), want (\"\", nil) (repo mismatch)", got, err)
	}
	if got, err := srv.resolveTaskIDForIssue(ctx, "o/r", 10); err != nil || got != "" {
		t.Fatalf("resolveTaskIDForIssue(o/r, 10) = (%q, %v), want (\"\", nil) (no task owns issue 10)", got, err)
	}
	// Invalid inputs are no-ops.
	if got, err := srv.resolveTaskIDForIssue(ctx, "o/r", 0); err != nil || got != "" {
		t.Fatalf("resolveTaskIDForIssue(o/r, 0) = (%q, %v), want (\"\", nil)", got, err)
	}
	if got, err := srv.resolveTaskIDForIssue(ctx, "", 9); err != nil || got != "" {
		t.Fatalf("resolveTaskIDForIssue(\"\", 9) = (%q, %v), want (\"\", nil)", got, err)
	}
}

// TestResolveTaskIDForIssueNilStore verifies the no-task-store no-op: hubs
// wired without a task store never stamp (and never fail).
func TestResolveTaskIDForIssueNilStore(t *testing.T) {
	t.Parallel()
	srv, _, _ := newTaskSubmitServer(t, nil)
	srv.tasks = nil
	if got, err := srv.resolveTaskIDForIssue(context.Background(), "o/r", 9); err != nil || got != "" {
		t.Fatalf("resolveTaskIDForIssue with nil task store = (%q, %v), want (\"\", nil)", got, err)
	}
}

// TestSettingsLinkIssueStampsTaskID covers the backfill path: POST
// /api/sessions/{id}/settings issue linkage stamps the matching task and
// unlinking (0) clears the stamp.
func TestSettingsLinkIssueStampsTaskID(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskForIssue(t, tasks, "task-link-2")
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-link-1",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
	})
	h := srv.Routes()

	postSettings := func(id, body string) sessions.Metadata {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/sessions/"+id+"/settings", strings.NewReader(body))
		req.Host = "localhost"
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("settings %s status = %d: %s", body, w.Code, w.Body.String())
		}
		var got sessions.Metadata
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	got := postSettings("sess-link-1", `{"issue_number":9}`)
	if got.TaskID != "task-link-2" {
		t.Fatalf("linked TaskID = %q, want task-link-2", got.TaskID)
	}
	b, err := store.Get(context.Background(), sessions.MetadataKey("sess-link-1"))
	if err != nil {
		t.Fatal(err)
	}
	var persisted sessions.Metadata
	if err := json.Unmarshal(b, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.TaskID != "task-link-2" || persisted.IssueNumber != 9 {
		t.Fatalf("persisted = {issue_number: %d, task_id: %q}, want {9, task-link-2}", persisted.IssueNumber, persisted.TaskID)
	}

	// Unlink clears the stamp.
	got = postSettings("sess-link-1", `{"issue_number":0}`)
	if got.TaskID != "" {
		t.Fatalf("unlinked TaskID = %q, want \"\"", got.TaskID)
	}
	// A miss (issue 10 has no task) leaves TaskID empty.
	got = postSettings("sess-link-1", `{"issue_number":10}`)
	if got.TaskID != "" || got.IssueNumber != 10 {
		t.Fatalf("link-10 = {issue_number: %d, task_id: %q}, want {10, \"\"}", got.IssueNumber, got.TaskID)
	}
}
