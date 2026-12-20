package hub

// Task-linkage stamping tests (issue #730): sessions.Metadata.TaskID is
// stamped by the hub via the (repo, issue) → task reverse lookup — at
// archive record creation and on the settings "Link Issue" path — and is
// hub-owned across daemon flushes (mergeHubMetadata preserves it).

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

// TestMergeHubMetadataPreservesTaskID verifies the hub-owned task linkage
// (issue #730): a daemon flush that never carries task_id must not detach a
// session from its stamped task, and a stale daemon carrying a task_id (e.g.
// hydrated before an explicit unlink) must never resurrect or forge the hub's
// record — preservation is unconditional, mirroring SubmittedDrafts.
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

	// Hub-cleared stamp must never be resurrected: a flush carrying a stale
	// task_id (hydrated before an explicit unlink) is overwritten
	// unconditionally when the hub's record is empty.
	stale := &sessions.Metadata{
		SessionID: "sess-tasklink-1",
		TaskID:    "task-abc",
		Status:    sessions.StatusPaused,
	}
	cleared := &sessions.Metadata{
		SessionID: "sess-tasklink-1",
		Status:    sessions.StatusPaused,
	}
	mergeHubMetadata(stale, cleared, false)
	if stale.TaskID != "" {
		t.Fatalf("merged TaskID = %q, want \"\" (a stale daemon flush must not resurrect a hub-cleared stamp)", stale.TaskID)
	}

	// Nor forge: a flush carrying a different task_id is overwritten with the
	// hub's record.
	forge := &sessions.Metadata{
		SessionID: "sess-tasklink-1",
		TaskID:    "task-evil",
		Status:    sessions.StatusPaused,
	}
	mergeHubMetadata(forge, existing, false)
	if forge.TaskID != "task-abc" {
		t.Fatalf("merged TaskID = %q, want task-abc (the hub's record is authoritative)", forge.TaskID)
	}
}

// TestFirstFlushCannotForgeTaskID verifies hub ownership of the task linkage
// on the daemon-writable first-flush path (issue #730): with no stored
// metadata the merge has nothing to preserve, so a daemon-supplied task_id
// must be dropped rather than seeded into the session record (mirrors the
// SubmittedDrafts first-flush drop, issue #594).
func TestFirstFlushCannotForgeTaskID(t *testing.T) {
	t.Parallel()
	const sessionID = "sess-tasklink-forge"
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{
		Store: store,
		TokenLookup: func(id string) (string, bool) {
			if id == sessionID {
				return "tok-tasklink", true
			}
			return "", false
		},
	})
	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	// No stored metadata is seeded: this exercises the existing==nil
	// first-flush branch, which must not persist a daemon-supplied task_id.
	body := `{"session_id":"` + sessionID + `","status":"active","task_id":"task-forged"}`
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/internal/sessions/"+sessionID+"/objects/metadata.json", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok-tasklink")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	gotBytes, err := store.Get(context.Background(), sessions.MetadataKey(sessionID))
	if err != nil {
		t.Fatal(err)
	}
	var got sessions.Metadata
	if err := json.Unmarshal(gotBytes, &got); err != nil {
		t.Fatal(err)
	}
	if got.TaskID != "" {
		t.Fatalf("first-flush TaskID = %q, want \"\" (the daemon must not seed the hub-owned task stamp)", got.TaskID)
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

// seedTaskForIssueInRepo is seedTaskForIssue with a non-default repo: the
// task owns issue #9 in repo (LookupByIssueRef matches on Task.Repo).
func seedTaskForIssueInRepo(t *testing.T, tasks *state.MemoryTaskStore, id, repo string) *state.Task {
	t.Helper()
	task := seedTaskForIssue(t, tasks, id)
	if _, err := tasks.UpdateTask(context.Background(), task.ID, func(cur *state.Task) (*state.Task, error) {
		cur.Repo = repo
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

	if got, ok := srv.resolveTaskIDForIssue(ctx, "o/r", 9); !ok || got != "task-link-1" {
		t.Fatalf("resolveTaskIDForIssue(o/r, 9) = (%q, %v), want (task-link-1, true)", got, ok)
	}
	if got, ok := srv.resolveTaskIDForIssue(ctx, "other/r", 9); !ok || got != "" {
		t.Fatalf("resolveTaskIDForIssue(other/r, 9) = (%q, %v), want (\"\", true) (repo mismatch is a genuine miss)", got, ok)
	}
	if got, ok := srv.resolveTaskIDForIssue(ctx, "o/r", 10); !ok || got != "" {
		t.Fatalf("resolveTaskIDForIssue(o/r, 10) = (%q, %v), want (\"\", true) (no task owns issue 10)", got, ok)
	}
	// Invalid inputs are no-ops (genuine clears, not lookup failures).
	if got, ok := srv.resolveTaskIDForIssue(ctx, "o/r", 0); !ok || got != "" {
		t.Fatalf("resolveTaskIDForIssue(o/r, 0) = (%q, %v), want (\"\", true)", got, ok)
	}
	if got, ok := srv.resolveTaskIDForIssue(ctx, "", 9); !ok || got != "" {
		t.Fatalf("resolveTaskIDForIssue(\"\", 9) = (%q, %v), want (\"\", true)", got, ok)
	}
}

// erringTaskStore wraps a working store but fails every LookupByIssueRef
// with a transient (non-ErrTaskNotFound) error, simulating a store hiccup.
type erringTaskStore struct {
	*state.MemoryTaskStore
}

func (e erringTaskStore) LookupByIssueRef(ctx context.Context, repo, provider string, issueNumber int) (*state.Task, error) {
	return nil, errors.New("pgconn: connection reset by peer")
}

// TestResolveTaskIDForIssueStoreError verifies the ok flag distinguishes a
// transient store failure from a genuine miss: a lookup error returns
// ("", false) so callers keep the existing stamp instead of clearing it.
func TestResolveTaskIDForIssueStoreError(t *testing.T) {
	t.Parallel()
	srv, _, tasks := newTaskSubmitServer(t, nil)
	seedTaskForIssue(t, tasks, "task-link-err")
	srv.tasks = erringTaskStore{tasks}
	if got, ok := srv.resolveTaskIDForIssue(context.Background(), "o/r", 9); ok || got != "" {
		t.Fatalf("resolveTaskIDForIssue with erroring store = (%q, %v), want (\"\", false) (transient failure, not a miss)", got, ok)
	}
}

// TestResolveTaskIDForIssueNilStore verifies the no-task-store no-op: hubs
// wired without a task store never stamp (and never fail).
func TestResolveTaskIDForIssueNilStore(t *testing.T) {
	t.Parallel()
	srv, _, _ := newTaskSubmitServer(t, nil)
	srv.tasks = nil
	if got, ok := srv.resolveTaskIDForIssue(context.Background(), "o/r", 9); !ok || got != "" {
		t.Fatalf("resolveTaskIDForIssue with nil task store = (%q, %v), want (\"\", true) (deterministic no-op)", got, ok)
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

// TestSettingsCombinedRepoIssueStampsAgainstNewRepo covers the combined
// {repo, issue_number} settings call: issue numbers are per-repo, so the task
// stamp must be derived AFTER the repo retarget is applied — resolving
// (oldRepo, issue) against the stale repo would attach the wrong task (or
// miss the new repo's task entirely).
func TestSettingsCombinedRepoIssueStampsAgainstNewRepo(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	// new/r owns issue 9; o/r does not.
	seedTaskForIssueInRepo(t, tasks, "task-link-3", "new/r")
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-retarget-1",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
	})
	h := srv.Routes()
	req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-retarget-1/settings", strings.NewReader(`{"repo":"new/r","issue_number":9}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var got sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Repo != "new/r" || got.IssueNumber != 9 {
		t.Fatalf("retarget = {repo: %q, issue_number: %d}, want {new/r, 9}", got.Repo, got.IssueNumber)
	}
	if got.TaskID != "task-link-3" {
		t.Fatalf("retarget TaskID = %q, want task-link-3 (stamp must resolve against the corrected repo)", got.TaskID)
	}
}

// TestSettingsRepoRetargetReDerivesTaskID covers the repo retarget re-derive
// on both settings paths: a {repo} retarget (linkage-only) and a
// {repo, pr_number} retarget (full path) must both re-derive the task stamp
// against the corrected repo, so a stamped session that moves to a repo
// whose issue #N has no task does not keep the old repo's task attached.
func TestSettingsRepoRetargetReDerivesTaskID(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskForIssue(t, tasks, "task-link-4") // o/r owns issue 9
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-retarget-2",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
		IssueNumber: 9,
		TaskID:      "task-link-4",
	})
	h := srv.Routes()
	retarget := func(body string) sessions.Metadata {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-retarget-2/settings", strings.NewReader(body))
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

	// Full path: a {repo, pr_number} retarget re-derives the stamp; other/r
	// issue 9 owns no task, so the stale stamp is cleared.
	got := retarget(`{"repo":"other/r","pr_number":5}`)
	if got.Repo != "other/r" || got.TaskID != "" {
		t.Fatalf("full-path retarget = {repo: %q, task_id: %q}, want {other/r, \"\"} (stamp must not follow the old repo)", got.Repo, got.TaskID)
	}

	// Linkage-only path: a repo-only retarget with an existing issue linkage
	// re-derives the stamp the same way.
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-retarget-3",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
		IssueNumber: 9,
		TaskID:      "task-link-4",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-retarget-3/settings", strings.NewReader(`{"repo":"other/r"}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var got3 sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &got3); err != nil {
		t.Fatal(err)
	}
	if got3.Repo != "other/r" || got3.TaskID != "" {
		t.Fatalf("linkage-only retarget = {repo: %q, task_id: %q}, want {other/r, \"\"}", got3.Repo, got3.TaskID)
	}
}

// TestSettingsLookupErrorKeepsTaskID verifies the ok flag end-to-end on the
// settings path: a transient task-store failure during a re-derive must keep
// the existing stamp rather than overwrite a good value with "" (fail-open
// applies only to genuine misses, where the stamp is cleared).
func TestSettingsLookupErrorKeepsTaskID(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskForIssue(t, tasks, "task-link-5")
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-lookup-err",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
		IssueNumber: 9,
		TaskID:      "task-link-5",
	})
	// Fail every lookup from here on: linking issue 10 (no task) triggers a
	// re-derive that must not clear the stamped task-link-5.
	srv.tasks = erringTaskStore{tasks}

	req := httptest.NewRequest(http.MethodPost, "/api/sessions/sess-lookup-err/settings", strings.NewReader(`{"issue_number":10}`))
	req.Host = "localhost"
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.Routes().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("settings status = %d: %s", w.Code, w.Body.String())
	}
	var got sessions.Metadata
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.IssueNumber != 10 {
		t.Fatalf("issue_number = %d, want 10 (the link itself must still apply)", got.IssueNumber)
	}
	if got.TaskID != "task-link-5" {
		t.Fatalf("TaskID = %q, want task-link-5 (a transient lookup failure must not clear a good stamp)", got.TaskID)
	}
}

// TestSettingsCaseOnlyRepoEditPreservesTaskID covers the EqualFold retarget
// gates: GitHub repo slugs are case-insensitive, so a case-only repo edit is
// the same repo — it must persist the corrected casing but neither reset PR
// review state nor re-derive the task stamp through the case-sensitive task
// lookup (which would miss and silently clear a valid stamp). Mirrors the
// archive path's EqualFold re-home guard on both settings paths.
func TestSettingsCaseOnlyRepoEditPreservesTaskID(t *testing.T) {
	t.Parallel()
	srv, store, tasks := newTaskSubmitServer(t, nil)
	seedTaskForIssue(t, tasks, "task-link-6") // o/r owns issue 9
	h := srv.Routes()
	post := func(id, body string) sessions.Metadata {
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

	// Linkage-only path: a case-only repo edit persists the new casing but
	// leaves the stamped task attached and does not reset PR/wake-up state —
	// a case-only edit is the same repo, so nothing about the PR target
	// changed.
	seedMeta(t, store, sessions.Metadata{
		SessionID:             "sess-case-1",
		SessionKind:           sessions.KindInteractive,
		Status:                sessions.StatusNeedsAttention,
		Repo:                  "o/r",
		IssueNumber:           9,
		TaskID:                "task-link-6",
		PRNumber:              5,
		WakeSummary:           "stale wake summary",
		WakeupsSinceHumanTurn: 2,
		LastProcessedReviewID: 77,
		LastReviewSessionID:   "rev-1",
		LastWakeAt:            "2026-01-01T00:00:00Z",
	})
	got := post("sess-case-1", `{"repo":"O/R"}`)
	if got.Repo != "O/R" {
		t.Fatalf("repo = %q, want O/R (the corrected casing must still persist)", got.Repo)
	}
	if got.TaskID != "task-link-6" {
		t.Fatalf("TaskID = %q, want task-link-6 (a case-only edit is not a retarget)", got.TaskID)
	}
	if got.WakeSummary != "stale wake summary" || got.WakeupsSinceHumanTurn != 2 ||
		got.LastProcessedReviewID != 77 || got.LastReviewSessionID != "rev-1" ||
		got.LastWakeAt != "2026-01-01T00:00:00Z" {
		t.Fatalf("wake state = %+v, want it preserved (a case-only edit is not a retarget)", got)
	}
	if got.Status != sessions.StatusNeedsAttention {
		t.Fatalf("status = %q, want %q (a case-only edit must not flip the needs-attention badge)", got.Status, sessions.StatusNeedsAttention)
	}

	// Full path: a case-only repo edit alongside an unchanged PR link must not
	// reset the wake state (the PR target is unchanged, and so is the repo)
	// nor re-derive (clear) the stamp.
	seedMeta(t, store, sessions.Metadata{
		SessionID:   "sess-case-2",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusPaused,
		Repo:        "o/r",
		IssueNumber: 9,
		TaskID:      "task-link-6",
		PRNumber:    5,
		WakeSummary: "stale wake summary",
	})
	got = post("sess-case-2", `{"repo":"O/R","pr_number":5}`)
	if got.Repo != "O/R" || got.PRNumber != 5 {
		t.Fatalf("case edit = {repo: %q, pr_number: %d}, want {O/R, 5}", got.Repo, got.PRNumber)
	}
	if got.TaskID != "task-link-6" {
		t.Fatalf("TaskID = %q, want task-link-6 (a case-only edit is not a retarget)", got.TaskID)
	}
	if got.WakeSummary != "stale wake summary" {
		t.Fatalf("WakeSummary = %q, want it preserved (a case-only edit changes no PR target)", got.WakeSummary)
	}
}
