package hub_test

// Lazy Task-creation seam tests (issue #768): POST /api/board/issues mints a
// Task row with the mode-matching status (and stamps non-planner sessions
// per the #738 rule), and /internal/archive lazily creates rows for
// externally-filed issues and PR-only sessions.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// newArchiveTaskServer wires an archive-sink server with a task store (the
// minimal config the lazy-creation archive tests need).
func newArchiveTaskServer(t *testing.T, store sessions.Store, tasks *state.MemoryTaskStore) *hub.Server {
	t.Helper()
	return hub.NewServer(hub.Config{
		Store:            store,
		Tasks:            tasks,
		ArchiveSinkToken: "sink-secret-token",
	})
}

func TestBoardCreateIssueAutoCreatesTask(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		body map[string]any
		want state.TaskStatus
	}{
		{"plain create is submitted", map[string]any{"repo": "owner/name", "title": "plain"}, state.TaskStatusSubmitted},
		{"solve is solving", map[string]any{"repo": "owner/name", "title": "solve it", "solve": true}, state.TaskStatusSolving},
		{"queue_solve is queued", map[string]any{"repo": "owner/name", "title": "queued", "queue_solve": true}, state.TaskStatusQueued},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A fresh server per mode: the fake GitHub assigns issue number
			// 42 to every creation, and the lazy creation is idempotent per
			// (repo, number) — one server per case keeps the statuses distinct.
			gh := &fakeGitHub{}
			srv, tasks, _ := newBoardSolveGateServer(t, gh)
			h := srv.Routes()
			headers := map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Access-Token": "ghp" + "_test_token"}
			rec := boardPost(t, h, "/api/board/issues", tc.body, headers)
			if rec.Code != http.StatusCreated {
				t.Fatalf("create issue status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
			}
			task, err := tasks.LookupByIssueRef(ctx, "owner/name", "github", 42)
			if err != nil {
				t.Fatalf("no task row for the board-created issue: %v", err)
			}
			if task.Status != tc.want {
				t.Fatalf("task status = %q, want %q", task.Status, tc.want)
			}
			if task.Title != tc.body["title"] || task.ExternalRef.URL != "https://github.com/owner/name/issues/42" {
				t.Fatalf("task = %+v, want the created issue's title and URL", task)
			}
			// Attribution (issue #873): the browser principal who filed the
			// issue (X-Forwarded-User: alice above) becomes created_by.
			if task.CreatedBy != "alice" {
				t.Fatalf("task CreatedBy = %q, want %q", task.CreatedBy, "alice")
			}
		})
	}
}

func TestBoardCreateIssueSessionStampingFollows738(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	gh := &fakeGitHub{}
	srv, tasks, store := newBoardSolveGateServer(t, gh)
	h := srv.Routes()
	headers := map[string]string{"X-Forwarded-User": "alice", "X-Forwarded-Access-Token": "ghp" + "_test_token"}

	// A non-planner, single-issue session gets the task stamp; a planner
	// session never does (#738 rule).
	seedSessionMetadata(t, store, &sessions.Metadata{
		SessionID:   "sess-board-solve",
		SessionKind: sessions.KindInteractive,
		Status:      sessions.StatusActive,
		Repo:        "owner/name",
	})
	seedSessionMetadata(t, store, &sessions.Metadata{
		SessionID:   "sess-board-plan",
		SessionKind: sessions.KindPlanner,
		Status:      sessions.StatusActive,
		Repo:        "owner/name",
	})

	post := func(sessionID string) sessions.Metadata {
		t.Helper()
		rec := boardPost(t, h, "/api/board/issues",
			map[string]any{"repo": "owner/name", "title": "with session " + sessionID, "session_id": sessionID}, headers)
		if rec.Code != http.StatusCreated {
			t.Fatalf("create issue status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
		}
		b, err := store.Get(ctx, sessions.MetadataKey(sessionID))
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}

	got := post("sess-board-solve")
	if got.TaskID == "" {
		t.Fatalf("non-planner session TaskID = %q, want the lazily-created task", got.TaskID)
	}
	// The mint stays UNLINKED (issue #768 review): a session-linked row
	// would make ListTasks(sessionID) non-empty, flipping the session onto
	// the task-backed SubmitPlannerDrafts / UI loadIssueDrafts path and
	// hiding any remaining unsubmitted transcript drafts.
	task, err := tasks.LookupByIssueRef(ctx, "owner/name", "github", 42)
	if err != nil {
		t.Fatalf("no task row for the board-created issue: %v", err)
	}
	if task.PlannerSessionID != "" {
		t.Fatalf("task PlannerSessionID = %q, want \"\" (the board-path mint must stay unlinked)", task.PlannerSessionID)
	}
	if linked, err := tasks.ListTasks(ctx, "sess-board-solve"); err != nil {
		t.Fatal(err)
	} else if len(linked) != 0 {
		t.Fatalf("session lists %d tasks, want 0 (the mint must not flip the session onto the task-backed submit path): %+v", len(linked), linked)
	}
	got = post("sess-board-plan")
	if got.TaskID != "" {
		t.Fatalf("planner session TaskID = %q, want \"\" (#738 rule)", got.TaskID)
	}
}

func TestInternalArchiveLazilyCreatesTasks(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	srv := newArchiveTaskServer(t, store, tasks)
	h := srv.Routes()

	getMeta := func(id string) sessions.Metadata {
		t.Helper()
		b, err := store.Get(ctx, sessions.MetadataKey(id))
		if err != nil {
			t.Fatal(err)
		}
		var m sessions.Metadata
		if err := json.Unmarshal(b, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	post := func(sessionID string, extra map[string]any) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, buildArchiveRequestWithSessionID(t, "sink-secret-token", sessionID, extra))
		if w.Code != http.StatusOK {
			t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
		}
	}

	// Externally-filed issue: a fresh archive lazily mints an issue-keyed
	// row (solving) and stamps the session.
	post("ar-auto-issue", map[string]any{"issue_number": 7})
	issueStamp := getMeta("ar-auto-issue").TaskID
	if issueStamp == "" {
		t.Fatal("externally-filed issue archive did not stamp a task")
	}
	task, err := tasks.GetTask(ctx, issueStamp)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != state.TaskStatusSolving || task.ExternalRef == nil || task.ExternalRef.Number != 7 ||
		task.Repo != "wrossmorrow/k8s-agents" || task.Title != "issue #7" || task.PlannerSessionID != "" {
		t.Fatalf("issue-keyed task = %+v, want solving issue #7 placeholder", task)
	}

	// PR-only session (no issue number): a PR-keyed row (in_review, PR
	// number as the ExternalRef), stamped per the #738 rule.
	post("ar-auto-pr", nil)
	got := getMeta("ar-auto-pr")
	if got.TaskID == "" {
		t.Fatal("PR-only archive did not stamp a task")
	}
	task, err = tasks.GetTask(ctx, got.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != state.TaskStatusInReview || task.ExternalRef == nil || task.ExternalRef.Number != 42 ||
		task.ExternalRef.PRNumber != 42 || task.Title != "PR #42" {
		t.Fatalf("PR-keyed task = %+v, want in_review PR #42 placeholder", task)
	}

	// Idempotency: a repeated archive of the same session (not fresh) keeps
	// the stamp and creates no second row.
	post("ar-auto-issue", nil)
	if again := getMeta("ar-auto-issue"); again.TaskID != issueStamp {
		t.Fatalf("re-archive stamp = %q, drifted from %q", again.TaskID, issueStamp)
	}
}

// TestBoardCreateIssueRecordsSubmissionLedger: a board-created issue with a
// session_id records the submission in the session's ledger with the actual
// dispatch outcome (issue #768 review): the ledger shows the issue was
// created and — once upgraded with the follow-up outcomes — that its /solve
// comment or queued-solve label already landed, so a later submission path
// never re-posts /solve (or re-applies the label) on an issue whose
// follow-up already landed, and a !submit retry never re-creates the issue
// as a duplicate. A failed queued-solve label stays recorded as undelivered
// so the retry re-attempts it.
func TestBoardCreateIssueRecordsSubmissionLedger(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		title      string
		extra      map[string]any
		labelFail  bool
		wantSolve  bool
		wantQueued bool
	}{
		{name: "plain create", title: "ledger plain"},
		{name: "solve", title: "ledger solve", extra: map[string]any{"solve": true}, wantSolve: true},
		{name: "queue_solve", title: "ledger queue", extra: map[string]any{"queue_solve": true}, wantQueued: true},
		{name: "queue_solve label failure", title: "ledger qfail", extra: map[string]any{"queue_solve": true}, labelFail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gh := &fakeGitHub{}
			if tc.labelFail {
				gh = &fakeGitHub{
					Body: map[string]any{"number": 42, "html_url": "https://github.com/owner/name/issues/42"},
					PathStatus: map[string]int{
						"POST /repos/owner/name/issues/42/labels": http.StatusUnprocessableEntity,
					},
				}
			}
			srv, _, store := newBoardSolveGateServer(t, gh)
			h := srv.Routes()
			seedSessionMetadata(t, store, &sessions.Metadata{
				SessionID:   "sess-board-ledger",
				SessionKind: sessions.KindPlanner,
				Status:      sessions.StatusActive,
				Repo:        "owner/name",
			})
			body := map[string]any{"repo": "owner/name", "title": tc.title, "session_id": "sess-board-ledger"}
			for k, v := range tc.extra {
				body[k] = v
			}
			rec := boardPost(t, h, "/api/board/issues", body, map[string]string{
				"X-Forwarded-User": "alice", "X-Forwarded-Access-Token": "ghp" + "_test_token",
			})
			if rec.Code != http.StatusCreated {
				t.Fatalf("create issue status = %d, want 201 (body=%s)", rec.Code, rec.Body.String())
			}
			b, err := store.Get(ctx, sessions.MetadataKey("sess-board-ledger"))
			if err != nil {
				t.Fatal(err)
			}
			var m sessions.Metadata
			if err := json.Unmarshal(b, &m); err != nil {
				t.Fatal(err)
			}
			if len(m.SubmittedDrafts) != 1 {
				t.Fatalf("SubmittedDrafts = %+v, want exactly 1 ledger entry", m.SubmittedDrafts)
			}
			d := m.SubmittedDrafts[0]
			if d.Title != tc.title || d.IssueNumber != 42 ||
				d.SolveDispatched != tc.wantSolve || d.QueuedDispatched != tc.wantQueued {
				t.Fatalf("ledger entry = %+v, want %q #42 solve=%v queued=%v", d, tc.title, tc.wantSolve, tc.wantQueued)
			}
		})
	}
}

// TestInternalArchiveMintsDoneForTerminalPairs: when the board cache already
// knows a pair is terminal — the cached issue is closed, or a cached PR (the
// session's own PR, or the linked PR of an issue-keyed row) is merged — the
// archive mint stamps done instead of a non-terminal status (issue #768
// review): after archive time no lifecycle transition can ever fire again,
// so the row would wedge in solving/in_review forever while suppressing
// later mints. An open pair still mints the non-terminal status.
func TestInternalArchiveMintsDoneForTerminalPairs(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	// The store-backed read path (--role=web) resolves the mint facts from
	// the store snapshot through the same in-memory cache decode the watcher
	// uses, so the seed rows carry the payload Data column the write-through
	// paths persist (upsertIssueCache/upsertPRCache), not just the flat
	// projections.
	seedIssue := func(ctx context.Context, mem *state.MemoryBoardCacheStore, number int, issueState string) {
		t.Helper()
		data, err := json.Marshal(hub.IssueInfo{Number: number, Title: "Cached issue", State: issueState})
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.UpsertIssue(ctx, state.IssueCacheRecord{Repo: "wrossmorrow/k8s-agents", Number: number, State: issueState, Title: "Cached issue", Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	seedMergedPR := func(ctx context.Context, mem *state.MemoryBoardCacheStore) {
		t.Helper()
		env := map[string]any{"pull": hub.PullInfo{Number: 42, State: "closed", Merged: true, Title: "Cached PR", HTMLURL: "https://github.com/wrossmorrow/k8s-agents/pull/42"}}
		data, err := json.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		if err := mem.UpsertPR(ctx, state.PRCacheRecord{Repo: "wrossmorrow/k8s-agents", Number: 42, State: "closed", Merged: true, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name       string
		seed       func(context.Context, *state.MemoryBoardCacheStore)
		extra      map[string]any
		id         string
		wantStatus state.TaskStatus
		wantTitle  string
	}{
		{name: "closed issue mints done", id: "ar-terminal-closed-issue-mints-done", seed: func(ctx context.Context, mem *state.MemoryBoardCacheStore) { seedIssue(ctx, mem, 7, "closed") }, extra: map[string]any{"issue_number": 7}, wantStatus: state.TaskStatusDone, wantTitle: "Cached issue"},
		{name: "open issue still solving", id: "ar-terminal-open-issue-still-solving", seed: func(ctx context.Context, mem *state.MemoryBoardCacheStore) { seedIssue(ctx, mem, 8, "open") }, extra: map[string]any{"issue_number": 8}, wantStatus: state.TaskStatusSolving, wantTitle: "Cached issue"},
		{name: "merged linked PR mints issue-keyed done", id: "ar-terminal-merged-linked-PR-mints-issue-keyed-done", seed: seedMergedPR, extra: map[string]any{"issue_number": 7}, wantStatus: state.TaskStatusDone, wantTitle: "issue #7"},
		{name: "merged PR mints PR-keyed done", id: "ar-terminal-merged-PR-mints-PR-keyed-done", seed: seedMergedPR, wantStatus: state.TaskStatusDone, wantTitle: "Cached PR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sessionID := tc.id
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			tasks := state.NewMemoryTaskStore()
			t.Cleanup(func() { _ = tasks.Close() })
			mem := state.NewMemoryBoardCacheStore()
			tc.seed(ctx, mem)
			srv := hub.NewServer(hub.Config{
				Store:            store,
				Tasks:            tasks,
				ArchiveSinkToken: "sink-secret-token",
				BoardCache:       mem,
			})
			h := srv.Routes()
			w := httptest.NewRecorder()
			h.ServeHTTP(w, buildArchiveRequestWithSessionID(t, "sink-secret-token", sessionID, tc.extra))
			if w.Code != http.StatusOK {
				t.Fatalf("archive status = %d, want 200 (%s)", w.Code, w.Body.String())
			}
			b, err := store.Get(ctx, sessions.MetadataKey(sessionID))
			if err != nil {
				t.Fatal(err)
			}
			var m sessions.Metadata
			if err := json.Unmarshal(b, &m); err != nil {
				t.Fatal(err)
			}
			if m.TaskID == "" {
				t.Fatal("terminal-pair archive did not stamp a task")
			}
			task, err := tasks.GetTask(ctx, m.TaskID)
			if err != nil {
				t.Fatal(err)
			}
			if task.Status != tc.wantStatus {
				t.Fatalf("task status = %q, want %q", task.Status, tc.wantStatus)
			}
			if task.Title != tc.wantTitle {
				t.Fatalf("task title = %q, want %q", task.Title, tc.wantTitle)
			}
		})
	}
}
