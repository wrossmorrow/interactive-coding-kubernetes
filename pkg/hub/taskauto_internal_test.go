package hub

// Lazy Task-creation tests (issue #768): the shared ensureTaskForPair
// helper (idempotency, per-pair serialization, fail-closed lookup errors),
// the legacy transcript submission path's Task rows, and the merged-PR done
// transition on both detection seams.

import (
	"bytes"
	"context"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"strings"
	"sync"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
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

// TestEnsureTaskForPairCrossReplicaConverges: the multi-replica case — two
// hub instances sharing one task store (each with its own in-process pair
// lock) concurrently lazy-create the same pair. The deterministic id (pinned
// timestamp + hash of repo|provider|number) makes CreateTaskIfAbsent's id
// guard converge them on one row, which a time.Now()-seeded id could not.
func TestEnsureTaskForPairCrossReplicaConverges(t *testing.T) {
	t.Parallel()
	srvA, _, tasks := newTaskSubmitServer(t, nil)
	// A second "replica": a fresh Server sharing the same task store (only
	// the TaskStore matters for ensureTaskForPair).
	srvB := NewServer(Config{Tasks: tasks})
	ctx := context.Background()
	makeSpec := func(title string) autoTaskSpec {
		return autoTaskSpec{Title: title, Status: state.TaskStatusSolving}
	}
	const racers = 8
	ids := make([]string, 2*racers)
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		for n, srv := range []*Server{srvA, srvB} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				got, _ := srv.ensureTaskForPair(ctx, "o/r", 12, makeSpec("cross-replica"))
				ids[n*racers+i] = got
			}()
		}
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
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1 (cross-replica dedupe): %+v", len(rows), rows)
	}
	if rows[0].ID != ids[0] {
		t.Fatalf("row id = %q, want the converged id %q", rows[0].ID, ids[0])
	}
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
			// The mint stays UNLINKED (no PlannerSessionID): a session-linked
			// row would flip this session onto the task-backed submit path and
			// strand the transcript path's un-submitted drafts (issue #768
			// review).
			if task.PlannerSessionID != "" || task.Title != "Bare draft" {
				t.Fatalf("task = %+v, want unlinked task titled \"Bare draft\"", task)
			}
			if linked, err := tasks.ListTasks(ctx, "sess-legacy"); err != nil {
				t.Fatal(err)
			} else if len(linked) != 0 {
				t.Fatalf("session lists %d tasks, want 0 (the mint must not flip the session onto the task-backed submit path): %+v", len(linked), linked)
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

	t.Run("webhook seam: stale-cache merge carry-over", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedPRKeyedTask(t, tasks, "pm-stale", state.TaskStatusInReview)
		// Cache a record strictly newer than the merged payload, so the
		// stale guard drops the delivery and the merge evidence is carried
		// into the cache instead (the poll's prMergedTransition can then
		// never fire for it): the done transition must fire from this path.
		w.prData["o/r#77"] = &PullInfo{Number: 77, State: "open", Head: "bot/issue-9", Base: "main",
			Body: "Closes #9", HTMLURL: "https://github.com/o/r/pull/77", UpdatedAt: "2026-01-01T00:20:00Z"}
		w.webhookPullRequest(ctx, mergedPRWebhook()) // UpdatedAt 00:10 — older than the cache
		if got := lifecycleStatus(t, tasks, "pm-stale"); got != state.TaskStatusDone {
			t.Fatalf("after stale-cache merge carry-over = %q, want done", got)
		}
	})
}

// TestPRMergeColdCacheFirstSeen: a merged pull_request webhook that is the
// first observation of the PR (prev == nil — cold cache after a restart, a
// lost "opened" delivery, or a poll that has not swept yet) still advances
// PR-keyed and issue-keyed tasks to done, but publishes no pr_merged event:
// the task lifecycle signal is decoupled from the notification watermark,
// while first-seen notifications stay silent. Closes the wedge where caching
// Merged=true would permanently block the poll's first-seen self-heal.
func TestPRMergeColdCacheFirstSeen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("PR-keyed row", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedPRKeyedTask(t, tasks, "pm-cold-prkeyed", state.TaskStatusInReview)
		// No prior openedPRWebhook: prev == nil, so prMergedTransition
		// never fires for this first-seen merged delivery.
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-cold-prkeyed"); got != state.TaskStatusDone {
			t.Fatalf("after cold-cache merge = %q, want done", got)
		}
		if evs := prEventsForWatcher(t, w, "pr_merged"); len(evs) != 0 {
			t.Fatalf("pr_merged events = %d, want 0 (cold-cache first-seen stays silent)", len(evs))
		}
	})

	t.Run("issue-keyed row", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedTaskWithIssue(t, tasks, "pm-cold-issued", state.TaskStatusInReview)
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-cold-issued"); got != state.TaskStatusDone {
			t.Fatalf("after cold-cache merge = %q, want done", got)
		}
		if evs := prEventsForWatcher(t, w, "pr_merged"); len(evs) != 0 {
			t.Fatalf("pr_merged events = %d, want 0 (cold-cache first-seen stays silent)", len(evs))
		}
	})

	t.Run("observed transition still notifies", func(t *testing.T) {
		t.Parallel()
		w, _, tasks := lifecycleWatcher(t)
		seedPRKeyedTask(t, tasks, "pm-cold-notified", state.TaskStatusInReview)
		w.webhookPullRequest(ctx, openedPRWebhook("bot/issue-9"))
		w.webhookPullRequest(ctx, mergedPRWebhook())
		if got := lifecycleStatus(t, tasks, "pm-cold-notified"); got != state.TaskStatusDone {
			t.Fatalf("after merge = %q, want done", got)
		}
		if evs := prEventsForWatcher(t, w, "pr_merged"); len(evs) != 1 {
			t.Fatalf("pr_merged events = %d, want 1 (observed transition notifies)", len(evs))
		}
	})
}

// prEventsForWatcher lists the hub event log's events of one type through
// the watcher's server (test-side mirror of boardWebhookEnv.prEvents).
func prEventsForWatcher(t *testing.T, w *TaskWatcher, evType string) []events.Event {
	t.Helper()
	evs, err := w.hub.EventLog().List(context.Background(), events.EventFilter{Type: evType, Limit: 100})
	if err != nil {
		t.Fatalf("list %s events: %v", evType, err)
	}
	return evs
}

// multiIssueInjectStore wraps a session state store and, on the first Get of
// one session, simulates a concurrent linkIssueToSession landing after the
// read returns and before the caller's guarded Update: a second issue link
// is appended in between. This forces stampTaskIDForSession's #738
// multi-issue check to run inside the Update closure, not just against the
// pre-lock read.
type multiIssueInjectStore struct {
	state.SessionStateStore
	injectOn string
	injected bool
}

func (w *multiIssueInjectStore) Get(ctx context.Context, id string) (*sessions.Metadata, error) {
	meta, err := w.SessionStateStore.Get(ctx, id)
	if err != nil || w.injected || id != w.injectOn {
		return meta, err
	}
	w.injected = true
	_, _ = w.SessionStateStore.Update(ctx, id, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, nil
		}
		existing.IssueNumbers = append(existing.IssueNumbers, 99)
		return existing, nil
	})
	return meta, err
}

// TestStampTaskIDForSessionMultiIssueRace: a session that is single-issue at
// stampTaskIDForSession's pre-lock read but gains a second issue link before
// the guarded write must NOT be stamped (the #738 arbitrary-child case);
// a concurrently-uncontended session is still stamped.
func TestStampTaskIDForSessionMultiIssueRace(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, _, _ := newTaskAutoServer(t, nil)
	srv.state = &multiIssueInjectStore{SessionStateStore: srv.state, injectOn: "stamp-race"}

	seed := func(id string) {
		t.Helper()
		if err := srv.state.Save(ctx, &sessions.Metadata{
			SessionID:   id,
			SessionKind: sessions.KindInteractive,
			Status:      sessions.StatusActive,
			Repo:        "owner/name",
			IssueNumber: 7,
		}); err != nil {
			t.Fatal(err)
		}
	}
	seed("stamp-race")
	seed("stamp-clean")

	srv.stampTaskIDForSession(ctx, "stamp-race", "task-race")
	got, err := srv.state.Get(ctx, "stamp-race")
	if err != nil {
		t.Fatal(err)
	}
	if got.TaskID != "" {
		t.Fatalf("multi-issue session stamped with %q, want \"\" (#738 rule)", got.TaskID)
	}
	if len(got.IssueNumbers) != 1 || got.IssueNumbers[0] != 99 {
		t.Fatalf("injected link missing: %+v", got)
	}

	srv.stampTaskIDForSession(ctx, "stamp-clean", "task-clean")
	got, err = srv.state.Get(ctx, "stamp-clean")
	if err != nil {
		t.Fatal(err)
	}
	if got.TaskID != "task-clean" {
		t.Fatalf("single-issue session TaskID = %q, want task-clean", got.TaskID)
	}
}

// TestMayLazyStampTaskGate: the archive fresh-path lazy-stamp gate shares the
// #738 single-issue rule with stampTaskIDForSession — already-stamped and
// planner sessions are excluded, multi-issue linkage (across IssueNumber,
// IssueNumbers, and IssueRefs) is excluded (stamping it would pick an
// arbitrary child), and single-issue or PR-only (no issue linkage) records
// pass.
func TestMayLazyStampTaskGate(t *testing.T) {
	t.Parallel()
	base := func() *sessions.Metadata {
		return &sessions.Metadata{
			SessionKind: sessions.KindInteractive,
			Repo:        "owner/name",
		}
	}
	for _, tc := range []struct {
		name string
		mut  func(*sessions.Metadata)
		kind sessions.Kind
		want bool
	}{
		{"single issue stamps", func(m *sessions.Metadata) { m.IssueNumber = 7 }, sessions.KindInteractive, true},
		{"PR-only stamps", func(m *sessions.Metadata) {}, sessions.KindReview, true},
		{"planner excluded", func(m *sessions.Metadata) { m.IssueNumber = 7 }, sessions.KindPlanner, false},
		{"already stamped excluded", func(m *sessions.Metadata) { m.IssueNumber = 7; m.TaskID = "t-1" }, sessions.KindInteractive, false},
		{"issue_numbers multi excluded", func(m *sessions.Metadata) { m.IssueNumber = 7; m.IssueNumbers = []int{8} }, sessions.KindInteractive, false},
		{"issue_refs multi excluded", func(m *sessions.Metadata) {
			m.IssueNumber = 7
			m.IssueRefs = []sessions.IssueRef{{Repo: "owner/name", Number: 8}}
		}, sessions.KindInteractive, false},
		{"duplicate refs are single", func(m *sessions.Metadata) {
			m.IssueNumber = 7
			m.IssueRefs = []sessions.IssueRef{{Repo: "owner/name", Number: 7}}
		}, sessions.KindInteractive, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := base()
			tc.mut(m)
			if got := mayLazyStampTask(m, tc.kind); got != tc.want {
				t.Fatalf("mayLazyStampTask = %v, want %v", got, tc.want)
			}
		})
	}
}

// postArchiveMintRequest builds a minimal /internal/archive request (metadata
// part only) for the TaskWatcher-backed lazy-mint test.
func postArchiveMintRequest(t *testing.T, token, sessionID string, extra map[string]any) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	metaHeader := make(textproto.MIMEHeader)
	metaHeader.Set("Content-Disposition", `form-data; name="metadata"; filename="metadata.json"`)
	metaHeader.Set("Content-Type", "application/json")
	mp, err := mw.CreatePart(metaHeader)
	if err != nil {
		t.Fatal(err)
	}
	metaJSON := map[string]any{
		"session_id":   sessionID,
		"session_kind": "review",
		"repo":         "o/r",
	}
	for k, v := range extra {
		metaJSON[k] = v
	}
	b, err := json.Marshal(metaJSON)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mp.Write(b); err != nil {
		t.Fatal(err)
	}
	_ = mw.Close()
	req := httptest.NewRequest(http.MethodPost, "/internal/archive", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	req.Header.Set("X-Session-Id", sessionID)
	req.Header.Set("Authorization", "Bearer "+token)
	return req
}

// TestArchiveMintsDoneForTerminalPairsViaTaskWatcher: the TaskWatcher-backed
// (--role=all) terminal archive mint (issue #768 review): with the live
// watcher wired and NO BoardCacheStore configured at all, the fresh-archive
// mint resolves the cache from the watcher's in-memory getIssue/getPull and
// stamps done for already-terminal pairs (closed issue, merged linked PR,
// merged PR-only), while an open pair still mints the non-terminal status.
// Previously autoTaskCached read only s.boardReader (wired exclusively for
// --role=web), leaving default --role=all hubs minting non-terminal statuses
// for closed/merged work.
func TestArchiveMintsDoneForTerminalPairsViaTaskWatcher(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mergedPR := func(w *TaskWatcher) {
		w.prData["o/r#42"] = &PullInfo{Number: 42, State: "closed", Merged: true, Title: "Cached PR", HTMLURL: "https://github.com/o/r/pull/42"}
	}
	for _, tc := range []struct {
		name       string
		seed       func(*TaskWatcher)
		extra      map[string]any
		wantStatus state.TaskStatus
		wantTitle  string
	}{
		{"closed issue mints done",
			func(w *TaskWatcher) {
				w.issueData["o/r#7"] = &IssueInfo{Number: 7, State: "closed", Title: "Cached issue"}
			},
			map[string]any{"issue_number": 7}, state.TaskStatusDone, "Cached issue"},
		{"open issue still solving",
			func(w *TaskWatcher) { w.issueData["o/r#8"] = &IssueInfo{Number: 8, State: "open", Title: "Open issue"} },
			map[string]any{"issue_number": 8}, state.TaskStatusSolving, "Open issue"},
		{"merged linked PR mints issue-keyed done",
			mergedPR,
			map[string]any{"issue_number": 7, "pr_number": 42}, state.TaskStatusDone, "issue #7"},
		{"merged PR mints PR-keyed done",
			mergedPR,
			map[string]any{"pr_number": 42}, state.TaskStatusDone, "Cached PR"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sessionID := "ar-watcher-" + strings.ReplaceAll(tc.name, " ", "-")
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			tasks := state.NewMemoryTaskStore()
			t.Cleanup(func() { _ = tasks.Close() })
			srv := NewServer(Config{Store: store, Tasks: tasks, ArchiveSinkToken: "sink-token"})
			w := NewTaskWatcher(nil, nil, 0)
			tc.seed(w)
			srv.SetTaskWatcher(w)

			w2 := httptest.NewRecorder()
			srv.Routes().ServeHTTP(w2, postArchiveMintRequest(t, "sink-token", sessionID, tc.extra))
			if w2.Code != http.StatusOK {
				t.Fatalf("archive status = %d, want 200 (%s)", w2.Code, w2.Body.String())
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
				t.Fatal("watcher-backed terminal-pair archive did not stamp a task")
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

// Issue #873 (Users & Settings Phase 4): the legacy transcript fallback's
// lazy mint stamps the session's Author onto the Task's CreatedBy — the
// resolved creator the session's creation path recorded (browser sessions
// carry the proxy-headers principal; Slack /plan sessions carry the
// static-map/LookupBySlack-resolved login). An author-less session keeps
// the "" sentinel.
func TestSubmitPlannerDraftsLegacyMintStampsCreatedBy(t *testing.T) {
	t.Parallel()
	const draftText = "Here is the draft:\n\nTitle: Bare draft\n## Problem\nBody text.\n"
	ctx := context.Background()
	gh := &draftFakeGH{t: t, comments: map[int][]string{}, labels: map[int][]string{}}
	srv, store, tasks := newTaskAutoServer(t, gh.handler())
	seedPlannerDraftSession(t, store, "sess-authored", draftText)
	// Stamp the resolved creator onto the session (both creation paths do
	// this at session-create time: issue #870).
	raw, err := store.Get(ctx, sessions.MetadataKey("sess-authored"))
	if err != nil {
		t.Fatal(err)
	}
	var m sessions.Metadata
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m.Author = "octocat"
	updated, _ := json.Marshal(m)
	if err := store.Put(ctx, sessions.MetadataKey("sess-authored"), updated, sessions.JSONContentType); err != nil {
		t.Fatal(err)
	}

	subs, err := srv.SubmitPlannerDrafts(ctx, "sess-authored", "")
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
	if task.CreatedBy != "octocat" {
		t.Fatalf("task CreatedBy = %q, want %q", task.CreatedBy, "octocat")
	}
}

// Issue #873 (Users & Settings Phase 4): the /internal/archive lazy mint
// (ensureTaskForArchivedSession) stamps the archived session's Author onto
// the minted Task's CreatedBy — issue-keyed and PR-keyed alike — so
// externally-filed sessions that bypass the planner pipeline carry
// attribution whenever the session Author is known. An author-less session
// keeps the "" sentinel (legacy-row convention).
func TestArchiveLazyMintStampsCreatedBy(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		issueNumber int
		prNumber    int
		createdBy   string
		want        string
	}{
		{"issue-keyed stamps author", 7, 0, "octocat", "octocat"},
		{"PR-keyed stamps author", 0, 42, "slack-login", "slack-login"},
		{"author-less keeps sentinel", 8, 0, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			store, err := sessions.NewDirStore(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			tasks := state.NewMemoryTaskStore()
			t.Cleanup(func() { _ = tasks.Close() })
			srv := NewServer(Config{Store: store, Tasks: tasks, ArchiveSinkToken: "sink-token"})

			id, ok := srv.ensureTaskForArchivedSession(ctx, "o/r", tc.issueNumber, tc.prNumber, archivedTaskCache{}, tc.createdBy)
			if !ok || id == "" {
				t.Fatalf("mint returned (%q, %v), want an id", id, ok)
			}
			task, err := tasks.GetTask(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if task.CreatedBy != tc.want {
				t.Fatalf("task CreatedBy = %q, want %q", task.CreatedBy, tc.want)
			}
		})
	}
}
