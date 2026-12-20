package hub

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Legacy task backfill tests (issue #742): BackfillLegacyTasks derives one
// Task row per legacy issue/PR linkage from session metadata joined with the
// board cache — idempotent, deduped against planner-created tasks, and
// stamping sessions.task_id only on single-issue non-planner sessions.

// backfillFixture wires the three stores the backfill reads/writes: a
// BlobStateStore over a DirStore (session metadata), an in-memory board
// cache, and an in-memory task store.
type backfillFixture struct {
	ctx    context.Context
	state  *state.BlobStateStore
	board  *state.MemoryBoardCacheStore
	tasks  *state.MemoryTaskStore
	report LegacyTaskBackfillReport
	err    error
}

var fixedNow = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func newBackfillFixture(t *testing.T) *backfillFixture {
	t.Helper()
	ds, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	blob := state.NewBlobStateStore(ds)
	board := state.NewMemoryBoardCacheStore()
	tasks := state.NewMemoryTaskStore()
	t.Cleanup(func() { _ = tasks.Close() })
	return &backfillFixture{ctx: context.Background(), state: blob, board: board, tasks: tasks}
}

func (f *backfillFixture) seedSession(t *testing.T, meta sessions.Metadata) {
	t.Helper()
	m := meta
	if err := f.state.Save(f.ctx, &m); err != nil {
		t.Fatal(err)
	}
}

func (f *backfillFixture) seedIssue(t *testing.T, repo string, number int, stateStr, title, closedAt, htmlURL string) {
	t.Helper()
	data, err := json.Marshal(IssueInfo{Number: number, Title: title, State: stateStr, ClosedAt: closedAt, HTMLURL: htmlURL})
	if err != nil {
		t.Fatal(err)
	}
	rec := state.IssueCacheRecord{Repo: repo, Number: number, State: stateStr, Title: title, Data: data}
	if closedAt != "" {
		tt, err := time.Parse(time.RFC3339, closedAt)
		if err != nil {
			t.Fatal(err)
		}
		rec.ClosedAt = tt
	}
	if err := f.board.UpsertIssue(f.ctx, rec); err != nil {
		t.Fatal(err)
	}
}

func (f *backfillFixture) seedPR(t *testing.T, repo string, number int, stateStr string, merged bool, mergedAt, head, body, title string) {
	t.Helper()
	env := prCacheEnvelope{Pull: &PullInfo{
		Number:   number,
		Title:    title,
		State:    stateStr,
		Merged:   merged,
		MergedAt: mergedAt,
		Head:     head,
		Body:     body,
		HTMLURL:  "https://github.com/" + repo + "/pull/" + strconv.Itoa(number),
	}}
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.board.UpsertPR(f.ctx, state.PRCacheRecord{Repo: repo, Number: number, State: stateStr, Merged: merged, Data: data}); err != nil {
		t.Fatal(err)
	}
}

func (f *backfillFixture) run() LegacyTaskBackfillReport {
	f.report, f.err = BackfillLegacyTasks(f.ctx, f.state, f.board, f.tasks, fixedNow)
	return f.report
}

func (f *backfillFixture) taskFor(t *testing.T, repo string, number int) *state.Task {
	t.Helper()
	task, err := f.tasks.LookupByIssueRef(f.ctx, repo, "github", number)
	if err != nil {
		t.Fatalf("lookup task %s#%d: %v", repo, number, err)
	}
	return task
}

func (f *backfillFixture) sessionTaskID(t *testing.T, id string) string {
	t.Helper()
	meta, err := f.state.Get(f.ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return meta.TaskID
}

func hasGap(gaps []string, substr string) bool {
	for _, g := range gaps {
		if strings.Contains(g, substr) {
			return true
		}
	}
	return false
}

func TestBackfillTaskIDDeterministic(t *testing.T) {
	t.Parallel()
	at := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)
	a := backfillTaskID(at, "o/r", "github", 7)
	b := backfillTaskID(at, "o/r", "github", 7)
	if a != b {
		t.Fatalf("same (time, repo, provider, number) produced different ids: %q vs %q", a, b)
	}
	if c := backfillTaskID(at, "o/r", "github", 8); c == a {
		t.Fatal("different number produced the same id")
	}
	if d := backfillTaskID(at, "o/other", "github", 7); d == a {
		t.Fatal("different repo produced the same id")
	}
	// Timestamp bits come from the source record: a different instant must
	// order differently.
	if e := backfillTaskID(at.Add(time.Hour), "o/r", "github", 7); e == a {
		t.Fatal("different timestamp produced the same id")
	}
	u, err := uuid.Parse(a)
	if err != nil {
		t.Fatal(err)
	}
	if u.Version() != 7 {
		t.Errorf("uuid version = %d, want 7", u.Version())
	}
	if u[6]&0xF0 != 0x70 {
		t.Errorf("version nibble = %#x, want 0x70", u[6]&0xF0)
	}
	if u[8]&0xC0 != 0x80 {
		t.Errorf("variant bits = %#x, want 0x80 (RFC 4122)", u[8]&0xC0)
	}
}

func TestBackfillLegacyTasksBasics(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.seedIssue(t, "o/r", 7, "closed", "Legacy work", "2024-06-01T00:00:00Z", "https://github.com/o/r/issues/7")
	f.seedIssue(t, "o/r", 8, "open", "Open issue", "", "")
	f.seedPR(t, "o/r", 200, "closed", true, "2025-02-02T00:00:00Z", "feature/x", "Closes #8", "Fixes eight")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-closed", SessionKind: sessions.KindInteractive, Repo: "o/r",
		IssueNumber: 7, Status: sessions.StatusClosed, UpdatedAt: "2025-01-05T00:00:00Z",
	})
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-open-pr", SessionKind: sessions.KindInteractive, Repo: "o/r",
		IssueNumber: 8, PRNumber: 200, Status: sessions.StatusClosed,
	})
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-open", SessionKind: sessions.KindInteractive, Repo: "o/r",
		IssueNumber: 9, Status: sessions.StatusClosed, StartedAt: "2025-03-03T00:00:00Z",
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 3 || rep.Stamped != 3 {
		t.Fatalf("report = imported %d, stamped %d, want 3/3 (gaps: %v)", rep.Imported, rep.Stamped, rep.Gaps)
	}

	// Closed issue: done, board-cache title, back-dated to closed_at, URL
	// from the cached payload.
	seven := f.taskFor(t, "o/r", 7)
	if seven.Status != state.TaskStatusDone || seven.Title != "Legacy work" {
		t.Errorf("task #7 = status %q title %q, want done / %q", seven.Status, seven.Title, "Legacy work")
	}
	if !seven.CreatedAt.Equal(time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("task #7 created_at = %v, want 2024-06-01T00:00:00Z", seven.CreatedAt)
	}
	if seven.ExternalRef.URL != "https://github.com/o/r/issues/7" {
		t.Errorf("task #7 url = %q", seven.ExternalRef.URL)
	}
	if seven.PlannerSessionID != "" {
		t.Errorf("task #7 planner_session_id = %q, want the '' sentinel", seven.PlannerSessionID)
	}
	if got := f.sessionTaskID(t, "s-closed"); got != seven.ID {
		t.Errorf("s-closed task_id = %q, want %q", got, seven.ID)
	}

	// Open issue with a session-derived merged PR: done, PRNumber recorded.
	eight := f.taskFor(t, "o/r", 8)
	if eight.Status != state.TaskStatusDone || eight.ExternalRef.PRNumber != 200 {
		t.Errorf("task #8 = status %q pr_number %d, want done / 200", eight.Status, eight.ExternalRef.PRNumber)
	}
	if got := f.sessionTaskID(t, "s-open-pr"); got != eight.ID {
		t.Errorf("s-open-pr task_id = %q, want %q", got, eight.ID)
	}

	// Fallback: no cache record, no PR → done with the counted placeholder.
	nine := f.taskFor(t, "o/r", 9)
	if nine.Status != state.TaskStatusDone || nine.Title != "issue #9 (backfilled)" {
		t.Errorf("task #9 = status %q title %q, want done / %q", nine.Status, nine.Title, "issue #9 (backfilled)")
	}
	if rep.TitlePlaceholders != 1 {
		t.Errorf("title placeholders = %d, want 1", rep.TitlePlaceholders)
	}
	if !nine.CreatedAt.Equal(time.Date(2025, 3, 3, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("task #9 created_at = %v, want the StartedAt fallback", nine.CreatedAt)
	}
	if got := f.sessionTaskID(t, "s-open"); got != nine.ID {
		t.Errorf("s-open task_id = %q, want %q", got, nine.ID)
	}
	if !hasGap(rep.Gaps, "issue o/r#9: no PR linkage observed") {
		t.Errorf("missing merged-PR auto-unlink blind-spot gap for issue #9: %v", rep.Gaps)
	}
}

func TestBackfillLegacyTasksIdempotent(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.seedIssue(t, "o/r", 7, "closed", "Legacy work", "2024-06-01T00:00:00Z", "")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-closed", Repo: "o/r", IssueNumber: 7, Status: sessions.StatusClosed,
	})

	first := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if first.Imported != 1 || first.Stamped != 1 {
		t.Fatalf("first run = imported %d, stamped %d, want 1/1", first.Imported, first.Stamped)
	}
	taskID := f.sessionTaskID(t, "s-closed")

	second := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if second.Imported != 0 {
		t.Errorf("second run imported %d, want 0 (dedupe against existing tasks)", second.Imported)
	}
	if second.Skipped != 1 {
		t.Errorf("second run skipped %d, want 1", second.Skipped)
	}
	if second.Stamped != 0 {
		t.Errorf("second run stamped %d, want 0 (already stamped)", second.Stamped)
	}
	if got := f.sessionTaskID(t, "s-closed"); got != taskID {
		t.Errorf("re-run changed the stamp: %q → %q", taskID, got)
	}
	// The '' sentinel enumerates exactly the backfilled rows.
	backfilled, err := f.tasks.ListTasks(f.ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(backfilled) != 1 || backfilled[0].ID != taskID {
		t.Fatalf("ListTasks('') = %+v, want exactly the one backfilled task", backfilled)
	}
}

func TestBackfillLegacyTasksExistingTaskNotOverwritten(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.seedIssue(t, "o/r", 7, "closed", "Fresh title", "2024-06-01T00:00:00Z", "")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-closed", Repo: "o/r", IssueNumber: 7, Status: sessions.StatusClosed,
	})
	// A planner-pipeline task already owns (o/r, github, 7) — with a status
	// and title a human/lifecycle transition edited afterwards.
	existing := &state.Task{
		ID:          "task-existing",
		Repo:        "o/r",
		Title:       "Hand-edited title",
		Status:      state.TaskStatusInReview,
		ExternalRef: &state.TaskExternalRef{Provider: "github", Number: 7, URL: "https://github.com/o/r/issues/7"},
	}
	if err := f.tasks.CreateTask(f.ctx, existing); err != nil {
		t.Fatal(err)
	}

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 0 || rep.Skipped != 1 {
		t.Fatalf("report = imported %d, skipped %d, want 0/1", rep.Imported, rep.Skipped)
	}
	got, err := f.tasks.GetTask(f.ctx, "task-existing")
	if err != nil {
		t.Fatal(err)
	}
	if got.Title != "Hand-edited title" || got.Status != state.TaskStatusInReview {
		t.Fatalf("existing task was overwritten: %+v", got)
	}
	// The single-issue session is still stamped with the existing task id.
	if stamp := f.sessionTaskID(t, "s-closed"); stamp != "task-existing" {
		t.Errorf("stamp = %q, want task-existing", stamp)
	}
}

func TestBackfillLegacyTasksPlannerAndMultiIssueNotStamped(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-planner", SessionKind: sessions.KindPlanner, Repo: "o/r",
		IssueNumbers: []int{1, 2}, Status: sessions.StatusClosed,
		SubmittedDrafts: []sessions.SubmittedDraft{{Title: "Draft one", IssueNumber: 1}},
	})
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-multi", Repo: "o/r", IssueNumbers: []int{1, 3}, Status: sessions.StatusClosed,
	})
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-single", Repo: "o/r", IssueNumber: 3, Status: sessions.StatusClosed,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 3 {
		t.Fatalf("imported %d, want 3 (issues 1, 2, 3)", rep.Imported)
	}
	// Planner sessions and multi-issue sessions are never stamped (#738).
	for _, id := range []string{"s-planner", "s-multi"} {
		if stamp := f.sessionTaskID(t, id); stamp != "" {
			t.Errorf("%s task_id = %q, want '' (planner/multi-issue sessions are never stamped)", id, stamp)
		}
	}
	if stamp := f.sessionTaskID(t, "s-single"); stamp == "" {
		t.Error("s-single was not stamped")
	} else if got, err := f.tasks.GetTask(f.ctx, stamp); err != nil || got.Status != state.TaskStatusDone {
		t.Errorf("s-single stamp %q does not resolve to a done task: %v %+v", stamp, err, got)
	}
	// The planner-sourced row carries the ledger title and planner session.
	one := f.taskFor(t, "o/r", 1)
	if one.Title != "Draft one" || one.PlannerSessionID != "s-planner" {
		t.Errorf("task #1 = title %q planner %q, want %q / s-planner", one.Title, one.PlannerSessionID, "Draft one")
	}
	if two := f.taskFor(t, "o/r", 2); two.Title != "issue #2 (backfilled)" {
		t.Errorf("task #2 title = %q, want the placeholder", two.Title)
	}
}

func TestBackfillLegacyTasksPROnly(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	// Merged PR-only session: PR-keyed row, done.
	f.seedPR(t, "o/r", 55, "closed", true, "2024-07-01T00:00:00Z", "feature/old", "", "Old merged work")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-pr-merged", Repo: "o/r", PRNumber: 55, Status: sessions.StatusClosed,
	})
	// Open PR-only session: PR-keyed row, in_review, placeholder title.
	f.seedPR(t, "o/r", 56, "open", false, "", "feature/open", "", "")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-pr-open", Repo: "o/r", PRNumber: 56, Status: sessions.StatusActive,
	})
	// Stitched PR-only session: promoted to its issue's key via bot/issue-77.
	f.seedPR(t, "o/r", 99, "open", false, "", "bot/issue-77", "", "Stitched work")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-pr-stitch", Repo: "o/r", PRNumber: 99, Status: sessions.StatusActive,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 3 {
		t.Fatalf("imported %d, want 3 (PR-keyed 55, PR-keyed 56, issue-keyed 77)", rep.Imported)
	}
	fiftyfive := f.taskFor(t, "o/r", 55)
	if fiftyfive.Status != state.TaskStatusDone || fiftyfive.Title != "Old merged work" {
		t.Errorf("PR task #55 = status %q title %q, want done / %q", fiftyfive.Status, fiftyfive.Title, "Old merged work")
	}
	if fiftyfive.ExternalRef.PRNumber != 55 || fiftyfive.ExternalRef.URL != "https://github.com/o/r/pull/55" {
		t.Errorf("PR task #55 ref = %+v", fiftyfive.ExternalRef)
	}
	sixtyfive := f.taskFor(t, "o/r", 56)
	if sixtyfive.Status != state.TaskStatusInReview || sixtyfive.Title != "PR #56 (backfilled)" {
		t.Errorf("PR task #56 = status %q title %q, want in_review / %q", sixtyfive.Status, sixtyfive.Title, "PR #56 (backfilled)")
	}
	seventyseven := f.taskFor(t, "o/r", 77)
	// The stitched PR is open and the issue has no board-cache record: the
	// open-PR mapping applies (in_review + PRNumber), not the done fallback.
	if seventyseven.Status != state.TaskStatusInReview || seventyseven.ExternalRef == nil || seventyseven.ExternalRef.PRNumber != 99 {
		t.Errorf("issue task #77 = status %q ref %+v, want in_review / PRNumber 99", seventyseven.Status, seventyseven.ExternalRef)
	}
	if _, err := f.tasks.LookupByIssueRef(f.ctx, "o/r", "github", 99); err == nil {
		t.Error("the stitched PR number 99 must not own its own row once promoted to issue #77")
	}
	if !hasGap(rep.Gaps, "session s-pr-open: PR #56 has no stitchable issue") {
		t.Errorf("missing unstitchable-PR gap: %v", rep.Gaps)
	}
	if hasGap(rep.Gaps, "session s-pr-stitch") {
		t.Errorf("stitched session must not be reported unstitchable: %v", rep.Gaps)
	}
	// All three single-PR sessions are stampable.
	if rep.Stamped != 3 {
		t.Errorf("stamped %d, want 3", rep.Stamped)
	}
}

func TestBackfillLegacyTasksGapReport(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	// Issue number without any repo: reported, no task.
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-repoless", IssueNumber: 5, Status: sessions.StatusClosed,
	})
	// Repo disagreement: IssueRefs point at o/other while bare IssueNumbers
	// assume o/r — both readings kept, disagreement reported.
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-mismatch", Repo: "o/r", IssueNumber: 11,
		IssueRefs: []sessions.IssueRef{{Repo: "o/other", Number: 11}}, Status: sessions.StatusClosed,
	})
	// PR without a repo: reported, no task.
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-pr-norepo", PRNumber: 42, Status: sessions.StatusClosed,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if !hasGap(rep.Gaps, "session s-repoless: issue #5 without a repo") {
		t.Errorf("missing repo-less issue gap: %v", rep.Gaps)
	}
	if !hasGap(rep.Gaps, "repo disagreement") || !hasGap(rep.Gaps, "IssueRefs say \"o/other\"") {
		t.Errorf("missing repo-disagreement gap: %v", rep.Gaps)
	}
	if !hasGap(rep.Gaps, "session s-pr-norepo: PR #42 without a repo") {
		t.Errorf("missing repo-less PR gap: %v", rep.Gaps)
	}
	if rep.Imported != 2 {
		t.Fatalf("imported %d, want 2 (o/other#11 and o/r#11)", rep.Imported)
	}
	if _, err := f.tasks.LookupByIssueRef(f.ctx, "o/r", "github", 5); err == nil {
		t.Error("repo-less issue #5 must not have produced a task")
	}
}

func TestBackfillLegacyTasksInReviewOpenIssue(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	f.seedIssue(t, "o/r", 12, "open", "Still open", "", "")
	f.seedPR(t, "o/r", 130, "open", false, "", "bot/issue-12", "Closes #12", "Open work")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-open", Repo: "o/r", IssueNumber: 12, Status: sessions.StatusActive,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 1 {
		t.Fatalf("imported %d, want 1", rep.Imported)
	}
	task := f.taskFor(t, "o/r", 12)
	if task.Status != state.TaskStatusInReview || task.ExternalRef.PRNumber != 130 {
		t.Errorf("task #12 = status %q pr_number %d, want in_review / 130", task.Status, task.ExternalRef.PRNumber)
	}
}

func TestBackfillLegacyTasksMultiPRPrefersMerged(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	// Two PRs stitch to the same open issue: the lowest-numbered one is
	// still open, the higher-numbered one merged. Status must be done with
	// the merged PR's timestamp and PRNumber, not in_review from the open PR.
	f.seedIssue(t, "o/r", 12, "open", "Still open", "", "")
	f.seedPR(t, "o/r", 130, "open", false, "", "bot/issue-12", "Closes #12", "Abandoned attempt")
	f.seedPR(t, "o/r", 135, "merged", true, "2026-02-15T09:30:00Z", "bot/issue-12-retry", "Closes #12", "Shipped follow-up")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-multi", Repo: "o/r", IssueNumber: 12, Status: sessions.StatusActive,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 1 {
		t.Fatalf("imported %d, want 1", rep.Imported)
	}
	task := f.taskFor(t, "o/r", 12)
	if task.Status != state.TaskStatusDone {
		t.Errorf("task #12 status = %q, want done (a linked PR is merged)", task.Status)
	}
	want := time.Date(2026, 2, 15, 9, 30, 0, 0, time.UTC)
	if !task.CreatedAt.Equal(want) || !task.UpdatedAt.Equal(want) {
		t.Errorf("task #12 ts = %v/%v, want merged_at %v", task.CreatedAt, task.UpdatedAt, want)
	}
	if task.ExternalRef.PRNumber != 135 {
		t.Errorf("task #12 pr_number = %d, want 135 (the merged cached PR)", task.ExternalRef.PRNumber)
	}
}

func TestBackfillLegacyTasksSessionPRsAllFeedMergedCheck(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	// Two solve attempts on the same open issue: session A links PR 100
	// (still open), session B links PR 101 (merged). Neither PR stitches
	// (renamed branch, no closing keyword). All session-linked PRs must
	// feed the merged check: the later session's merged PR wins, so the
	// task is done with the merged PR's timestamp — not in_review from the
	// lower-numbered open PR.
	f.seedIssue(t, "o/r", 12, "open", "Still open", "", "")
	f.seedPR(t, "o/r", 100, "open", false, "", "renamed-attempt-a", "", "Abandoned attempt")
	f.seedPR(t, "o/r", 101, "merged", true, "2026-02-20T08:15:00Z", "renamed-attempt-b", "", "Shipped retry")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-attempt-a", Repo: "o/r", IssueNumber: 12, PRNumber: 100, Status: sessions.StatusClosed,
	})
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-attempt-b", Repo: "o/r", IssueNumber: 12, PRNumber: 101, Status: sessions.StatusClosed,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 1 {
		t.Fatalf("imported %d, want 1", rep.Imported)
	}
	task := f.taskFor(t, "o/r", 12)
	if task.Status != state.TaskStatusDone {
		t.Errorf("task #12 status = %q, want done (a session-linked PR is merged)", task.Status)
	}
	want := time.Date(2026, 2, 20, 8, 15, 0, 0, time.UTC)
	if !task.CreatedAt.Equal(want) || !task.UpdatedAt.Equal(want) {
		t.Errorf("task #12 ts = %v/%v, want merged_at %v", task.CreatedAt, task.UpdatedAt, want)
	}
	if task.ExternalRef.PRNumber != 101 {
		t.Errorf("task #12 pr_number = %d, want 101 (the merged session-linked PR)", task.ExternalRef.PRNumber)
	}
}

func TestBackfillLegacyTasksUncachedSessionPRNotDone(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	// The board cache says the issue is open, but the session-linked PR is
	// absent from the cache (the legacy/pruned-cache case): the task must be
	// in_review with the linked PR number recorded, not the done fallback
	// with a "no PR linkage observed" gap.
	f.seedIssue(t, "o/r", 12, "open", "Still open", "", "")
	f.seedSession(t, sessions.Metadata{
		SessionID: "s-uncached", Repo: "o/r", IssueNumber: 12, PRNumber: 130, Status: sessions.StatusActive,
	})

	rep := f.run()
	if f.err != nil {
		t.Fatal(f.err)
	}
	if rep.Imported != 1 {
		t.Fatalf("imported %d, want 1", rep.Imported)
	}
	task := f.taskFor(t, "o/r", 12)
	if task.Status != state.TaskStatusInReview {
		t.Errorf("task #12 status = %q, want in_review (open issue with a known linked PR)", task.Status)
	}
	if task.ExternalRef == nil || task.ExternalRef.PRNumber != 130 {
		t.Errorf("task #12 ref = %+v, want PRNumber 130 recorded", task.ExternalRef)
	}
	if hasGap(rep.Gaps, "no PR linkage observed") {
		t.Errorf("observed-but-uncached linkage must not report a missing-linkage gap: %v", rep.Gaps)
	}
}

func TestBackfillLegacyTasksMissingStores(t *testing.T) {
	t.Parallel()
	f := newBackfillFixture(t)
	if _, err := BackfillLegacyTasks(f.ctx, nil, f.board, f.tasks, fixedNow); err == nil {
		t.Fatal("expected an error with a nil state store")
	}
	if _, err := BackfillLegacyTasks(f.ctx, f.state, f.board, nil, fixedNow); err == nil {
		t.Fatal("expected an error with a nil task store")
	}
}
