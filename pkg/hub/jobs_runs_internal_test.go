package hub

// Board run-set reads from the JobStore (issue #796, Phase 2.2): the pure
// jobRunsForSHA projection and the fetchActionsRuns switch-over — when a
// JobStore row covers a merge commit, the watcher answers from the ledger
// without a FetchActionsRuns REST poll; uncovered commits keep polling REST.

import (
	"context"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

func jobRow(id, sha string, status state.JobStatus, attempt int, createdAt time.Time) state.Job {
	return state.Job{
		ID:        id,
		Repo:      "o/r",
		Kind:      state.JobKindCI,
		Status:    status,
		CreatedAt: createdAt,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    id,
			Attempt:  attempt,
			Workflow: ".github/workflows/ci.yml",
			HeadSHA:  sha,
			URL:      "https://github.com/o/r/actions/runs/" + id,
		},
	}
}

func TestJobRunsForSHAProjection(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	jobs := []state.Job{
		jobRow("run-1", "merge123", state.JobStatusFailed, 1, base),
		jobRow("run-1", "merge123", state.JobStatusSucceeded, 2, base.Add(time.Minute)), // re-run supersedes
		jobRow("run-2", "merge123", state.JobStatusRunning, 1, base.Add(2*time.Minute)),
		jobRow("run-3", "OTHER", state.JobStatusFailed, 1, base), // different commit
	}
	// Non-github provider row: skipped.
	other := jobRow("run-4", "merge123", state.JobStatusFailed, 1, base)
	other.ExternalRef.Provider = string(state.JobProviderTekton)
	jobs = append(jobs, other)

	runs, ok := jobRunsForSHA(jobs, "MERGE123") // case-insensitive match
	if !ok {
		t.Fatal("jobRunsForSHA: no rows reported for a covered sha")
	}
	if len(runs) != 2 {
		t.Fatalf("runs = %+v, want 2 (run-1 attempt-2 + run-2)", runs)
	}
	byID := map[string]ActionsRunInfo{}
	for _, r := range runs {
		byID[r.HTMLURL] = r
	}
	r1, okk := byID["https://github.com/o/r/actions/runs/run-1"]
	if !okk {
		t.Fatal("run-1 missing from projection")
	}
	if r1.Status != "completed" || r1.Conclusion != "success" {
		t.Errorf("run-1 = %+v, want completed/success (attempt-2 supersedes)", r1)
	}
	if r1.Path != ".github/workflows/ci.yml" {
		t.Errorf("run-1 Path = %q, want the workflow path", r1.Path)
	}
	r2 := byID["https://github.com/o/r/actions/runs/run-2"]
	if r2.Status != "in_progress" || r2.Conclusion != "" {
		t.Errorf("run-2 = %+v, want in_progress with no conclusion", r2)
	}

	// Terminal mapping covers cancelled too.
	runs, ok = jobRunsForSHA([]state.Job{jobRow("run-9", "sha9", state.JobStatusCancelled, 1, base)}, "sha9")
	if !ok || len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "cancelled" {
		t.Fatalf("cancelled mapping: ok = %v, runs = %+v", ok, runs)
	}

	// Issue #804 review (kind parity): the REST path filters event=push, so a
	// workflow_dispatch agent run stamping the merge SHA must not enter the
	// board run set — only CI-kind rows do.
	dispatched := jobRow("run-2", "merge123", state.JobStatusRunning, 1, base.Add(2*time.Minute))
	dispatched.Kind = state.JobKindSolve
	mixed := []state.Job{jobRow("run-1", "merge123", state.JobStatusSucceeded, 1, base), dispatched}
	runs, ok = jobRunsForSHA(mixed, "merge123")
	if !ok || len(runs) != 1 || runs[0].HTMLURL != "https://github.com/o/r/actions/runs/run-1" {
		t.Fatalf("mixed-kind sha: ok = %v, runs = %+v, want only the CI run", ok, runs)
	}
	// When only non-CI rows cover the commit, the JobStore reports no
	// coverage and the watcher falls open to the REST poller.
	dispatchedOnly := []state.Job{jobRow("run-3", "sha3", state.JobStatusRunning, 1, base)}
	dispatchedOnly[0].Kind = state.JobKindReview
	if _, ok := jobRunsForSHA(dispatchedOnly, "sha3"); ok {
		t.Fatal("non-CI-only coverage reported ok")
	}

	// Uncovered commit / no rows: ok=false.
	if _, ok := jobRunsForSHA(jobs, "nothing"); ok {
		t.Fatal("uncovered sha reported ok")
	}
	if _, ok := jobRunsForSHA(nil, "merge123"); ok {
		t.Fatal("empty ledger reported ok")
	}
	if _, ok := jobRunsForSHA(jobs, ""); ok {
		t.Fatal("empty sha reported ok")
	}
}

// jobStoreRunsFetcher counts FetchActionsRuns polls; every other method is
// inert (the watcher under test only exercises the run path).
type jobStoreRunsFetcher struct {
	BoardFetcher
	runsCalls int
}

func (f *jobStoreRunsFetcher) FetchActionsRuns(_ context.Context, _ string, _ string, _ string) ([]ActionsRunInfo, string, bool, error) {
	f.runsCalls++
	return []ActionsRunInfo{}, "etag-1", false, nil
}

func newRunsWatcher(t *testing.T, jobs state.JobStore) (*TaskWatcher, *jobStoreRunsFetcher) {
	t.Helper()
	store, err := sessions.NewDirStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(Config{Store: store, Jobs: jobs})
	fetcher := &jobStoreRunsFetcher{}
	w := NewTaskWatcher(srv, fetcher, 0)
	return w, fetcher
}

func TestFetchActionsRunsPrefersJobStore(t *testing.T) {
	t.Parallel()
	jobs := state.NewMemoryJobStore()
	row := jobRow("run-1", "deadbeef", state.JobStatusFailed, 1, time.Now().UTC())
	if _, err := jobs.CreateJob(context.Background(), &row); err != nil {
		t.Fatal(err)
	}
	w, fetcher := newRunsWatcher(t, jobs)

	changed := w.fetchActionsRuns(context.Background(), "o/r", "deadbeef")
	if !changed {
		t.Fatal("first JobStore answer should report changed")
	}
	if fetcher.runsCalls != 0 {
		t.Fatalf("FetchActionsRuns polled %d time(s) despite JobStore coverage", fetcher.runsCalls)
	}
	runs := w.getRuns("o/r", "deadbeef")
	if len(runs) != 1 || runs[0].Status != "completed" || runs[0].Conclusion != "failure" {
		t.Fatalf("runs = %+v, want the projected completed/failure run", runs)
	}
	if !w.runsFetched["o/r#deadbeef"] {
		t.Fatal("runsFetched not set for a JobStore-covered commit")
	}
	// A second sweep sees an unchanged set (no spurious change churn).
	if w.fetchActionsRuns(context.Background(), "o/r", "deadbeef") {
		t.Fatal("repeat JobStore answer reported a spurious change")
	}
	if fetcher.runsCalls != 0 {
		t.Fatalf("FetchActionsRuns polled %d time(s) on the unchanged sweep", fetcher.runsCalls)
	}
}

func TestFetchActionsRunsFallsBackToRESTWithoutCoverage(t *testing.T) {
	t.Parallel()
	// No JobStore at all: the REST poller stays the authority (dev/local mode).
	w, fetcher := newRunsWatcher(t, nil)
	w.fetchActionsRuns(context.Background(), "o/r", "deadbeef")
	if fetcher.runsCalls != 1 {
		t.Fatalf("storeless: FetchActionsRuns calls = %d, want 1", fetcher.runsCalls)
	}

	// Configured JobStore without a row for the commit: still polls REST.
	jobs := state.NewMemoryJobStore()
	row := jobRow("run-1", "othersha", state.JobStatusFailed, 1, time.Now().UTC())
	if _, err := jobs.CreateJob(context.Background(), &row); err != nil {
		t.Fatal(err)
	}
	w2, fetcher2 := newRunsWatcher(t, jobs)
	w2.fetchActionsRuns(context.Background(), "o/r", "deadbeef")
	if fetcher2.runsCalls != 1 {
		t.Fatalf("uncovered sha: FetchActionsRuns calls = %d, want 1", fetcher2.runsCalls)
	}
}

// TestMergeBoardRunsProgression covers issue #834: same-run status
// progressions (queued/in_progress → completed) must supersede a cached
// entry even when CreatedAt is identical or clock-skewed between GitHub's
// created_at and Postgres Job.CreatedAt, while genuinely stale or distinct
// older runs are still discarded and completed runs never regress.
func TestMergeBoardRunsProgression(t *testing.T) {
	t.Parallel()

	const (
		base     = "2026-01-01T00:00:00Z"
		urlRun   = "https://example.com/o/r/actions/runs/1"
		urlOther = "https://example.com/o/r/actions/runs/2"
	)
	cachedRun := ActionsRunInfo{
		Name: "ci", Path: ".github/workflows/ci.yml",
		Status: "in_progress", HTMLURL: urlRun, CreatedAt: base,
	}

	// Same CreatedAt: a completed update supersedes the cached in_progress.
	got := mergeBoardRuns(
		[]ActionsRunInfo{cachedRun},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: base,
		}},
	)
	if len(got) != 1 || got[0].Status != "completed" || got[0].Conclusion != "success" {
		t.Fatalf("same-createdAt progression dropped: %+v", got)
	}

	// Skewed clocks (same HTMLURL, 1s older Postgres CreatedAt): completed
	// still supersedes the cached in_progress.
	got = mergeBoardRuns(
		[]ActionsRunInfo{cachedRun},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: "2025-12-31T23:59:59Z",
		}},
	)
	if len(got) != 1 || got[0].Status != "completed" || got[0].Conclusion != "success" {
		t.Fatalf("skewed-createdAt progression dropped: %+v", got)
	}

	// Out-of-order delivery: a completed cached run must not regress to
	// in_progress, even with a strictly newer CreatedAt.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: base,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "in_progress", HTMLURL: urlRun, CreatedAt: "2026-01-01T00:00:01Z",
		}},
	)
	if len(got) != 1 || got[0].Status != "completed" || got[0].Conclusion != "success" {
		t.Fatalf("completed regressed: %+v", got)
	}

	// Strictly newer distinct run still supersedes the older run.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "in_progress", HTMLURL: urlRun, CreatedAt: base,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "queued", HTMLURL: urlOther, CreatedAt: "2026-01-01T00:00:01Z",
		}},
	)
	if len(got) != 1 || got[0].HTMLURL != urlOther || got[0].Status != "queued" {
		t.Fatalf("newer distinct run did not supersede: %+v", got)
	}

	// Genuinely older distinct run is still discarded.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "in_progress", HTMLURL: urlOther, CreatedAt: "2026-01-01T00:00:01Z",
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: base,
		}},
	)
	if len(got) != 1 || got[0].HTMLURL != urlOther || got[0].Status != "in_progress" {
		t.Fatalf("older distinct run not discarded: %+v", got)
	}

	// Same-run lower-stage delivery with a strictly newer (clock-skewed)
	// CreatedAt must not regress the cached higher-stage entry: a peer's
	// JobStore queued row (Postgres now()) can carry a CreatedAt a second or
	// more after GitHub's created_at while this replica already cached the
	// run in_progress.
	got = mergeBoardRuns(
		[]ActionsRunInfo{cachedRun},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "queued", HTMLURL: urlRun,
			CreatedAt: "2026-01-01T00:00:02Z",
		}},
	)
	if len(got) != 1 || got[0].Status != "in_progress" {
		t.Fatalf("same-run lower stage regressed cache: %+v", got)
	}

	// Lower-attempt delivery of the same run record: a store-projected
	// attempt-1 completed row (same html_url, matching RunID) must not
	// displace a cached attempt-2 entry, even though boardRunProgresses'
	// stage ranking alone (completed > in_progress) would let it through.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "in_progress", HTMLURL: urlRun, CreatedAt: base,
			RunID: 555, Attempt: 2,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: base,
			RunID: 555, Attempt: 1,
		}},
	)
	if len(got) != 1 || got[0].Status != "in_progress" || got[0].Attempt != 2 {
		t.Fatalf("lower attempt of same run displaced cached entry: %+v", got)
	}

	// Re-run of the same run record: a same-RunID higher-attempt delivery
	// with the identical immutable created_at supersedes the cached
	// completed verdict — both for queued/in_progress re-run stages and
	// for a completed conclusion — because the (RunID, Attempt) pair outranks
	// the stage ranking and CreatedAt comparison.
	for _, in := range []ActionsRunInfo{
		{Status: "queued"},
		{Status: "in_progress"},
		{Status: "completed", Conclusion: "success"},
	} {
		in.Name, in.Path, in.HTMLURL, in.CreatedAt = "ci", ".github/workflows/ci.yml", urlRun, base
		in.RunID, in.Attempt = 777, 2
		got = mergeBoardRuns(
			[]ActionsRunInfo{{
				Name: "ci", Path: ".github/workflows/ci.yml",
				Status: "completed", Conclusion: "failure",
				HTMLURL: urlRun, CreatedAt: base,
				RunID: 777, Attempt: 1,
			}},
			[]ActionsRunInfo{in},
		)
		if len(got) != 1 || got[0].Status != in.Status || got[0].Attempt != 2 || got[0].RunID != 777 {
			t.Fatalf("same-run higher attempt did not supersede cached verdict: %+v", got)
		}
	}

	// Completed fills an empty cached conclusion, and an incoming completed
	// lacking a conclusion never drops one the cached run carries.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", HTMLURL: urlRun, CreatedAt: base,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: "2025-12-31T23:59:59Z",
		}},
	)
	if len(got) != 1 || got[0].Conclusion != "success" {
		t.Fatalf("completed did not fill empty conclusion: %+v", got)
	}
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "failure",
			HTMLURL: urlRun, CreatedAt: base,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", HTMLURL: urlRun, CreatedAt: "2025-12-31T23:59:59Z",
		}},
	)
	if len(got) != 1 || got[0].Conclusion != "failure" {
		t.Fatalf("empty-conclusion completed dropped existing conclusion: %+v", got)
	}

	// Re-run supersede: a cached completed/failure (e.g. attempt 1) is
	// superseded by a strictly newer completed payload with a conclusion
	// (e.g. the JobStore attempt-2 row, whose Postgres CreatedAt postdates
	// the first attempt's GitHub created_at), so a successful auto-rerun
	// repairs the board instead of staying red forever.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "failure",
			HTMLURL: urlRun, CreatedAt: base,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: "2026-01-01T00:00:01Z",
		}},
	)
	if len(got) != 1 || got[0].Conclusion != "success" {
		t.Fatalf("strictly newer completed did not supersede: %+v", got)
	}
	// An equal-age completed delivery must not flip the cached verdict.
	got = mergeBoardRuns(
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "failure",
			HTMLURL: urlRun, CreatedAt: base,
		}},
		[]ActionsRunInfo{{
			Name: "ci", Path: ".github/workflows/ci.yml",
			Status: "completed", Conclusion: "success",
			HTMLURL: urlRun, CreatedAt: base,
		}},
	)
	if len(got) != 1 || got[0].Conclusion != "failure" {
		t.Fatalf("equal-age completed flipped cached verdict: %+v", got)
	}

	// Inputs are not mutated; new workflow keys still append.
	cur := []ActionsRunInfo{cachedRun}
	in := []ActionsRunInfo{{
		Name: "release", Path: ".github/workflows/release.yml",
		Status: "completed", Conclusion: "success", CreatedAt: base,
	}}
	curCopy := append([]ActionsRunInfo(nil), cur...)
	inCopy := append([]ActionsRunInfo(nil), in...)
	_ = mergeBoardRuns(cur, in)
	if cur[0] != curCopy[0] || in[0] != inCopy[0] {
		t.Fatal("mergeBoardRuns mutated an input")
	}
	got = mergeBoardRuns(cur, in)
	if len(got) != 2 {
		t.Fatalf("new workflow key not appended: %+v", got)
	}
}
