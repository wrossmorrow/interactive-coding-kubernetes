package hub

import "testing"

// aggregatePushRuns must consult only each workflow's newest run: GitHub
// retains the original failed record after a re-run, so an older failure
// must not pin the aggregate red once a superseding success exists.
func TestAggregatePushRunsSupersededFailureYieldsSuccess(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/ci.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success for superseded failure", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest run URL", mb.HTMLURL)
	}
}

// Different workflows: one workflow whose latest run fails ⇒ aggregate
// failure, regardless of other green workflows.
func TestAggregatePushRunsDifferentWorkflowsOneFailedLatestFails(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "failure" {
		t.Fatalf("main_build = %+v, want completed/failure", mb)
	}
	if mb.HTMLURL != "https://example/run/1" {
		t.Fatalf("html_url = %q, want the failed workflow's run URL", mb.HTMLURL)
	}
}

// cancelled / action_required latest runs are non-failing; only
// failure/timed_out/stale count.
func TestAggregatePushRunsWaitingAndCancelledNotFailure(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "action_required", CreatedAt: "2026-08-01T10:05:00Z", Path: ".github/workflows/ci.yml"},
		{Status: "completed", Conclusion: "cancelled", CreatedAt: "2026-08-01T10:06:00Z", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success for waiting/cancelled runs", mb)
	}
}

// An in-progress latest verdict yields in_progress regardless of other
// workflows.
func TestAggregatePushRunsInProgressLatestVerdict(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:05:00Z", HTMLURL: "https://example/run/1", Path: ".github/workflows/ci.yml"},
		{Status: "in_progress", CreatedAt: "2026-08-01T10:06:00Z", HTMLURL: "https://example/run/2", Path: ".github/workflows/other.yml"},
	})
	if mb == nil || mb.Status != "in_progress" {
		t.Fatalf("main_build = %+v, want in_progress", mb)
	}
	if mb.HTMLURL != "https://example/run/2" {
		t.Fatalf("html_url = %q, want newest run URL", mb.HTMLURL)
	}
}

// Workflow identity falls back to name when path is absent.
func TestAggregatePushRunsKeysOnNameFallback(t *testing.T) {
	t.Parallel()
	mb := aggregatePushRuns([]ActionsRunInfo{
		{Status: "completed", Conclusion: "failure", CreatedAt: "2026-08-01T10:05:00Z", Name: "CI"},
		{Status: "completed", Conclusion: "success", CreatedAt: "2026-08-01T10:06:00Z", Name: "CI"},
	})
	if mb == nil || mb.Status != "completed" || mb.Conclusion != "success" {
		t.Fatalf("main_build = %+v, want completed/success via name fallback", mb)
	}
}

// An empty push-run set yields nil (vacuously complete for cardTerminal).
func TestAggregatePushRunsEmptyReturnsNil(t *testing.T) {
	t.Parallel()
	if got := aggregatePushRuns(nil); got != nil {
		t.Fatalf("aggregatePushRuns = %+v, want nil", got)
	}
	if got := aggregatePushRuns([]ActionsRunInfo{}); got != nil {
		t.Fatalf("aggregatePushRuns = %+v, want nil for empty set", got)
	}
}
