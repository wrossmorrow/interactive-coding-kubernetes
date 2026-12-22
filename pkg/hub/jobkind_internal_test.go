// jobkind_internal_test.go covers the unexported classifier and status
// mapping directly (issue #794, JobStore Phase 1.2).
package hub

import (
	"errors"
	"testing"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

func TestClassifyWorkflowKind(t *testing.T) {
	t.Parallel()
	cases := []struct {
		path, name string
		want       state.JobKind
		ok         bool
	}{
		// Tracked agent workflows (path form and name form).
		{".github/workflows/agent-solve-issue.yml", "", state.JobKindSolve, true},
		{".github/workflows/agent-review.yml", "", state.JobKindReview, true},
		{".github/workflows/agent-fix-pr.yml", "", state.JobKindFix, true},
		{"", "Agent Solve Issue", state.JobKindSolve, true},
		{".github/workflows/agent-audit.yml", "", state.JobKindAudit, true},
		// CI checks.
		{".github/workflows/ci.yml", "", state.JobKindCI, true},
		{"", "CI", state.JobKindCI, true},
		// Releases & deploys.
		{".github/workflows/release-notes.yml", "", state.JobKindRelease, true},
		{".github/workflows/deploy.yml", "", state.JobKindDeploy, true},
		// Excluded housekeeping/orchestrator glue: no Job rows.
		{".github/workflows/agent-sync-prs.yml", "", "", false},
		{".github/workflows/agent-chain-issues.yml", "", "", false},
		{".github/workflows/agent-automerge.yml", "", "", false},
		// Postponed scope: no Job rows (the pages workflow is classified by
		// its path; the name fallback cannot distinguish it from a deploy).
		{".github/workflows/pages.yml", "", "", false},
		{"", "Deploy Documentation Site", state.JobKindDeploy, true},
		{".github/workflows/containers.yml", "", "", false},
		// Unknown / empty: no Job rows.
		{".github/workflows/mystery.yml", "", "", false},
		{"", "", "", false},
	}
	for _, c := range cases {
		got, ok := classifyWorkflowKind(c.path, c.name)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("classifyWorkflowKind(%q, %q) = (%q, %t), want (%q, %t)", c.path, c.name, got, ok, c.want, c.ok)
		}
	}
}

// TestClassifyWorkflowKindOnTagRelease pins the issue #849 release-tag
// carve-out: containers*.yml/chart*.yml classify as JobKindRelease only in
// release-tag context (a "release" trigger, or a push whose head ref is a
// version-style tag); outside it, classification is unchanged (containers
// stays untracked, chart stays dropped), and the carve-out never overrides
// other untracked substrings.
func TestClassifyWorkflowKindOnTagRelease(t *testing.T) {
	t.Parallel()
	cases := []struct {
		path, name, trigger, headRef string
		want                         state.JobKind
		ok                           bool
	}{
		// Release-tag context: the artifact-workflow carve-out.
		{".github/workflows/containers.yml", "", "push", "v0.0.74", state.JobKindRelease, true},
		{".github/workflows/chart.yml", "", "push", "v1.2.3-rc1", state.JobKindRelease, true},
		{".github/workflows/containers.yml", "", "release", "", state.JobKindRelease, true},
		{".github/workflows/chart.yml", "", "release", "main", state.JobKindRelease, true},
		{".github/workflows/containers-publish.yml", "", "push", "v2.0.0", state.JobKindRelease, true},
		// Outside release-tag context: unchanged classification.
		{".github/workflows/containers.yml", "", "push", "main", "", false},
		{".github/workflows/containers.yml", "", "", "", "", false},
		{".github/workflows/chart.yml", "", "push", "main", "", false},
		{".github/workflows/chart.yml", "", "push", "feature/chart-redraw", "", false},
		// Non-version head refs are never tag context.
		{".github/workflows/containers.yml", "", "push", "vnext", "", false},
		{".github/workflows/chart.yml", "", "push", "v", "", false},
		// Other triggers are never release context (head ref irrelevant).
		{".github/workflows/containers.yml", "", "schedule", "v1.0.0", "", false},
		// Existing release-rule workflows are unchanged.
		{".github/workflows/release-notes.yml", "", "release", "v1.0.0", state.JobKindRelease, true},
		{".github/workflows/release.yml", "", "push", "v1.0.0", state.JobKindRelease, true},
		{".github/workflows/release.yml", "", "push", "main", state.JobKindRelease, true},
		// The carve-out does not override other untracked substrings or
		// non-carve-out untracked/postponed entries.
		{".github/workflows/containers-automerge.yml", "", "release", "v1.0.0", "", false},
		{".github/workflows/pages.yml", "", "push", "v1.0.0", "", false},
	}
	for _, c := range cases {
		got, ok := classifyWorkflowKindOnTagRelease(c.path, c.name, c.trigger, c.headRef)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("classifyWorkflowKindOnTagRelease(%q, %q, %q, %q) = (%q, %t), want (%q, %t)",
				c.path, c.name, c.trigger, c.headRef, got, ok, c.want, c.ok)
		}
	}
}

func TestWorkflowRunJobStatus(t *testing.T) {
	t.Parallel()
	cases := []struct {
		action, status, conclusion string
		want                       state.JobStatus
		ok                         bool
	}{
		{"requested", "", "", state.JobStatusQueued, true},
		{"queued", "", "", state.JobStatusQueued, true},
		{"in_progress", "", "", state.JobStatusRunning, true},
		{"completed", "completed", "success", state.JobStatusSucceeded, true},
		{"completed", "completed", "cancelled", state.JobStatusCancelled, true},
		// skipped/neutral are non-failure no-op completions (issue #822).
		{"completed", "completed", "skipped", state.JobStatusCancelled, true},
		{"completed", "completed", "neutral", state.JobStatusCancelled, true},
		{"completed", "completed", "failure", state.JobStatusFailed, true},
		{"completed", "completed", "timed_out", state.JobStatusFailed, true},
		{"completed", "completed", "", state.JobStatusFailed, true},
		// Unrecognized action falls back to the run status.
		{"", "in_progress", "", state.JobStatusRunning, true},
		{"", "queued", "", state.JobStatusQueued, true},
		{"", "completed", "success", state.JobStatusSucceeded, true},
		// Mid-transition payloads with no mapped stage are skipped.
		{"", "", "", "", false},
	}
	for _, c := range cases {
		got, ok := workflowRunJobStatus(c.action, c.status, c.conclusion)
		if ok != c.ok || (ok && got != c.want) {
			t.Errorf("workflowRunJobStatus(%q, %q, %q) = (%q, %t), want (%q, %t)",
				c.action, c.status, c.conclusion, got, ok, c.want, c.ok)
		}
	}
}

// TestMergeWorkflowRunJobCreatePath covers the create-path (existing nil)
// branch of the webhook merge (issue #822 review): the gated-no-op terminal
// skipped completion vetoes row creation with state.ErrJobCreateVetoed —
// decided inside the store's upsert critical section, never via a racy
// pre-lookup — while any other first-observation delivery inserts the
// incoming job unchanged.
func TestMergeWorkflowRunJobCreatePath(t *testing.T) {
	t.Parallel()

	skipped := &state.Job{
		Status:     state.JobStatusCancelled,
		Conclusion: "skipped",
		ExternalRef: &state.JobExternalRef{
			Provider: "github_actions", RunID: "1", Attempt: 1,
		},
	}
	got, err := mergeWorkflowRunJob(nil, skipped)
	if !errors.Is(err, state.ErrJobCreateVetoed) || got != nil {
		t.Fatalf("mergeWorkflowRunJob(nil, skipped-completed) = (%+v, %v), want (nil, ErrJobCreateVetoed)", got, err)
	}

	// The veto is conclusion-scoped: a cancelled completion with any other
	// conclusion is a real observation and creates its row.
	neutral := &state.Job{Status: state.JobStatusCancelled, Conclusion: "neutral"}
	got, err = mergeWorkflowRunJob(nil, neutral)
	if err != nil || got != neutral {
		t.Fatalf("mergeWorkflowRunJob(nil, completed-neutral) = (%+v, %v), want the incoming job", got, err)
	}

	// Non-terminal first observations always insert.
	queued := &state.Job{Status: state.JobStatusQueued}
	got, err = mergeWorkflowRunJob(nil, queued)
	if err != nil || got != queued {
		t.Fatalf("mergeWorkflowRunJob(nil, requested) = (%+v, %v), want the incoming job", got, err)
	}
}
