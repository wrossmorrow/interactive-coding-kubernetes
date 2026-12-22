// jobkind_internal_test.go covers the unexported classifier and status
// mapping directly (issue #794, JobStore Phase 1.2).
package hub

import (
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
