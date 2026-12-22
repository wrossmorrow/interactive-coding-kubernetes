// jobkind.go holds the workflow → JobKind classifier and the workflow_run
// action/conclusion → JobStatus mapping for the JobStore ingestion path
// (issue #794, Phase 1.2 of docs/notes/job-store.md): a single table mapping
// a workflow path (or display name) to the JobKind it executes, kept
// trivially extensible so repo-level overrides or newly-scoped workflows are
// a table edit with no schema change.
package hub

import (
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// untrackedWorkflowSubstrings lists workflows deliberately outside the
// Phase 1 ingestion scope (docs/notes/job-store.md "Ingestion Scope"):
//
//   - housekeeping/orchestrator glue (agent-sync-prs, agent-chain-issues,
//     agent-automerge): their effects — synced PRs, triggered solve jobs,
//     merged PRs — are already first-class Job/Task rows;
//   - postponed scope (pages, containers): deferred until Phase 1 proves
//     out in production.
//
// A match on any of these (checked before the kind rules) makes the
// workflow untracked: no Job row is ever created for it.
var untrackedWorkflowSubstrings = []string{
	"sync-prs",
	"chain-issues",
	"automerge",
	"pages",
	"containers",
}

// workflowKindRule is one classifier row: the first rule whose match
// substring appears in the normalized workflow path/name base wins.
type workflowKindRule struct {
	match string
	kind  state.JobKind
}

// workflowKindRules is the ordered classifier table for tracked workflows
// (docs/notes/job-store.md "Initial Scope (Phase 1)"): the solve/review/fix/
// audit agent runs, releases, and deploys. Adding a workflow (or a repo-
// level override later) is a new row here — no schema change. "ci" is not a
// rule because "ci" as a substring is too ambiguous; the CI workflow is
// matched by exact file/name below.
var workflowKindRules = []workflowKindRule{
	{"audit", state.JobKindAudit},
	{"solve", state.JobKindSolve},
	{"review", state.JobKindReview},
	{"fix", state.JobKindFix},
	{"release", state.JobKindRelease},
	{"deploy", state.JobKindDeploy},
}

// classifyWorkflowKind maps a workflow_run's workflow path (preferred; the
// ".github/workflows/<file>.yml" path) or display name to the JobKind the
// execution performs. ok is false for empty inputs, the excluded
// housekeeping/postponed workflows (untrackedWorkflowSubstrings), and
// anything outside the tracked table — the caller skips ingestion (no Job
// row) in that case.
func classifyWorkflowKind(workflowPath, workflowName string) (state.JobKind, bool) {
	target := strings.ToLower(strings.TrimSpace(workflowPath))
	if target == "" {
		target = strings.ToLower(strings.TrimSpace(workflowName))
	}
	if target == "" {
		return "", false
	}
	// Reduce a path form to its file name so both the path (".github/
	// workflows/agent-solve-issue.yml") and the bare name ("agent-solve-
	// issue.yml" / "Agent Solve Issue") normalize to the same target.
	if i := strings.LastIndexAny(target, `/\`); i >= 0 {
		target = target[i+1:]
	}
	for _, ex := range untrackedWorkflowSubstrings {
		if strings.Contains(target, ex) {
			return "", false
		}
	}
	// The CI check workflow (ci.yml / display name "CI") is matched exactly:
	// a "ci" substring rule would over-match.
	switch target {
	case "ci.yml", "ci.yaml", "ci":
		return state.JobKindCI, true
	}
	for _, rule := range workflowKindRules {
		if strings.Contains(target, rule.match) {
			return rule.kind, true
		}
	}
	return "", false
}

// workflowRunJobStatus maps a workflow_run webhook's action (falling back to
// the run status when the action is unrecognized) plus the terminal
// conclusion to a JobStatus (docs/notes/job-store.md Phase 1.2):
// requested/queued → queued, in_progress → running, completed → the
// terminal status derived from the conclusion (success → succeeded,
// cancelled/skipped/neutral → cancelled — skipped/neutral are non-failure
// no-op completions such as `if:`-gated runs that GitHub completes in
// under a second, issue #822 — everything else: failure, timed_out, stale,
// action_required → failed). ok is false when neither
// the action nor the status maps to a lifecycle stage (e.g. a payload
// mid-transition): the caller skips the delivery.
func workflowRunJobStatus(action, status, conclusion string) (state.JobStatus, bool) {
	normalized := strings.ToLower(strings.TrimSpace(action))
	if normalized == "" {
		normalized = strings.ToLower(strings.TrimSpace(status))
	}
	switch normalized {
	case "requested", "queued", "waiting":
		return state.JobStatusQueued, true
	case "in_progress":
		return state.JobStatusRunning, true
	case "completed":
		switch strings.ToLower(strings.TrimSpace(conclusion)) {
		case "success":
			return state.JobStatusSucceeded, true
		case "cancelled", "skipped", "neutral":
			return state.JobStatusCancelled, true
		default:
			return state.JobStatusFailed, true
		}
	}
	return "", false
}

// jobStatusIsTerminal reports whether s is one of the terminal Job statuses
// (succeeded, failed, cancelled): the ingestion paths use it to stamp
// ended_at/conclusion without reaching into the store's internals.
func jobStatusIsTerminal(s state.JobStatus) bool {
	switch s {
	case state.JobStatusSucceeded, state.JobStatusFailed, state.JobStatusCancelled:
		return true
	}
	return false
}

// isSessionOutcomeConclusion reports whether c is one of the provisional
// session-derived outcome conclusions ("success"/"failure" — the only values
// enrichArchivedSessionJob derives from a session's exit code and error when
// no verdict is present). It is deliberately disjoint from both the review
// verdict vocabulary (REQUEST_CHANGES, APPROVE, READY, HOLD, …) and the rest
// of the GitHub conclusion vocabulary (cancelled, neutral, skipped,
// timed_out, stale, action_required): on a non-terminal job row a stored
// conclusion of "success"/"failure" can only have come from archive
// enrichment (webhookJobRun only stamps conclusions on terminal deliveries),
// so mergeWorkflowRunJob treats it as provisional and lets the completed
// webhook's authoritative conclusion supersede it. The stale-queued reaper
// (ReapStaleQueuedJobs) relies on the same disjointness to retire such a
// fill to the stale_queued marker instead of preserving it as if it were a
// terminal observation.
func isSessionOutcomeConclusion(c string) bool {
	return c == "success" || c == "failure"
}

// jobStatusRankOf is the hub-side monotonic lifecycle rank of s (queued 0,
// running 1, any terminal 2, unknown -1): the webhook merge advances a job
// only when the incoming status ranks strictly higher (mirroring the store's
// own regression guard, so a merge never trips it).
func jobStatusRankOf(s state.JobStatus) int {
	switch s {
	case state.JobStatusQueued:
		return 0
	case state.JobStatusRunning:
		return 1
	case state.JobStatusSucceeded, state.JobStatusFailed, state.JobStatusCancelled:
		return 2
	default:
		return -1
	}
}
