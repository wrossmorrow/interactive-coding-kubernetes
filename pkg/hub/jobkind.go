// jobkind.go holds the workflow → JobKind classifier and the workflow_run
// action/conclusion → JobStatus mapping for the JobStore ingestion path
// (issue #794, Phase 1.2 of docs/notes/job-store.md): a single table mapping
// a workflow path (or display name) to the JobKind it executes, kept
// trivially extensible so repo-level overrides or newly-scoped workflows are
// a table edit with no schema change.
package hub

import (
	"regexp"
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
// workflow untracked: no Job row is ever created for it — with one
// carve-out (issue #849): in release-tag context (a "release" trigger, or a
// push whose head ref is a version-style tag), a "containers*.yml" workflow
// classifies as JobKindRelease via the tag-trigger carve-out in
// classifyWorkflowKindOnTagRelease, so the container/image builds of a
// release cut leave Job rows. Outside release-tag context (e.g. containers.yml
// on main pushes) the deferral stands.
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

// normalizeWorkflowTarget reduces a workflow_run's workflow path
// (preferred; the ".github/workflows/<file>.yml" path) or display name to
// its normalized comparison target: lowercased, trimmed, and reduced to the
// file name so both the path (".github/workflows/agent-solve-issue.yml")
// and the bare name ("agent-solve-issue.yml" / "Agent Solve Issue")
// normalize to the same target. Returns "" for empty inputs.
func normalizeWorkflowTarget(workflowPath, workflowName string) string {
	target := strings.ToLower(strings.TrimSpace(workflowPath))
	if target == "" {
		target = strings.ToLower(strings.TrimSpace(workflowName))
	}
	if target == "" {
		return ""
	}
	if i := strings.LastIndexAny(target, `/\`); i >= 0 {
		target = target[i+1:]
	}
	return target
}

// classifyWorkflowKind maps a workflow_run's workflow path (preferred; the
// ".github/workflows/<file>.yml" path) or display name to the JobKind the
// execution performs. ok is false for empty inputs, the excluded
// housekeeping/postponed workflows (untrackedWorkflowSubstrings), and
// anything outside the tracked table — the caller skips ingestion (no Job
// row) in that case.
func classifyWorkflowKind(workflowPath, workflowName string) (state.JobKind, bool) {
	target := normalizeWorkflowTarget(workflowPath, workflowName)
	if target == "" {
		return "", false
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

// releaseTagWorkflowPrefixes are the artifact-workflow file-name prefixes
// carved into JobKindRelease in release-tag context only (issue #849):
// containers.yml (container/image builds) is untracked as postponed scope
// and chart.yml (chart publishing) matches no rule at all, yet both trigger
// on tag pushes and are the artifact half of a release cut. Outside
// release-tag context both keep their non-classified status (containers
// untracked, chart dropped) — existing rules and tests hold.
var releaseTagWorkflowPrefixes = []string{"containers", "chart"}

// versionTagRef matches a version-style release tag: a "v" immediately
// followed by a digit ("v0.0.74", "v1.2.3-rc1" — not "vnext" or "release").
var versionTagRef = regexp.MustCompile(`^v[0-9]`)

// isReleaseTagContext reports whether a workflow_run delivery ran in
// release-tag context: a "release" trigger event, or a "push" whose head
// ref is a version-style tag (on tag-push workflow_run deliveries
// HeadBranch carries the tag name).
func isReleaseTagContext(triggerEvent, headRef string) bool {
	switch strings.ToLower(strings.TrimSpace(triggerEvent)) {
	case "release":
		return true
	case "push":
		return versionTagRef.MatchString(strings.TrimSpace(headRef))
	}
	return false
}

// classifyWorkflowKindOnTagRelease layers the issue #849 release-tag
// carve-out over classifyWorkflowKind for webhookJobRun: classification is
// unchanged except that, in release-tag context (isReleaseTagContext), a
// containers*.yml or chart*.yml workflow classifies as JobKindRelease. The
// carve-out is checked after the untracked-substring scan (it goes through
// classifyWorkflowKind first and only fires on its ok=false result), so it
// is explicit: the "containers" untracked entry is the carve-out's own
// deferral, while any other untracked substring (e.g. a hypothetical
// "containers-automerge.yml") still vetoes the carve-out.
func classifyWorkflowKindOnTagRelease(workflowPath, workflowName, triggerEvent, headRef string) (state.JobKind, bool) {
	if kind, ok := classifyWorkflowKind(workflowPath, workflowName); ok {
		return kind, true
	}
	if !isReleaseTagContext(triggerEvent, headRef) {
		return "", false
	}
	target := normalizeWorkflowTarget(workflowPath, workflowName)
	if target == "" {
		return "", false
	}
	for _, prefix := range releaseTagWorkflowPrefixes {
		if !strings.HasPrefix(target, prefix) {
			continue
		}
		for _, ex := range untrackedWorkflowSubstrings {
			if ex == prefix {
				continue // the carve-out's own deferral ("containers" only)
			}
			if strings.Contains(target, ex) {
				return "", false
			}
		}
		return state.JobKindRelease, true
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
