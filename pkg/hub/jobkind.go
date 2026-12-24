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

// housekeepingVetoSubstrings lists housekeeping/orchestrator glue workflows
// (agent-sync-prs, agent-chain-issues, agent-automerge) whose effects —
// synced PRs, triggered solve jobs, merged PRs — are already first-class
// Job/Task rows. A match (checked before the kind rules) makes the workflow
// untracked unconditionally: a tag-triggered run of one is never release
// evidence either (issue #925).
var housekeepingVetoSubstrings = []string{
	"sync-prs",
	"chain-issues",
	"automerge",
}

// postponedWorkflowSubstrings lists workflows deliberately outside the
// Phase 1 ingestion scope (docs/notes/job-store.md "Ingestion Scope"),
// deferred until Phase 1 proves out in production (issue #925):
// pages (site publishing) and containers (container/image builds). The
// deferral is context-scoped: outside release-tag context these make the
// workflow untracked, but in release-tag context (a "release" trigger, or a
// push whose head ref is a version-style tag) the release-tag catch-all in
// classifyWorkflowKindOnTagRelease classifies the run as JobKindRelease —
// the artifact half of a release cut always leaves Job rows.
var postponedWorkflowSubstrings = []string{
	"pages",
	"containers",
}

// untrackedWorkflowSubstrings is the union of the housekeeping veto and the
// postponed-scope lists: any match makes classifyWorkflowKind return
// ok=false (issue #925).
var untrackedWorkflowSubstrings = append(
	append([]string{}, housekeepingVetoSubstrings...),
	postponedWorkflowSubstrings...,
)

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

// versionTagRef matches a version-style release tag: a "v" immediately
// followed by a digit ("v0.0.74", "v1.2.3-rc1" — not "vnext" or "release").
var versionTagRef = regexp.MustCompile(`^v[0-9]`)

// isReleaseTagContext reports whether a workflow_run delivery ran in
// release-tag context: a "release" trigger event, a "push" whose head ref
// is a version-style tag (on tag-push workflow_run deliveries HeadBranch
// carries the tag name), or a "workflow_dispatch" run whose ref is a
// version-style tag (issue #926: the third way a release gets cut).
// The hub's own dispatch-mode CutRelease dispatches on a branch/commitish
// ref, but since issue #933 it records the cut tag on the queued ledger
// row (ExternalRef.Tag) — so a ref-less dispatch delivery that correlates
// with that row resolves the tag through the JobStore and enters release
// context via this function's workflow_dispatch case. A dispatch payload
// with no usable ref and no correlatable hub-dispatched ledger row stays
// outside release context — the classifier never guesses from timing or
// the workflow name.
// When the delivery corresponds to a hub-dispatched ledger row recorded
// with a release tag, the webhookJobRun call site resolves that tag
// through the JobStore (the classifier stays pure) and passes it in as
// headRef.
//
// Residual gap (issue #926, narrowed by #933): a dispatch cut whose payload
// carries no tag ref and whose hub-dispatched ledger row was never written
// (a JobStore-unconfigured hub, a lost ledger write) or was adopted/linked
// after the delivery cannot be attributed to a release; and generically
// detecting a repo's release workflow (beyond the release.yml/release.yaml
// probe findReleaseWorkflow makes) is out of scope — a cut-path concern, not
// a classification one.
func isReleaseTagContext(triggerEvent, headRef string) bool {
	switch strings.ToLower(strings.TrimSpace(triggerEvent)) {
	case "release":
		return true
	case "push", "workflow_dispatch":
		return versionTagRef.MatchString(strings.TrimSpace(headRef))
	}
	return false
}

// classifyWorkflowKindOnTagRelease layers the release-tag catch-all (issues
// #849, #925) over classifyWorkflowKind for webhookJobRun: classification
// is unchanged except that, in release-tag context (isReleaseTagContext),
// any workflow classifyWorkflowKind did not classify becomes JobKindRelease
// — anything GitHub actually ran for a release tag is release evidence by
// definition, whatever the repo names its workflows (containers.yml,
// publish-sdk.yml, maven.yml, …). The sole exception is the housekeeping
// veto (housekeepingVetoSubstrings): synced PRs, triggered solve jobs, and
// merged PRs are already first-class Job/Task rows, so a tag-triggered run
// of one is never release evidence. Postponed-scope workflows (pages,
// containers) are deliberately not exempt: their deferral is context-
// scoped, so e.g. pages.yml on a version-tag push now leaves a release row
// (site publishing of a release cut is part of the cut). Outside release-
// tag context classifyWorkflowKind's verdict stands unchanged — including
// pages.yml and containers.yml on non-tag pushes staying untracked.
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
	for _, ex := range housekeepingVetoSubstrings {
		if strings.Contains(target, ex) {
			return "", false
		}
	}
	return state.JobKindRelease, true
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
