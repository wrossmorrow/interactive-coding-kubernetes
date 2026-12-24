// jobs.go holds the JobStore ingestion path (issue #794, Phase 1.2 of
// docs/notes/job-store.md): the two existing write paths — workflow_run
// webhooks and /internal/archive ingests — persisted as provider-agnostic
// Job rows via JobStore.UpsertByExternalRef. A nil JobStore (local DirStore /
// dev mode) is the fail-open unconfigured path: both paths proceed unchanged
// with zero regressions.
package hub

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// webhookJobRun ingests one workflow_run delivery into the JobStore: the
// job row is keyed on the provider natural key (github_actions, repo, run
// id, attempt), so duplicate GitHub redeliveries upsert idempotently and
// re-run attempts (which reuse the run id while incrementing run_attempt)
// each own an immutable row. TaskID resolution is best-effort through the
// bot/issue-<N> head-branch stitch; the monotonic status guard is enforced
// by the store (mergeWorkflowRunJob only advances forward). Fail-open: a
// nil JobStore, an unclassified workflow, or a store error never affects
// the webhook acknowledgment or the board write-through.
func (w *TaskWatcher) webhookJobRun(ctx context.Context, wr *GitHubWebhookWorkflowRun) {
	if wr == nil || w.hub == nil || w.hub.jobs == nil {
		return // fail-open: JobStore unconfigured (local DirStore / dev mode)
	}
	// classifyWorkflowKindOnTagRelease adds the issue #925 catch-all
	// (widening the issue #849 containers*/chart* carve-out): in
	// release-tag context (a "release" trigger, or a push/dispatch whose head
	// ref is a version-style tag) any non-housekeeping workflow a tag fired
	// classifies as JobKindRelease; everywhere else classification is
	// unchanged (containers/pages stay untracked on non-tag pushes).
	//
	// Issue #926: a workflow_dispatch delivery whose payload carries no
	// usable ref can still be release context when it corresponds to a
	// hub-dispatched ledger row recorded with a version-style tag. Issue
	// #933: the same candidate scan also feeds placeholder adoption — a
	// single matching run-id-less queued row plus the identifying evidence
	// gated by dispatchAdoptionCandidate (issue #945) means this delivery's
	// run IS that row's execution, so its run id gets stamped onto the
	// placeholder and the deliveries upsert one row. The classifier stays
	// pure (event/ref in, kind out), so both correlations are resolved here
	// as store lookups: the resolved ref is passed into the classifier as
	// the head ref, and the delivery's own run creation time bounds the
	// candidate window (see dispatchLedgerCandidates).
	repo := strings.TrimSpace(wr.Repo.FullName)
	headRef := strings.TrimSpace(wr.HeadBranch)
	var dispatchCands []state.Job
	var delivered time.Time
	if repo != "" && strings.EqualFold(strings.TrimSpace(wr.Event), "workflow_dispatch") {
		if ts := strings.TrimSpace(wr.CreatedAt); ts != "" {
			delivered, _ = time.Parse(time.RFC3339, ts) // unparseable → no time bound
		}
		dispatchCands = dispatchLedgerCandidates(ctx, w.hub.jobs, repo, wr.Path, wr.Name, delivered, headRef)
		if headRef == "" {
			if ref := dispatchRecordedTagRef(dispatchCands); ref != "" {
				headRef = ref
			}
		}
	}
	kind, ok := classifyWorkflowKindOnTagRelease(wr.Path, wr.Name, wr.Event, headRef)
	if !ok {
		return // housekeeping glue / postponed scope: no Job row
	}
	if repo == "" || wr.ID <= 0 {
		return
	}
	status, ok := workflowRunJobStatus(wr.Action, wr.Status, wr.Conclusion)
	if !ok {
		return
	}
	attempt := wr.RunAttempt
	if attempt < 1 {
		attempt = 1 // GitHub always sends run_attempt; defend against absent
	}
	// A gated no-op run — GitHub completes an `if:`-gated workflow in under
	// a second with conclusion "skipped" (issue #822) — never did any work:
	// when no earlier lifecycle delivery was ingested for this natural key,
	// the delivery is dropped instead of creating a noise row. When a row
	// already exists (a queued placeholder or an earlier in_progress
	// delivery), the skipped completion upserts as cancelled (the non-
	// failure terminal status workflowRunJobStatus maps skipped to), never
	// failed. Both halves of that decision live in mergeWorkflowRunJob and
	// run inside the store's upsert critical section, so a skipped
	// completion racing its queued placeholder can never observe a missing
	// row and lose the terminal observation to a racy lookup. One residual
	// window stays (issue #831, accepted): if GitHub delivers the
	// completed/skipped delivery *before* the requested/queued delivery for
	// the same run (out-of-order webhook delivery), the skipped completion
	// is vetoed with no row to lose, and the later requested delivery then
	// inserts a queued row no future delivery will ever terminate — the
	// stale-queued reaper (ReapStaleQueuedJobs below) reclaims such rows
	// once they outlive the grace window.
	now := time.Now().UTC()
	workflow := strings.TrimSpace(wr.Path)
	if workflow == "" {
		workflow = strings.TrimSpace(wr.Name)
	}
	job := &state.Job{
		Repo:   repo,
		Kind:   kind,
		Status: status,
		ExternalRef: &state.JobExternalRef{
			Provider: string(state.JobProviderGitHubActions),
			RunID:    strconv.FormatInt(wr.ID, 10),
			Attempt:  attempt,
			Workflow: workflow,
			URL:      strings.TrimSpace(wr.HTMLURL),
			HeadSHA:  strings.TrimSpace(wr.HeadSHA),
			// Ref carries the run's git ref: the tag name on tag-triggered
			// runs (workflow_run head_branch carries it), the dispatched ref
			// on dispatch deliveries, or — on a ref-less dispatch delivery
			// correlated with a hub-dispatched ledger row (issue #926) — that
			// row's recorded ref, so webhook rows and dispatched ledger rows
			// read the same way; the branch name elsewhere. It is the per-tag
			// attribution the release watch counts (issue #927).
			Ref: headRef,
		},
	}
	if status != state.JobStatusQueued {
		started := now
		job.StartedAt = &started
	}
	if jobStatusIsTerminal(status) {
		ended := now
		job.EndedAt = &ended
		job.Conclusion = strings.TrimSpace(wr.Conclusion)
	}
	if id, ok := w.resolveJobTaskID(ctx, repo, wr.HeadBranch); ok && id != "" {
		job.TaskID = id
	}
	// Placeholder adoption (issues #933/#945): a single outstanding queued,
	// run-id-less placeholder for this repo+workflow (see
	// dispatchLedgerCandidates — a delivery on a different ref is already
	// excluded there) is adopted only when the delivery carries evidence
	// that identifies its run: matching head-sha when both sides have one,
	// and the row committed within dispatchCorrelationSkew of the run's
	// creation time (an older row is an earlier dispatch of the same
	// workflow+ref — a manual re-cut of a cut tag). Two or more candidates,
	// or contradicting evidence, leave the placeholder unadopted and are
	// logged the way dispatchRecordedTagRef's ambiguity path stays
	// unclassified (issue #945) — a mis-attributed adoption is wrong
	// evidence for a cut's tag-scoped release watch, so adoption never
	// guesses. The adopted row records the delivery timestamp
	// (ExternalRef.AdoptedAt) alongside the run id, so a mis-attribution is
	// diagnosable after the fact. Fail-open: an adoption error is logged
	// and the unchanged webhook upsert proceeds.
	if len(dispatchCands) > 0 {
		if cand, ok, refuse := dispatchAdoptionCandidate(dispatchCands, wr, delivered); ok {
			if err := adoptDispatchPlaceholder(ctx, w.hub.jobs, cand, wr, delivered); err != nil && !errors.Is(err, state.ErrJobNotFound) {
				log.Printf("job ingest: dispatch placeholder adoption for %s run %d: %v", repo, wr.ID, err)
			}
		} else if refuse != "" {
			log.Printf("job ingest: dispatch placeholder adoption refused for %s run %d: %s", repo, wr.ID, refuse)
		}
	}
	if _, err := w.hub.jobs.UpsertByExternalRef(ctx, job, mergeWorkflowRunJob); err != nil {
		if errors.Is(err, state.ErrJobCreateVetoed) {
			return // gated no-op dropped inside the upsert's critical section (issue #822)
		}
		log.Printf("job ingest: upsert workflow run %s run %s attempt %d: %v", repo, job.ExternalRef.RunID, attempt, err)
	}
}

// mergeWorkflowRunJob folds an incoming workflow_run delivery into the
// stored job for the same natural key: the status only advances (the first
// terminal observation wins — the store's monotonic guard rejects any
// regression, and a repeated identical delivery is an idempotent no-op;
// the one exception is a provisional reaper cancellation, which any later
// lifecycle delivery re-opens — see the re-open path below), timestamps
// keep their first observation, and metadata fields are filled from
// whichever payload carries them. The one field with precedence rules
// is Conclusion: see the merge block below. On the create path (existing
// nil — the delivery is the first observation for the natural key) merge
// decides whether the row is created at all: a terminal skipped completion
// (the gated-no-op case, issue #822) vetoes creation with
// state.ErrJobCreateVetoed, and any other delivery inserts the incoming
// job unchanged.
func mergeWorkflowRunJob(existing, incoming *state.Job) (*state.Job, error) {
	if existing == nil {
		// Create path, inside the store's upsert critical section (issue #822
		// review): a completed/skipped delivery is the gated no-op that
		// never did any work — veto the insert instead of writing a noise
		// row. The decision is atomic with the upsert, so a skipped
		// completion interleaved with its queued/in_progress placeholder
		// either finds the committed row (cancelling it above) or vetoes with
		// no row to lose the terminal observation against. Residual window
		// (issue #831, accepted): an out-of-order webhook that delivers the
		// skipped completion before the requested delivery vetoes it with no
		// row, and the later requested delivery inserts a queued row that no
		// future delivery will ever terminate — the stale-queued reaper
		// (ReapStaleQueuedJobs below) reclaims such phantom rows.
		if incoming.Status == state.JobStatusCancelled &&
			strings.EqualFold(strings.TrimSpace(incoming.Conclusion), "skipped") {
			return nil, state.ErrJobCreateVetoed
		}
		return incoming, nil
	}
	out := *existing
	// The stored status before this delivery merges in: a non-terminal stored
	// status with a non-empty conclusion means the conclusion came from
	// archive enrichment (webhookJobRun only stamps conclusions on terminal
	// deliveries), so it is session-derived and subject to the precedence
	// rule below.
	storedStatus := existing.Status
	if state.JobIsStaleReaped(existing) {
		// Re-open path (issue #831 review): the stored row carries the
		// stale_queued marker — a provisional cancellation whose real outcome
		// was never delivered (verdict-preserved reaper cancellations never
		// reach here: the marker is the sole provenance of provisionalness,
		// see state.JobIsStaleReaped) — so this lifecycle delivery supersedes
		// it: the status follows the delivery (the store's monotonic guard is
		// lifted for reaped rows; see state.UpsertByExternalRef), ended_at
		// tracks the delivery — cleared while the run is open again, otherwise
		// the delivery's own end stamp — and the marker is retired in favour
		// of the delivery's conclusion (a non-terminal delivery leaves it
		// empty so enrichment / the terminal webhook can re-derive it).
		out.Status = incoming.Status
		out.EndedAt = incoming.EndedAt
		out.Conclusion = incoming.Conclusion
	} else {
		if jobStatusRankOf(incoming.Status) > jobStatusRankOf(existing.Status) {
			out.Status = incoming.Status
		}
		if out.EndedAt == nil {
			out.EndedAt = incoming.EndedAt
		}
		// Conclusion precedence (issue #794 review): the archive normally lands
		// BEFORE the completed workflow_run webhook fires (agentrunner uploads at
		// the end of the agent step, ahead of the run's remaining steps), so a
		// non-terminal row usually carries a conclusion already stamped by
		// enrichArchivedSessionJob. When the incoming delivery carries a
		// conclusion (terminal webhooks only), it wins over that session-derived
		// fill — a provisional session outcome ("success"/"failure" derived from
		// the session's exit code/error) is not the workflow's authoritative
		// outcome (a post-archive step failure or a concurrency cancellation
		// would otherwise be discarded forever) — while a session verdict stays
		// authoritative over the workflow conclusion. Conclusions already
		// recorded on a terminal row (first terminal observation wins) and every
		// non-outcome stored value are never overwritten.
		if incoming.Conclusion != "" {
			if out.Conclusion == "" || (!jobStatusIsTerminal(storedStatus) && isSessionOutcomeConclusion(out.Conclusion)) {
				out.Conclusion = incoming.Conclusion
			}
		}
	}
	if out.StartedAt == nil {
		out.StartedAt = incoming.StartedAt
	}
	if out.SessionID == "" {
		out.SessionID = incoming.SessionID
	}
	if out.TaskID == "" {
		out.TaskID = incoming.TaskID
	}
	if out.Kind == "" {
		out.Kind = incoming.Kind
	}
	if out.ExternalRef != nil && incoming.ExternalRef != nil {
		ref := *out.ExternalRef
		if ref.URL == "" {
			ref.URL = incoming.ExternalRef.URL
		}
		if ref.HeadSHA == "" {
			ref.HeadSHA = incoming.ExternalRef.HeadSHA
		}
		if ref.Ref == "" {
			ref.Ref = incoming.ExternalRef.Ref // issue #926: fill the trigger ref like the other metadata fields
		}
		if ref.Tag == "" {
			ref.Tag = incoming.ExternalRef.Tag // issue #933: fill the dispatch-cut tag like the other metadata fields
		}
		out.ExternalRef = &ref
	}
	return &out, nil
}

// dispatchCorrelationSkew bounds how far ahead of the delivery's run
// creation time a candidate ledger row's created_at may sit (issue #926
// review): the hub commits the ledger row after Dispatch's 204, so a fast
// run can have the row land just after the run was created, and small clock
// skew between the hub and GitHub adds to that. A row committed beyond this
// lookahead belongs to a later dispatch — a second cut minutes later — and
// never corroborates this run's parent.
const dispatchCorrelationSkew = 2 * time.Minute

// dispatchLedgerCandidates returns the hub-dispatched queued ledger rows
// (run-id-less — Dispatch's 204 answer leaves them without a run id) in
// repo that a workflow_dispatch delivery could correspond to: rows whose
// recorded workflow normalizes to the same target as the delivery's path
// (preferred) or name, whose created_at is not committed past the delivery's
// run creation time plus dispatchCorrelationSkew (an unparseable or absent
// delivery time lifts the bound), and — when the delivery carries a
// non-empty ref — whose recorded Ref does not contradict it.
//
// The workflow match is mandatory (issue #933 review): both sides must
// normalize to a non-empty, equal target — a name-only or path-less
// delivery can never pin an arbitrary outstanding queued version-ref row
// in the repo. The ref-match filter (issue #933 re-review) closes the
// cross-attribution edge: hub dispatches always deliver on the dispatch
// ref the ledger row recorded, so a delivery on a *different* recorded ref
// belongs to an unrelated dispatch of the same workflow (an operator
// hotfix from the GitHub UI, no ledger row) and must never adopt or pin a
// placeholder. A row with no recorded Ref (written before the ref was
// captured) is not contradicted by anything and stays a candidate. The
// candidates are the shared raw material for the tag-ref correlation
// (dispatchRecordedTagRef) and the placeholder adoption
// (dispatchAdoptionCandidate/adoptDispatchPlaceholder); the ambiguity and
// evidence policy is theirs to decide.
func dispatchLedgerCandidates(ctx context.Context, jobs state.JobStore, repo, workflowPath, workflowName string, delivered time.Time, deliveryRef string) []state.Job {
	if jobs == nil || repo == "" {
		return nil
	}
	want := normalizeWorkflowTarget(workflowPath, workflowName)
	if want == "" {
		return nil // no workflow identity on the delivery: never guess a parent
	}
	rows, err := jobs.ListJobsByRepo(ctx, repo, 50)
	if err != nil {
		log.Printf("job ingest: dispatch-ledger candidate lookup for %s: %v", repo, err)
		return nil
	}
	var out []state.Job
	for _, j := range rows {
		if j.ExternalRef == nil || j.ExternalRef.RunID != "" || j.Status != state.JobStatusQueued {
			continue // only the run-id-less queued rows Dispatch leaves behind qualify
		}
		got := normalizeWorkflowTarget(j.ExternalRef.Workflow, "")
		if got == "" || got != want {
			continue // a different (or unnamed) workflow's dispatch row is not this run's parent
		}
		if deliveryRef != "" {
			if recRef := strings.TrimSpace(j.ExternalRef.Ref); recRef != "" && recRef != deliveryRef {
				continue // delivered on a different ref: an unrelated dispatch, not this row's run
			}
		}
		if !delivered.IsZero() && !j.CreatedAt.IsZero() &&
			j.CreatedAt.After(delivered.Add(dispatchCorrelationSkew)) {
			continue // committed after this run existed: a later dispatch, not its parent
		}
		out = append(out, j)
	}
	return out
}

// dispatchRecordedTagRef resolves the release-tag ref of a hub-dispatched
// ledger row for a workflow_dispatch delivery whose payload carries no
// usable ref (issue #926): the candidate row's recorded Tag (issue #933 —
// dispatch cuts record req.TagName there while Ref keeps the dispatch
// ref), falling back to a version-style recorded Ref for rows written
// before Tag existed.
//
// One guard keeps a mis-correlation from mis-attributing a cut (review of
// #931): when multiple candidate rows resolve to *different* version-style
// refs, the delivery stays unclassified ("") rather than being pinned
// newest-wins to one of them — two outstanding queued rows for the same
// repo+workflow are indistinguishable, and the resolved ref is
// authoritative for both the classification and the row's Ref
// (fill-if-empty, never healed).
//
// Returns "" when the correlation does not resolve to a single ref (the
// delivery then stays unclassified, never guessed).
func dispatchRecordedTagRef(cands []state.Job) string {
	resolved := ""
	for _, j := range cands {
		ref := strings.TrimSpace(j.ExternalRef.Tag)
		if ref == "" {
			ref = strings.TrimSpace(j.ExternalRef.Ref) // rows written before Tag (issue #926)
		}
		if !versionTagRef.MatchString(ref) {
			continue
		}
		if resolved != "" && resolved != ref {
			return "" // ambiguous: two candidate rows pin the run to different cuts
		}
		resolved = ref
	}
	return resolved
}

// dispatchAdoptionCandidate selects the single placeholder a
// workflow_dispatch delivery may adopt (issue #945). A bare "exactly one
// candidate" heuristic mis-attributes two dispatches of the same
// workflow+ref: a manual re-cut or hot-fix of a cut tag from the GitHub UI
// delivers on the cut's own ref and would stamp its run onto the cut's
// placeholder. Adoption therefore requires evidence that identifies the
// run:
//
//   - exactly one candidate (two or more outstanding placeholders for the
//     same repo+workflow are indistinguishable — the adoption stays
//     refused, logged like dispatchRecordedTagRef's ambiguity path);
//   - head-sha agreement when both sides carry one — the signal that
//     cannot collide between two dispatches of the same workflow+ref;
//   - the candidate committed within dispatchCorrelationSkew of the run's
//     creation time: a row recorded more than the skew BEFORE the run
//     existed belongs to an earlier dispatch (a manual re-cut minutes or
//     hours after the original cut), never to this run.
//
// Returns the chosen candidate (ok=true), or ok=false plus a human-readable
// refusal reason for the caller to log ("" when there are no candidates at
// all — ordinary traffic, nothing to report). Residual window (accepted,
// issue #945): hub-dispatched cut placeholders never record a head-sha (no
// Dispatch call site sets JobSpec.HeadSHA), so the sha gate has no
// candidate-side evidence in the ordinary cut scenario and can refuse
// nothing there; a same-workflow+ref re-dispatch delivered within
// dispatchCorrelationSkew of the placeholder's commit is
// indistinguishable and still adopts. The skew bound (applied via the
// delivery's created_at, which GitHub always sends on workflow_run) only
// refuses re-dispatches further from the placeholder's commit time than
// the skew.
func dispatchAdoptionCandidate(cands []state.Job, wr *GitHubWebhookWorkflowRun, delivered time.Time) (state.Job, bool, string) {
	if len(cands) == 0 {
		return state.Job{}, false, ""
	}
	if len(cands) > 1 {
		return state.Job{}, false, fmt.Sprintf("%d outstanding placeholders match the delivery (ambiguity stays unadopted)", len(cands))
	}
	cand := cands[0]
	deliverySHA := strings.ToLower(strings.TrimSpace(wr.HeadSHA))
	candSHA := strings.ToLower(strings.TrimSpace(cand.ExternalRef.HeadSHA))
	if deliverySHA != "" && candSHA != "" && deliverySHA != candSHA {
		return state.Job{}, false, fmt.Sprintf("placeholder %s recorded head-sha %q, contradicted by the delivery's %q", cand.ID, candSHA, deliverySHA)
	}
	if !delivered.IsZero() && !cand.CreatedAt.IsZero() &&
		cand.CreatedAt.Before(delivered.Add(-dispatchCorrelationSkew)) {
		return state.Job{}, false, fmt.Sprintf("placeholder %s was committed more than %s before the run was created (an earlier dispatch of the same workflow+ref)", cand.ID, dispatchCorrelationSkew)
	}
	return cand, true, ""
}

// adoptDispatchPlaceholder links a run-id-less dispatch placeholder to its
// GitHub run (issues #933/#945): the delivery that passed
// dispatchAdoptionCandidate's evidence gate stamps its run id onto the
// placeholder, so it and every later delivery upsert that one row through
// the natural key (github_actions, repo, run_id, attempt) instead of
// creating a separate webhook row beside a phantom the stale-queued reaper
// eventually claims. The delivery's run creation time (delivered; the wall
// clock when the payload carried none) is recorded on the row as
// ExternalRef.AdoptedAt so a mis-attributed adoption is diagnosable after
// the fact instead of looking like a clean cut. A placeholder already
// carrying a run id (a concurrent adoption won the race) is an error,
// returned fail-open for the caller to log. The row's status, timestamps,
// and dispatch-recorded metadata (TaskID, Ref, Tag) are left untouched: the
// webhook upsert's merge folds the delivery in.
func adoptDispatchPlaceholder(ctx context.Context, jobs state.JobStore, cand state.Job, wr *GitHubWebhookWorkflowRun, delivered time.Time) error {
	workflow := strings.TrimSpace(wr.Path)
	if workflow == "" {
		workflow = strings.TrimSpace(wr.Name)
	}
	runID := strconv.FormatInt(wr.ID, 10)
	adoptedAt := delivered
	if adoptedAt.IsZero() {
		adoptedAt = time.Now().UTC()
	}
	adoptedAtStamp := adoptedAt.UTC().Format(time.RFC3339)
	_, err := jobs.UpdateJob(ctx, cand.ID, func(job *state.Job) (*state.Job, error) {
		if job.ExternalRef == nil {
			job.ExternalRef = &state.JobExternalRef{Provider: string(state.JobProviderGitHubActions)}
		}
		if job.ExternalRef.RunID != "" {
			return nil, fmt.Errorf("job %s already carries run %s", job.ID, job.ExternalRef.RunID)
		}
		job.ExternalRef.RunID = runID
		job.ExternalRef.AdoptedAt = adoptedAtStamp
		if strings.TrimSpace(job.ExternalRef.Workflow) == "" {
			job.ExternalRef.Workflow = workflow
		}
		return job, nil
	})
	return err
}

// resolveJobTaskID stitches a workflow run's head branch to its Task through
// the bot/issue-<N> convention and the (repo, issue) task reverse lookup the
// PR lifecycle shares (resolveTaskForPR). A run whose head branch does not
// stitch (a solve dispatch runs on the default branch) resolves to no task —
// the archive-enrich path stamps TaskID from the session linkage instead.
func (w *TaskWatcher) resolveJobTaskID(ctx context.Context, repo, headBranch string) (string, bool) {
	if w.hub == nil || w.hub.tasks == nil {
		return "", false
	}
	m := branchIssueRegex.FindStringSubmatch(strings.TrimSpace(headBranch))
	if m == nil {
		return "", false
	}
	number, err := strconv.Atoi(m[1])
	if err != nil || number <= 0 {
		return "", false
	}
	task, terr := w.hub.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, number)
	if terr != nil {
		if !errors.Is(terr, state.ErrTaskNotFound) {
			log.Printf("job ingest: lookup task for %s issue #%d: %v", repo, number, terr)
		}
		return "", false
	}
	return task.ID, true
}

// runAttemptLookup maps sessions.Metadata.RunAttempt to the attempt argument
// of JobStore.LookupByExternalRef: the session's exact attempt (>= 1) when
// known, otherwise 0 so the lookup falls back to the run's latest attempt
// (fail-open for sessions archived before run_attempt existed).
func runAttemptLookup(meta *sessions.Metadata) int {
	if meta == nil || meta.RunAttempt < 1 {
		return 0
	}
	return meta.RunAttempt
}

// enrichArchivedSessionJob stamps the workflow-run job row for an archived
// session (issue #794): when the session's run_id matches a JobStore row
// (github_actions, the session's exact run_attempt when known, otherwise the
// latest attempt — see runAttemptLookup), the session linkage (SessionID,
// TaskID), the bottom-line verdict (Conclusion), the failure reason (Error,
// from meta.Error), and the human-readable outcome summary (Summary, parsed
// from the archived transcript's final structured agent response — see
// agentResponseSummary, issue #825) are recorded on the matching Job. Best-
// effort and fail-open: a nil store, a missing run id/repo, no matching row,
// or an unreadable/non-structured transcript leave the archive path
// unchanged; stored values are only filled when empty. A verdict
// (meta.Verdict) is authoritative against later webhook conclusions;
// a derived success/failure outcome is provisional and is superseded when
// the completed workflow_run webhook lands (see mergeWorkflowRunJob).
func (s *Server) enrichArchivedSessionJob(ctx context.Context, meta *sessions.Metadata) {
	if s == nil || s.jobs == nil || meta == nil {
		return
	}
	runID := strings.TrimSpace(meta.RunID)
	repo := strings.TrimSpace(meta.Repo)
	if runID == "" || repo == "" {
		return
	}
	job, err := s.jobs.LookupByExternalRef(ctx, string(state.JobProviderGitHubActions), repo, runID, runAttemptLookup(meta))
	if err != nil {
		if !errors.Is(err, state.ErrJobNotFound) {
			log.Printf("job ingest: lookup job for session %s run %s: %v", meta.SessionID, runID, err)
		}
		return
	}
	conclusion := strings.TrimSpace(meta.Verdict)
	if conclusion == "" {
		switch {
		case meta.ExitCode != 0 || strings.TrimSpace(meta.Error) != "":
			conclusion = "failure"
		default:
			conclusion = "success"
		}
	}
	jobError := strings.TrimSpace(meta.Error)
	// The transcript read is the expensive part of enrichment (full bundle
	// gunzip), and the update below fills Summary only when empty: skip the
	// read entirely when the row already carries a summary (e.g. a re-archive
	// with a metadata-only flush), so the result is never discarded.
	jobSummary := ""
	if job.Summary == "" {
		jobSummary = archivedAgentSummary(ctx, s.store, strings.TrimSpace(meta.SessionID))
	}
	taskID := strings.TrimSpace(meta.TaskID)
	sessionID := strings.TrimSpace(meta.SessionID)
	if _, uerr := s.jobs.UpdateJob(ctx, job.ID, func(j *state.Job) (*state.Job, error) {
		if j.SessionID == "" {
			j.SessionID = sessionID
		}
		if j.TaskID == "" {
			j.TaskID = taskID
		}
		// Fill only when empty: in the abnormal ordering where a terminal
		// webhook delivery landed before the archive, GitHub's conclusion is
		// kept (the merge-side precedence in mergeWorkflowRunJob handles the
		// normal ordering — archive first, completed webhook after — where the
		// webhook supersedes a provisional session outcome but never a verdict).
		if j.Conclusion == "" {
			j.Conclusion = conclusion
		}
		if j.Error == "" {
			j.Error = jobError
		}
		if j.Summary == "" {
			j.Summary = jobSummary
		}
		return j, nil
	}); uerr != nil {
		log.Printf("job ingest: enrich job %s for session %s: %v", job.ID, sessionID, uerr)
	}
}

// jobMaxSummaryBytes caps the human-readable summary parsed out of an
// archived transcript before it lands on Job.Summary (issue #825). The cap
// is applied on a rune boundary (capOnRuneBoundary, pkg/hub/ingest.go).
const jobMaxSummaryBytes = 2 << 10

// archivedAgentSummary reads the archived session's transcript from the
// session store and returns the human-readable summary of its final
// structured agent response (see agentResponseSummary). Strictly fail-open:
// a missing session id, an unreadable transcript (missing parts, gunzip
// failure), or a final assistant message that is not a structured agent
// response all yield "" — the caller leaves Job.Summary empty and the
// archive response is unaffected.
func archivedAgentSummary(ctx context.Context, store sessions.Store, sessionID string) string {
	if store == nil || sessionID == "" {
		return ""
	}
	msgs, err := sessions.ReadTranscript(ctx, store, sessionID)
	if err != nil {
		log.Printf("job ingest: read transcript for session %s: %v", sessionID, err)
		return ""
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		role, _ := msgs[i]["role"].(string)
		if role != "assistant" {
			continue
		}
		if txt := strings.TrimSpace(extractMessageText(msgs[i])); txt != "" {
			return agentResponseSummary(txt)
		}
	}
	return ""
}

// agentResponseSummary extracts the human-readable bottom line from an
// agent's final response text (issue #825): the first JSON object in the
// text — bare or inside a fenced ```json block — is accepted when it carries
// a "summary" string alongside either a "verdict" (review sessions) or a
// "status" (author/solve sessions) key. Anything else (no JSON object,
// unparseable JSON, no "summary", or no verdict/status key) returns "":
// callers must stay fail-open.
func agentResponseSummary(text string) string {
	start := strings.IndexByte(text, '{')
	if start < 0 {
		return ""
	}
	var obj map[string]any
	dec := json.NewDecoder(strings.NewReader(text[start:]))
	if err := dec.Decode(&obj); err != nil {
		return ""
	}
	summary, _ := obj["summary"].(string)
	summary = strings.TrimSpace(summary)
	if summary == "" {
		return ""
	}
	if _, ok := obj["verdict"]; !ok {
		if _, ok = obj["status"]; !ok {
			return ""
		}
	}
	return capOnRuneBoundary(summary, jobMaxSummaryBytes)
}

// ---------- Board run-set reads (issue #796, Phase 2.2) ----------

// jobStoreRunsLimit bounds the JobStore scan the board watcher performs for
// one merge commit's run set (ListJobsByRepo requires a positive limit; the
// window comfortably covers the per-commit push runs a board card renders).
const jobStoreRunsLimit = 500

// jobStoreActionsRuns resolves the board's run-set view for one commit's
// head SHA from the JobStore (issue #796): when a GitHub Actions job row for
// the repo carries the SHA, the watcher can render the card's main-build
// state without a FetchActionsRuns REST poll. It reports ok=false when the
// JobStore is unconfigured (dev/local mode), the store errors, or no row for
// the repo covers the SHA — every miss falls open to the REST poller so
// repos without webhook coverage keep their existing behavior.
func (w *TaskWatcher) jobStoreActionsRuns(ctx context.Context, repo, sha string) ([]ActionsRunInfo, bool) {
	if w == nil || w.hub == nil || w.hub.jobs == nil {
		return nil, false
	}
	jobs, err := w.hub.jobs.ListJobsByRepo(ctx, repo, jobStoreRunsLimit)
	if err != nil {
		log.Printf("board: JobStore run lookup %s#%s: %v; falling back to REST", repo, sha, err)
		return nil, false
	}
	return jobRunsForSHA(jobs, sha)
}

// jobRunsForSHA projects JobStore rows into the board's []ActionsRunInfo
// view of the runs on sha (case-insensitive HeadSHA match), or ok=false when
// no row covers it. GitHub Actions reuses one run_id across re-runs while
// incrementing run_attempt, so each run contributes only its highest-attempt
// row — mirroring the REST list, where a re-run replaces the earlier record.
//
// The run set is restricted to CI-kind rows (issue #804 review): the REST
// path this replaces (FetchActionsRuns) filters event=push, whose run set at
// a merge commit is the CI workflow. The Job ledger carries no event field,
// so every classified kind at the same SHA would over-match — a
// workflow_dispatch agent-solve/agent-review run stamping the default-branch
// HEAD right after the merge has head_sha == the merge commit and would flip
// the card's main-build indicator on an unrelated run.
func jobRunsForSHA(jobs []state.Job, sha string) ([]ActionsRunInfo, bool) {
	sha = strings.ToLower(strings.TrimSpace(sha))
	if sha == "" {
		return nil, false
	}
	out := make([]ActionsRunInfo, 0, len(jobs))
	idxOf := map[string]int{}     // run id → index into out
	attemptOf := map[string]int{} // run id → highest attempt seen
	for _, j := range jobs {
		if j.Kind != state.JobKindCI {
			continue
		}
		ref := j.ExternalRef
		if ref == nil || ref.Provider != string(state.JobProviderGitHubActions) {
			continue
		}
		if strings.ToLower(strings.TrimSpace(ref.HeadSHA)) != sha {
			continue
		}
		runID := strings.TrimSpace(ref.RunID)
		if runID == "" {
			continue
		}
		workflow := strings.TrimSpace(ref.Workflow)
		info := ActionsRunInfo{
			Status:     jobRunBoardStatus(j.Status),
			Conclusion: jobRunBoardConclusion(j.Status),
			HTMLURL:    strings.TrimSpace(ref.URL),
			CreatedAt:  j.CreatedAt.UTC().Format(time.RFC3339),
			Attempt:    j.ExternalRef.Attempt,
		}
		// Thread the immutable per-attempt key (run id) so a webhook re-run
		// delivery (same run record, incremented run_attempt) can supersede a
		// cached completed verdict projected from this JobStore path.
		if id, err := strconv.ParseInt(runID, 10, 64); err == nil {
			info.RunID = id
		}
		if strings.Contains(workflow, "/") {
			info.Path = workflow
		} else {
			info.Name = workflow
		}
		if idx, seen := idxOf[runID]; seen {
			if j.ExternalRef.Attempt >= attemptOf[runID] {
				out[idx] = info // a newer (or equal) attempt supersedes the row
				attemptOf[runID] = j.ExternalRef.Attempt
			}
			continue
		}
		idxOf[runID] = len(out)
		attemptOf[runID] = j.ExternalRef.Attempt
		out = append(out, info)
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// jobRunBoardStatus maps a Job lifecycle status onto the GitHub Actions run
// status vocabulary the board's aggregatePushRuns consumes.
func jobRunBoardStatus(s state.JobStatus) string {
	switch s {
	case state.JobStatusRunning:
		return "in_progress"
	case state.JobStatusSucceeded, state.JobStatusFailed, state.JobStatusCancelled:
		return "completed"
	default: // queued
		return "queued"
	}
}

// jobRunBoardConclusion maps a terminal Job status onto the run conclusion
// vocabulary (failingRunConclusion). Non-terminal statuses carry no
// conclusion — the stored verdict/conclusion field is execution metadata,
// not the run's own conclusion.
func jobRunBoardConclusion(s state.JobStatus) string {
	switch s {
	case state.JobStatusSucceeded:
		return "success"
	case state.JobStatusFailed:
		return "failure"
	case state.JobStatusCancelled:
		return "cancelled"
	default:
		return ""
	}
}

// ---------- Stale queued-job reaper (issue #831) ----------

const (
	// jobStaleQueuedGrace is how long a Job may stay queued without any
	// lifecycle observation (in_progress/completed delivery or archive
	// enrichment) before the reaper cancels it. Comfortably longer than any
	// legitimate GitHub Actions queue delay, so a live run is never reaped.
	jobStaleQueuedGrace = 30 * time.Minute
	// jobStaleQueuedInterval is the reaper sweep cadence.
	jobStaleQueuedInterval = 5 * time.Minute
	// jobStaleQueuedLimit bounds one reaper sweep: at most this many rows
	// are cancelled per pass (the remainder ages into the next sweep).
	jobStaleQueuedLimit = 200
	// jobStaleQueuedConclusion distinguishes reaper cancellations from
	// webhook/archive-driven terminal outcomes on read surfaces. Shared with
	// the store (state.JobConclusionStaleQueued), whose upsert guard uses it
	// (see state.JobIsStaleReaped — the marker is the sole provenance of a
	// provisional close) to re-open a reaped row when a late lifecycle
	// delivery lands.
	jobStaleQueuedConclusion = state.JobConclusionStaleQueued
)

// StartJobReaper launches the stale-queued job reaper loop (issue #831) and
// returns a stop function. The reaper is pure database work — no Spawner, no
// egress — so it is safe to run in every role and across replicas: the
// store-side status re-check in ReapStaleQueuedJobs makes concurrent sweeps
// idempotent (only one update per row wins; the losers no-op). Fail-open: a
// nil JobStore, a listing error, or a per-row update error is logged (or
// silently ignored for an unconfigured store), never fatal.
func StartJobReaper(ctx context.Context, s *Server) func() {
	if s == nil || s.jobs == nil {
		return func() {} // fail-open: JobStore unconfigured (local DirStore / dev mode)
	}
	rctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(jobStaleQueuedInterval)
		defer t.Stop()
		for {
			select {
			case <-rctx.Done():
				return
			case <-t.C:
				if _, err := s.ReapStaleQueuedJobs(rctx); err != nil {
					log.Printf("job reaper: sweep failed: %v", err)
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// ReapStaleQueuedJobs performs one bounded reaper sweep (issue #831): every
// queued Job row whose updated_at is older than the grace window has
// observed no lifecycle delivery or archive enrichment for that long — the
// out-of-order-webhook failure mode where the run's terminal observation
// was consumed by a vetoed create and no future delivery will ever
// terminate the row. Such rows end cancelled (never failed — the run may
// well have completed with its outcome simply never delivered), stamped
// with the distinguishing stale_queued conclusion and an end time, so the
// jobs read surfaces (GET /api/tasks/{id}/jobs, GET /api/jobs) and
// get_session_progress stop surfacing an execution that is "running"
// forever. A provisional session-outcome conclusion already stamped by
// archive enrichment ("success"/"failure" — see isSessionOutcomeConclusion)
// is retired to the stale_queued marker like an empty conclusion, while an
// authoritative verdict conclusion (meta.Verdict) is preserved as-is. The
// verdict-preserved shape is deliberately not re-openable: a stamped verdict
// is indistinguishable from a genuine webhook terminal delivery on a
// verdict-bearing row (enrichment stamps the verdict on a non-terminal row
// and the merge keeps it over the delivery's conclusion), and the verdict —
// the run's authoritative outcome — is exactly what such a terminal row must
// keep.
//
// The cancellation is provisional only on a marker row, not a terminal
// observation: a genuinely long-queued run's later lifecycle delivery
// re-opens it (mergeWorkflowRunJob re-open path + the store's upsert guard
// exemption), so the run's real outcome is never lost — the terminal
// delivery records its own conclusion on the marker row. Returns
// the number of rows cancelled by this sweep.
//
// Each cancellation re-checks the stored status and updated_at inside the
// store's UpdateJob critical section, so a lifecycle delivery or enrichment
// that lands between the listing and the update (refreshing updated_at or
// advancing the status) drops the cancellation instead of racing it.
// Fail-open: a nil JobStore is a no-op returning (0, nil).
func (s *Server) ReapStaleQueuedJobs(ctx context.Context) (int, error) {
	if s == nil || s.jobs == nil {
		return 0, nil // fail-open: JobStore unconfigured (local DirStore / dev mode)
	}
	cutoff := time.Now().UTC().Add(-jobStaleQueuedGrace)
	stale, err := s.jobs.ListJobsQueuedOlderThan(ctx, cutoff, jobStaleQueuedLimit)
	if err != nil {
		return 0, fmt.Errorf("list stale queued jobs: %w", err)
	}
	now := time.Now().UTC()
	cancelled := 0
	for _, job := range stale {
		updated, uerr := s.jobs.UpdateJob(ctx, job.ID, func(j *state.Job) (*state.Job, error) {
			// Re-check under the store lock: a delivery or enrichment that
			// landed since the listing refreshed updated_at (within the
			// grace window) or advanced the status out of queued, so this
			// row is no longer stale.
			if j.Status != state.JobStatusQueued || j.UpdatedAt.After(cutoff) {
				return nil, nil
			}
			j.Status = state.JobStatusCancelled
			if j.Conclusion == "" || isSessionOutcomeConclusion(j.Conclusion) {
				// Empty conclusion or a provisional session outcome derived by
				// archive enrichment: retire it to the marker so a late
				// lifecycle delivery can re-open the row. A verdict conclusion
				// is authoritative and stays; verdict-preserved cancellations
				// are deliberately terminal (state.JobIsStaleReaped keys on the
				// marker alone — a cancelled verdict row is indistinguishable
				// from a genuine webhook terminal delivery on a verdict-bearing
				// row).
				j.Conclusion = jobStaleQueuedConclusion
			}
			ended := now
			j.EndedAt = &ended
			return j, nil
		})
		if uerr != nil {
			log.Printf("job reaper: cancel stale queued job %s (%s run %s): %v", job.ID, job.Repo, jobExternalRefRunID(job.ExternalRef), uerr)
			continue
		}
		if updated != nil {
			cancelled++
			log.Printf("job reaper: cancelled stale queued job %s (%s run %s attempt %s): no lifecycle delivery in %s",
				job.ID, job.Repo, jobExternalRefRunID(job.ExternalRef), jobExternalRefAttempt(job.ExternalRef), jobStaleQueuedGrace)
		}
	}
	return cancelled, nil
}

// jobExternalRefRunID/…Attempt read a job's external-ref coordinates for
// log lines, tolerating a nil ref.
func jobExternalRefRunID(ref *state.JobExternalRef) string {
	if ref == nil {
		return "?"
	}
	if runID := strings.TrimSpace(ref.RunID); runID != "" {
		return runID
	}
	return "?"
}

func jobExternalRefAttempt(ref *state.JobExternalRef) string {
	if ref == nil || ref.Attempt < 1 {
		return "?"
	}
	return strconv.Itoa(ref.Attempt)
}
