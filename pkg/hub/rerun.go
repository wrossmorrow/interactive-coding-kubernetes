package hub

import (
	"context"
	"errors"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
	"github.com/wrossmorrow/k8s-agents/pkg/sessions"
)

// Auto-rerun (issue #556): hard-failed automated CI sessions (properly
// finalized, but with a missing verdict / error set / non-zero exit code) are
// re-run automatically by the hub acting as the repo's user via
// POST /repos/{repo}/actions/runs/{run_id}/rerun. The hook runs off the
// archive-finalize path (handleInternalArchive), so detection is
// zero-latency; the run_attempt cap read from GitHub is the authoritative
// cross-replica attempt budget and the per-session AutoRerunAt claim keeps
// repeated finalizes idempotent. The whole path is fire-and-forget: it never
// blocks or fails the archive request.
const (
	// defaultAutoRerunMaxAttempts is the total attempt count (the original
	// GitHub Actions attempt plus every hub-issued rerun) allowed per run
	// before the auto-rerun gives up.
	defaultAutoRerunMaxAttempts = 2

	// autoRerunConcurrency bounds the in-flight auto-rerun evaluations so a
	// burst of terminal archives cannot fan out unbounded GitHub traffic. A
	// saturated evaluator drops the request (best-effort, logged).
	autoRerunConcurrency = 4

	// autoRerunRequestTimeout bounds one evaluation (token mint + run lookup +
	// claim + rerun POST) end to end.
	autoRerunRequestTimeout = 30 * time.Second
)

// parseAutoRerunKinds normalizes the configured auto-rerun kind list into a
// set. Non-automated kinds (and empties) are dropped: only CI/ARC runner
// sessions can be re-run through the Actions API.
func parseAutoRerunKinds(raw []string) map[sessions.Kind]bool {
	kinds := map[sessions.Kind]bool{}
	for _, item := range raw {
		k := sessions.Kind(strings.ToLower(strings.TrimSpace(item)))
		if k == "" || !k.IsAutomated() {
			continue
		}
		kinds[k] = true
	}
	return kinds
}

// sortedAutoRerunKinds renders the configured kind set deterministically for
// startup logging.
func sortedAutoRerunKinds(kinds map[sessions.Kind]bool) []string {
	out := make([]string, 0, len(kinds))
	for k := range kinds {
		out = append(out, string(k))
	}
	slices.Sort(out)
	return out
}

// autoRerunVerdictKind reports whether k is an automated kind whose
// successful runs are expected to carry a verdict, so an empty verdict on a
// terminal archive counts as a hard failure. write-branch is excluded: its
// success signal is the PR, not a verdict.
func autoRerunVerdictKind(k sessions.Kind) bool {
	switch k {
	case sessions.KindReview, sessions.KindSuggest, sessions.KindReleaseDraft:
		return true
	default:
		return false
	}
}

// autoRerunHardFailed reports whether meta carries a "proper failure"
// terminal outcome: an archive-reported error, a non-zero exit code, or a
// missing verdict on a verdict-producing kind.
func autoRerunHardFailed(meta *sessions.Metadata) bool {
	return meta.Error != "" || meta.ExitCode != 0 ||
		(autoRerunVerdictKind(meta.SessionKind) && strings.TrimSpace(meta.Verdict) == "")
}

// ShutdownAutoRerun cancels pending and in-flight auto-rerun evaluations at
// shutdown so they drain cleanly (issue #556). It is a no-op when the
// feature is disabled.
func (s *Server) ShutdownAutoRerun() {
	if s.autoRerunCancel != nil {
		s.autoRerunCancel()
	}
}

// maybeAutoRerun is the archive-finalize hook: when the auto-rerun feature
// is enabled and meta is a hard-failed automated session with a numeric run
// id, it schedules the async evaluation. It never blocks the caller: a
// saturated evaluator drops the request (fire-and-forget by design).
func (s *Server) maybeAutoRerun(meta *sessions.Metadata) {
	if s.autoRerunCancel == nil || meta == nil {
		return
	}
	if meta.Status != sessions.StatusClosed {
		return
	}
	if !s.autoRerunKinds[meta.SessionKind] || !meta.SessionKind.IsAutomated() {
		return
	}
	if meta.AutoRerunAt != "" {
		// A prior finalize/evaluation already claimed this session.
		return
	}
	if !validBoardRepo(meta.Repo) || !boardResumeRunIDPattern.MatchString(meta.RunID) {
		return
	}
	if !autoRerunHardFailed(meta) {
		return
	}
	select {
	case s.autoRerunSem <- struct{}{}:
	default:
		log.Printf("auto-rerun: %s: evaluation queue saturated; skipping", meta.SessionID)
		return
	}
	go func() {
		defer func() { <-s.autoRerunSem }()
		s.evalAutoRerun(s.autoRerunCtx, meta)
	}()
}

// rerunRunState is the run-status view evalAutoRerun consumes, filled either
// from the JobStore (issue #796: the hub-owned execution ledger, the hot-path
// source when configured) or from the GitHub Actions REST lookup (the
// fail-open fallback for unconfigured/dev hubs).
type rerunRunState struct {
	Status     string // "completed" once the run reached a terminal stage
	Conclusion string // terminal verdict ("success", "failure", "cancelled", ...)
	RunAttempt int    // 1-based current attempt of the run
}

// jobStoreRunState resolves the run's status, conclusion, and attempt count
// from the JobStore's rows for (github_actions, repo, runID), so a configured
// hub skips the GitHub REST run lookup entirely. The status/conclusion verdict
// comes from the session's exact run_attempt row when known (issue #809),
// otherwise the latest attempt row; the attempt budget (out.RunAttempt) always
// comes from the latest-attempt row — see the lookup comments below. It
// reports false when the JobStore is unconfigured, the row is absent, the
// store errors, or the row is still non-terminal — every miss falls open to
// the REST path (the dev/local behavior is unchanged).
func (s *Server) jobStoreRunState(ctx context.Context, meta *sessions.Metadata) (rerunRunState, bool) {
	if s.jobs == nil {
		return rerunRunState{}, false
	}
	provider := string(state.JobProviderGitHubActions)
	// The attempt budget is run-scoped, not session-scoped: evalAutoRerun's
	// cap check and dispatch ledger key must track the run's *current*
	// attempt, so they come from the latest-attempt read (attempt=0). An
	// exact-attempt budget would let a re-finalized terminal archive for an
	// older attempt fire a rerun past the run-level cap (GitHub's 409 only
	// backstops while another attempt is in flight) and collide with a
	// concurrent rerun's ledger row.
	latest, err := s.jobs.LookupByExternalRef(ctx, provider, meta.Repo, meta.RunID, 0)
	if err != nil {
		if !errors.Is(err, state.ErrJobNotFound) {
			log.Printf("auto-rerun: %s: JobStore lookup failed: %v; falling back to REST", meta.SessionID, err)
		}
		return rerunRunState{}, false
	}
	out := rerunRunState{RunAttempt: 1}
	if latest.ExternalRef != nil && latest.ExternalRef.Attempt > 0 {
		out.RunAttempt = latest.ExternalRef.Attempt
	}
	// The status/conclusion verdict comes from the session's own attempt row
	// when known; the latest row also serves as the fallback when the exact
	// row is absent (sessions archived before run_attempt existed).
	job := latest
	if exact := runAttemptLookup(meta); exact > 0 && (latest.ExternalRef == nil || latest.ExternalRef.Attempt != exact) {
		if exactJob, exactErr := s.jobs.LookupByExternalRef(ctx, provider, meta.Repo, meta.RunID, exact); exactErr == nil {
			job = exactJob
		} else if !errors.Is(exactErr, state.ErrJobNotFound) {
			log.Printf("auto-rerun: %s: JobStore lookup for exact attempt %d failed: %v; using the latest attempt row", meta.SessionID, exact, exactErr)
		}
	}
	switch job.Status {
	case state.JobStatusSucceeded:
		out.Status = "completed"
		out.Conclusion = "success"
	case state.JobStatusFailed:
		out.Status = "completed"
		out.Conclusion = "failure"
	case state.JobStatusCancelled:
		out.Status = "completed"
		out.Conclusion = "cancelled"
	default:
		// queued / running (issue #804 review): a covered-but-non-terminal
		// row is not authoritative evidence about the workflow's outcome.
		// The completed workflow_run webhook that flips the row terminal is
		// emitted strictly after the job ends — hence after this session's
		// archive upload — so on a correctly-configured hub the ledger can
		// legitimately read non-terminal precisely at the moment this
		// evaluation runs, and nothing re-evaluates the session afterwards
		// (maybeAutoRerun's sole trigger is the archive finalize). Treating
		// that as an authoritative skip would silently forfeit the one
		// allowed rerun, so fall open to the REST lookup, which at least
		// returns GitHub's current state. (A provisional Conclusion stamped
		// by enrichArchivedSessionJob is deliberately not trusted here: it
		// is a session-derived guess the webhook supersedes.)
		log.Printf("auto-rerun: %s: JobStore row for run %s is %q (non-terminal); falling back to REST", meta.SessionID, meta.RunID, job.Status)
		return rerunRunState{}, false
	}
	return out, true
}

// evalAutoRerun runs one auto-rerun evaluation: verify the run is completed
// and under the attempt cap (the JobStore's per-attempt rows are the
// authoritative cross-replica budget when configured — issue #796 — with the
// GitHub run_attempt read as the fail-open fallback), claim the session via
// the hub-owned AutoRerunAt field, then fire the rerun POST. Every failure
// mode is logged and skipped; nothing here may panic or block the caller
// beyond the bounded GitHub calls.
func (s *Server) evalAutoRerun(ctx context.Context, meta *sessions.Metadata) {
	sessionID := meta.SessionID
	runURL := s.githubPath(meta.Repo, "actions", "runs", meta.RunID)
	ctx, cancel := context.WithTimeout(ctx, autoRerunRequestTimeout)
	defer cancel()
	var run rerunRunState
	if jobRun, ok := s.jobStoreRunState(ctx, meta); ok {
		run = jobRun
	} else {
		// Fail-open fallback: JobStore unconfigured (dev/local mode) or the
		// row is absent — the GitHub Actions REST lookup stays authoritative.
		token, err := s.githubAppTokenProvider.Token(ctx)
		if err != nil {
			log.Printf("auto-rerun: %s: token error: %v", sessionID, err)
			return
		}
		var rest struct {
			Status     string `json:"status"`
			Conclusion string `json:"conclusion"`
			RunAttempt int    `json:"run_attempt"`
		}
		if err := s.githubRequest(ctx, token, http.MethodGet, runURL, nil, &rest); err != nil {
			log.Printf("auto-rerun: %s: run %s lookup failed: %v", sessionID, meta.RunID, err)
			return
		}
		run = rerunRunState{Status: rest.Status, Conclusion: rest.Conclusion, RunAttempt: rest.RunAttempt}
	}
	if !strings.EqualFold(run.Status, "completed") {
		log.Printf("auto-rerun: %s: run %s status %q is not completed; skipping", sessionID, meta.RunID, run.Status)
		return
	}
	// A deliberately cancelled run (hub cancel endpoint, or a workflow's
	// concurrency cancel-in-progress) is not a hard failure: the archive
	// payload from the runner is not guaranteed to carry EndReason, so the
	// authoritative GitHub-side conclusion is the reliable check. Re-running
	// would waste CI spend and post a stale verdict against an old head SHA.
	if strings.EqualFold(run.Conclusion, "cancelled") {
		log.Printf("auto-rerun: %s: run %s was cancelled; skipping", sessionID, meta.RunID)
		return
	}
	if run.RunAttempt >= s.autoRerunMaxAttempts {
		log.Printf("auto-rerun: %s: run %s already at the attempt cap (%d >= %d); skipping", sessionID, meta.RunID, run.RunAttempt, s.autoRerunMaxAttempts)
		return
	}
	// The rerun POST still rides the GitHub App token; mint it lazily here so
	// the JobStore path never touches GitHub before it has decided to rerun.
	token, err := s.githubAppTokenProvider.Token(ctx)
	if err != nil {
		log.Printf("auto-rerun: %s: token error: %v", sessionID, err)
		return
	}
	// Idempotency claim: stamp the hub-owned AutoRerunAt field under the
	// state layer's Update lock before firing, so a concurrent/repeated
	// finalize (or another replica) observes the claim and skips.
	var claimed *sessions.Metadata
	var alreadyClaimed bool
	_, err = s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, sessions.ErrNotFound
		}
		if existing.AutoRerunAt != "" {
			alreadyClaimed = true
			return nil, nil // no save: keep the committed claim
		}
		now := time.Now().UTC().Format(time.RFC3339)
		existing.AutoRerunAt = now
		existing.UpdatedAt = now
		claimed = existing
		return existing, nil
	})
	if err != nil {
		log.Printf("auto-rerun: %s: claim failed: %v", sessionID, err)
		return
	}
	if alreadyClaimed {
		log.Printf("auto-rerun: %s: already claimed; skipping", sessionID)
		return
	}
	// Since issue #797 (JobRunner Phase 3.1) the rerun POST runs through the
	// provider-agnostic JobRunner seam: the identical API call (nil response
	// decoding preserved), plus a best-effort queued ledger row for the new
	// attempt — keyed (github_actions, repo, run_id, run_attempt+1) since
	// GitHub reuses the run id across re-runs.
	if _, err := s.githubJobRunner(token).Dispatch(ctx, JobSpec{
		Kind:       JobKindForSession(meta.SessionKind),
		Repo:       meta.Repo,
		SessionID:  meta.SessionID,
		TaskID:     meta.TaskID,
		RerunRunID: meta.RunID,
		Attempt:    run.RunAttempt + 1,
	}); err != nil {
		var actionErr *boardActionError
		if errors.As(err, &actionErr) && actionErr.status == http.StatusConflict {
			// The run is not re-runnable upstream (not completed / already
			// re-running): skip without retrying (no retry storm).
			log.Printf("auto-rerun: %s: run %s not re-runnable (409); skipping", sessionID, meta.RunID)
			return
		}
		// The POST never definitively fired (transient 5xx, network error, or
		// the shutdown cancel landing between claim and POST): release the
		// claim so the one allowed rerun is not silently consumed.
		log.Printf("auto-rerun: %s: rerun request for run %s failed: %v; releasing claim", sessionID, meta.RunID, err)
		s.releaseAutoRerunClaim(sessionID, claimed.AutoRerunAt)
		return
	}
	log.Printf("auto-rerun: %s: rerun requested for run %s (attempt %d -> %d)", sessionID, meta.RunID, run.RunAttempt, run.RunAttempt+1)
	claimed.Running = s.spawner != nil && s.spawner.Running(sessionID)
	s.broadcastSessionUpdate(claimed)
}

// releaseAutoRerunClaim clears the AutoRerunAt claim when the rerun POST did
// not definitively fire, so a transient GitHub error (or the shutdown context
// cancel between claim and POST) does not permanently consume the one allowed
// rerun. It only clears the claim when it still matches the timestamp this
// evaluator stamped (never clobbering a concurrent replica's claim) and runs
// on a context independent of the caller's — which may already be canceled at
// shutdown — so the release itself succeeds. Best-effort: a failed release is
// logged and the claim stands (no rerun, no retry storm).
func (s *Server) releaseAutoRerunClaim(sessionID, claimedAt string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(context.Background()), autoRerunRequestTimeout)
	defer cancel()
	if _, err := s.state.Update(ctx, sessionID, func(existing *sessions.Metadata) (*sessions.Metadata, error) {
		if existing == nil {
			return nil, sessions.ErrNotFound
		}
		if existing.AutoRerunAt != claimedAt {
			// A different (concurrent) claim: keep the committed value.
			return nil, nil
		}
		now := time.Now().UTC().Format(time.RFC3339)
		existing.AutoRerunAt = ""
		existing.UpdatedAt = now
		return existing, nil
	}); err != nil {
		log.Printf("auto-rerun: %s: claim release failed: %v", sessionID, err)
	}
}
