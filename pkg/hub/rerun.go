package hub

import (
	"context"
	"errors"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"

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

// evalAutoRerun runs one auto-rerun evaluation: verify the run is completed
// and under the attempt cap (GitHub's server-side run_attempt is the
// authoritative cross-replica budget), claim the session via the hub-owned
// AutoRerunAt field, then fire the rerun POST. Every failure mode is logged
// and skipped; nothing here may panic or block the caller beyond the
// bounded GitHub calls.
func (s *Server) evalAutoRerun(ctx context.Context, meta *sessions.Metadata) {
	sessionID := meta.SessionID
	runURL := s.githubPath(meta.Repo, "actions", "runs", meta.RunID)
	ctx, cancel := context.WithTimeout(ctx, autoRerunRequestTimeout)
	defer cancel()
	token, err := s.githubAppTokenProvider.Token(ctx)
	if err != nil {
		log.Printf("auto-rerun: %s: token error: %v", sessionID, err)
		return
	}
	var run struct {
		Status     string `json:"status"`
		RunAttempt int    `json:"run_attempt"`
	}
	if err := s.githubRequest(ctx, token, http.MethodGet, runURL, nil, &run); err != nil {
		log.Printf("auto-rerun: %s: run %s lookup failed: %v", sessionID, meta.RunID, err)
		return
	}
	if !strings.EqualFold(run.Status, "completed") {
		log.Printf("auto-rerun: %s: run %s status %q is not completed; skipping", sessionID, meta.RunID, run.Status)
		return
	}
	if run.RunAttempt >= s.autoRerunMaxAttempts {
		log.Printf("auto-rerun: %s: run %s already at the attempt cap (%d >= %d); skipping", sessionID, meta.RunID, run.RunAttempt, s.autoRerunMaxAttempts)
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
	if err := s.githubPost(ctx, token, runURL+"/rerun", nil, nil); err != nil {
		var actionErr *boardActionError
		if errors.As(err, &actionErr) && actionErr.status == http.StatusConflict {
			// The run is not re-runnable upstream (not completed / already
			// re-running): skip without retrying (no retry storm).
			log.Printf("auto-rerun: %s: run %s not re-runnable (409); skipping", sessionID, meta.RunID)
			return
		}
		log.Printf("auto-rerun: %s: rerun request for run %s failed: %v", sessionID, meta.RunID, err)
		return
	}
	log.Printf("auto-rerun: %s: rerun requested for run %s (attempt %d -> %d)", sessionID, meta.RunID, run.RunAttempt, run.RunAttempt+1)
	claimed.Running = s.spawner != nil && s.spawner.Running(sessionID)
	s.broadcastSessionUpdate(claimed)
}
