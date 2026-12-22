package hub

// Task lifecycle transitions keyed on GitHub issue/PR events (issues #728
// and #729): when a repo's issue closes, its task advances to done; when a
// task's PR opens, the PR number is recorded on the task's ExternalRef and
// the task advances submitted/queued/solving → in_review. The submit pipeline
// (pkg/hub/tasksubmit.go, issue #698) drives draft → submitted →
// queued/solving; this file closes the loop the other way — the terminal
// signal Phase 2's dependency-gating / auto-unblocking work keys on.
//
// Scope: done is driven strictly by the issue close. GitHub closes linked
// issues on merge of a "Closes #N" PR (and the external chain workflow keys
// on state_reason == completed), so a merged PR whose issue stays open
// leaves the task in in_review — acceptable, the UI surfaces it.
//
// Both detection seams are wired (webhook "closed" delivery, poll open →
// closed flip) and both are best-effort and fail-open: a store hiccup is
// logged and skipped, mirroring setTaskSubmission. The transition itself
// carries a CAS guard inside UpdateTask, so a duplicate detection (webhook
// + poll observing the same close, or a redelivery) is a no-op and an
// abandoned task is never resurrected.
//
// The pr_opened half (issue #729, markTaskInReviewForPR) records the PR on
// the task and advances submitted/queued/solving → in_review. A PR closed
// *without* merge
// deliberately leaves the task in in_review — regressing it back to solving
// is out of scope; the issue-close path is the only way out of in_review.

import (
	"context"
	"errors"
	"log"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// markTaskDoneForIssue resolves (repo, issueNumber) to its task via the
// store's reverse lookup (ExternalRef provider github, the same provider
// the task-backed submission writes; the lookup prefers a live task over a
// terminal one, so a resubmitted issue's close signal lands on the task
// that is actually in flight) and advances the task to done when it
// is in a dispatched state (queued / solving / in_review). The transition
// runs as a CAS-guarded UpdateTask: abandoned and done tasks are rejected
// (the update is a no-op), so repeat close signals are cheap no-ops and an
// abandoned task is never resurrected. Fail-open: a store failure is logged
// and skipped, never propagated — the close detection itself (webhook
// cache, poll sweep) must not fail on the task bookkeeping.
//
// stateReason is the closed issue's GitHub state_reason ("" when unknown):
// the done transition fires for ANY close (the issue did close), but the
// #733 auto-unblock consequence is gated on state_reason == completed
// (issueCloseSatisfiedDependencies) — see there for the decision. A task
// the merged-PR path already transitioned to done (a "Closes #N" PR merged
// before GitHub's issue close is observed — the common ordering) still runs
// the #733 auto-unblock on the completed close: the merge path skips it,
// and re-entry is CAS-guarded in dispatchUnblockedTask (#769 review).
func (s *Server) markTaskDoneForIssue(ctx context.Context, repo string, issueNumber int, stateReason string) {
	if s == nil || s.tasks == nil {
		return
	}
	repo = strings.TrimSpace(repo)
	if repo == "" || issueNumber <= 0 {
		return
	}
	task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, issueNumber)
	if err != nil {
		if !errors.Is(err, state.ErrTaskNotFound) {
			log.Printf("task lifecycle: lookup task for %s#%d: %v", repo, issueNumber, err)
		}
		return
	}
	// alreadyDone records the task was ALREADY done when this close signal
	// arrived (the CAS closure saw TaskStatusDone) — the merged-PR path
	// (markTaskDoneForPR) beating GitHub's issue close for a "Closes #N"
	// PR. The #733 auto-unblock must still run on the completed close in
	// that case; the merge path deliberately skips it.
	alreadyDone := false
	updated, err := s.tasks.UpdateTask(ctx, task.ID, func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, nil
		}
		switch t.Status {
		case state.TaskStatusQueued, state.TaskStatusSolving, state.TaskStatusInReview:
			t.Status = state.TaskStatusDone
			return t, nil
		case state.TaskStatusDone:
			alreadyDone = true
			return nil, nil
		default:
			// Abandoned (never resurrect) — and a pre-dispatch task has no
			// issue-close work to account for.
			return nil, nil
		}
	})
	if err != nil {
		log.Printf("task lifecycle: mark task %s done (%s#%d closed): %v", task.ID, repo, issueNumber, err)
		return
	}
	if updated != nil {
		log.Printf("task lifecycle: task %s done (%s#%d closed)", task.ID, repo, issueNumber)
		// Auto-unblock hook (issue #733, flag-gated by cfg.TasksAutoUnblock):
		// a done task may unblock queued dependents. Runs on the actual
		// transition only — repeat close signals above return updated == nil.
		// Gated on the close reason (issue #743 review): only a
		// state_reason == completed close satisfies the dependency, matching
		// the agent-chain-issues.yml workflow this hook supersedes — a
		// not_planned/duplicate close still marks the task done, but must
		// not autonomously dispatch /solve against a rejected dependency.
		if issueCloseSatisfiedDependencies(stateReason) {
			s.unblockDependentsOnDone(ctx, updated)
		} else {
			log.Printf("task lifecycle: task %s closed as %q (not \"completed\"); dependents not auto-unblocked (chain-workflow state_reason gate)", task.ID, strings.TrimSpace(stateReason))
		}
		// Wave wrap-up hook (issue #778, flag-gated by cfg.TasksWaveWrapUp):
		// when this transition completes the planner's wave (every task the
		// planner authored terminal with at least one done), deliver the
		// wrap-up prompt. Runs on the actual transition only — repeat close
		// signals above return updated == nil.
		s.maybeWaveWrapUp(ctx, updated)
		return
	}
	if alreadyDone && issueCloseSatisfiedDependencies(stateReason) {
		// Merge-beats-close compensation (#769 review): a "Closes #N" PR
		// merge frequently lands markTaskDoneForPR first, and the merge path
		// deliberately does NOT auto-unblock. Without this, the subsequent
		// completed issue-close found the task already done and silently
		// skipped unblockDependentsOnDone, permanently stranding queued
		// dependents. Re-entry is safe: dispatchUnblockedTask claims the
		// dependent with a CAS queued → solving before posting /solve and
		// re-verifies all dependencies, so repeat close signals cannot
		// double-dispatch. Abandoned tasks are excluded (alreadyDone is only
		// set for TaskStatusDone).
		log.Printf("task lifecycle: task %s already done (PR merge landed first); running #733 auto-unblock on the completed close of %s#%d", task.ID, repo, issueNumber)
		s.unblockDependentsOnDone(ctx, task)
	}
}

// markTaskDoneForPR is the merged-PR half of the lifecycle (issue #768): a
// merged PR advances its task to done, covering the two cases the issue-close
// driver (markTaskDoneForIssue) misses — a PR-keyed task (PR-only work) and
// a merged PR whose issue stays open. Resolution: the PR number itself is
// looked up first (PR-keyed rows from lazy creation/backfill key
// ExternalRef.Number on the PR number), then resolveTaskForPR falls back to
// the stitch/session sources that resolve issue-keyed rows. The transition
// carries the same CAS-guarded, fail-open UpdateTask discipline as
// markTaskDoneForIssue: queued/solving/in_review advance to done; abandoned
// and done tasks are never resurrected and repeat merge signals are cheap
// no-ops. The #733 auto-unblock deliberately does NOT fire on merge (it is
// gated on an issue close with state_reason == completed, review of #743).
//
// The return value distinguishes a definitive outcome (true) from a
// transient TaskStore failure (false): the lookup hiccuped, or the CAS
// UpdateTask write failed, so the transition never reached done and may
// still be owed. Not-found, input no-ops, and CAS no-ops (done/abandoned)
// are definitive. Callers queue the (repo, prNumber) key for retry when
// they get false — a PR-keyed task has no issue-close compensation path,
// and the cached Merged=true record suppresses every later webhook/poll
// re-detection (fetchPR only self-heals on prev == nil), so without a
// retry a single store blip would strand the task forever (#769 review).
func (s *Server) markTaskDoneForPR(ctx context.Context, repo string, prNumber int, info *PullInfo) bool {
	if s == nil || s.tasks == nil {
		return true
	}
	repo = strings.TrimSpace(repo)
	if repo == "" || prNumber <= 0 {
		return true
	}
	transient := false
	task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, prNumber)
	if err != nil {
		if !errors.Is(err, state.ErrTaskNotFound) {
			log.Printf("task lifecycle: lookup task for PR #%d: %v", prNumber, err)
			transient = true
		}
		task = nil
	}
	if task == nil {
		var ok bool
		task, ok = s.resolveTaskForPR(ctx, repo, prNumber, info)
		if !ok {
			transient = true
		}
	}
	if task == nil {
		// No task owns the PR: settled when resolution succeeded, pending
		// when it was inconclusive on a transient store error.
		return !transient
	}
	updated, err := s.tasks.UpdateTask(ctx, task.ID, func(t *state.Task) (*state.Task, error) {
		if t == nil {
			return nil, nil
		}
		switch t.Status {
		case state.TaskStatusQueued, state.TaskStatusSolving, state.TaskStatusInReview:
			t.Status = state.TaskStatusDone
			return t, nil
		default:
			// Terminal (done) or abandoned (never resurrect) — and a
			// pre-dispatch task has no merged-PR work to account for.
			return nil, nil
		}
	})
	if err != nil {
		log.Printf("task lifecycle: mark task %s done (PR #%d merged): %v", task.ID, prNumber, err)
		return false
	}
	if updated != nil {
		log.Printf("task lifecycle: task %s done (PR #%d merged)", updated.ID, prNumber)
		// Wave wrap-up hook (issue #778, flag-gated by cfg.TasksWaveWrapUp):
		// same CAS-transition-only trigger as the issue-close path above.
		s.maybeWaveWrapUp(ctx, updated)
	}
	return true
}

// issueCloseSatisfiedDependencies reports whether a closed issue's
// state_reason satisfies its dependents' dependencies for the #733
// auto-unblock. Gated on "completed" — the same gate the external chain
// workflow (.github/workflows/agent-chain-issues.yml) applies before
// dispatching /solve — so flipping --tasks-auto-unblock preserves the
// workflow's semantics instead of silently widening them: a blocker closed
// as "not_planned" (won't fix) or "duplicate" delivers no work, and its
// dependents must not be autonomously dispatched atop a rejected or
// abandoned dependency; they stay queued for the human/workflow decision.
// Fail-closed: an empty or unrecognized reason does not satisfy.
func issueCloseSatisfiedDependencies(stateReason string) bool {
	return strings.EqualFold(strings.TrimSpace(stateReason), "completed")
}

// resolveTaskIDForIssue resolves (repo, issueNumber) to its task via the
// store's reverse lookup (ExternalRef provider github — the same lookup and
// provider markTaskDoneForIssue uses) and returns the task id with an ok
// flag. It powers the session ↔ task linkage stamp (issue #730): archive
// ingest and the settings "Link Issue" path stamp TaskID on sessions whose
// issue belongs to a task. ok distinguishes the two failure-ish outcomes so
// a transient store hiccup never clobbers a good stamp: a genuine miss (no
// task owns the pair — the common case, legacy sessions have no task) and
// input no-ops return ("", true), letting callers clear the stamp; a store
// failure is logged and returns ("", false), telling callers to keep the
// existing stamp. Never propagated to HTTP responses: the linkage is
// advisory.
//
// Callers run this inside session-state Update transactions (archive
// ingest, settings link/retarget), so the Postgres task store is wired with
// its own connection pool (cmd/session-hub/store.go, state.
// NewDedicatedPostgresTaskStore) — a lookup sharing the state pool would
// acquire a second connection per in-flight tx and could starve it.
func (s *Server) resolveTaskIDForIssue(ctx context.Context, repo string, issueNumber int) (string, bool) {
	if s == nil || s.tasks == nil {
		// No task store configured: deterministic no-op, not a failure.
		return "", true
	}
	repo = strings.TrimSpace(repo)
	if repo == "" || issueNumber <= 0 {
		// Unlink (0) and empty inputs are genuine clears, not lookup failures.
		return "", true
	}
	task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, issueNumber)
	if err != nil {
		if errors.Is(err, state.ErrTaskNotFound) {
			return "", true
		}
		log.Printf("task linkage: lookup task for %s#%d: %v", repo, issueNumber, err)
		return "", false
	}
	return task.ID, true
}

// issueClosedTransition reports whether prev → next is an open → closed
// flip for the poll path (which has no webhook action): the cached state
// was not closed and the fresh fetch is. The first-seen case (prev == nil,
// e.g. a hub restart into an already-closed issue) is deliberately
// excluded — the webhook "closed" delivery covers real closes, and a poll
// flip only fires on an observed transition, so a restart does not retro-
// actively mark pre-existing closes.
func issueClosedTransition(prev, next *IssueInfo) bool {
	if prev == nil || next == nil {
		return false
	}
	return !strings.EqualFold(strings.TrimSpace(prev.State), "closed") &&
		strings.EqualFold(strings.TrimSpace(next.State), "closed")
}

// markTaskInReviewForPR is the pr_opened half of the lifecycle (issue
// #729): resolve (repo, prNumber) back to the task owning the PR's linked
// issue and record the PR on it, flipping submitted/queued/solving →
// in_review. Resolution
// sources: the head-branch/body stitch bot/issue-<N> shared with the notify
// path (stitchIssueNumber) — resolved first because it needs no store scan
// and every task PR carries the branch stitch — falling back to the session
// metadata the hub auto-links PRs to (a session whose PRNumber is prNumber
// and IssueNumber is the task's issue) for renamed branches and bodies
// without a closing keyword. A PR with no resolvable issue is left
// alone — resolveTaskForPR returning nil is a normal outcome, not an error.
//
// The write is a CAS-guarded UpdateTask (applyPRReviewTransition), so the
// webhook + poll double-detection of the same open and any redelivery are
// cheap no-ops. Fail-open like markTaskDoneForIssue: failures are logged
// and skipped so board ingest never fails on task bookkeeping.
func (s *Server) markTaskInReviewForPR(ctx context.Context, repo string, prNumber int, info *PullInfo) {
	if s == nil || s.tasks == nil {
		return
	}
	task, _ := s.resolveTaskForPR(ctx, strings.TrimSpace(repo), prNumber, info)
	if task == nil {
		return
	}
	updated, err := s.tasks.UpdateTask(ctx, task.ID, func(t *state.Task) (*state.Task, error) {
		if t == nil || !applyPRReviewTransition(t, prNumber) {
			return nil, nil
		}
		return t, nil
	})
	if err != nil {
		log.Printf("task lifecycle: mark task %s in review (PR #%d opened): %v", task.ID, prNumber, err)
		return
	}
	if updated != nil {
		log.Printf("task lifecycle: task %s in review (PR #%d opened, %s)", updated.ID, prNumber, updated.ExternalRef.URL)
	}
}

// applyPRReviewTransition applies the pr_opened task transition to t
// (issue #729) and reports whether t changed: the PR number is recorded on
// ExternalRef (Provider/Number/URL preserved) and a submitted, queued, or
// solving task advances to in_review. It is the CAS guard both detection
// seams share, so:
//
//   - a task with no ExternalRef (unsubmitted draft) is untouched;
//   - the PR is already recorded (repeat delivery, or the webhook and the
//     poll observing the same open) is a no-op;
//   - abandoned/done tasks are never resurrected or annotated;
//   - any other status keeps its status — submitted/queued/solving all mean
//     "work in flight", which the opened PR now reviews (an open PR on the
//     task's issue counts even when a path outside hub dispatch — e.g. the
//     gar chain workflow — unblocked the work, issue #763).
func applyPRReviewTransition(t *state.Task, prNumber int) bool {
	if t == nil || prNumber <= 0 || t.ExternalRef == nil {
		return false
	}
	switch t.Status {
	case state.TaskStatusAbandoned, state.TaskStatusDone:
		return false
	}
	if t.ExternalRef.PRNumber == prNumber {
		return false
	}
	ref := *t.ExternalRef
	ref.PRNumber = prNumber
	t.ExternalRef = &ref
	switch t.Status {
	case state.TaskStatusSubmitted, state.TaskStatusQueued, state.TaskStatusSolving:
		t.Status = state.TaskStatusInReview
	}
	return true
}

// resolveTaskForPR is the PR → task reverse lookup (issue #729): the
// head-branch/body stitch and the session metadata the hub auto-links PRs
// to are both tried, and the first candidate issue that resolves to a task
// via the store's LookupByIssueRef wins — the lookup prefers a live task
// over a terminal (done/abandoned) one, so a resubmitted issue's PR signal
// lands on the live task instead of a dead predecessor. nil means "no task
// owns this PR".
//
// The stitch runs first: it reads the PR payload alone, while the session
// fallback needs s.state.List — a full scan of every session row on the
// Postgres store (review feedback on #739). Task PRs always carry the
// bot/issue-<N> branch stitch, so the common case never pays the scan; the
// List only runs for PRs the stitch cannot resolve (renamed branch and a
// body without a closing keyword). The sources agree on the task's issue
// number, so the order only matters for resolution cost.
//
// The ok flag reports whether resolution was definitive: false means a
// transient store failure (a LookupByIssueRef hiccup on any probe, or the
// session-scan List) prevented the lookup — the caller should treat the
// miss as inconclusive rather than settled. A LookupByIssueRef blip is
// indistinguishable from a clean miss inside the closure alone, so the
// transient flag is threaded out and poisons the miss: queueing the key
// for retry is always safe (the transition is CAS-guarded and idempotent),
// while discarding it would strand a PR-keyed task with no compensation
// path (#769 review).
func (s *Server) resolveTaskForPR(ctx context.Context, repo string, prNumber int, info *PullInfo) (*state.Task, bool) {
	if repo == "" || prNumber <= 0 {
		return nil, true
	}
	// lookup reports the task for issue n plus whether the probe hit a
	// transient (non-NotFound) store error — a blip must never be settled
	// as a definitive miss, since the caller's retry is the only
	// compensation path for PR-keyed tasks.
	lookup := func(n int) (*state.Task, bool) {
		if n <= 0 {
			return nil, false
		}
		task, err := s.tasks.LookupByIssueRef(ctx, repo, taskSubmitExternalProvider, n)
		if err != nil {
			if !errors.Is(err, state.ErrTaskNotFound) {
				log.Printf("task lifecycle: lookup task for PR #%d (issue #%d): %v", prNumber, n, err)
				return nil, true
			}
			return nil, false
		}
		return task, false
	}
	sawTransient := false
	// 1. The head-branch stitch bot/issue-<N> (issue #553), falling back to
	// a Closes/Fixes/Resolves #N line in the PR body.
	if task, transient := lookup(stitchIssueNumber(info)); task != nil {
		return task, true
	} else if transient {
		sawTransient = true
	}
	// 2. Session metadata fallback: the hub auto-links a PR to the session
	// whose branch matches it (PRAutoLinked, pkg/hub/ingest.go), and that
	// session carries the issue number its work came from.
	if s.state != nil {
		metas, err := s.state.List(ctx)
		if err != nil {
			log.Printf("task lifecycle: list sessions resolving PR #%d: %v", prNumber, err)
			return nil, false
		} else {
			for _, m := range metas {
				if m.PRNumber != prNumber || m.IssueNumber <= 0 {
					continue
				}
				// A repo-less session matches any repo; a scoped one must
				// match the PR's repo (its issue number is only unique
				// per repo).
				if r := strings.TrimSpace(m.Repo); r != "" && r != repo {
					continue
				}
				task, transient := lookup(m.IssueNumber)
				if transient {
					sawTransient = true
				}
				if task != nil {
					return task, true
				}
			}
		}
	}
	// Any probe that saw a transient store error makes the miss
	// inconclusive: mirror the List-error arm and let the caller queue the
	// retry instead of discarding it.
	return nil, !sawTransient
}
