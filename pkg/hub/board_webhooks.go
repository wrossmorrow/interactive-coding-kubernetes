package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// ---------- GitHub webhook → board cache write-through ----------
//
// HandleGitHubWebhookEvent applies parsed webhook events (webhooks.go)
// straight into the watcher's in-memory caches and BoardCacheStore
// write-through, so board updates land in well under a poll interval with
// zero GitHub API polling. Invariants for the five data events
// (issues/pull_request/pull_request_review/check_run/workflow_run):
// never call the BoardFetcher, never mutate GitHub, never spawn pods, never
// touch session metadata — the hook invocation stays in-request and fast
// (in-memory only, plus fail-open store writes outside w.mu).

// webhookRefJobTimeout bounds the asynchronous tag-push (create/delete)
// job: fetchTags + release re-resolution may issue GitHub reads (compare
// probes), so they run off-request with a bounded context instead of in the
// webhook request.
const webhookRefJobTimeout = 30 * time.Second

// defaultWebhookBroadcastDebounce is the trailing-edge coalescing window for
// webhook-originated board_updated broadcasts: a burst of webhook deliveries
// (a CI push emitting N check_run + N workflow_run events) produces a single
// SSE notification, matching the poller's at-most-once-per-sweep cadence.
const defaultWebhookBroadcastDebounce = time.Second

// HandleGitHubWebhookEvent applies one parsed GitHub webhook event to the
// board caches. It is wired as the server's GitHubWebhookHandler (main.go).
func (w *TaskWatcher) HandleGitHubWebhookEvent(ctx context.Context, ev GitHubWebhookEvent) {
	if w == nil {
		return
	}
	switch ev.Type {
	case "issues":
		w.webhookIssue(ctx, ev.Issue)
	case "pull_request":
		w.webhookPullRequest(ctx, ev.PullRequest)
	case "pull_request_review":
		w.webhookReview(ctx, ev.Review)
	case "check_run":
		w.webhookCheckRun(ctx, ev.CheckRun)
	case "workflow_run":
		w.webhookWorkflowRun(ctx, ev.WorkflowRun)
		w.webhookJobRun(ctx, ev.WorkflowRun)
	case "create", "delete":
		w.webhookRefAsync(ev)
	}
}

// broadcastWebhookUpdate fans out a board_updated event (no-op without a
// server), coalescing webhook-originated bursts on a trailing edge: each
// trigger within webhookBroadcastDelay of the previous one re-arms the
// pending timer so the whole burst delivers exactly one SSE notification
// after the last trigger (guaranteeing subscribers see the newest board
// state). The poller's own once-per-sweep broadcast calls
// hub.broadcastBoardUpdate directly and stays undebounced.
func (w *TaskWatcher) broadcastWebhookUpdate() {
	if w.hub == nil {
		return
	}
	if d := w.webhookBroadcastDelay; d > 0 {
		w.mu.Lock()
		defer w.mu.Unlock()
		if w.webhookBroadcastTimer != nil {
			w.webhookBroadcastTimer.Reset(d)
			return
		}
		w.webhookBroadcastTimer = time.AfterFunc(d, w.fireWebhookBroadcast)
		return
	}
	w.hub.broadcastBoardUpdate()
}

// fireWebhookBroadcast disarms the coalescing timer and fans out the pending
// board_updated notification. The hub publish runs outside w.mu.
func (w *TaskWatcher) fireWebhookBroadcast() {
	w.mu.Lock()
	if w.webhookBroadcastTimer != nil {
		// A Reset racing this firing may have re-armed the timer; stopping it
		// here keeps the burst at a single notification for the window.
		w.webhookBroadcastTimer.Stop()
		w.webhookBroadcastTimer = nil
	}
	w.mu.Unlock()
	w.hub.broadcastBoardUpdate()
}

// webhookIssue applies an "issues" event payload to issueData and the
// per-repo open-issue list. PRs delivered via the issues event are skipped
// (the board's issue feed excludes them).
func (w *TaskWatcher) webhookIssue(ctx context.Context, iss *GitHubWebhookIssue) {
	if iss == nil || iss.Number <= 0 || iss.IsPullRequest {
		return
	}
	repo := strings.TrimSpace(iss.Repo.FullName)
	if repo == "" {
		return
	}
	info := &IssueInfo{
		Number:      iss.Number,
		Title:       iss.Title,
		State:       iss.State,
		StateReason: iss.StateReason,
		UpdatedAt:   iss.UpdatedAt,
		ClosedAt:    iss.ClosedAt,
		Labels:      iss.Labels,
		HTMLURL:     iss.HTMLURL,
		DependsOn:   parseIssueDependencies(iss.Body),
	}
	// taskClose is set by the "closed" action below (and by the stale-guard
	// path for late close deliveries): the issue-close task lifecycle signal
	// (issue #728) fires after the lock is released.
	var taskClose bool
	w.mu.Lock()
	key := fmt.Sprintf("%s#%d", repo, iss.Number)
	if cached := w.issueData[key]; cached != nil {
		// Stale guard: a cached issue strictly newer than the payload wins.
		cachedAt := parseCacheTime(cached.UpdatedAt)
		payloadAt := parseCacheTime(iss.UpdatedAt)
		if !cachedAt.IsZero() && !payloadAt.IsZero() && cachedAt.After(payloadAt) {
			// Out-of-order delivery: the cache is newer, so the payload is
			// not applied. But a late "closed" delivery (e.g. a "labeled"
			// event arrived after the issue closed, then the "closed" event
			// arrived late) would otherwise be silently dropped — the poll
			// path cannot recover it because the cache already reads closed
			// and issueClosedTransition(closed, closed) is false. If the
			// payload is a "closed" action and the newer cached issue is also
			// closed (known-terminal, not reopened), still fire the task
			// lifecycle signal: redeliveries are CAS no-ops inside
			// markTaskDoneForIssue, so this is safe. Do NOT fire when the
			// newer cached state is open (post-reopen).
			taskClose = strings.EqualFold(strings.TrimSpace(iss.Action), "closed") &&
				strings.EqualFold(strings.TrimSpace(cached.State), "closed")
			w.mu.Unlock()
			if taskClose && w.hub != nil {
				w.hub.markTaskDoneForIssue(ctx, repo, iss.Number, iss.StateReason)
			}
			return
		}
		// Monotonic closed_at: a closed payload without closed_at must never
		// blank a cached closed timestamp (the poller sweep skips terminal
		// cards, so a regression here would persist on settled cards
		// indefinitely). Only preserved while the payload state is still
		// "closed": an "opened"/"reopened" delivery must clear a stale
		// closed_at so an open card never reports a completion timestamp.
		if info.ClosedAt == "" && cached.ClosedAt != "" &&
			strings.EqualFold(strings.TrimSpace(iss.State), "closed") {
			info.ClosedAt = cached.ClosedAt
		}
	}
	changed := !jsonDeepEqual(w.issueData[key], info)
	w.issueData[key] = info
	switch strings.ToLower(strings.TrimSpace(iss.Action)) {
	case "opened", "reopened":
		if !containsOpenIssueLocked(w.openIssuesData[repo], iss.Number) {
			list := make([]IssueInfo, 0, len(w.openIssuesData[repo])+1)
			list = append(list, w.openIssuesData[repo]...)
			list = append(list, *info)
			w.openIssuesData[repo] = list
			changed = true
		}
	case "closed":
		src := w.openIssuesData[repo]
		if kept := filterOpenIssues(src, iss.Number); len(kept) != len(src) {
			w.openIssuesData[repo] = kept
			changed = true
		}
		// Issue-close task lifecycle signal (issue #728): flip the owning
		// task to done. Fired on every "closed" delivery (not gated on
		// `changed`): the CAS guard inside markTaskDoneForIssue makes
		// redeliveries no-ops, and gating on `changed` would drop the
		// transition when the cache had already caught up via a poll.
		taskClose = true
	}
	w.mu.Unlock()
	if taskClose && w.hub != nil {
		w.hub.markTaskDoneForIssue(ctx, repo, iss.Number, iss.StateReason)
	}
	if changed {
		w.upsertIssueCache(ctx, repo, iss.Number)
		w.broadcastWebhookUpdate()
	}
}

// containsOpenIssueLocked reports whether the open-issue list holds the
// number. Caller must hold w.mu.
func containsOpenIssueLocked(list []IssueInfo, number int) bool {
	for i := range list {
		if list[i].Number == number {
			return true
		}
	}
	return false
}

// filterOpenIssues returns the list without the given issue number, or the
// original slice when the number is absent (no allocation).
func filterOpenIssues(list []IssueInfo, number int) []IssueInfo {
	for i := range list {
		if list[i].Number == number {
			out := make([]IssueInfo, 0, len(list)-1)
			out = append(out, list[:i]...)
			return append(out, list[i+1:]...)
		}
	}
	return list
}

// webhookPullRequest applies a "pull_request" event payload to prData.
// Merge-monotonic: once Merged/MergeCommitSHA/MergedAt are cached, a later
// payload (e.g. an out-of-order "opened" delivery) must never demote them.
func (w *TaskWatcher) webhookPullRequest(ctx context.Context, pr *GitHubWebhookPullRequest) {
	if pr == nil || pr.Number <= 0 {
		return
	}
	repo := strings.TrimSpace(pr.Repo.FullName)
	if repo == "" {
		return
	}
	info := &PullInfo{
		Number:         pr.Number,
		Title:          pr.Title,
		State:          pr.State,
		UpdatedAt:      pr.UpdatedAt,
		Merged:         pr.Merged,
		MergedAt:       pr.MergedAt,
		MergeCommitSHA: pr.MergeCommitSHA,
		Body:           pr.Body,
		HTMLURL:        pr.HTMLURL,
		ChangedFiles:   pr.ChangedFiles,
		Additions:      pr.Additions,
		Deletions:      pr.Deletions,
		Base:           pr.Base.Ref,
		Head:           pr.Head.Ref,
		HeadSHA:        pr.HeadSHA,
		Labels:         pr.Labels,
		Draft:          pr.Draft,
		Author:         pr.User.Login,
		Mergeable:      pr.Mergeable,
	}
	action := strings.ToLower(strings.TrimSpace(pr.Action))
	w.mu.Lock()
	key := fmt.Sprintf("%s#%d", repo, pr.Number)
	changed := false
	prMerged := false
	// taskReviewStale carries a copy of the cached record for the
	// opportunistic task-lifecycle signal (issue #729): the stale guard
	// below drops this delivery, so the regular "opened"/
	// "ready_for_review" signal further down would never fire — yet the
	// newer cached record shows the PR is already up for review, so the
	// CAS-guarded signal fires from the cache instead and the transition
	// self-heals without depending on this one delivery.
	taskReviewStale := (*PullInfo)(nil)
	mark := w.prNotified[key]
	if cached := w.prData[key]; cached != nil {
		// Stale guard (mirrors webhookIssue): a cached PR strictly newer
		// than the payload wins, so a GitHub retry that lands after the
		// poller already fetched newer state cannot clobber the cache
		// (fetchPR 304s otherwise and could never repair it). Merge
		// evidence is exempt: a late merged delivery whose payload is
		// older than the freshly-polled cache must still land, since
		// the cache lacks merge state and fetchPR would 304 the repair.
		// Only the merge fields carry over — the cached record's newer
		// Title/UpdatedAt/Labels/etc. stay authoritative.
		cachedAt := parseCacheTime(cached.UpdatedAt)
		payloadAt := parseCacheTime(pr.UpdatedAt)
		if !cachedAt.IsZero() && !payloadAt.IsZero() && cachedAt.After(payloadAt) {
			if info.Merged && !cached.Merged {
				cached.Merged = true
				cached.State = "closed"
				if cached.MergeCommitSHA == "" {
					cached.MergeCommitSHA = info.MergeCommitSHA
				}
				if cached.MergedAt == "" {
					cached.MergedAt = info.MergedAt
				}
				changed = true
				prMerged = !mark.Merged
				if prMerged {
					mark.Merged = true
					w.prNotified[key] = mark
				}
			}
			if (action == "opened" || action == "ready_for_review") &&
				w.hub != nil && prReadyForReviewObservation(cached) {
				rec := *cached
				taskReviewStale = &rec
			}
			w.mu.Unlock()
			if taskReviewStale != nil {
				w.hub.markTaskInReviewForPR(ctx, repo, pr.Number, taskReviewStale)
			}
			if changed {
				w.upsertPRCache(ctx, repo, pr.Number)
				w.broadcastWebhookUpdate()
				if prMerged {
					// Task lifecycle (issue #768): this stale-cache branch is
					// the only path left that can observe this merge — the Merged
					// mark is set here, so the poll's prMergedTransition can never
					// fire and later redeliveries are suppressed by it — so the
					// CAS-guarded done transition fires from the cached record
					// (a no-op if the transition already happened elsewhere).
					// A transient TaskStore failure leaves the key pending for the
					// next PollOnce sweep to re-attempt (#769 review).
					if w.hub != nil {
						w.setPendingTaskMerge(repo, pr.Number, !w.hub.markTaskDoneForPR(ctx, repo, pr.Number, cached))
					}
					// Use cached, not info: the payload is stale by
					// construction in this path, so cached carries the
					// fresher Title/HTMLURL/diff stats for the event.
					w.publishPREvent("pr_merged", prLifecycleEvent(repo, pr.Number, cached, "merged", ""))
				}
			}
			return
		}
	}
	prev := w.prData[key]
	if cached := w.prData[key]; cached != nil && cached.Merged && !info.Merged {
		info.Merged = true
		info.State = "closed"
		if info.MergeCommitSHA == "" {
			info.MergeCommitSHA = cached.MergeCommitSHA
		}
		if info.MergedAt == "" {
			info.MergedAt = cached.MergedAt
		}
	}
	changed = !jsonDeepEqual(w.prData[key], info)
	// PR lifecycle transitions (issue #511, watermark-gated per #518): each
	// emission flips the PR's persisted notification watermark under w.mu in
	// the same critical section, so the second observer of the same
	// transition — the poll sweep for a webhook-announced open/review/merge,
	// or the webhook for a poll-announced one — sees the watermark already
	// set and is a clean no-op (the notifier's dedup cooldown stays only a
	// second layer). The poll path never announces a first-seen PR (no
	// restart storm), so its silent first-seed cannot suppress the webhook's
	// "opened" delivery in the poll-wins race: the mark simply is not there.
	// The events publish outside w.mu below.
	prOpened := false
	prReady := false
	// taskReview is the task-lifecycle signal (issue #729): the PR is up for
	// review (opened non-draft, or flipped out of draft). It is deliberately
	// NOT gated on the notification watermarks — those gate the notify path,
	// not the task bookkeeping — so the webhook and the poll both firing on
	// the same open stay idempotent through the CAS guard inside
	// applyPRReviewTransition instead.
	taskReview := false
	switch action {
	case "opened":
		if !info.Merged {
			prOpened = !mark.Opened
			// A draft PR is not yet up for review; its ready_for_review
			// delivery (below) carries the signal.
			taskReview = !info.Draft
		}
	case "ready_for_review":
		if prev != nil && prev.Draft && !info.Draft {
			prReady = !mark.Ready
			taskReview = true
		}
	}
	prMergedFired := prMergedTransition(prev, info) && !mark.Merged
	// taskMerged is the task-lifecycle merge signal (issue #768): like
	// taskReview it is deliberately NOT gated on the notification
	// watermark. A first-seen merged delivery (cold cache after a restart,
	// a lost "opened" webhook, or a poll that has not swept yet) has
	// prev == nil, so prMergedTransition never fires — yet caching the
	// record with Merged=true would permanently block the poll's first-seen
	// self-heal too. markTaskDoneForPR is CAS-guarded and idempotent, so
	// firing on first-seen merged deliveries is safe; only the pr_merged
	// notification stays watermark-gated (mirrors the poll path's taskMerged
	// backstop in fetchPR).
	taskMerged := prMergedFired || (prev == nil && info.Merged)
	if prOpened {
		mark.Opened = true
		w.prNotified[key] = mark
	}
	if prReady {
		mark.Ready = true
		w.prNotified[key] = mark
	}
	if prMergedFired {
		mark.Merged = true
		w.prNotified[key] = mark
	}
	w.prData[key] = info
	w.mu.Unlock()
	// The watermark must reach the store even when the record did not change:
	// in the poll-wins race the cached PR already deep-equals the "opened"
	// payload (changed == false), yet prOpened flips the Opened mark. Flushing
	// only on `changed` would leave the mark memory-only — a restart (or a
	// peer hydrating before any later write-through) would drop it and a
	// re-delivered "opened" would re-notify. The broadcast stays gated on
	// `changed`: UI state is identical in that case.
	markAdvanced := prOpened || prReady || prMergedFired
	if changed || markAdvanced {
		w.upsertPRCache(ctx, repo, pr.Number)
	}
	if changed {
		w.broadcastWebhookUpdate()
	}
	// Publishing sits outside the changed gate: in the poll-wins race the
	// cached record may already equal the "opened" payload (changed ==
	// false), yet the open itself was never announced and must still notify.
	if taskReview && w.hub != nil {
		w.hub.markTaskInReviewForPR(ctx, repo, pr.Number, info)
	}
	// Task lifecycle (issue #768): a merged PR advances its task to done
	// (PR-keyed rows and merged-with-open-issue cases; the CAS guard in
	// markTaskDoneForPR keeps webhook+poll double-detection idempotent).
	// A transient TaskStore failure leaves the key pending for the next
	// PollOnce sweep to re-attempt — the cached Merged record above
	// suppresses every later re-detection (#769 review).
	if taskMerged && w.hub != nil {
		w.setPendingTaskMerge(repo, pr.Number, !w.hub.markTaskDoneForPR(ctx, repo, pr.Number, info))
	}
	switch {
	case prOpened:
		w.publishPREvent("pr_opened", prLifecycleEvent(repo, pr.Number, info, "opened", ""))
	case prReady:
		w.publishPREvent("pr_opened", prLifecycleEvent(repo, pr.Number, info, "ready_for_review", ""))
	case prMergedFired:
		w.publishPREvent("pr_merged", prLifecycleEvent(repo, pr.Number, info, "merged", ""))
	}
}

// prLifecycleEvent builds the pr_opened/pr_review/pr_merged event payload
// from a PullInfo. Action names the transition; reviewer is set for pr_review
// events only (the PR itself carries no actor).
func prLifecycleEvent(repo string, number int, p *PullInfo, action, reviewer string) PRLifecycleEvent {
	ev := PRLifecycleEvent{Repo: repo, PRNumber: number, Action: action, Reviewer: reviewer}
	if p != nil {
		ev.Title = p.Title
		ev.HTMLURL = p.HTMLURL
		ev.Head = p.Head
		ev.Base = p.Base
		ev.ChangedFiles = p.ChangedFiles
		ev.Additions = p.Additions
		ev.Deletions = p.Deletions
	}
	return ev
}

// prReadyForReviewObservation reports whether info describes a PR that is
// up for review right now: open (not closed), unmerged, and not a draft.
// It is the condition the pr_opened task-lifecycle signal (issue #729)
// keys on, used by the opportunistic self-heal paths that tolerate a lost
// webhook delivery.
func prReadyForReviewObservation(info *PullInfo) bool {
	if info == nil || info.Draft || info.Merged {
		return false
	}
	return !strings.EqualFold(strings.TrimSpace(info.State), "closed")
}

// prOpenTransition reports whether prev → next is a pr_opened transition for
// the poll path (which has no webhook action): the draft → ready flip. A
// first-seen record (prev == nil) is deliberately excluded: on a cold boot
// with an empty board cache every tracked PR is first-seen and
// indistinguishable from long-settled state, so notifying would storm on
// every hub restart. Real first opens are covered by the webhook "opened"
// action (which emits whenever the Opened watermark is unset, so the
// poll-wins race — a sweep caching the PR seconds before its "opened"
// delivery lands — still notifies exactly once), so an open missed entirely
// by the webhook still notifies via the draft → ready flip or the later
// merge.
func prOpenTransition(prev, next *PullInfo) bool {
	return prev != nil && next != nil && prev.Draft && !next.Draft
}

// prMergedTransition reports whether prev → next flips the cached Merged
// false → true. The merge-monotonic guards (webhook stale guard, restore
// merge-evidence exemption) prevent demotions, so the flip fires exactly
// once per PR across every path that applies a record.
func prMergedTransition(prev, next *PullInfo) bool {
	return prev != nil && next != nil && !prev.Merged && next.Merged
}

// maxReviewID returns the largest review ID in the list (0 for an empty
// list). Used to seed/advance the persisted notification watermark without
// assuming the list is sorted.
func maxReviewID(reviews []PullReview) int64 {
	var max int64
	for _, r := range reviews {
		if r.ID > max {
			max = r.ID
		}
	}
	return max
}

// reviewTransitionEvent detects the pr_review lifecycle transition (issue
// #511) between two review lists: the derived review state must change to
// approved/changes_requested, driven by a NEW qualifying review (ID absent
// from prev, state APPROVED or CHANGES_REQUESTED). candidate, when non-nil,
// restricts the event to that specific review (the webhook path's just-
// submitted review); nil lets the latest new qualifying review drive the
// event (the poll path, which has no single submitted review). Returns nil
// when nothing qualifies; driverID reports the driving review's ID so the
// callers can gate emission on the persisted notification watermark
// (issue #518). Shared by the webhook ingest and poll paths so a webhook
// miss does not swallow the lifecycle event.
func reviewTransitionEvent(repo string, number int, pr *PullInfo, prev, list []PullReview, candidate *PullReview, fallbackURL string) (*PRLifecycleEvent, int64) {
	prevState, newState := deriveReviewState(prev), deriveReviewState(list)
	if newState == prevState || (newState != "approved" && newState != "changes_requested") {
		return nil, 0
	}
	var driver *PullReview
	for i := range list {
		r := &list[i]
		if !strings.EqualFold(strings.TrimSpace(r.State), "APPROVED") && !strings.EqualFold(strings.TrimSpace(r.State), "CHANGES_REQUESTED") {
			continue
		}
		if candidate != nil && r.ID != candidate.ID {
			continue
		}
		known := false
		for j := range prev {
			if prev[j].ID == r.ID {
				known = true
				break
			}
		}
		if known {
			continue
		}
		if driver == nil || r.ID > driver.ID {
			driver = r
		}
	}
	if driver == nil {
		return nil, 0
	}
	ev := prLifecycleEvent(repo, number, pr, newState, driver.User.Login)
	if ev.HTMLURL == "" {
		ev.HTMLURL = fallbackURL
	}
	return &ev, driver.ID
}

// automergeVerdict struct (issue #967): the single source of truth shared
// by the Slack lifecycle-event verdict (publishPREvent/automergeVerdict)
// and the board-card stamping (boardViewFromCards), so the Factory badge
// and the Slack chip can never disagree.
//
// Verdict: "eligible", "blocked", or "unknown" (a verdict input — PR
// record, policy, or file list — is not cached yet; the notifier renders a
// neutral "verdict pending" statement for this state, issue #988). FastPath names the passing gate behind "eligible":
// "maintainer-approval" or "policy". Reasons is the ordered gate trail
// behind "blocked": the FIRST entry is the single cause AutomergeReason
// carries (first hit wins); the remainder are secondary failing gates the
// renderer may surface alongside. Detail is the actuals-vs-limits comparison
// (caps, blocked-path hits) the same predicate stamped on the board card.
// Label is the repo's opt-in label name (policy.OptInLabel, defaulting to
// the fixed boardAutomergeLabel). OptedIn reports the opt-in label's
// presence — one INPUT of the policy-track verdict, never the sole
// determinant that short-circuits the policy comparison (issue #967).
type automergeVerdict struct {
	Verdict  string
	FastPath string
	Reasons  []string
	Detail   *BoardPolicy
	Label    string
	OptedIn  bool
	Merged   bool
}

// primary returns the first blocked reason (the single AutomergeReason
// cause). Empty for non-blocked verdicts.
func (v automergeVerdict) primary() string {
	if v.Verdict != "blocked" || len(v.Reasons) == 0 {
		return ""
	}
	return v.Reasons[0]
}

// branchAllowed reports whether pr's head branch passes the policy's
// allowedBranchPrefixes gate (gar allowedBranchPrefixes). A policy without
// the key (nil) imposes no gate; prefixes match as case-insensitive
// prefixes of the head branch.
func branchAllowed(policy *AutomergePolicy, pr *PullInfo) bool {
	if policy == nil || policy.AllowedBranchPrefixes == nil {
		return true
	}
	head := strings.TrimSpace(pr.Head)
	for _, pref := range policy.AllowedBranchPrefixes {
		pref = strings.TrimSpace(pref)
		if pref == "" {
			continue
		}
		if strings.HasPrefix(strings.ToLower(head), strings.ToLower(pref)) {
			return true
		}
	}
	return false
}

// verdictFromCache derives the verdict from already-cached state (the shape
// both the watcher cache and the board-card build path hold). Shared by
// TaskWatcher.automergeVerdict and boardViewFromCards; policy nil (or pr
// nil) yields "unknown" — the fail-open shape that predates issue #967, so
// the badge and the chip render no verdict from missing data rather than
// claiming "no automerge".
//
// Missing verdict inputs keep this contract end to end: a never-cached
// changed-file list (nil, e.g. a pr_opened straight off a webhook before the
// first poll sweep) yields "unknown" — not a truncated-/files over-report —
// while a fetched-but-short list against a blockedPaths policy stays blocked.
//
// Maintainer-approval fast path (issue #898, gar v0.15.0
// automergeOnMaintainerApproval): when the policy enables the key and a
// cached review qualifies — state APPROVED on the PR's current head SHA,
// author_association OWNER/MEMBER/COLLABORATOR, a non-bot reviewer that is
// not the PR author (see maintainerApprovalFastPathActive) — the verdict is
// "eligible" regardless of the opt-in label and the caps/blocked-path gates.
// The core invariants still apply inside the fast path: the PR must be open,
// non-draft, carry no policy block label, and be mergeable; any unknown
// (legacy record without author/mergeability, missing review association)
// fails closed to the normal verdict.
//
// Policy track (issue #967): a policy block label blocks outright; then a
// merged/closed PR keeps the "unknown" shape (the fast path requires
// state "open" and the pre-merge gates say nothing about how a PR landed).
// An open PR's opt-in label and policy-track reason gates are evaluated
// together with the caps/blocked-path comparison rather than short-
// circuiting on the label: the reasons list leads with the block label, the
// missing opt-in label, the branch-prefix gate, then the detail gates.
func verdictFromCache(policy *AutomergePolicy, pr *PullInfo, files []PullFileDetail, reviews []PullReview) automergeVerdict {
	label := effectiveOptInLabel(policy)
	if policy == nil || pr == nil {
		return automergeVerdict{Verdict: "unknown", Label: label}
	}
	v := automergeVerdict{Label: label, OptedIn: hasPullLabel(pr.Labels, label)}
	// The actuals-vs-limits comparison runs first (issue #967): it is the
	// detail both the card badge and the Slack chip expose, and it exists
	// for every verdict path — the fast-path pass rides alongside it
	// instead of short-circuiting it away.
	bp := withinPolicy(policy, pr, files)
	v.Detail = bp
	if bp == nil {
		return automergeVerdict{Verdict: "unknown", Label: label}
	}
	if maintainerApprovalFastPathActive(policy, pr, reviews) {
		// The fast-path predicate already checked the core invariants
		// (open, non-draft, no block label, mergeable); the opt-in label
		// and the caps/blocked-path gates are bypassed.
		v.Verdict = "eligible"
		v.FastPath = "maintainer-approval"
		return v
	}
	if pr.Merged || !strings.EqualFold(strings.TrimSpace(pr.State), "open") {
		// How a PR landed is decided at merge time by gar (merge-commit
		// pushes are not webhook-replayed); the pre-merge gates cannot
		// classify it, so a merged/closed PR keeps the "unknown" shape and
		// no eligibility chip (never "no automerge" on a merged PR, #967).
		return automergeVerdict{Verdict: "unknown", Label: label, Merged: pr.Merged, Detail: bp}
	}
	if files == nil && bp.BlockedPathsTruncated {
		// The changed-file list was never cached at all (a pr_opened
		// straight off a webhook before the first poll sweep): the
		// blocked-path comparison has no data to run, which is a missing
		// verdict input, not a truncated /files page. Keep the "unknown" /
		// no-chip shape per this function's contract instead of citing the
		// 100-record cap for data that was never fetched; a list that WAS
		// fetched but came back short stays blocked via the truncation
		// reason below.
		return automergeVerdict{Verdict: "unknown", Label: label, Detail: bp}
	}
	// A policy block label stops automerge outright (gar blockLabels),
	// opt-in label or no opt-in label: it leads the reason list so a
	// `skip-automerge` + `automerge` PR does not read as "eligible" while
	// gar refuses to merge it.
	if bl := policyBlockLabelHit(policy, pr.Labels); bl != "" {
		v.Reasons = append(v.Reasons, "block label: "+bl)
	}
	if !v.OptedIn {
		v.Reasons = append(v.Reasons, "missing "+label+" label")
	}
	if !branchAllowed(policy, pr) {
		// Same treatment as the other gates: when the policy declares
		// allowedBranchPrefixes, gar refuses to merge the PR, so a prefix
		// miss blocks (with an explicit reason) exactly like the caps.
		v.Reasons = append(v.Reasons, "branch not in allowedBranchPrefixes")
	}
	// The bare predicates (not "cap > 0 && !within") are the gate: an
	// explicit "maxChangedFiles": 0 / "maxChangedLines": 0 cap is a real
	// cap that any change violates, and withinPolicy keeps the Within* flag
	// true only when the key is absent from the policy.
	if !bp.WithinFiles {
		v.Reasons = append(v.Reasons, fmt.Sprintf("over maxChangedFiles (%d > %d)", pr.ChangedFiles, bp.MaxChangedFiles))
	}
	if !bp.WithinLines {
		// Report the effective counted lines (test/comment exclusions
		// applied when the policy enables them), not the raw sum.
		counted := bp.CountedLines
		if counted == 0 {
			counted = pr.Additions + pr.Deletions
		}
		v.Reasons = append(v.Reasons, fmt.Sprintf("over maxChangedLines (%d > %d)", counted, bp.MaxChangedLines))
	}
	if len(bp.BlockedPathHits) > 0 {
		if pat := firstBlockedPathPattern(policy, bp.BlockedPathHits); pat != "" {
			v.Reasons = append(v.Reasons, "blocked path: "+pat)
		} else {
			v.Reasons = append(v.Reasons, "blocked path: "+bp.BlockedPathHits[0])
		}
	}
	if bp.BlockedPathsTruncated {
		// /pulls/{n}/files truncated the list at its 100-record page cap,
		// so files beyond page one were never checked against blockedPaths.
		// Fail closed rather than reporting a clean verdict on partial data.
		v.Reasons = append(v.Reasons, "blocked-path check incomplete: file list truncated by the /files 100-record cap")
	}
	if len(v.Reasons) > 0 {
		v.Verdict = "blocked"
		return v
	}
	v.Verdict = "eligible"
	v.FastPath = "policy"
	return v
}

// automergeMergedOutcome classifies how an already-merged PR landed (issue
// #967): "maintainer-approval" only when the policy enables
// automergeOnMaintainerApproval and a review on the PR head SHA passes the
// identical human-maintainer identity gates the pre-merge fast path applies
// (reviewAuthorQualifies — OWNER/MEMBER/COLLABORATOR, non-bot, not the PR
// author); the repo policy's opt-in label (falling back to the fixed default)
// otherwise reads as "policy", but only when the policy-track gates the
// pre-merge verdict treats as determinative also pass (no policy block label
// — which closes the fast path pre-merge too — the allowedBranchPrefixes
// gate, and the caps/blocked-path comparison via withinPolicy): a PR that
// gar would have refused reads as a human override, not an automerge outcome,
// so it stamps no chip. Unknown (empty) when nothing qualifies —
// pr_merged then renders no eligibility chip rather than a stale pre-merge
// prediction. Cached review states carry GitHub's canonical spellings
// (APPROVED/APPROVALS...); the comparison is case-insensitive.
func automergeMergedOutcome(policy *AutomergePolicy, pr *PullInfo, files []PullFileDetail, reviews []PullReview) string {
	if pr == nil || !pr.Merged {
		return ""
	}
	// A policy block label stops automerge outright pre-merge — the fast
	// path fails closed on it (maintainerApprovalFastPathActive) — so a
	// block-labeled PR never stamps an eligibility chip post-merge either:
	// a human merge of such a PR was an override gar would have refused.
	if policyBlockLabelHit(policy, pr.Labels) != "" {
		return ""
	}
	if policy != nil && policy.AutomergeOnMaintainerApproval != nil && *policy.AutomergeOnMaintainerApproval {
		// GitHub review commit_ids are the PR head SHAs; the merge commit SHA
		// is the newly created merge/squash commit on the base branch, which
		// no review ever lands on. Match qualifying approvals against the
		// head SHA first (mirroring the pre-merge maintainerApprovalQualifies),
		// keeping the merge SHA only as a fallback for records without a
		// HeadSHA — matching against MergeCommitSHA first made the outcome
		// unreachable on freshly fetched merged PRs, which always carry it.
		headSHA := strings.TrimSpace(pr.HeadSHA)
		if headSHA == "" {
			headSHA = strings.TrimSpace(pr.MergeCommitSHA)
		}
		for _, rv := range reviews {
			if !strings.EqualFold(strings.TrimSpace(rv.State), "APPROVED") {
				continue
			}
			if headSHA != "" && strings.TrimSpace(rv.CommitID) != headSHA {
				continue
			}
			// The same identity gates maintainerApprovalQualifies applies
			// pre-merge: a self-approval or bot approval on the head commit
			// is not a human maintainer approval.
			if reviewAuthorQualifies(pr, rv) {
				return "maintainer-approval"
			}
		}
	}
	if hasPullLabel(pr.Labels, effectiveOptInLabel(policy)) {
		// The "policy" outcome reads as "gar merged it on the policy
		// track": apply the same determinative gates the pre-merge verdict
		// stacks behind the opt-in label — the branch-prefix gate and the
		// caps/blocked-path comparison (withinPolicy, including its
		// fail-closed truncation marker). Any failing gate means the merge
		// was a human override, so stamp no chip instead of crediting
		// automerge for a PR gar would have rejected. A nil comparison
		// result (withinPolicy returns nil only for an absent policy) also
		// fails closed — mirroring the pre-merge verdict, which reads a nil
		// policy as unknown and mints no chip.
		if branchAllowed(policy, pr) {
			if bp := withinPolicy(policy, pr, files); bp != nil && bp.WithinFiles && bp.WithinLines && len(bp.BlockedPathHits) == 0 && !bp.BlockedPathsTruncated {
				return "policy"
			}
		}
	}
	return ""
}

// effectiveOptInLabel returns the repo policy's optInLabel key when set,
// falling back to the fixed boardAutomergeLabel default (label-less policies
// have honored it since the verdict's introduction; issue #967). Shared by
// the verdict and the merged-outcome label gate so both honor the policy key.
func effectiveOptInLabel(policy *AutomergePolicy) string {
	if policy != nil && strings.TrimSpace(policy.OptInLabel) != "" {
		return strings.TrimSpace(policy.OptInLabel)
	}
	return boardAutomergeLabel
}

// publishPREvent emits one PR lifecycle event (pr_opened / pr_review /
// pr_merged, issue #511) on the hub event log with the Repo envelope set.
// The merge-gate verdict (issue #785, policy-based since issue #967) is
// stamped from the cached board state at publish time — publishEvent is
// non-blocking; the caller must NOT hold w.mu (automergeVerdict takes w.mu
// through the cache getters).
func (w *TaskWatcher) publishPREvent(evType string, ev PRLifecycleEvent) {
	if w.hub == nil {
		return
	}
	if ev.Automerge == "" {
		if v := w.automergeVerdictFor(ev.Repo, ev.PRNumber); v.Verdict == "eligible" || v.Verdict == "blocked" {
			ev.Automerge = v.Verdict
			ev.AutomergeReason = v.primary()
			if v.Verdict == "eligible" {
				ev.AutomergeFastPath = v.FastPath
			} else {
				// Carry the full ordered gate trail (issue #988) so the
				// Slack chip can expose every failing gate, not just the
				// label-lead AutomergeReason — same trail the board policy
				// modal renders.
				ev.AutomergeReasons = v.Reasons
			}
		} else if v.Merged {
			// A merged PR tells the outcome, not a stale prediction (#967):
			// verified maintainer approval on the merge SHA reads as the fast
			// path, an opted-in label otherwise; nothing determinable (or
			// anything gar would have refused) leaves the verdict unknown —
			// the notifier renders its neutral "verdict pending" statement
			// rather than silence (issue #988).
			if out := automergeMergedOutcome(w.getPolicy(ev.Repo), w.getPull(ev.Repo, ev.PRNumber), w.getFiles(ev.Repo, ev.PRNumber), w.getReviews(ev.Repo, ev.PRNumber)); out != "" {
				ev.Automerge = "eligible"
				ev.AutomergeFastPath = out
			}
		}
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	w.hub.publishEvent(events.Event{Type: evType, Repo: ev.Repo, Payload: json.RawMessage(b)})
}

// automergeVerdict derives the merge-gate verdict (issue #785, policy-based
// since issue #967) for a PR lifecycle event from the already-cached board
// state via verdictFromCache: the repo's automerge-policy.json (policyData),
// the PR's cached record (prData), the changed-file list (filesData), and
// the cached reviews (reviewsData). It never fetches: a pr_opened straight
// off a webhook before the first poll sweep has no policy or file cache yet
// and fails open to "unknown" (the notifier renders its neutral "verdict
// pending" statement, issue #988) rather than claiming "no automerge" from
// missing data.
//
// Callers must NOT hold w.mu (this takes it through the cache getters);
// every publishPREvent caller already publishes outside the lock.
func (w *TaskWatcher) automergeVerdictFor(repo string, number int) automergeVerdict {
	p := w.getPull(repo, number)
	if p == nil {
		return automergeVerdict{Verdict: "unknown"}
	}
	return verdictFromCache(w.getPolicy(repo), p, w.getFiles(repo, number), w.getReviews(repo, number))
}

// automergeVerdict keeps the (verdict, reason) convenience shape over
// automergeVerdictFor: the verdict plus its primary blocked reason.
func (w *TaskWatcher) automergeVerdict(repo string, number int) (string, string) {
	v := w.automergeVerdictFor(repo, number)
	return v.Verdict, v.primary()
}

// maintainerApprovalQualifies reports whether rv is a qualifying verified-
// human maintainer approval for pr under gar v0.15.0's
// automergeOnMaintainerApproval rule (issue #898): state APPROVED, on the
// PR's exact current head SHA, from an OWNER/MEMBER/COLLABORATOR whose login
// is not a bot ([bot] suffix, "Approved by merge-bot:" body prefix) and not
// the PR author. Legacy cached inputs fail closed: an empty author_association
// (pre-#898 review blobs) or a missing PR author never qualify.
func maintainerApprovalQualifies(pr *PullInfo, rv PullReview) bool {
	if !strings.EqualFold(strings.TrimSpace(rv.State), "APPROVED") {
		return false
	}
	if pr.HeadSHA == "" || rv.CommitID != pr.HeadSHA {
		return false
	}
	return reviewAuthorQualifies(pr, rv)
}

// reviewAuthorQualifies reports whether rv's author passes the human
// maintainer identity gates of the automergeOnMaintainerApproval fast path
// (issue #898), independent of which SHA the review sits on: state is the
// caller's choice (both callers filter APPROVED first), but association must
// be OWNER/MEMBER/COLLABORATOR, the login must be a non-bot account (no
// "[bot]" suffix, no "Approved by merge-bot:" body prefix), and the reviewer
// must not be the PR author — a missing author (legacy cached PR record)
// fails closed rather than comparing "" against the review login. Shared by
// the pre-merge fast path and the merged-outcome classifier so the identical
// approval claim is judged identically.
func reviewAuthorQualifies(pr *PullInfo, rv PullReview) bool {
	switch strings.ToUpper(strings.TrimSpace(rv.AuthorAssociation)) {
	case "OWNER", "MEMBER", "COLLABORATOR":
	default:
		return false
	}
	login := strings.TrimSpace(rv.User.Login)
	if login == "" || strings.HasSuffix(login, "[bot]") {
		return false
	}
	if strings.HasPrefix(strings.TrimSpace(rv.Body), "Approved by merge-bot:") {
		return false
	}
	if pr == nil || pr.Author == "" || strings.EqualFold(login, pr.Author) {
		return false
	}
	return true
}

// maintainerApprovalFastPathActive reports whether the
// automergeOnMaintainerApproval fast path (issue #898) is active for pr:
// the policy enables the key, the PR keeps the core invariants (open,
// non-draft, no policy block label, mergeable — all case-insensitive /
// nil-fail-closed), and at least one cached review qualifies
// (maintainerApprovalQualifies). Shared by the automergeVerdict funnel
// (Slack verdicts) and the board-card build path so the Factory chip and the
// lifecycle-event verdict always agree.
func maintainerApprovalFastPathActive(policy *AutomergePolicy, pr *PullInfo, reviews []PullReview) bool {
	if policy == nil || pr == nil {
		return false
	}
	if policy.AutomergeOnMaintainerApproval == nil || !*policy.AutomergeOnMaintainerApproval {
		return false
	}
	if !strings.EqualFold(strings.TrimSpace(pr.State), "open") || pr.Draft {
		return false
	}
	if policyBlockLabelHit(policy, pr.Labels) != "" {
		return false
	}
	if pr.Mergeable == nil || !*pr.Mergeable {
		return false
	}
	for i := range reviews {
		if maintainerApprovalQualifies(pr, reviews[i]) {
			return true
		}
	}
	return false
}

// policyBlockLabelHit returns the first policy block label present on the
// PR's labels (case-insensitive via hasPullLabel), or "" when the policy is
// nil (legacy blob: no block labels) or no block label is present. Shared
// by the fast-path predicate and the normal verdict so both honor
// gar blockLabels identically.
func policyBlockLabelHit(policy *AutomergePolicy, labels []string) string {
	if policy == nil {
		return ""
	}
	for _, bl := range policy.BlockLabels {
		if hasPullLabel(labels, bl) {
			return bl
		}
	}
	return ""
}

// hasPullLabel reports whether a PR's labels carry name (case-insensitive,
// matching GitHub's label semantics).
func hasPullLabel(labels []string, name string) bool {
	for _, l := range labels {
		if strings.EqualFold(strings.TrimSpace(l), name) {
			return true
		}
	}
	return false
}

// firstBlockedPathPattern returns the first blockedPaths glob matching any
// of hits (the file paths withinPolicy flagged), so the verdict reason
// names the policy rule rather than one arbitrary file. Empty when no
// pattern matches (cannot happen for hits produced by withinPolicy).
func firstBlockedPathPattern(policy *AutomergePolicy, hits []string) string {
	for _, f := range hits {
		for _, pat := range policy.BlockedPaths {
			if matchPathPattern(pat, f) {
				return pat
			}
		}
	}
	return ""
}

// webhookReview applies a "pull_request_review" event payload to reviewsData,
// upserting by review ID (replace same-ID, keep the list sorted by ID) so the
// derived review-state chip updates immediately.
func (w *TaskWatcher) webhookReview(ctx context.Context, rv *GitHubWebhookReview) {
	if rv == nil || rv.ID <= 0 || rv.PullRequest.Number <= 0 {
		return
	}
	repo := strings.TrimSpace(rv.Repo.FullName)
	if repo == "" {
		return
	}
	review := PullReview{
		ID:                rv.ID,
		State:             rv.State,
		Body:              rv.Body,
		CommitID:          rv.CommitID,
		HTMLURL:           rv.HTMLURL,
		SubmittedAt:       rv.SubmittedAt,
		AuthorAssociation: rv.AuthorAssociation,
	}
	review.User.Login = rv.User.Login
	// A "dismissed" delivery is terminal for this review ID: record the
	// DISMISSED state so deriveReviewState stops counting it and a replayed
	// submitted/edited delivery cannot resurrect the old approval.
	if strings.EqualFold(strings.TrimSpace(rv.Action), "dismissed") {
		review.State = "DISMISSED"
	}
	w.mu.Lock()
	key := fmt.Sprintf("%s#%d", repo, rv.PullRequest.Number)
	prevReviews := w.reviewsData[key]
	prevPR := w.prData[key]
	mark := w.prNotified[key]
	dismissed := strings.EqualFold(strings.TrimSpace(rv.Action), "dismissed")
	for i := range w.reviewsData[key] {
		if w.reviewsData[key][i].ID != review.ID {
			continue
		}
		// Stale guard (mirrors webhookIssue/webhookPullRequest): a cached
		// same-ID review that is dismissed or strictly newer by
		// submitted_at wins over the payload.
		cached := &w.reviewsData[key][i]
		if strings.EqualFold(cached.State, "DISMISSED") {
			w.mu.Unlock()
			return
		}
		if strings.EqualFold(strings.TrimSpace(rv.Action), "dismissed") {
			break
		}
		cachedAt := parseCacheTime(cached.SubmittedAt)
		payloadAt := parseCacheTime(rv.SubmittedAt)
		if !cachedAt.IsZero() && !payloadAt.IsZero() && cachedAt.After(payloadAt) {
			w.mu.Unlock()
			return
		}
		break
	}
	list := make([]PullReview, 0, len(w.reviewsData[key])+1)
	list = append(list, w.reviewsData[key]...)
	replaced := false
	for i := range list {
		if list[i].ID == review.ID {
			list[i] = review
			replaced = true
			break
		}
	}
	if !replaced {
		list = append(list, review)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].ID < list[j].ID })
	changed := !jsonDeepEqual(w.reviewsData[key], list)
	// pr_review transition (issue #511, watermark-gated per #518): the just-
	// submitted qualifying review must drive the derived-state flip AND be
	// newer than the PR's persisted review watermark (LastReviewID). The
	// webhook delivery is itself the observation of the review, so an unseen
	// (zero) watermark emits; a re-delivered review ID lands behind the
	// watermark the first emission set and publishes nothing — no reliance on
	// the notifier's dedup cooldown. Dismissed deliveries publish nothing.
	var reviewEvent *PRLifecycleEvent
	if !dismissed {
		if ev, driverID := reviewTransitionEvent(repo, rv.PullRequest.Number, prevPR, prevReviews, list, &review, rv.PullRequest.HTMLURL); ev != nil && driverID > mark.LastReviewID {
			mark.ReviewState = deriveReviewState(list)
			mark.LastReviewID = driverID
			w.prNotified[key] = mark
			reviewEvent = ev
		}
	}
	w.reviewsData[key] = list
	w.mu.Unlock()
	if changed {
		w.upsertPRCache(ctx, repo, rv.PullRequest.Number)
		w.broadcastWebhookUpdate()
	}
	if reviewEvent != nil {
		w.publishPREvent("pr_review", *reviewEvent)
	}
}

// webhookPRsForSHA returns the PR numbers of repo whose cached PullInfo
// matches the predicate. Caller must hold w.mu.
func (w *TaskWatcher) webhookPRsForSHALocked(repo string, match func(*PullInfo) bool) []int {
	prefix := repo + "#"
	out := []int{}
	for k, pr := range w.prData {
		if !strings.HasPrefix(k, prefix) || pr == nil || !match(pr) {
			continue
		}
		if n, err := strconv.Atoi(strings.TrimPrefix(k, prefix)); err == nil {
			out = append(out, n)
		}
	}
	sort.Ints(out)
	return out
}

// webhookCheckRun applies a "check_run" event payload to checksData, keyed
// by check name on the head SHA. Stale guard: a same-named cached run with a
// higher Id wins. Persistence rides the PR envelope: the repo's PRs whose
// HeadSHA matches are write-through persistenced (the in-memory update
// applies even when none is found).
func (w *TaskWatcher) webhookCheckRun(ctx context.Context, cr *GitHubWebhookCheckRun) {
	if cr == nil || cr.Name == "" || strings.TrimSpace(cr.HeadSHA) == "" {
		return
	}
	repo := strings.TrimSpace(cr.Repo.FullName)
	if repo == "" {
		return
	}
	run := CheckRunInfo{Id: cr.ID, Name: cr.Name, Status: cr.Status, Conclusion: cr.Conclusion}
	w.mu.Lock()
	key := fmt.Sprintf("%s#%s", repo, cr.HeadSHA)
	prev := w.checksData[key]
	idx := -1
	for i := range prev {
		if prev[i].Name == cr.Name {
			idx = i
			break
		}
	}
	if idx >= 0 && prev[idx].Id > run.Id {
		// Stale delivery: the cached run for this name is newer.
		w.mu.Unlock()
		return
	}
	list := make([]CheckRunInfo, 0, len(prev)+1)
	if idx >= 0 {
		// Replace in place, keeping the other checks that follow idx
		// (same semantics as mergeBoardRuns' in-place replacement) —
		// dropping them would make aggregatePushRuns-style verdicts lose
		// those checks' conclusions until the next poll.
		list = append(list, prev[:idx]...)
		list = append(list, prev[idx+1:]...)
	} else {
		list = append(list, prev...)
	}
	list = append(list, run)
	changed := !jsonDeepEqual(prev, list)
	w.checksData[key] = list
	persist := w.webhookPRsForSHALocked(repo, func(pr *PullInfo) bool { return pr.HeadSHA == cr.HeadSHA })
	w.mu.Unlock()
	if changed {
		for _, n := range persist {
			w.upsertPRCache(ctx, repo, n)
		}
		w.broadcastWebhookUpdate()
	}
}

// webhookWorkflowRun applies a "workflow_run" event payload (push events
// only) to runsData, keyed by workflowKey on the merge SHA. The stale guard
// routes through boardRunProgresses so same-run stage progressions (queued →
// in_progress → completed, which all carry the same immutable created_at) are
// honored; a re-run supersedes a cached completed verdict both when GitHub
// reports a distinct newer record (new html_url / created_at) and for the
// canonical same-run shape — the run record is reused with an incremented
// run_attempt, superseded ahead of the stage rules by boardRunProgresses'
// same-RunID attempt guards, while a late/redelivered OLDER-attempt payload of
// the same run record (GitHub's at-least-once redelivery mid-re-run) is
// dropped by the same guards so the attempt N-1 verdict can never regress
// the cached attempt N state. runsFetched is deliberately NOT set:
// run-set definitiveness remains the poller's job, so a late webhook run cannot pin a vacuous terminal. Persistence scans the
// repo's PRs whose MergeCommitSHA matches.
func (w *TaskWatcher) webhookWorkflowRun(ctx context.Context, wr *GitHubWebhookWorkflowRun) {
	if wr == nil || wr.Event != "push" || strings.TrimSpace(wr.HeadSHA) == "" {
		return
	}
	repo := strings.TrimSpace(wr.Repo.FullName)
	if repo == "" {
		return
	}
	run := ActionsRunInfo{
		Status:     wr.Status,
		Conclusion: wr.Conclusion,
		HTMLURL:    wr.HTMLURL,
		CreatedAt:  wr.CreatedAt,
		Path:       wr.Path,
		Name:       wr.Name,
		RunID:      wr.ID,
		Attempt:    wr.RunAttempt,
	}
	w.mu.Lock()
	key := fmt.Sprintf("%s#%s", repo, wr.HeadSHA)
	prev := w.runsData[key]
	k := workflowKey(run)
	idx := -1
	for i := range prev {
		if workflowKey(prev[i]) == k {
			idx = i
			break
		}
	}
	if idx >= 0 {
		cached := prev[idx]
		switch {
		case cached.Status == "completed" && run.Status != "completed" && distinctNewerWebhookRun(cached, run):
			// A distinct superseding record (new html_url / created_at, e.g. a
			// producer that minted a separate run instead of bumping the
			// attempt) supersedes the cached completed verdict even while in
			// queued/in_progress: the immutable webhook identifiers make a
			// distinct newer run unambiguous, and boardRunProgresses'
			// completed-never-regresses rule must not pin the stale verdict.
		case !boardRunProgresses(cached, run):
			// Same workflow key, superseded/stale or non-progressing delivery
			// (boardRunProgresses honors same-run stage progressions such as the
			// queued → in_progress → completed workflow_run deliveries, which all
			// carry the same immutable created_at).
			w.mu.Unlock()
			return
		}
	}
	list := make([]ActionsRunInfo, 0, len(prev)+1)
	if idx >= 0 {
		// Replace in place, keeping the other workflows' runs that follow
		// idx on this merge SHA (same semantics as mergeBoardRuns' in-place
		// replacement) — dropping them would let aggregatePushRuns decide
		// the verdict without those workflows' conclusions until the next
		// poll.
		list = append(list, prev[:idx]...)
		list = append(list, prev[idx+1:]...)
	} else {
		list = append(list, prev...)
	}
	list = append(list, run)
	changed := !jsonDeepEqual(prev, list)
	w.runsData[key] = list
	persist := w.webhookPRsForSHALocked(repo, func(pr *PullInfo) bool { return pr.MergeCommitSHA == wr.HeadSHA })
	w.mu.Unlock()
	if changed {
		for _, n := range persist {
			w.upsertPRCache(ctx, repo, n)
		}
		w.broadcastWebhookUpdate()
	}
}

// distinctNewerWebhookRun reports whether r is a strictly-newer distinct run
// record against cached c (a producer that minted a separate run instead of
// bumping the attempt — GitHub's own re-runs reuse the record and are handled
// by boardRunProgresses' same-RunID attempt guards). The webhook path carries GitHub's immutable
// identifiers, so this is decidable: an equal html_url is the same run record
// (no regression, whatever the created_at skew), differing html_urls with a
// not-older created_at mark a distinct superseding record, and without
// comparable URLs a strictly newer created_at (immutable per run) implies a
// distinct newer record.
func distinctNewerWebhookRun(c, r ActionsRunInfo) bool {
	if c.HTMLURL != "" && r.HTMLURL != "" {
		return c.HTMLURL != r.HTMLURL && r.CreatedAt >= c.CreatedAt
	}
	return r.CreatedAt > c.CreatedAt
}

// webhookRefAsync handles create/delete (tag push) events off-request: the
// tag set is re-fetched and release chips re-resolved in a bounded
// background job (both may issue GitHub reads, unlike the five in-memory
// data events). Tag deletion takes the same path: the changed tag set drives
// invalidateReleaseCacheForRepoLocked re-resolution. Per-repo coalescing:
// while one repo's rebuild is in flight, later deliveries of that repo set a
// single queued re-run instead of spawning another concurrent job (a
// release script pushing K tags would otherwise fan out K hub-wide
// rebuilds); the re-run's fetchTags observes the newest tag set.
func (w *TaskWatcher) webhookRefAsync(ev GitHubWebhookEvent) {
	if ev.Ref == nil || ev.Ref.RefType != "tag" {
		return
	}
	repo := strings.TrimSpace(ev.Repo)
	if repo == "" || w.hub == nil || w.fetcher == nil {
		return
	}
	w.mu.Lock()
	if w.webhookRefRunning[repo] {
		w.webhookRefQueued[repo] = true
		w.mu.Unlock()
		return
	}
	w.webhookRefRunning[repo] = true
	w.mu.Unlock()
	go w.runWebhookRefJob(repo)
}

// runWebhookRefJob runs the repo's tag rebuild (see runWebhookRefOnce), then
// either stops or performs the single queued re-run requested by a later tag
// delivery (see webhookRefAsync), clearing the in-flight flag on exit.
func (w *TaskWatcher) runWebhookRefJob(repo string) {
	for {
		w.runWebhookRefOnce(repo)
		w.mu.Lock()
		queued := w.webhookRefQueued[repo]
		delete(w.webhookRefQueued, repo)
		if !queued {
			delete(w.webhookRefRunning, repo)
		}
		w.mu.Unlock()
		if !queued {
			return
		}
	}
}

// runWebhookRefOnce re-fetches the repo's tag set and re-resolves release
// chips for the repo's cards in a bounded background job.
func (w *TaskWatcher) runWebhookRefOnce(repo string) {
	ctx, cancel := context.WithTimeout(context.Background(), webhookRefJobTimeout)
	defer cancel()
	sweep := &sweepState{polledRuns: map[string]bool{}}
	if w.fetchTags(ctx, repo) {
		sweep.markChanged()
	}
	metas := w.hub.listSessionMetas(ctx)
	if metas != nil {
		cards := w.boardViews(w.hub.normalizeSessions(ctx, metas))
		repoCards := make([]*taskCard, 0, len(cards))
		for _, c := range cards {
			if c != nil && c.repo == repo {
				repoCards = append(repoCards, c)
			}
		}
		w.resolveReleases(ctx, repoCards, sweep)
	}
	if sweep.changedNow() {
		w.broadcastWebhookUpdate()
	}
}
