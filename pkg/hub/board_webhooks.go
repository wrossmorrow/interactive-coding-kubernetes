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
	"github.com/wrossmorrow/k8s-agents/pkg/hub/notify"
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
		Number:    iss.Number,
		Title:     iss.Title,
		State:     iss.State,
		UpdatedAt: iss.UpdatedAt,
		ClosedAt:  iss.ClosedAt,
		Labels:    iss.Labels,
		HTMLURL:   iss.HTMLURL,
		DependsOn: parseIssueDependencies(iss.Body),
	}
	w.mu.Lock()
	key := fmt.Sprintf("%s#%d", repo, iss.Number)
	if cached := w.issueData[key]; cached != nil {
		// Stale guard: a cached issue strictly newer than the payload wins.
		cachedAt := parseCacheTime(cached.UpdatedAt)
		payloadAt := parseCacheTime(iss.UpdatedAt)
		if !cachedAt.IsZero() && !payloadAt.IsZero() && cachedAt.After(payloadAt) {
			w.mu.Unlock()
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
	}
	w.mu.Unlock()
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
	}
	w.mu.Lock()
	key := fmt.Sprintf("%s#%d", repo, pr.Number)
	changed := false
	prMerged := false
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
				prMerged = true
			}
			w.mu.Unlock()
			if changed {
				w.upsertPRCache(ctx, repo, pr.Number)
				w.broadcastWebhookUpdate()
				if prMerged {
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
	// PR lifecycle transitions (issue #511): computed old-vs-new so webhook
	// retries and stale deliveries never re-notify. A first-seen "opened"
	// delivery, a fresh-cached "opened" (the poll-wins race below), a draft →
	// ready flip, and the cached Merged false → true flip (merge-monotonic
	// guards above already prevent demotions) are the only real transitions;
	// the events publish outside w.mu below.
	action := strings.ToLower(strings.TrimSpace(pr.Action))
	prOpened := action == "opened" && prev == nil
	// Poll-wins race (issue #511 review): the poll path deliberately never
	// notifies a first-seen PR, so if a sweep (or a peer's cache-restore
	// apply) caches this just-opened PR in the seconds between its creation
	// and GitHub's variable-latency "opened" delivery, prev != nil and the
	// first-seen exclusion above would swallow the open forever. Emit anyway
	// when the cached record is demonstrably still at the open: its GitHub
	// updated_at is within openedRaceFreshWindow, so the record carries the
	// open payload's state and no path has announced it yet (a restart
	// hydration of a long-settled PR has an old updated_at and stays
	// excluded). A re-delivery of an already-announced open lands inside
	// the notifier's dedup cooldown and collapses there; once the window
	// closes, the cached updated_at is stale and the delivery notifies
	// nothing.
	if !prOpened && action == "opened" && prev != nil && !prev.Merged && openedRaceFresh(prev) {
		prOpened = true
	}
	if !prOpened && prev != nil && action == "ready_for_review" && prev.Draft && !info.Draft {
		prOpened = true
	}
	prMerged = prMergedTransition(prev, info)
	w.prData[key] = info
	w.mu.Unlock()
	if changed {
		w.upsertPRCache(ctx, repo, pr.Number)
		w.broadcastWebhookUpdate()
	}
	// Publishing sits outside the changed gate: in the poll-wins race the
	// cached record already equals the "opened" payload (changed == false),
	// yet the open itself was never announced and must still notify. A
	// prMerged flip always implies a change, so its publish is unaffected.
	switch {
	case prOpened:
		w.publishPREvent("pr_opened", prLifecycleEvent(repo, pr.Number, info, action, ""))
	case prMerged:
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

// pendingPREvent is a lifecycle event detected while w.mu was held, queued
// for publishing once the lock is released (see enqueuePREventLocked).
type pendingPREvent struct {
	evType string
	ev     PRLifecycleEvent
}

// enqueuePREventLocked queues a PR lifecycle event detected while w.mu is
// held: publishPREvent must run unlocked, so the applyBoardSnapshotLocked
// callers drain and publish the queue after releasing the lock. Caller must
// hold w.mu.
func (w *TaskWatcher) enqueuePREventLocked(evType string, ev PRLifecycleEvent) {
	w.pendingPREvents = append(w.pendingPREvents, pendingPREvent{evType: evType, ev: ev})
}

// drainPREvents returns and clears the queued lifecycle events. The caller
// publishes them (via publishDrainedPREvents) after releasing w.mu.
func (w *TaskWatcher) drainPREvents() []pendingPREvent {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := w.pendingPREvents
	w.pendingPREvents = nil
	return out
}

// publishDrainedPREvents publishes lifecycle events queued under w.mu. Each
// event publishes like publishPREvent; the caller must NOT hold w.mu.
func (w *TaskWatcher) publishDrainedPREvents(pending []pendingPREvent) {
	for _, p := range pending {
		w.publishPREvent(p.evType, p.ev)
	}
}

// openedRaceFreshWindow bounds the webhook poll-wins-race freshness check:
// a cached record whose GitHub updated_at is this recent is still at the
// PR's open state, so an "opened" delivery to it is the real first open and
// must notify. The window is sized to the notifier's default dedup cooldown
// (notify.DefaultDedupCooldown): a GitHub re-delivery of an open that was
// already announced emits again, but inside the cooldown the notifier
// collapses the duplicate on the shared pr_opened dedup key; past the window
// the cached updated_at is too old to pass openedRaceFresh.
const openedRaceFreshWindow = notify.DefaultDedupCooldown

// openedRaceFresh reports whether prev's GitHub updated_at is recent enough
// that the cached record still reflects the PR's open (see
// openedRaceFreshWindow). An unset/unparseable updated_at maps to the zero
// time and is never fresh.
func openedRaceFresh(prev *PullInfo) bool {
	prevAt := parseCacheTime(prev.UpdatedAt)
	if prevAt.IsZero() {
		return false
	}
	return time.Since(prevAt) <= openedRaceFreshWindow
}

// prOpenTransition reports whether prev → next is a pr_opened transition for
// the paths without a webhook action (the poll and cache-restore paths): the
// draft → ready flip. A first-seen record (prev == nil) is deliberately
// excluded, mirroring the cache-restore path: on a cold boot with an empty
// board cache every tracked PR is first-seen and indistinguishable from
// long-settled state, so notifying would storm on every hub restart. Real
// first opens are covered by the webhook "opened" action — including the
// poll-wins race, where the webhook emits for a just-cached fresh record
// (openedRaceFresh) — so an open missed entirely by the webhook still
// notifies via the draft → ready flip or the later merge.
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

// reviewTransitionEvent detects the pr_review lifecycle transition (issue
// #511) between two review lists: the derived review state must change to
// approved/changes_requested, driven by a NEW qualifying review (ID absent
// from prev, state APPROVED or CHANGES_REQUESTED). candidate, when non-nil,
// restricts the event to that specific review (the webhook path's just-
// submitted review); nil lets the latest new qualifying review drive the
// event (the poll path, which has no single submitted review). Returns nil
// when nothing qualifies. Shared by the webhook ingest and poll paths so a
// webhook miss does not swallow the lifecycle event.
func reviewTransitionEvent(repo string, number int, pr *PullInfo, prev, list []PullReview, candidate *PullReview, fallbackURL string) *PRLifecycleEvent {
	prevState, newState := deriveReviewState(prev), deriveReviewState(list)
	if newState == prevState || (newState != "approved" && newState != "changes_requested") {
		return nil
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
		return nil
	}
	ev := prLifecycleEvent(repo, number, pr, newState, driver.User.Login)
	if ev.HTMLURL == "" {
		ev.HTMLURL = fallbackURL
	}
	return &ev
}

// publishPREvent emits one PR lifecycle event (pr_opened / pr_review /
// pr_merged, issue #511) on the hub event log with the Repo envelope set.
// publishEvent is non-blocking; the caller must NOT hold w.mu.
func (w *TaskWatcher) publishPREvent(evType string, ev PRLifecycleEvent) {
	if w.hub == nil {
		return
	}
	b, err := json.Marshal(ev)
	if err != nil {
		return
	}
	w.hub.publishEvent(events.Event{Type: evType, Repo: ev.Repo, Payload: json.RawMessage(b)})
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
		ID:          rv.ID,
		State:       rv.State,
		Body:        rv.Body,
		CommitID:    rv.CommitID,
		HTMLURL:     rv.HTMLURL,
		SubmittedAt: rv.SubmittedAt,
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
	// pr_review transition (issue #511): a NEW qualifying review (new ID,
	// not dismissed, not a re-delivery) whose submission flips the derived
	// review state to approved/changes_requested. Re-delivered IDs and
	// dismissed deliveries publish nothing.
	var reviewEvent *PRLifecycleEvent
	if !dismissed {
		reviewEvent = reviewTransitionEvent(repo, rv.PullRequest.Number, prevPR, prevReviews, list, &review, rv.PullRequest.HTMLURL)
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
		list = append(list, prev[:idx]...)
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
// only) to runsData, keyed by workflowKey on the merge SHA. runsFetched is
// deliberately NOT set: run-set definitiveness remains the poller's job, so
// a late webhook run cannot pin a vacuous terminal. Persistence scans the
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
		if prev[idx].CreatedAt >= run.CreatedAt {
			// Same workflow, no newer payload: superseded/stale delivery.
			w.mu.Unlock()
			return
		}
	}
	list := make([]ActionsRunInfo, 0, len(prev)+1)
	if idx >= 0 {
		list = append(list, prev[:idx]...)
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
