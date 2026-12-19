// Reaction handling (issue #656): a reaction_added event on a planner
// issue-draft message acts on that one draft, so 👍 on a draft message is
// the natural gesture next to the in-thread !submit command. The draft
// messages posted by the notifier (issue #647) record their
// (channel, ts) in the shared notify.ThreadStore under the deterministic
// seam key "<sessionID>#draft:<i>#<fp>" (postDraftMessages, contract in
// pkg/hub/draftseam); this file resolves a reaction through that seam and
// dispatches the configured action.
//
// Fail-closed like every other command surface: the reacting user must be
// in the allowlist, and with repo-scope enforcement on (Config.Authorizer
// set) must hold PermWrite+ on the session's repo — both create/solve and
// the feedback prompt drive GitHub-facing/session work, so they share
// runSubmit's gate. Only seam keys ("<sessionID>#draft:<i>#<fp>") qualify;
// session roots, pr:/issue:/repo#N notification roots and any other thread
// are inert. Submitting actions verify the reacted draft's identity
// against the session's CURRENT draft chain (the fingerprint in the seam key
// vs the draft now at that ordinal) AND thread that fingerprint into the
// fingerprint-verified submit seam (DraftFingerprintSubmitter), where the
// hub re-checks it against its own post-flush transcript read atomically;
// both refuse when the planner re-drafted after the message was posted —
// otherwise a reaction on a stale draft message would submit the wrong
// issue. The shortcode→
// action mapping is fixed-enum (create-issue | create-and-solve |
// request-feedback), so it cannot escalate beyond the three wired actions.

package slackbot

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
	"github.com/wrossmorrow/k8s-agents/pkg/hub/state"
)

// Reaction actions: the fixed enum a shortcode may map to.
const (
	// reactionActionCreateIssue submits the reacted-to draft as one issue
	// (mode "": the create-only SubmitPlannerDraftsSelected mode).
	reactionActionCreateIssue = "create-issue" // reactionActionCreateAndSolve submits the draft and starts solving it
	// (mode hub.PlannerDraftModeSolve). Dependency ordering / queued-solution
	// semantics come for free from submitPlannerDrafts (ascending index
	// order, "Depends on: <title>" rewriting, per-session mutex, Reused
	// dedup) — no new ordering logic lives here.
	reactionActionCreateAndSolve = "create-and-solve"
	// reactionActionRequestFeedback prompts the owning planner session so it
	// asks the user for more details before anything is submitted.
	reactionActionRequestFeedback = "request-feedback"
)

// DefaultReactionActions is the built-in shortcode→action map applied when
// Config.ReactionActions is empty/unset: 👍 creates, ✅ creates+solves,
// ✖/👎 request feedback.
const DefaultReactionActions = "+1=" + reactionActionCreateIssue +
	",white_check_mark=" + reactionActionCreateAndSolve +
	",x=" + reactionActionRequestFeedback +
	",-1=" + reactionActionRequestFeedback

// reactionEvent is the reaction_added event payload: the reacted-to item
// ({"type":"message","channel":…,"ts":…}), the bare reaction shortcode (no
// colons), and the reacting member.
type reactionEvent struct {
	Type     string `json:"type"`
	User     string `json:"user"`
	Reaction string `json:"reaction"`
	Item     struct {
		Type    string `json:"type"`
		Channel string `json:"channel"`
		TS      string `json:"ts"`
	} `json:"item"`
}

// parseReactionActions parses the comma-separated "shortcode=action" spec
// into the dispatch map. Shortcodes are bare Slack names (no colons);
// actions are the fixed enum, so the mapping can never escalate beyond the
// three wired actions. Malformed entries (missing "=", an empty side, or an
// unknown action) fail startup, exactly like the UserMap parse.
func parseReactionActions(spec string) (map[string]string, error) {
	out := map[string]string{}
	for _, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		code, action, found := strings.Cut(entry, "=")
		code, action = strings.TrimSpace(code), strings.TrimSpace(action)
		if !found || code == "" || action == "" {
			return nil, fmt.Errorf("slackbot: invalid ReactionActions entry %q (want shortcode=action pairs)", entry)
		}
		switch action {
		case reactionActionCreateIssue, reactionActionCreateAndSolve, reactionActionRequestFeedback:
		default:
			return nil, fmt.Errorf("slackbot: invalid ReactionActions action %q in entry %q (want %s, %s, or %s)", action, entry, reactionActionCreateIssue, reactionActionCreateAndSolve, reactionActionRequestFeedback)
		}
		out[code] = action
	}
	if len(out) == 0 {
		return nil, errors.New("slackbot: ReactionActions resolved to no entries")
	}
	return out, nil
}

// parseDraftSeamKey parses the notifier's draft-message seam key
// "<sessionID>#draft:<i>#<fp>" (issue #647/#656, contract in
// pkg/hub/draftseam) into its session id, the 0-based hub-ordinal index i —
// the same index space SubmitPlannerDraftsSelected takes — and the reacted
// draft's title fingerprint. Keys that are not seam keys (session roots,
// "pr:"/"issue:"/"repo#N" notification roots, legacy fingerprint-less
// "#draft:<i>" keys, anything else) report false and the caller stays inert.
func parseDraftSeamKey(key string) (sessionID string, idx int, fingerprint string, ok bool) {
	return draftseam.Parse(key)
}

// runReaction handles one reaction_added event (issue #656): resolve the
// reacted-to (channel, ts) through the thread store, require a
// "<sessionID>#draft:<i>#<fp>" seam key, gate the reacting user (allowlist,
// then PermWrite+ on the session's repo when enforcement is on — both
// actions drive GitHub-facing/session work), then run the mapped action.
// Unmapped emojis, non-seam threads, and reactions on non-message items are
// inert.
//
// Task-backed resolution (issue #699): when TaskNotifications is wired, the
// reacted (channel, ts) is resolved FIRST through the hub's task_notifications
// receipts (the task-backed fan-out records one per posted draft message).
// A resolved task acts on the durable task row — no draftseam ordinal,
// fingerprint, or transcript re-verification — through the TaskSubmitter
// seam. An unmatched receipt (zero-task / legacy sessions) falls through to
// the pre-#699 seam-key path unchanged.
func (l *Listener) runReaction(ctx context.Context, ev reactionEvent) {
	if ev.Item.Type != "message" || ev.User == "" || ev.Item.Channel == "" || ev.Item.TS == "" {
		return
	}
	action, ok := l.reactionActions[ev.Reaction]
	if !ok {
		return // unmapped emoji: inert
	}
	if !l.allowed[ev.User] {
		l.logf("slackbot: ignoring reaction from non-allowlisted user %s", ev.User)
		return
	}
	// Task-first resolution (issue #699): the task_notifications receipt is
	// the durable identity of a task-backed draft message; the seam key is
	// the fallback for legacy transcript sessions with no tasks.
	if l.taskNotifications != nil {
		task, terr := l.taskNotifications.LookupTaskByNotification(ctx, taskNotificationProvider, ev.Item.Channel, ev.Item.TS)
		if terr != nil && !errors.Is(terr, state.ErrTaskNotFound) {
			l.logf("slackbot: reaction task lookup failed: %v", terr)
		}
		if terr == nil && task != nil {
			l.runTaskReaction(ctx, ev, action, task)
			return
		}
	}
	key, found, err := l.threads.LookupByThread(ctx, ev.Item.Channel, ev.Item.TS)
	if err != nil {
		l.logf("slackbot: reaction thread lookup failed: %v", err)
		return
	}
	if !found {
		return
	}
	sessionID, idx, fingerprint, ok := parseDraftSeamKey(key)
	if !ok {
		return // session roots / notification roots / anything else: inert
	}
	// Repo-scope gate (issue #584): creating issues, dispatching solves, and
	// prompting the planner all drive GitHub-facing/session work, so with
	// enforcement on the reactor needs PermWrite+ on the session's repo —
	// same gate as runSubmit (fail closed when the repo cannot be resolved).
	// With no Authorizer configured, enforcement is off and this is skipped.
	if l.authorizer != nil {
		login, mapped := l.githubLoginFor(ev.User)
		if !mapped {
			l.replyInThread(ctx, key, ev.Item.Channel, ev.Item.TS, "not authorized: no GitHub login mapped for your Slack user")
			return
		}
		repo := ""
		if l.sessionRepo != nil {
			repo, _ = l.sessionRepo(ctx, sessionID)
		}
		if deny := l.checkRepoPermission(ctx, login, repo, hub.PermWrite); deny != "" {
			l.logf("slackbot: reaction denied for session %s: %s", sessionID, deny)
			l.replyInThread(ctx, key, ev.Item.Channel, ev.Item.TS, deny)
			return
		}
	}
	switch action {
	case reactionActionRequestFeedback:
		l.runReactionFeedback(ctx, sessionID, idx, ev.Item.Channel, ev.Item.TS)
	default:
		l.runReactionSubmit(ctx, action, sessionID, idx, fingerprint, ev.Item.Channel, ev.Item.TS)
	}
}

// DraftFingerprintSubmitter is the reaction path's submit seam (issue #656
// review): *hub.Server satisfies it via SubmitPlannerDraftsSelectedVerified.
// fingerprints maps each selected 0-based index to the expected
// draftseam.TitleFingerprint of its title; the hub re-verifies every
// fingerprint against its own post-flush transcript read, under the
// per-session submit mutex and before any GitHub call, so a reaction's
// pre-read verify cannot race a planner re-draft. A non-implementing
// DraftSelector disables reaction submission (the plain DraftSubsetSubmitter
// path stays reserved for the intent router, which has no fingerprint).
type DraftFingerprintSubmitter interface {
	SubmitPlannerDraftsSelectedVerified(ctx context.Context, sessionID, mode string, indices []int, fingerprints map[int]string) ([]hub.PlannerDraftSubmission, error)
}

// Production wiring assertion (issue #656 review): the DraftSelector handed
// to New in cmd/session-hub/slack.go is srv.Dispatch() — a *hub.DispatchClient.
// This compile-time check fails the build if that type ever stops satisfying
// the fingerprint-verified seam, which would silently dead-code every
// reaction submission in every deployed configuration (role=all in-process
// and split-role over HTTP). The runtime path is covered by
// TestSplitTopologyPlannerDraftsAndSubmit / TestDispatchClientSubmitVerified
// in pkg/hub/dispatch_test.go and the wiring test in cmd/session-hub.
var _ DraftFingerprintSubmitter = (*hub.DispatchClient)(nil)

// runReactionSubmit submits the one reacted-to draft through the
// DraftFingerprintSubmitter seam and posts the same per-draft summary shape
// runSubmit renders (submitSuffix), so an idempotent retry surfaces
// "already submitted" instead of duplicating the issue (the hub's ledger +
// per-session mutex make double reactions safe).
//
// Stale-draft guard (issue #656 + review): SubmitPlannerDraftsSelected
// re-extracts drafts from the session's LATEST assistant message, so a
// reaction on a draft message posted before the planner re-drafted would
// otherwise submit whatever now occupies ordinal idx — and a pre-read check
// here alone is not atomic with the submission's own post-flush re-read.
// The seam key's title fingerprint is therefore BOTH checked here for a
// fast in-thread refusal AND threaded into
// SubmitPlannerDraftsSelectedVerified, which re-verifies it against the
// post-flush snapshot under the hub's submit mutex before any GitHub call.
// On drift (or when the draft chain cannot be read at all) the action is
// refused and the user is asked to re-react to the newest draft message.
func (l *Listener) runReactionSubmit(ctx context.Context, action, sessionID string, idx int, fingerprint, channel, threadTS string) {
	mode := ""
	if action == reactionActionCreateAndSolve {
		mode = hub.PlannerDraftModeSolve
	}
	if l.draftSelector == nil {
		l.replyInThread(ctx, sessionID, channel, threadTS, "reaction submission requires the hub's planner draft submission surface (not configured on this hub)")
		return
	}
	if l.draftReader == nil {
		l.replyInThread(ctx, sessionID, channel, threadTS, "reaction submission requires the hub's planner draft registry (not configured on this hub)")
		return
	}
	// The fingerprint-verified submit seam is REQUIRED for reactions: without
	// it the verify-then-submit check below would race the hub's own post-flush
	// re-read (issue #656 review), so fail closed instead of degrading.
	verifier, ok := l.draftSelector.(DraftFingerprintSubmitter)
	if !ok {
		l.replyInThread(ctx, sessionID, channel, threadTS, "reaction submission requires the hub's fingerprint-verified draft submission surface (not configured on this hub)")
		return
	}
	drafts, derr := l.draftReader.PlannerDrafts(ctx, sessionID)
	if derr != nil {
		l.logf("slackbot: reaction draft verification failed for session %s: %v", sessionID, derr)
		l.replyInThread(ctx, sessionID, channel, threadTS, "could not verify the reacted draft; nothing was submitted")
		return
	}
	if idx < 0 || idx >= len(drafts) {
		l.replyInThread(ctx, sessionID, channel, threadTS, fmt.Sprintf("this draft message is stale: draft %d is no longer in the session's current draft chain — re-react on the newest draft message", idx+1))
		return
	}
	if current := draftseam.TitleFingerprint(drafts[idx].Title); current != fingerprint {
		l.logf("slackbot: reaction on stale draft message for session %s (ordinal %d no longer matches the posted title fingerprint)", sessionID, idx)
		l.replyInThread(ctx, sessionID, channel, threadTS, fmt.Sprintf("this draft message is stale: draft %d of the session's current chain is now \"%s\" — re-react on the newest draft message", idx+1, slackEscape(oneLine(drafts[idx].Title, 80))))
		return
	}
	subs, err := verifier.SubmitPlannerDraftsSelectedVerified(ctx, sessionID, mode, []int{idx}, map[int]string{idx: fingerprint})
	var b strings.Builder
	for _, sub := range subs {
		fmt.Fprintf(&b, "\u2713 #%d %s \u2014 %s%s\n", sub.IssueNumber, slackEscape(sub.Title), sub.HTMLURL, submitSuffix(sub))
	}
	if err != nil {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		b.WriteString("\u26a0\ufe0f " + slackEscape(err.Error()))
		l.replyInThread(ctx, sessionID, channel, threadTS, strings.TrimRight(b.String(), "\n"))
		return
	}
	if b.Len() == 0 {
		l.replyInThread(ctx, sessionID, channel, threadTS, "no issues were submitted")
		return
	}
	l.replyInThread(ctx, sessionID, channel, threadTS, strings.TrimRight(b.String(), "\n"))
}

// runReactionFeedback forwards a needs-feedback prompt to the owning
// planner session (seam key minus the "#draft:<i>#<fp>" suffix): the draft was
// reacted to with a rejection emoji and must not be submitted until the
// user answers. The "Draft n/N" position label rides along when the draft
// registry can derive it (best effort; a registry error just drops the
// label). An acknowledgment is posted in the draft message's thread.
func (l *Listener) runReactionFeedback(ctx context.Context, sessionID string, idx int, channel, threadTS string) {
	label := ""
	if l.draftReader != nil {
		if drafts, derr := l.draftReader.PlannerDrafts(ctx, sessionID); derr == nil && idx >= 0 && idx < len(drafts) {
			label = fmt.Sprintf(" (Draft %d/%d)", idx+1, len(drafts))
		}
	}
	prompt := fmt.Sprintf("A Slack user reacted with a rejection emoji to draft%s of this session's drafted issue chain: the draft needs feedback. Ask the user which details or changes are needed for that draft before submitting; do not submit anything yet.", label)
	if err := l.dispatch.PromptSession(ctx, sessionID, prompt); err != nil {
		l.logf("slackbot: needs-feedback prompt failed for session %s: %v", sessionID, err)
		l.replyInThread(ctx, sessionID, channel, threadTS, "could not notify the planner: "+err.Error())
		return
	}
	l.logf("slackbot: flagged draft %d of session %s as needs-feedback via Slack reaction", idx, sessionID)
	l.replyInThread(ctx, sessionID, channel, threadTS, "Flagged as needs-feedback \u2014 the planner will ask for details.")
}

// ── task-backed resolution (issue #699) ──

// taskNotificationProvider is the provider tag the notifier's task-backed
// fan-out records receipts under (pkg/hub/notify taskNotifyProvider) and
// the one reaction resolution queries.
const taskNotificationProvider = "slack"

// TaskNotificationResolver resolves a reacted Slack message back to the
// hub-owned TaskStore task its notification receipt names (issue #699).
// *hub.DispatchClient satisfies it via Server.TaskByNotification (both the
// in-process and the split web-tier paths). state.ErrTaskNotFound means the
// message has no receipt — a legacy/zero-task session — and the caller
// falls back to the transcript seam-key path.
type TaskNotificationResolver interface {
	LookupTaskByNotification(ctx context.Context, provider, targetID, messageID string) (*state.Task, error)
}

// TaskSubmitter submits one hub-owned task through the task-backed
// pipeline (issue #699), mirroring DraftFingerprintSubmitter's shape: the
// task id is the durable identity, so no transcript re-extraction or
// fingerprint re-verification is needed. *hub.DispatchClient satisfies it
// via Server.SubmitTask.
type TaskSubmitter interface {
	SubmitTask(ctx context.Context, taskID, mode string) ([]hub.PlannerDraftSubmission, error)
}

// Production wiring assertions (issue #699): the seams handed to New in
// cmd/session-hub/slack.go are srv.Dispatch() — a *hub.DispatchClient.
// These compile-time checks fail the build if that type ever stops
// satisfying the task seams, which would silently dead-code every
// task-backed reaction in every deployed configuration.
var (
	_ TaskNotificationResolver = (*hub.DispatchClient)(nil)
	_ TaskSubmitter            = (*hub.DispatchClient)(nil)
)

// runTaskReaction acts on one resolved TaskStore task: the same fixed
// action enum and fail-closed gates as the seam-key path (allowlist already
// checked in runReaction; PermWrite+ on the session's repo — the actual
// write target — when enforcement is on), but resolved through the durable
// task row instead of the transcript draft chain. The task id is the identity, so there is no fingerprint
// re-verification (issue #699): the reacted message can never point at a
// "stale ordinal" — the receipt names the exact task.
func (l *Listener) runTaskReaction(ctx context.Context, ev reactionEvent, action string, task *state.Task) {
	// The session's repo drives the repo-scope gate below: submitTasksEntry /
	// submitTaskDrafts always create the issue in the SESSION's repo
	// (meta.Repo), so the gate must authorize the repo the privileged write
	// actually lands in — not the task row's repo (issue #713 review). Fall
	// back to the task's repo only when the session repo can't be resolved
	// (older rows / tests).
	repo := ""
	if l.sessionRepo != nil && task.PlannerSessionID != "" {
		repo, _ = l.sessionRepo(ctx, task.PlannerSessionID)
	}
	if repo == "" {
		repo = strings.TrimSpace(task.Repo)
	}
	// Repo-scope gate (issue #584/#656): same as the seam-key path — the
	// reactor needs PermWrite+ on the session's repo (the write target) when
	// enforcement is on;
	// with no Authorizer configured enforcement is off and this is skipped.
	// Fail closed when the repo cannot be resolved.
	if l.authorizer != nil {
		login, mapped := l.githubLoginFor(ev.User)
		if !mapped {
			l.replyInThread(ctx, task.PlannerSessionID, ev.Item.Channel, ev.Item.TS, "not authorized: no GitHub login mapped for your Slack user")
			return
		}
		if deny := l.checkRepoPermission(ctx, login, repo, hub.PermWrite); deny != "" {
			l.logf("slackbot: task reaction denied for task %s: %s", task.ID, deny)
			l.replyInThread(ctx, task.PlannerSessionID, ev.Item.Channel, ev.Item.TS, deny)
			return
		}
	}
	switch action {
	case reactionActionRequestFeedback:
		l.runTaskReactionFeedback(ctx, task, ev.Item.Channel, ev.Item.TS)
	default:
		l.runTaskReactionSubmit(ctx, action, task, ev.Item.Channel, ev.Item.TS)
	}
}

// runTaskReactionSubmit submits one reacted-to task through the TaskSubmitter
// seam and posts the same per-task summary shape runReactionSubmit renders
// (submitSuffix). The task id is the durable identity: no transcript
// re-extraction, no fingerprint re-verify (issue #699).
func (l *Listener) runTaskReactionSubmit(ctx context.Context, action string, task *state.Task, channel, threadTS string) {
	mode := ""
	if action == reactionActionCreateAndSolve {
		mode = hub.PlannerDraftModeSolve
	}
	if l.taskSubmitter == nil {
		l.replyInThread(ctx, task.PlannerSessionID, channel, threadTS, "reaction submission requires the hub's task submission surface (not configured on this hub)")
		return
	}
	subs, err := l.taskSubmitter.SubmitTask(ctx, task.ID, mode)
	var b strings.Builder
	for _, sub := range subs {
		fmt.Fprintf(&b, "\u2713 #%d %s \u2014 %s%s\n", sub.IssueNumber, slackEscape(sub.Title), sub.HTMLURL, submitSuffix(sub))
	}
	if err != nil {
		if b.Len() > 0 {
			b.WriteString("\n")
		}
		b.WriteString("\u26a0\ufe0f " + slackEscape(err.Error()))
		l.replyInThread(ctx, task.PlannerSessionID, channel, threadTS, strings.TrimRight(b.String(), "\n"))
		return
	}
	if b.Len() == 0 {
		l.replyInThread(ctx, task.PlannerSessionID, channel, threadTS, "no issues were submitted")
		return
	}
	l.logf("slackbot: submitted task %s (%s) of session %s via Slack reaction", task.ID, oneLine(task.Title, 80), task.PlannerSessionID)
	l.replyInThread(ctx, task.PlannerSessionID, channel, threadTS, strings.TrimRight(b.String(), "\n"))
}

// runTaskReactionFeedback forwards a needs-feedback prompt to the owning
// planner session, naming the reacted-to task by title: the planner must ask
// which details are needed before the task is submitted. An acknowledgment
// is posted in the draft message's thread.
func (l *Listener) runTaskReactionFeedback(ctx context.Context, task *state.Task, channel, threadTS string) {
	prompt := fmt.Sprintf("A Slack user reacted with a rejection emoji to this session's drafted task %q: the task needs feedback. Ask the user which details or changes are needed for that task before submitting it; do not submit anything yet.", oneLine(task.Title, 120))
	if err := l.dispatch.PromptSession(ctx, task.PlannerSessionID, prompt); err != nil {
		l.logf("slackbot: needs-feedback prompt failed for task %s: %v", task.ID, err)
		l.replyInThread(ctx, task.PlannerSessionID, channel, threadTS, "could not notify the planner: "+err.Error())
		return
	}
	l.logf("slackbot: flagged task %s of session %s as needs-feedback via Slack reaction", task.ID, task.PlannerSessionID)
	l.replyInThread(ctx, task.PlannerSessionID, channel, threadTS, "Flagged as needs-feedback \u2014 the planner will ask for details.")
}
