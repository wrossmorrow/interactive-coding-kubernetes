// Reaction handling (issue #656): a reaction_added event on a planner
// issue-draft message acts on that one draft, so 👍 on a draft message is
// the natural gesture next to the in-thread !submit command. The draft
// messages posted by the notifier (issue #647) record their
// (channel, ts) in the shared notify.ThreadStore under the deterministic
// seam key "<sessionID>#draft:<i>" (postDraftMessages); this file resolves
// a reaction through that seam and dispatches the configured action.
//
// Fail-closed like every other command surface: the reacting user must be
// in the allowlist, and with repo-scope enforcement on (Config.Authorizer
// set) must hold PermWrite+ on the session's repo — both create/solve and
// the feedback prompt drive GitHub-facing/session work, so they share
// runSubmit's gate. Only seam keys ("<sessionID>#draft:<i>") qualify;
// session roots, pr:/issue:/repo#N notification roots and any other thread
// are inert. The shortcode→action mapping is fixed-enum (create-issue |
// create-and-solve | request-feedback), so it cannot escalate beyond the
// three wired actions.

package slackbot

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

// Reaction actions: the fixed enum a shortcode may map to.
const (
	// reactionActionCreateIssue submits the reacted-to draft as one issue
	// (mode "": the create-only SubmitPlannerDraftsSelected mode).
	reactionActionCreateIssue = "create-issue"
	// reactionActionCreateAndSolve submits the draft and starts solving it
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
// "<sessionID>#draft:<i>" (issue #647/#656) into its session id and the
// 0-based hub-ordinal index i — the same index space
// SubmitPlannerDraftsSelected takes. Keys that are not seam keys (session
// roots, "pr:"/"issue:"/"repo#N" notification roots, anything else) report
// false and the caller stays inert.
func parseDraftSeamKey(key string) (sessionID string, idx int, ok bool) {
	sessionID, rest, found := strings.Cut(key, "#draft:")
	if !found || sessionID == "" || rest == "" {
		return "", 0, false
	}
	i, err := strconv.Atoi(rest)
	if err != nil || i < 0 || strconv.Itoa(i) != rest {
		return "", 0, false
	}
	return sessionID, i, true
}

// runReaction handles one reaction_added event (issue #656): resolve the
// reacted-to (channel, ts) through the thread store, require a
// "<sessionID>#draft:<i>" seam key, gate the reacting user (allowlist, then
// PermWrite+ on the session's repo when enforcement is on — both actions
// drive GitHub-facing/session work), then run the mapped action. Unmapped
// emojis, non-seam threads, and reactions on non-message items are inert.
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
	key, found, err := l.threads.LookupByThread(ctx, ev.Item.Channel, ev.Item.TS)
	if err != nil {
		l.logf("slackbot: reaction thread lookup failed: %v", err)
		return
	}
	if !found {
		return
	}
	sessionID, idx, ok := parseDraftSeamKey(key)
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
		l.runReactionSubmit(ctx, action, sessionID, idx, ev.Item.Channel, ev.Item.TS)
	}
}

// runReactionSubmit submits the one reacted-to draft through the
// DraftSubsetSubmitter seam and posts the same per-draft summary shape
// runSubmit renders (submitSuffix), so an idempotent retry surfaces
// "already submitted" instead of duplicating the issue (the hub's ledger +
// per-session mutex make double reactions safe).
func (l *Listener) runReactionSubmit(ctx context.Context, action, sessionID string, idx int, channel, threadTS string) {
	mode := ""
	if action == reactionActionCreateAndSolve {
		mode = hub.PlannerDraftModeSolve
	}
	if l.draftSelector == nil {
		l.replyInThread(ctx, sessionID, channel, threadTS, "reaction submission requires the hub's planner draft submission surface (not configured on this hub)")
		return
	}
	subs, err := l.draftSelector.SubmitPlannerDraftsSelected(ctx, sessionID, mode, []int{idx})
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
// planner session (seam key minus the "#draft:<i>" suffix): the draft was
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
