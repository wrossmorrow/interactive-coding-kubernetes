// The opt-in natural-language submit-intent router (issue #595): in a
// /plan thread whose planner session has drafted issues, a freeform reply
// like "submit them all and start solving" is classified by one bounded,
// stateless chat.completions call before it would otherwise be forwarded as
// a planner prompt. The classifier can only ever choose between forwarding
// the message ("chat") and calling the deterministic SubmitPlannerDrafts
// primitive from #595 with indices that exist in the thread's draft
// registry — every parse/HTTP/timeout/validation failure fails open to the
// existing forwarding path. With no LLM endpoint (or no draft registry)
// configured, forwardThreadReply is byte-for-byte unchanged and issues no
// outbound calls. The token is a secret: never logged, never quoted.
package slackbot

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/wrossmorrow/k8s-agents/pkg/hub"
)

const (
	// intentLLMTimeout bounds one classifier call (fast by contract: it
	// gates the reply path).
	intentLLMTimeout = 8 * time.Second
	// intentMaxRunes is the length below which a thread reply is always a
	// classifier candidate; longer messages qualify only when they look
	// like an action request (intentActionWordRe).
	intentMaxRunes = 200
	// maxIntentResponseBytes caps the chat.completions response body.
	maxIntentResponseBytes int64 = 1 << 16
)

// intentActionWordRe flags long messages that still look like an action
// request on the drafted issues (so "submit them all and start solving"
// style phrasing routes even past the length bound).
var intentActionWordRe = regexp.MustCompile(`(?i)\b(submit|create|file|queue|solve|drafts?)\b`)

// PlannerDraftReader is the listener's view of the per-session issue-draft
// registry (issue #595): *hub.Server satisfies it via PlannerDrafts. A nil
// reader disables the natural-language submit routing entirely.
type PlannerDraftReader interface {
	PlannerDrafts(ctx context.Context, sessionID string) ([]hub.IssueDraft, error)
}

// DraftSubsetSubmitter submits selected drafts by 0-based index through the
// deterministic #594 primitive: *hub.Server satisfies it via
// SubmitPlannerDraftsSelected. A nil submitter disables the routing even
// when a reader is configured (the classifier must never face a missing
// writer half-way).
type DraftSubsetSubmitter interface {
	SubmitPlannerDraftsSelected(ctx context.Context, sessionID, mode string, indices []int) ([]hub.PlannerDraftSubmission, error)
}

// intentDecision is one validated classifier answer.
type intentDecision struct {
	intent  string // "chat" | "submit_drafts"
	indices []int  // 0-based draft positions (submit_drafts only)
	mode    string // "none" | "solve" | "queue"
}

// routeSubmitIntent implements the opt-in router inside
// forwardThreadReply: returns true when the message was handled as a
// submit_drafts intent (a confirmation/error was posted in-thread and the
// planner prompt was NOT forwarded), false when the message must keep
// forwarding as today (router disabled, no drafts, classifier failure, or
// a "chat" answer). channel/threadTS are the originating message's thread
// (not a re-resolved key lookup): the confirmation must land in the thread
// the user wrote in even if the session key is re-rooted in the interim.
func (l *Listener) routeSubmitIntent(ctx context.Context, key, text, channel, threadTS string) bool {
	if l.llmURL == "" || l.draftReader == nil || l.draftSelector == nil {
		return false
	}
	runes := utf8.RuneCountInString(text)
	if runes >= intentMaxRunes && !intentActionWordRe.MatchString(text) {
		return false // long non-action message: never even classify
	}
	// TOCTOU caveat (issue #595 review): the indices the classifier decides
	// on are resolved by SubmitPlannerDraftsSelected against the LATEST
	// transcript, not this snapshot — if the planner appends marked drafts
	// during the classifier round-trip, the same indices select different
	// drafts. Bounded by the allowlisted sender and PermWrite gate; accepted
	// for the opt-in path rather than threading a snapshot through #594.
	drafts, err := l.draftReader.PlannerDrafts(ctx, key)
	if err != nil {
		// Fail open: a registry hiccup must not break plain forwarding.
		l.logf("slackbot: draft registry lookup failed for session %s: %v", key, err)
		return false
	}
	if len(drafts) == 0 {
		return false // nothing drafted: submit routing cannot apply
	}
	decision, ok := l.classifySubmitIntent(ctx, text, drafts)
	if !ok {
		return false
	}
	l.logf("slackbot: intent classifier for session %s: intent=%s indices=%v mode=%s", key, decision.intent, decision.indices, decision.mode)
	if decision.intent != "submit_drafts" {
		return false
	}
	mode := ""
	switch decision.mode {
	case "solve":
		mode = hub.PlannerDraftModeSolve
	case "queue":
		mode = hub.PlannerDraftModeQueue
	}
	subs, serr := l.draftSelector.SubmitPlannerDraftsSelected(ctx, key, mode, decision.indices)
	l.postIntentResult(ctx, key, channel, threadTS, subs, serr)
	return true
}

// postIntentResult posts the one-line in-thread confirmation (or the
// submission error), mirroring runSubmit's summary conventions.
func (l *Listener) postIntentResult(ctx context.Context, key, channel, threadTS string, subs []hub.PlannerDraftSubmission, serr error) {
	var b strings.Builder
	for _, sub := range subs {
		if b.Len() > 0 {
			b.WriteString(" · ")
		}
		// Surface the per-draft follow-up verdict (Queued/Solve/Reused/
		// QueueLabelFailed) exactly as the deterministic !submit path does,
		// so a queued-solve label failure is never hidden behind a ✓ line.
		fmt.Fprintf(&b, "#%d %s%s", sub.IssueNumber, slackEscape(sub.Title), submitSuffix(sub))
	}
	if serr != nil {
		text := "⚠️ could not submit the drafted issues: " + slackEscape(serr.Error())
		if b.Len() > 0 {
			text = "✓ " + b.String() + "\n" + text
		}
		l.replyInThread(ctx, key, channel, threadTS, text)
		return
	}
	if b.Len() == 0 {
		l.replyInThread(ctx, key, channel, threadTS, "⚠️ no drafted issues were submitted")
		return
	}
	l.replyInThread(ctx, key, channel, threadTS, "✓ submitted "+fmt.Sprint(len(subs))+" draft(s): "+b.String())
}

// replyInThread posts a best-effort in-thread message into the caller's
// originating thread (same conventions as forwardThreadReply's reply
// helper): the event's own channel/threadTS, not a session-key lookup, so
// a re-rooted key cannot redirect or drop the confirmation.
func (l *Listener) replyInThread(ctx context.Context, key, channel, threadTS, text string) {
	if _, _, perr := l.postChat(ctx, map[string]any{"channel": channel, "thread_ts": threadTS, "text": text}); perr != nil {
		l.logf("slackbot: intent result reply failed for %s: %v", key, perr)
	}
}

// classifySubmitIntent makes the one bounded classifier call for a
// candidate reply and returns the validated decision. Every failure mode
// (timeout, non-200, malformed JSON, invalid decision) reports false —
// callers then forward the message exactly as today.
func (l *Listener) classifySubmitIntent(ctx context.Context, text string, drafts []hub.IssueDraft) (intentDecision, bool) {
	ctx, cancel := context.WithTimeout(ctx, intentLLMTimeout)
	defer cancel()
	body, err := json.Marshal(map[string]any{
		"model": l.llmModel,
		"messages": []map[string]string{
			{"role": "system", "content": intentSystemPrompt},
			{"role": "user", "content": intentUserPrompt(text, drafts)},
		},
	})
	if err != nil {
		return intentDecision{}, false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.llmURL, bytes.NewReader(body))
	if err != nil {
		return intentDecision{}, false
	}
	req.Header.Set("Content-Type", "application/json")
	if l.llmToken != "" {
		req.Header.Set("Authorization", "Bearer "+l.llmToken)
	}
	resp, err := l.llmClient.Do(req)
	if err != nil {
		l.logf("slackbot: intent classifier request failed (%v); forwarding the message", err)
		return intentDecision{}, false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxIntentResponseBytes))
		l.logf("slackbot: intent classifier endpoint returned HTTP %d; forwarding the message", resp.StatusCode)
		return intentDecision{}, false
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxIntentResponseBytes))
	if err != nil {
		l.logf("slackbot: intent classifier response unreadable (%v); forwarding the message", err)
		return intentDecision{}, false
	}
	var envelope struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(raw, &envelope) != nil || len(envelope.Choices) == 0 {
		l.logf("slackbot: intent classifier response malformed; forwarding the message")
		return intentDecision{}, false
	}
	decision, ok := parseIntentDecision([]byte(envelope.Choices[0].Message.Content), len(drafts))
	if !ok {
		l.logf("slackbot: intent classifier answer invalid; forwarding the message")
		return intentDecision{}, false
	}
	return decision, true
}

const intentSystemPrompt = `You classify one Slack reply in a planning thread. Answer with STRICT JSON only, no prose, no code fences, exactly: {"intent":"chat"|"submit_drafts","indices":[<int>,...],"mode":"none"|"solve"|"queue"}. intent is "submit_drafts" only when the sender asks to create/submit the drafted issues (as GitHub issues) or to start working on them; every other message is "chat". indices are 0-based positions into the numbered draft list (all of them when the sender means "all", some when they name a subset); empty [] unless intent is "submit_drafts". mode is "solve" when the sender wants solving started, "queue" when they want the work queued, else "none".`

// intentUserPrompt renders the classifier's user message: the sender's text
// plus the numbered draft list bounding the legal index space. Trust note
// (issue #595 review): draft titles are model output that may quote
// untrusted repo content, so they are a prompt-injection surface into the
// classifier; the blast radius is bounded (allowlisted sender, PermWrite
// gate, indices confined to the registry, submission is issue creation only)
// and the sender's own message still drives the decision.
func intentUserPrompt(text string, drafts []hub.IssueDraft) string {
	var b strings.Builder
	b.WriteString("Drafted issues in this thread:\n")
	for i, d := range drafts {
		fmt.Fprintf(&b, "%d. %s\n", i, strings.TrimSpace(d.Title))
	}
	b.WriteString("\nSlack reply to classify:\n")
	b.WriteString(text)
	return b.String()
}

// parseIntentDecision validates the model's JSON answer strictly
// (issue #595): unknown keys, unknown intent/mode values, out-of-range or
// duplicated indices, a submit_drafts without indices, or any parse error
// all report false so the caller forwards the message instead. The
// classifier can therefore never invent repos, issue numbers, or trigger
// anything beyond SubmitPlannerDraftsSelected with registry-backed indices.
func parseIntentDecision(raw []byte, draftCount int) (intentDecision, bool) {
	fallback := intentDecision{intent: "chat", mode: "none"}
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return fallback, false
	}
	for k := range fields {
		switch k {
		case "intent", "indices", "mode":
		default:
			return fallback, false // unknown key
		}
	}
	var intent string
	if err := json.Unmarshal(fields["intent"], &intent); err != nil {
		return fallback, false
	}
	if intent != "chat" && intent != "submit_drafts" {
		return fallback, false
	}
	decision := intentDecision{intent: intent, mode: "none"}
	if rawMode, ok := fields["mode"]; ok {
		var mode string
		if json.Unmarshal(rawMode, &mode) != nil {
			return fallback, false
		}
		switch mode {
		case "none":
			decision.mode = "none"
		case "solve":
			decision.mode = "solve"
		case "queue":
			decision.mode = "queue"
		default:
			return fallback, false
		}
	}
	if rawIndices, ok := fields["indices"]; ok {
		var rawList []json.RawMessage
		if json.Unmarshal(rawIndices, &rawList) != nil {
			return fallback, false
		}
		seen := map[int]bool{}
		for _, rawIndex := range rawList {
			// Unmarshalling into *int and rejecting a nil pointer rejects
			// non-integers ("1.5"), quoted strings, AND nulls: json null
			// unmarshalled into a plain int is a silent no-op (idx stays 0
			// with err == nil), which would otherwise alias draft 0.
			var idx *int
			if err := json.Unmarshal(rawIndex, &idx); err != nil || idx == nil {
				return fallback, false
			}
			if *idx < 0 || *idx >= draftCount || seen[*idx] {
				return fallback, false
			}
			seen[*idx] = true
			decision.indices = append(decision.indices, *idx)
		}
	}
	if decision.intent == "submit_drafts" && len(decision.indices) == 0 {
		return fallback, false // a submit request must name drafts
	}
	return decision, true
}
