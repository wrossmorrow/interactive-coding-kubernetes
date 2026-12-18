// The opt-in stateless LLM Slackifier (issue #595): when
// SlackLlmEndpoint + SlackLlmModel are configured, a long planner_turn_end
// input (the hub-enriched full_text when present, else the summary; >800
// runes or carrying issue-draft blocks) is condensed by one bounded,
// stateless chat.completions call into a concise Slack mrkdwn digest before
// posting. Everything fails open: any error, timeout, malformed body, empty
// content, or digest past the 2000-rune soft cap (issue #641) falls back to
// the deterministic plannerSlackText render, while a digest between the
// 1200-rune cap and the soft cap is truncated on a line boundary instead of
// discarded. An unconfigured endpoint leaves every code path byte-for-byte
// unchanged (no goroutine work, no outbound HTTP). The token is a secret:
// never logged, never quoted in errors.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// DefaultSlackifierTimeout bounds one digest completion. It is
	// independent of the notifier's delivery client (DefaultDeliverTimeout):
	// a slow LLM must never consume Slack-delivery retry budget, and a hung
	// LLM must never stall the notifier goroutine past the bound.
	DefaultSlackifierTimeout = 8 * time.Second
	// slackifierTriggerRunes is the rune threshold above which a planner
	// turn summary is a digest candidate (long turns bury the signal).
	slackifierTriggerRunes = 800
	// slackifierDigestMaxRunes caps the digest text the model returns; a
	// digest over this cap is softly truncated on a line boundary up to
	// slackifierDigestSoftMaxRunes (issue #641) instead of being rejected.
	slackifierDigestMaxRunes = 1200
	// slackifierDigestSoftMaxRunes is the acceptance bound for digest text
	// (issue #641): anything past it (raw or after escaping) fails open to
	// the deterministic render.
	slackifierDigestSoftMaxRunes = 2000
	// maxSlackifierResponseBytes caps the chat.completions response body.
	maxSlackifierResponseBytes int64 = 1 << 20
)

// slackifierSystemPrompt instructs the model to answer with the digest only
// (no preamble, no fences). The user prompt below carries the content
// requirements from the issue.
const slackifierSystemPrompt = "You condense planner agent turns into short Slack digests. Reply with only the digest text in Slack mrkdwn (no code fences, no preamble, no markdown headings, no URLs, no @mentions)."

// slackifierUserPromptPrefix is the instruction block; the raw summary is
// appended after it.
const slackifierUserPromptPrefix = "Summarize this planner turn into a Slack digest of at most 1200 characters containing: (1) open questions that need a human decision, (2) a numbered list of the drafted GitHub issues with their titles and any \"Depends on\" lines, and (3) a suggested next action. Do not repeat raw code or long prose.\n\n---\n"

// slackifyPlannerTurn applies the opt-in Slackifier (issue #595) to one
// planner_turn_end event's fields: when the LLM path is configured and the
// digest input is a candidate (>800 runes or containing issue-draft
// markers), it replaces the render input with the sanitized digest (f.digest,
// which slackPayload posts verbatim — already slackEscape-processed, so no
// forged links/mentions can reach Slack). The input is the hub-enriched full
// latest assistant text (full_text, issue #641) when present, else the 2 KB
// summary. The deterministic plannerSlackText render and the
// turnSummaryDiscriminator dedup key stay on summary. Every failure mode —
// disabled, timeout, non-200, malformed JSON, empty content, over-soft-cap
// digest — leaves f untouched so the deterministic fallback renders. It
// never blocks or drops the event beyond the bounded LLM call itself.
func (n *Notifier) slackifyPlannerTurn(ctx context.Context, f fields) fields {
	if n.llmURL == "" {
		return f
	}
	s := strings.TrimSpace(f.fullText)
	if s == "" {
		s = strings.TrimSpace(f.summary)
	}
	candidate := utf8.RuneCountInString(s) > slackifierTriggerRunes || strings.Contains(s, issueDraftBegin)
	if !candidate {
		return f
	}
	digest, ok := n.slackifierDigest(ctx, s)
	if !ok {
		return f
	}
	f.digest = digest
	return f
}

// slackifierDigest makes one bounded 1-shot chat.completions call and
// returns the sanitized digest when it is usable. Fails open (false) on
// every failure mode; the token is never quoted in any log line or error.
func (n *Notifier) slackifierDigest(ctx context.Context, summary string) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, DefaultSlackifierTimeout)
	defer cancel()
	body, err := json.Marshal(map[string]any{
		"model": n.llmModel,
		"messages": []map[string]string{
			{"role": "system", "content": slackifierSystemPrompt},
			{"role": "user", "content": slackifierUserPromptPrefix + summary},
		},
	})
	if err != nil {
		return "", false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.llmURL, bytes.NewReader(body))
	if err != nil {
		return "", false
	}
	req.Header.Set("Content-Type", "application/json")
	if n.llmToken != "" {
		req.Header.Set("Authorization", "Bearer "+n.llmToken)
	}
	resp, err := n.llmClient.Do(req)
	if err != nil {
		// Fail open: the deterministic render below is the fallback. The
		// error text carries the endpoint URL (not a secret) but never the
		// token (transport errors do not include request headers).
		log.Printf("notify: slackifier digest request failed (%v); using the deterministic planner render", err)
		return "", false
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxSlackifierResponseBytes))
		log.Printf("notify: slackifier digest endpoint returned HTTP %d; using the deterministic planner render", resp.StatusCode)
		return "", false
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSlackifierResponseBytes))
	if err != nil {
		log.Printf("notify: slackifier digest response unreadable (%v); using the deterministic planner render", err)
		return "", false
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(raw, &out) != nil || len(out.Choices) == 0 {
		log.Printf("notify: slackifier digest response malformed; using the deterministic planner render")
		return "", false
	}
	content := strings.TrimSpace(out.Choices[0].Message.Content)
	if content == "" {
		log.Printf("notify: slackifier digest response empty; using the deterministic planner render")
		return "", false
	}
	if utf8.RuneCountInString(content) > slackifierDigestSoftMaxRunes {
		log.Printf("notify: slackifier digest exceeded %d runes; using the deterministic planner render", slackifierDigestSoftMaxRunes)
		return "", false
	}
	if utf8.RuneCountInString(content) > slackifierDigestMaxRunes {
		cut, ok := softTruncateDigest(content)
		if !ok {
			log.Printf("notify: slackifier digest exceeded %d runes with no line boundary within the cap; using the deterministic planner render", slackifierDigestMaxRunes)
			return "", false
		}
		log.Printf("notify: slackifier digest exceeded %d runes; truncated on a line boundary", slackifierDigestMaxRunes)
		content = cut
	}
	// The digest is model output (untrusted): run it through the same
	// escape-then-convert path as plannerSlackText's prose so forged links
	// (<url|label>), mentions (<@…>), and angle brackets are inert before
	// the controlled mrkdwn markers exist.
	sanitized := plannerMarkdown(content)
	if utf8.RuneCountInString(sanitized) > slackifierDigestSoftMaxRunes {
		log.Printf("notify: slackifier digest escaped past %d runes; using the deterministic planner render", slackifierDigestSoftMaxRunes)
		return "", false
	}
	if utf8.RuneCountInString(sanitized) > slackifierDigestMaxRunes {
		cut, ok := softTruncateDigest(sanitized)
		if !ok {
			log.Printf("notify: slackifier digest escaped past %d runes with no line boundary within the cap; using the deterministic planner render", slackifierDigestMaxRunes)
			return "", false
		}
		log.Printf("notify: slackifier digest escaped past %d runes; truncated on a line boundary", slackifierDigestMaxRunes)
		sanitized = cut
	}
	return sanitized, true
}

// softTruncateDigest softly caps digest text over slackifierDigestMaxRunes
// (issue #641): it cuts on a line boundary — at the last newline at or below
// the 1200-rune cap, never mid-line or mid-rune — so a slightly-over digest
// is kept instead of discarded. ok=false means truncation was needed but no
// line boundary exists within the cap (a single line longer than the cap):
// the caller must fail open to the deterministic render. Text within
// slackifierDigestMaxRunes passes through unchanged (ok=true).
func softTruncateDigest(s string) (string, bool) {
	if utf8.RuneCountInString(s) <= slackifierDigestMaxRunes {
		return s, true
	}
	cut := -1
	runes := 0
	for i, r := range s {
		if r == '\n' {
			cut = i + 1
		}
		runes++
		if runes >= slackifierDigestMaxRunes {
			break
		}
	}
	if cut <= 0 {
		return "", false
	}
	return s[:cut], true
}
