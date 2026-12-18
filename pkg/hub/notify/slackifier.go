// The opt-in stateless LLM Slackifier (issue #595): when
// SlackLlmEndpoint + SlackLlmModel are configured, a long planner_turn_end
// input (the hub-enriched full_text when present, else the summary; >800
// runes or carrying issue-draft blocks, or any summary whose event carries
// an audit verdict from issue #639) is condensed by one bounded, stateless
// chat.completions call before posting. The digest is a split (issue #646):
// the exact facts the hub already knows deterministically — the audit
// verdict and every drafted issue's Title:/"Depends on" lines, extracted
// from issue-draft blocks in the digest input with fence-immune marker
// scanning — are rendered by Go and never round-trip through the model;
// the model contributes only an optional 2-4 sentence reasoning gloss
// (temperature 0). Audit turns anchor the verdict line first and mark each
// draft bullet !submit-ready. Everything fails open: any error, timeout,
// malformed body, empty content, or gloss past the 2000-rune soft cap
// (issue #641) falls back to the deterministic plannerSlackText render
// (verdict-first for audit turns), while a gloss between the 1200-rune cap
// and the soft cap is truncated on a line boundary instead of discarded.
// An unconfigured endpoint leaves every code path byte-for-byte unchanged
// (no goroutine work, no outbound HTTP). The token is a secret: never
// logged, never quoted in errors.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	// DefaultSlackifierTimeout bounds one digest completion (issue #652:
	// 8s was tight for a real LLM behind a gateway; a slow-but-successful
	// call failed open to the deterministic render, silently losing the
	// digest). Overridable via Config.SlackLlmTimeout (SLACK_LLM_TIMEOUT /
	// --slack-llm-timeout). It is independent of the notifier's delivery
	// client (DefaultDeliverTimeout): a slow LLM must never consume
	// Slack-delivery retry budget, and a hung LLM must never stall the
	// notifier goroutine past the bound.
	DefaultSlackifierTimeout = 15 * time.Second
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
	// slackifierTotalMaxRunes budgets the COMPOSED digest (verdict line +
	// draft-fact block + gloss) as one total (PR #648 review): part-level
	// caps applied independently can stack past Slack's 3000-char mrkdwn
	// section limit once the shared tail (*Session:*/*Repo:* lines and the
	// session deep link) is appended — an over-cap section is rejected with
	// invalid_blocks and drops the whole alert. The budget leaves ~500 chars
	// of headroom for that tail plus the section header; over-cap composed
	// digests fall back to the deterministic render.
	slackifierTotalMaxRunes = 2400
	// maxSlackifierResponseBytes caps the chat.completions response body.
	maxSlackifierResponseBytes int64 = 1 << 20
)

// slackifierSystemPrompt instructs the model to answer with the gloss only
// (no preamble, no fences). The user prompt below carries the grounding
// rules from the issue; the exact facts never come from the model (issue
// #646).
const slackifierSystemPrompt = "You write short reasoning glosses for Slack digests of planner agent turns. Reply with only the gloss text in Slack mrkdwn (no code fences, no preamble, no markdown headings, no URLs, no @mentions)."

// slackifierUserPromptPrefix is the instruction block; the raw digest input
// is appended after it. The model writes ONLY the 2-4 sentence reasoning
// gloss (issue #646): the exact drafted issue titles, "Depends on" lines,
// and audit verdict are extracted deterministically in Go and appended
// verbatim, so the prompt explicitly forbids the model from restating or
// rewording them, and grounding rules make it omit anything absent.
const slackifierUserPromptPrefix = "Write a 2-4 sentence plain-English gloss of this planner turn for a Slack digest: the reasoning, tradeoffs, and any open questions that need a human decision, plus a suggested next action. Grounding: cover only what this turn actually shows — omit anything absent. The exact drafted issue titles, \"Depends on\" lines, and audit verdict are rendered verbatim by the hub around your gloss: never restate, retitle, or reword them. Do not repeat raw code or long prose.\n\n---\n"

// Audit prompts (issue #639): used when the planner_turn_end event carries
// a verdict (/audit turn). Same gloss contract as the planner prompt,
// keyed on the verdict; the verdict line and the exact draft facts are
// anchored deterministically by Go, never asked of the model (issue #646).
const auditSlackifierSystemPrompt = "You write short reasoning glosses for Slack digests of /audit planner turns. Reply with only the gloss text in Slack mrkdwn (no code fences, no preamble, no markdown headings, no URLs, no @mentions)."

const auditSlackifierUserPromptPrefix = "Write a 2-4 sentence plain-English gloss of this /audit turn for a Slack digest: the reasoning, the blocking findings in brief, and the recommended action (cut the release on READY; review the blockers and !submit the follow-up issues on HOLD). Grounding: cover only what this turn actually shows — omit anything absent. The exact audit verdict, drafted issue titles, and \"Depends on\" lines are rendered verbatim by the hub around your gloss: never restate, retitle, or reword them. Do not repeat raw code or long prose.\n\n---\n"

// slackifyPlannerTurn applies the opt-in Slackifier (issues #595/#639) to
// one planner_turn_end event's fields: when the LLM path is configured and
// the digest input is a candidate (>800 runes, containing issue-draft
// markers, or carrying an audit verdict — issue #639 makes any verdict-
// bearing summary a candidate regardless of length/markers), it replaces
// the render input with the digest (which slackPayload posts verbatim —
// already slackEscape-processed, so no forged links/mentions can reach
// Slack) when the composed verdict + facts + gloss fits the
// slackifierTotalMaxRunes budget; an over-budget composition fails open to
// the deterministic render like every other failure mode. The digest is a
// split (issue #646): Go renders the deterministic facts first — the audit
// verdict line (audit turns) and every drafted issue's exact
// Title:/"Depends on" lines extracted from the digest input with
// fence-immune marker scanning — then the model's 2-4 sentence reasoning
// gloss (sanitized) closes the digest; the facts never
// round-trip through the LLM, so a model retitle or dropped dependency
// line cannot reach Slack. The input is the hub-enriched full latest
// assistant text (full_text, issue #641) when present, else the 2 KB
// summary. The deterministic plannerSlackText render and the
// turnSummaryDiscriminator dedup key stay on summary. Every failure mode —
// disabled, timeout, non-200, malformed JSON, empty content, over-soft-cap
// gloss — leaves f untouched so the deterministic (verdict-first for audit
// turns) fallback renders. It never blocks or drops the event beyond the
// bounded LLM call itself.
//
// hideDraftFacts (issue #672 review) mirrors plannerSlackText's
// !hideDraftTitles gate: when the draft fan-out is active (drafts > 0) the
// "*Draft i/N*" replies are the canonical title/depends rendering, so the
// composed digest skips the deterministic draft-fact block entirely — its
// exact-title bullets and audit "reply `!submit`" suffixes would otherwise
// post verbatim in the overview and repeat the fan-out. The verdict anchor
// and the gloss are unaffected. SlackifyPlannerTurn never changes
// fullText/summary, so the caller may compute the drafts either way.
func (n *Notifier) slackifyPlannerTurn(ctx context.Context, f fields, hideDraftFacts bool) fields {
	if n.llmURL == "" {
		return f
	}
	s := strings.TrimSpace(f.fullText)
	if s == "" {
		s = strings.TrimSpace(f.summary)
	}
	candidate := utf8.RuneCountInString(s) > slackifierTriggerRunes || strings.Contains(s, issueDraftBegin) || f.verdict != ""
	if !candidate {
		return f
	}
	gloss, ok := n.slackifierDigest(ctx, s, f.verdict)
	if !ok {
		return f
	}
	// Deterministic facts (issue #646): the verdict anchor and the exact
	// draft facts are composed by Go around the gloss — no re-anchoring or
	// fact-dedup regex needed, because the model never supplies these
	// fields. The verdict line leads audit digests (the release-gating
	// signal); the draft facts follow it verbatim; the gloss closes.
	var parts []string
	if v := auditVerdictLine(f.verdict); v != "" {
		parts = append(parts, v)
	}
	if !hideDraftFacts {
		if block := renderSlackifierDraftFacts(extractSlackifierDraftFacts(s), f.verdict != ""); block != "" {
			parts = append(parts, block)
		}
	}
	parts = append(parts, gloss)
	digest := strings.Join(parts, "\n\n")
	// Composed-digest budget (PR #648 review): the parts are each capped
	// independently, so the composed digest can still stack past Slack's
	// 3000-char section limit once the shared tail is appended; over budget,
	// fail open to the deterministic render rather than post a section
	// Slack will reject with invalid_blocks.
	if utf8.RuneCountInString(digest) > slackifierTotalMaxRunes {
		log.Printf("notify: slackifier composed digest exceeded %d runes; using the deterministic planner render", slackifierTotalMaxRunes)
		return f
	}
	f.digest = digest
	return f
}

// ---------- deterministic draft facts (issue #646) ----------

// slackifierDraftFact is one exact draft fact extracted from the Slackifier's
// digest input: the verbatim "Title:" line and any "Depends on" /
// "Blocked by" lines of one issue-draft block. These never come from the
// model (issue #646): they are scanned in Go so a digest cannot silently
// retitle a draft or drop a dependency line.
type slackifierDraftFact struct {
	// ordinal is this fact's 0-based index in the hub's draft list — the
	// same index space Server.SubmitPlannerDraftsSelected takes. Every
	// non-empty marked block counts (mirroring pkg/hub extractMarkedDrafts),
	// so a title-less block that is not rendered still consumes its ordinal:
	// an ordinal gap in the rendered facts means the hub has an untitled
	// draft at that slot. The Slackifier digest render ignores it (issue
	// #647 review: the fan-out seam keys must not silently point one slot
	// too early when a block lacks a title).
	ordinal int
	title   string
	deps    []string
}

// draftHeadingFactRe matches a "# Heading" line as a fallback draft title
// (mirrors pkg/hub draftHeadingRegex in extractIssueDraft): the hub's
// submit path treats a leading "# Heading" as the draft title when no
// "Title:" line exists, so a heading-only draft is !submit-able and its
// exact title must render deterministically too (PR #648 review).
var draftHeadingFactRe = regexp.MustCompile(`(?m)^#\s+(.+?)\s*$`)

// draftDepFactLineRe matches a "Depends on:" / "Blocked by:" dependency
// line inside a draft block (mirrors pkg/hub draftDepLineRegex — including
// its OPTIONAL colon — which the notify package cannot import because
// pkg/hub imports notify), capturing the verbatim line text (bullet prefix
// and label trailing whitespace dropped) for byte-for-byte rendering.
// Dependency lines inside fenced code blocks are skipped separately by
// scanSlackifierDepLines, mirroring pkg/hub parseDependencyLines: a fenced
// "Depends on: X" example is inert at submit time and must not render as a
// dependency bullet.
var draftDepFactLineRe = regexp.MustCompile(`(?im)^[ \t]*(?:[-*][ \t]+)?((?:depends[ \t]+on|blocked[ \t]+by)[ \t]*:?[ \t]*[^\n]+?)[ \t]*$`)

// slackifierFenceLineRe toggles fenced-code tracking (mirrors pkg/hub
// draftFenceLineRegex) so draft markers inside fenced code blocks are
// ignored.
var slackifierFenceLineRe = regexp.MustCompile("^[ \t]*(`{3,}|~{3,})")

// maskSlackifierFencedRegions blanks every byte of a fenced code block
// (including the fence lines) with spaces, preserving the text length so an
// index into the masked text addresses the same byte offset in the original
// (mirrors pkg/hub maskFencedRegions). Fence-immune marker scanning stops a
// code example inside the turn from masquerading as a drafted issue.
func maskSlackifierFencedRegions(text string) string {
	if !strings.Contains(text, "`") && !strings.Contains(text, "~") {
		return text
	}
	lines := strings.Split(text, "\n")
	inFence := false
	for i, line := range lines {
		if slackifierFenceLineRe.MatchString(line) {
			inFence = !inFence
			lines[i] = strings.Repeat(" ", len(line))
		} else if inFence {
			lines[i] = strings.Repeat(" ", len(line))
		}
	}
	return strings.Join(lines, "\n")
}

// extractSlackifierDraftFacts scans the digest input (the same source
// selection slackifyPlannerTurn uses: fullText when present, else summary)
// for `<!-- BEGIN issue-draft -->` / `<!-- END issue-draft -->` blocks and
// extracts each block's exact title and "Depends on" /
// "Blocked by" lines (hub parity: optional colon, fenced examples
// skipped — scanSlackifierDepLines), in order. The title is the verbatim
// "Title:" line, falling back to a leading "# Heading" line exactly the
// way pkg/hub extractIssueDraft does (draftHeadingRegex): a heading-only
// draft is !submit-able, so it must render. Marker scanning runs on
// fence-masked text (markers inside fenced code blocks are ignored); block
// bodies are sliced from the ORIGINAL text (masking preserves byte
// offsets), so fenced snippets inside a draft survive. Unterminated
// blocks end the scan; blocks with neither a "Title:" line nor a
// "# Heading" line are not rendered but STILL consume a hub ordinal
// (hub parity: pkg/hub extractMarkedDrafts counts every non-empty marked
// block, titled or not), so a later fact's ordinal can skip slots. Empty
// blocks are skipped without consuming an ordinal, mirroring extractMarkedDrafts.
// The title is taken from the ORIGINAL block text so casing stays exact.
func extractSlackifierDraftFacts(text string) []slackifierDraftFact {
	masked := maskSlackifierFencedRegions(text)
	var facts []slackifierDraftFact
	hubIdx := 0
	rest, rawRest := masked, text
	for {
		b := strings.Index(rest, issueDraftBegin)
		if b < 0 {
			break
		}
		begin := b + len(issueDraftBegin)
		tail := rest[begin:]
		e := strings.Index(tail, issueDraftEnd)
		if e < 0 {
			break // unterminated block: ignored, stops the scan
		}
		block := rawRest[begin : begin+e]
		rest = tail[e+len(issueDraftEnd):]
		rawRest = rawRest[begin+e+len(issueDraftEnd):]
		if strings.TrimSpace(block) == "" {
			continue // hub parity: extractMarkedDrafts skips empty blocks, uncounted
		}
		ordinal := hubIdx
		hubIdx++
		m := issueDraftTitleRe.FindStringSubmatch(block)
		if m == nil {
			// Hub fallback (extractIssueDraft): a "# Heading" line is the
			// draft title when no "Title:" line exists; the heading-only
			// draft is still !submit-able, so render its exact title.
			m = draftHeadingFactRe.FindStringSubmatch(block)
		}
		if m == nil {
			// No "Title:" line and no "# Heading" line: not rendered, but the
			// hub still counts this block as a draft, so its ordinal is spent.
			continue
		}
		fact := slackifierDraftFact{ordinal: ordinal, title: strings.TrimSpace(m[1])}
		fact.deps = scanSlackifierDepLines(block)
		if fact.title != "" {
			facts = append(facts, fact)
		}
	}
	return facts
}

// scanSlackifierDepLines extracts a draft block's dependency lines exactly
// the way pkg/hub parseDependencyLines does at submit time: colon optional
// (draftDepFactLineRe), scanned line-by-line with fenced code blocks
// skipped, bullet prefix dropped, target trimmed. Fence toggling runs on
// the RAW block lines (same regex + line order as draftFenceLineRegex /
// parseDependencyLines), and the raw block supplies the verbatim line text.
func scanSlackifierDepLines(raw string) []string {
	if raw == "" {
		return nil
	}
	var deps []string
	inFence := false
	for _, line := range strings.Split(raw, "\n") {
		if slackifierFenceLineRe.MatchString(line) {
			inFence = !inFence
			continue
		}
		if inFence {
			continue
		}
		if m := draftDepFactLineRe.FindStringSubmatch(line); m != nil {
			if d := strings.TrimRight(strings.TrimSpace(m[1]), " \t"); d != "" {
				deps = append(deps, d)
			}
		}
	}
	return deps
}

// renderSlackifierDraftFacts renders the deterministic draft-fact block for
// a digest (issue #646): one bullet per draft carrying the EXACT title
// (escaped via plannerMarkdownLine before the controlled bullet marker, so
// no forged links/mentions reach Slack), each verbatim "Depends on" /
// "Blocked by" line as an indented sub-line, and — audit turns — the
// !submit-ready hint (mirroring plannerSlackText's audit bullets). The
// block is capped on a line boundary at slackifierDigestMaxRunes; a block
// that cannot be capped (a single title line over the cap) is dropped, so
// the gloss and verdict anchor still post. Returns "" when there are no
// facts to render.
func renderSlackifierDraftFacts(facts []slackifierDraftFact, audit bool) string {
	var lines []string
	for _, fact := range facts {
		line := "\u2022 " + plannerMarkdownLine(fact.title)
		if audit {
			line += " \u2014 reply `!submit` to create this issue"
		}
		lines = append(lines, line)
		for _, dep := range fact.deps {
			lines = append(lines, "  "+plannerMarkdownLine(dep))
		}
	}
	block := strings.Join(lines, "\n")
	if block == "" {
		return ""
	}
	if utf8.RuneCountInString(block) > slackifierDigestMaxRunes {
		cut, ok := softTruncateDigest(block)
		if !ok {
			log.Printf("notify: slackifier draft-fact block exceeded %d runes with no line boundary; dropping the fact block", slackifierDigestMaxRunes)
			return ""
		}
		block = cut
	}
	return block
}

// slackifierDigest makes one bounded 1-shot chat.completions call (at
// temperature 0 — the gloss is the only thing the model contributes, and
// determinism keeps repeated digests stable; issue #646) and returns the
// sanitized 2-4 sentence reasoning gloss when it is usable. verdict != ""
// selects the audit prompt (issue #639); the verdict line and the exact
// draft facts are composed by the caller, never asked of the model.
// Fails open (false) on every failure mode; the token is never quoted in
// any log line or error.
func (n *Notifier) slackifierDigest(ctx context.Context, summary, verdict string) (string, bool) {
	systemPrompt := slackifierSystemPrompt
	userPrefix := slackifierUserPromptPrefix
	if verdict != "" {
		systemPrompt = auditSlackifierSystemPrompt
		userPrefix = auditSlackifierUserPromptPrefix
	}
	ctx, cancel := context.WithTimeout(ctx, n.llmTimeout)
	defer cancel()
	body, err := json.Marshal(map[string]any{
		"model": n.llmModel,
		// temperature 0 (issue #646): the model contributes only a short
		// reasoning gloss; deterministic sampling keeps repeated digests
		// stable.
		"temperature": 0,
		"messages": []map[string]string{
			{"role": "system", "content": systemPrompt},
			{"role": "user", "content": userPrefix + summary},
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
