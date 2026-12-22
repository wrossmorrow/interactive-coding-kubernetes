// Draft message fan-out (issue #647): a planner_turn_end carrying draft
// blocks posts ONE overview message through the existing deliver path plus
// one compact message per draft as thread replies; zero drafts keeps the
// pre-#647 single-message behavior byte-for-byte.
package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/draftseam"
)

const (
	maxDraftMessages       = 10   // fan-out cap; overflow folds into a trailing note
	draftMessageMaxRunes   = 1200 // cap for one rendered draft message body
	draftGlossLineMaxRunes = 240  // cap for one parsed per-draft gloss entry
	maxDraftGlossLines     = 2    // per-draft summary line budget (issue #647)
	// maxDraftFanOutDuration bounds the WHOLE draft fan-out (thread lookup +
	// optional gloss + every draft post) with one total deadline (issue #647
	// review): the fan-out runs inline on the single notifier goroutine, and
	// up to 11 posts each with the full deliver retry budget (~33s) would
	// head-of-line block every other notification — including security-adjacent
	// alerts — for minutes during a Slack brownout. Once the deadline passes,
	// remaining posts fail fast (their retry backoff honors ctx.Done) and the
	// fan-out degrades to what landed; the alert stream itself never waits on it.
	maxDraftFanOutDuration = 90 * time.Second
)

// plannerDraftFanOut runs the deterministic fence-immune draft extraction
// over the hub-enriched full text (full_text, issue #641) — the same
// transcript-derived text the hub's own draft indexing is built from.
// Zero drafts means the caller keeps today's single-message behavior
// byte-for-byte.
//
// Fail closed on the summary fallback (PR #651 review): f.summary is the
// TAIL 2KB of the final assistant message (capTurnSummary keeps the tail;
// fullText is the front 24KB), so facts extracted from a tail excerpt
// restart hub-ordinal numbering at the first VISIBLE block — seam keys
// "<session>#draft:<i>#<fp>" would silently point at the wrong
// SubmitPlannerDraftsSelected slots and the "Draft i/N" labels would
// misstate the chain position, the same misindex class the hub-ordinal
// seam-key invariant forbids. When fullText is absent (the hub's
// transcript read failed at turn-end — the logged, fail-open path) the
// deterministic ordinal contract cannot be honored on a tail excerpt, so
// no drafts (and therefore no seam keys) are extracted; the event degrades
// to the pre-#647 single-message render of the summary. Seam keys are only
// ever emitted on the fullText path.
func plannerDraftFanOut(f fields) []slackifierDraftFact {
	s := strings.TrimSpace(f.fullText)
	if s == "" {
		return nil
	}
	return extractSlackifierDraftFacts(s)
}

// addDraftOverviewHint appends the one-line fan-out hint to an overview
// payload's fallback text and mrkdwn section block (issue #647, wording
// updated by issue #672): the payload builder itself stays unchanged. The
// hint names both creation surfaces — the `!submit [solve|queue]` reply and
// the live reaction affordances on each draft message (pkg/hub/slackbot
// reactions: 👍 create, ✅ create+solve, ✖ request feedback).
func addDraftOverviewHint(payload map[string]any, count int) {
	hint := fmt.Sprintf("%d drafts below \u2014 reply `!submit [solve|queue]` or add reactions to create/solve them", count)
	if count == 1 {
		hint = "1 draft below \u2014 reply `!submit [solve|queue]` or add reactions to create/solve it"
	}
	if t, ok := payload["text"].(string); ok {
		payload["text"] = t + "\n" + hint
	}
	blocks, ok := payload["blocks"].([]map[string]any)
	if !ok {
		return
	}
	for _, b := range blocks {
		if b["type"] != "section" {
			continue
		}
		if txt, ok := b["text"].(map[string]any); ok {
			if s, ok := txt["text"].(string); ok {
				txt["text"] = s + "\n" + hint
			}
		}
	}
}

// renderDraftMessage renders one compact draft message body (issue #647):
// the "*Draft <i>/<N>*" label, the EXACT title, its verbatim "Depends on" /
// "Blocked by" sub-bullets, and the optional 1-2 line gloss. Dynamic values
// are escaped via plannerMarkdownLine BEFORE the controlled mrkdwn markers
// exist (plannerSlackText's escape-first rule) and the result is capped at
// draftMessageMaxRunes. An empty gloss renders title/depends only. Pure:
// tests assert on the string.
func renderDraftMessage(display, total int, fact slackifierDraftFact, gloss string) string {
	lines := make([]string, 0, 2+len(fact.deps)+1)
	lines = append(lines, fmt.Sprintf("*Draft %d/%d*", display, total))
	lines = append(lines, plannerMarkdownLine(oneLine(strings.TrimSpace(fact.title), 256)))
	for _, dep := range fact.deps {
		lines = append(lines, "\u2002\u2022 "+plannerMarkdownLine(oneLine(strings.TrimSpace(dep), 256)))
	}
	if g := strings.TrimSpace(gloss); g != "" {
		lines = append(lines, plannerMarkdown(g))
	}
	out := strings.Join(lines, "\n")
	if r := []rune(out); len(r) > draftMessageMaxRunes {
		out = string(r[:draftMessageMaxRunes-1]) + "\u2026"
	}
	return out
}

// appendDraftLink appends one hub deep-link line to a rendered draft
// message (issue #816), keeping the result inside draftMessageMaxRunes: an
// over-budget body is truncated (with the ellipsis marker) just enough for
// the link line to fit, so the compact message shape and the 1200-rune cap
// hold with the link present. An empty link (no PublicURL configured, or an
// id that failed URL-safe validation) returns the text unchanged, leaving
// the pre-#816 render byte-for-byte. A link line that ALONE exceeds the cap
// minus the body budget (only reachable via an absurdly long operator-
// configured PublicURL — the parsePublicURL length cap makes it moot but
// belt-and-suspenders here, issue #829) also returns the text unchanged,
// mirroring the empty-link contract instead of slicing with a negative
// index: the panic-free path never drops the body.
func appendDraftLink(text, link, label string) string {
	if strings.TrimSpace(link) == "" {
		return text
	}
	line := fmt.Sprintf("<%s|%s>", link, label)
	// The truncated body costs budget+1 runes (the ellipsis marker), plus the
	// newline and the link line: the total lands exactly on draftMessageMaxRunes.
	budget := draftMessageMaxRunes - len([]rune(line)) - 2
	if budget < 0 {
		// The link line alone exceeds the cap: skip the link rather than
		// slice with a negative budget (issue #829 panic hardening).
		return text
	}
	if r := []rune(text); len(r) > budget {
		text = string(r[:budget]) + "\u2026"
	}
	return text + "\n" + line
}

// postDraftMessages posts one compact message per drafted issue as thread
// replies into key's Slack thread (issue #647). The overview is already
// posted by the caller;
// every draft message carries the resolved thread_ts when the key has a
// live mapping (a stale ts degrades to a top-level post, mirroring
// deliver's re-root) plus the optional per-index LLM gloss from
// draftGlosses — an absent or malformed gloss degrades to the deterministic
// title/depends render.
//
// Reaction seam (issue #647, no reaction handling here): after each
// successful draft post whose response carries a ts, the message's
// (channel, ts) is recorded through this same ThreadStore under the
// deterministic key "<sessionID>#draft:<i>#<fp>" (pkg/hub/draftseam),
// where i is the fact's hub ordinal — the 0-based index in the hub's own
// draft list, the same index space Server.SubmitPlannerDraftsSelected takes
// (extractSlackifierDraftFacts numbers every non-empty marked block, so a
// title-less block still consumes its index and a rendered draft's seam key
// never points one slot too early) — and fp is the fingerprint of the
// posted draft's title (issue #656 review): the hub's submission surface
// re-extracts drafts from the LATEST assistant message, so the fingerprint
// lets the reaction handler detect that the reacted draft message has gone
// stale (the planner re-drafted) instead of submitting whatever now
// occupies ordinal i. The "#" separator matches the other notification-root keys
// ("pr:<repo>#<N>", "issue:<repo>#<N>"): slackbot's session-key guards
// (forwardThreadReply, runSubmit/runClose, parseRepoKey) all reject "#"
// keys, so a plain reply in a draft thread resolves to no session mapping
// instead of a bogus "|draft:" one, and LookupByThread still finds the seam
// for the future reaction handler (it does not care about the separator).
// Scope: the fan-out and the seam cover MARKED issue-draft blocks only; the
// hub's unmarked single-draft fallback (extractPlannerDrafts index 0) has
// no draft message here and therefore no seam. Seam keys are skipped when
// the event carries no session id and for the overflow note, and are only
// ever emitted on the fullText path (plannerDraftFanOut fails closed on the
// summary fallback, PR #651 review).
//
// The whole fan-out shares one bounded deadline (maxDraftFanOutDuration), so
// a brownout Slack degrades the draft fan-out instead of the whole notifier.
// Every post goes through the bounded n.post retry path; a failure of any
// one draft message logs and drops (matching the alert path's drop-after
// semantics) without affecting the other drafts or the overview.
func (n *Notifier) postDraftMessages(ctx context.Context, key string, f fields, drafts []slackifierDraftFact) {
	// One total deadline for the whole fan-out (issue #647 review): a Slack
	// brownout must not hold the single notifier goroutine for the full
	// retry budget of every draft message.
	ctx, cancel := context.WithTimeout(ctx, maxDraftFanOutDuration)
	defer cancel()
	var threadChannel, threadTS string
	if key != "" {
		// deliver rooted/threaded the overview under key before this runs,
		// so a re-rooted overview's fresh ts is picked up here; no mapping
		// means the drafts root as top-level messages.
		ch, ts, _, ok, err := n.threads.Lookup(ctx, key)
		switch {
		case err != nil:
			n.logThreadErr("thread lookup", err)
		case ok && ts != "":
			threadChannel, threadTS = ch, ts
		}
	}
	var glosses map[int]string
	if n.llmURL != "" {
		glosses = n.draftGlosses(ctx, drafts)
	}
	post := func(text, seamKey string) {
		payload := map[string]any{
			"text":         text,
			"unfurl_links": false,
			"unfurl_media": false,
			"blocks": []map[string]any{
				{"type": "section", "text": map[string]any{"type": "mrkdwn", "text": text}},
			},
		}
		if n.botToken != "" {
			payload["channel"] = n.channel
		}
		if threadTS != "" {
			payload["thread_ts"] = threadTS
		}
		body, err := json.Marshal(payload)
		if err != nil {
			log.Printf("notify: marshal planner draft message: %v", err)
			return
		}
		var lastErr error
		for attempt := 1; attempt <= maxDeliverAttempts; attempt++ {
			if attempt > 1 {
				backoff := n.retryDelay * time.Duration(1<<(attempt-2))
				select {
				case <-ctx.Done():
					return
				case <-time.After(backoff):
				}
			}
			res, err := n.post(ctx, body)
			lastErr = err
			if err == nil {
				if seamKey != "" && res.TS != "" {
					// Reaction seam (issue #647): record this draft message's
					// (channel, ts) under "<sessionID>#draft:<i>#<fp>".
					ch := firstNonEmpty(res.Channel, threadChannel)
					if perr := n.threads.Put(ctx, seamKey, ch, res.TS, ""); perr != nil {
						n.logThreadErr("thread record", perr)
					}
				}
				return
			}
			if errors.Is(err, errStaleThread) && threadTS != "" {
				// The stored root is unusable: drop thread_ts and let the
				// remaining attempts post top-level (mirrors deliver).
				log.Printf("notify: slack rejected stored thread_ts for a planner draft message; posting it unthreaded")
				threadTS = ""
				delete(payload, "thread_ts")
				body, err = json.Marshal(payload)
				if err != nil {
					log.Printf("notify: marshal planner draft message: %v", err)
					return
				}
			}
		}
		log.Printf("notify: dropping planner draft message after %d attempts: %v", maxDeliverAttempts, lastErr)
	}
	for i, d := range drafts {
		if i >= maxDraftMessages {
			break
		}
		seamKey := ""
		if f.sessionID != "" {
			// Hub-ordinal index (not render position): title-less marked blocks
			// consume hub indices without rendering, so the seam key must use
			// fact.ordinal or it would point at the wrong SubmitPlannerDraftsSelected slot.
			// The title fingerprint rides along so the reaction handler can detect
			// drift if the planner re-drafts after this post (issue #656 review).
			seamKey = draftseam.Key(f.sessionID, d.ordinal, draftseam.TitleFingerprint(d.title))
		}
		// Issue #816: the transcript fallback has no durable per-draft id
		// (seam keys carry only an ordinal + title fingerprint), so the
		// deep link is the plain session view — never a fabricated
		// per-draft param. Empty without a PublicURL/session id.
		post(appendDraftLink(renderDraftMessage(i+1, len(drafts), d, glosses[i+1]),
			n.sessionLink(f.sessionID), "View drafts"), seamKey) // glosses are 1-based
	}
	if len(drafts) > maxDraftMessages {
		overflow := appendDraftLink(
			fmt.Sprintf("\u2026and %d more drafts \u2014 full chain lives in the session transcript", len(drafts)-maxDraftMessages),
			n.sessionLink(f.sessionID), "View all drafts")
		post(overflow, "")
	}
}

// draftGlossSystemPrompt / draftGlossUserPromptPrefix instruct the model to
// answer with strictly per-index summary lines (no preamble, no fences).
// The user prompt carries only the deterministic draft titles and
// dependency lines — never the full draft bodies. Issue #672: the gloss
// renders under the draft's own title in its "*Draft i/N*" message, so the
// prompts forbid restating the title/deps — the gloss must add what the
// draft carries beyond them.
const (
	draftGlossSystemPrompt     = "You write 1-2 line summaries of drafted GitHub issues for Slack messages. Summarize what each draft adds beyond its title — never restate or paraphrase the title or its dependency lines, which are already shown verbatim above the summary. Reply with exactly one line per draft, formatted \"<index>: <summary>\" using the index shown. No code fences, no preamble, no URLs, no @mentions."
	draftGlossUserPromptPrefix = "Summarize each drafted issue below in 1-2 lines for a Slack message. The draft's title and dependency lines are already rendered verbatim above its summary: cover only what the draft adds beyond them, and never restate the title or dependencies. Reply with exactly one line per draft, formatted \"<index>: <summary>\" using the draft's number. Grounding: cover only what the draft shows; never invent titles or dependencies.\n\n---\n"
)

// draftGlossIndexRe matches one "<index>: <summary>" gloss line — the only
// accepted format (issue #647): anything else is discarded.
var draftGlossIndexRe = regexp.MustCompile(`^([0-9]{1,3})\s*[.):]\s*(.*)$`)

// draftGlosses makes ONE bounded chat.completions call (issue #647) asking
// for a 1-2 line summary of each draft, returning the parsed 1-based
// index → gloss map (nil when disabled, no drafts, or any failure — the
// deterministic title-only render is the fallback). Same bound and client
// as the Slackifier digest; the model never supplies titles or
// dependencies (parseDraftGlossLines discards anything not an in-range
// per-index line); the token is never logged or quoted.
func (n *Notifier) draftGlosses(ctx context.Context, drafts []slackifierDraftFact) map[int]string {
	if n.llmURL == "" || len(drafts) == 0 {
		return nil
	}
	var input strings.Builder
	for i, d := range drafts {
		fmt.Fprintf(&input, "%d. %s\n", i+1, oneLine(strings.TrimSpace(d.title), 200))
		for _, dep := range d.deps {
			fmt.Fprintf(&input, "   %s\n", oneLine(strings.TrimSpace(dep), 200))
		}
	}
	ctx, cancel := context.WithTimeout(ctx, n.llmTimeout)
	defer cancel()
	body, err := json.Marshal(map[string]any{
		"model":       n.llmModel,
		"temperature": 0,
		"messages": []map[string]string{
			{"role": "system", "content": draftGlossSystemPrompt},
			{"role": "user", "content": draftGlossUserPromptPrefix + input.String()},
		},
	})
	if err != nil {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, n.llmURL, bytes.NewReader(body))
	if err != nil {
		return nil
	}
	req.Header.Set("Content-Type", "application/json")
	if n.llmToken != "" {
		req.Header.Set("Authorization", "Bearer "+n.llmToken)
	}
	resp, err := n.llmClient.Do(req)
	if err != nil {
		log.Printf("notify: draft gloss request failed (%v); drafts render title-only", err)
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxSlackifierResponseBytes))
		log.Printf("notify: draft gloss endpoint returned HTTP %d; drafts render title-only", resp.StatusCode)
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxSlackifierResponseBytes))
	if err != nil {
		return nil
	}
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(raw, &out) != nil || len(out.Choices) == 0 {
		log.Printf("notify: draft gloss response malformed; drafts render title-only")
		return nil
	}
	return parseDraftGlossLines(out.Choices[0].Message.Content, len(drafts))
}

// parseDraftGlossLines parses the model's "<index>: <summary>" lines into a
// 1-based index → gloss map: non-matching lines are dropped, continuation
// lines append to the current draft's summary up to maxDraftGlossLines, and
// out-of-range indices are discarded — model text never supplies new
// drafts, titles, or dependencies (issue #647). Each kept entry is capped
// at draftGlossLineMaxRunes.
func parseDraftGlossLines(content string, drafts int) map[int]string {
	if strings.TrimSpace(content) == "" {
		return nil
	}
	out := map[int]string{}
	var cur int
	var lines []string
	flush := func() {
		if cur > 0 && len(lines) > 0 {
			g := strings.Join(lines, "\n")
			if r := []rune(g); len(r) > draftGlossLineMaxRunes {
				g = string(r[:draftGlossLineMaxRunes-1]) + "\u2026"
			}
			out[cur] = g
		}
		lines = nil
	}
	for _, line := range strings.Split(content, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if m := draftGlossIndexRe.FindStringSubmatch(line); m != nil {
			idx, _ := strconv.Atoi(m[1])
			if idx < 1 || idx > drafts {
				flush()             // keep any pending entry…
				cur, lines = 0, nil // …then drop the out-of-range line
				continue
			}
			if idx != cur {
				flush()
				cur = idx
			}
			if t := strings.TrimSpace(m[2]); t != "" && len(lines) < maxDraftGlossLines {
				lines = append(lines, t)
			}
			continue
		}
		if cur > 0 && len(lines) < maxDraftGlossLines {
			lines = append(lines, line)
		}
	}
	flush()
	if len(out) == 0 {
		return nil
	}
	return out
}
