package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wrossmorrow/k8s-agents/pkg/hub/events"
)

// The opt-in stateless LLM Slackifier (issue #595): the httptest mock below
// stands in for an OpenAI-compatible /chat/completions endpoint.

// llmFake is the mock chat.completions endpoint: it records each request
// and serves a configurable content (or status / raw body / hang) to drive
// the Slackifier's fail-open paths.
type llmFake struct {
	mu          sync.Mutex
	calls       int
	authSeen    string
	model       string
	temperature *float64
	userMsg     string
	content     string
	status      int    // non-zero => serve this status instead of 200
	rawBody     string // non-empty => serve verbatim instead of the JSON envelope
	hang        bool   // block until the client cancels (timeout path)
}

// newLLMFake starts an httptest server serving the configured chat.completions
// response (or failure mode) and records every request it sees.
func newLLMFake(t *testing.T) (*llmFake, *httptest.Server) {
	t.Helper()
	f := &llmFake{}
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.calls++
		f.authSeen = r.Header.Get("Authorization")
		var req struct {
			Model       string   `json:"model"`
			Temperature *float64 `json:"temperature"`
			Messages    []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(body, &req)
		if len(req.Messages) > 0 {
			f.userMsg = req.Messages[len(req.Messages)-1].Content
		}
		f.model = req.Model
		f.temperature = req.Temperature
		status, rawBody, content, hang := f.status, f.rawBody, f.content, f.hang
		f.mu.Unlock()
		switch {
		case hang:
			<-r.Context().Done()
		case status != 0:
			w.WriteHeader(status)
		case rawBody != "":
			_, _ = io.WriteString(w, rawBody)
		default:
			out, _ := json.Marshal(map[string]any{
				"choices": []map[string]any{{"message": map[string]string{"content": content}}},
			})
			_, _ = w.Write(out)
		}
	}))
	t.Cleanup(ts.Close)
	return f, ts
}

func (f *llmFake) numCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// slackifierSection posts one planner_turn_end event through a notifier
// configured with the given muts and returns the rendered mrkdwn section.
func slackifierSection(t *testing.T, summary string, mut ...func(*Config)) string {
	return slackifierSectionPayload(t, plannerTurnEndPayload("s1", summary), mut...)
}

// slackifierAuditSection posts one verdict-bearing planner_turn_end event
// (issue #639 audit turn) through a notifier configured with the given muts.
func slackifierAuditSection(t *testing.T, summary, verdict string, mut ...func(*Config)) string {
	t.Helper()
	return slackifierSectionPayload(t, plannerTurnEndAuditPayload("s1", summary, verdict), mut...)
}

// plannerTurnEndAuditFullPayload is plannerTurnEndAuditPayload carrying
// full_text as well: the draft fan-out reads full_text only (PR #651
// review), so a draft-bearing audit turn needs it to fan out.
func plannerTurnEndAuditFullPayload(sessionID, summary, verdict string) json.RawMessage {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": sessionID,
		"summary":    summary,
		"full_text":  summary,
		"verdict":    verdict,
	})
	return b
}

// slackifierAuditSectionFull posts one verdict-bearing planner_turn_end
// event carrying BOTH the summary and the hub-enriched full_text (issue
// #641): the draft fan-out reads full_text only (PR #651 review), so a
// draft-bearing audit turn needs it to reach the per-index gloss call.
func slackifierAuditSectionFull(t *testing.T, summary, verdict string, mut ...func(*Config)) string {
	t.Helper()
	return slackifierSectionPayload(t, plannerTurnEndAuditFullPayload("s1", summary, verdict), mut...)
}

// slackifierSectionPayload posts one raw planner_turn_end payload and
// returns the rendered mrkdwn section.
func slackifierSectionPayload(t *testing.T, payload json.RawMessage, mut ...func(*Config)) string {
	t.Helper()
	log := events.NewMemoryEventLog(64)
	rec, ts := newRecorder(t)
	newTestNotifier(t, log, ts.URL, "planner_turn_end", mut...).Start(context.Background())
	mustPublish(t, context.Background(), log, events.Event{Type: "planner_turn_end", Repo: "o/r", SessionID: "s1", Payload: payload})
	body := rec.waitForPosts(t, 1)[0]
	var p struct {
		Blocks []struct {
			Text struct {
				Text string `json:"text"`
			} `json:"text"`
		} `json:"blocks"`
	}
	if err := json.Unmarshal([]byte(body), &p); err != nil || len(p.Blocks) < 2 {
		t.Fatalf("body is not a Block Kit payload: %v (%s)", err, body)
	}
	return p.Blocks[1].Text.Text
}

func llmConfig(endpoint, model string) func(*Config) {
	return func(c *Config) {
		c.SlackLlmEndpoint = endpoint
		c.SlackLlmModel = model
	}
}

// waitForLLMCalls polls until the fake LLM has seen n calls (or fails the
// test): the issue-#647 per-draft gloss call lands after the overview
// posts, so asserting numCalls right after the first Slack post races it.
func waitForLLMCalls(t *testing.T, f *llmFake, n int) {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for f.numCalls() < n {
		select {
		case <-deadline:
			t.Fatalf("LLM calls = %d, want %d", f.numCalls(), n)
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// TestSlackifierDigestsLongSummary: a summary above the 800-rune threshold
// posts the LLM digest (sanitized) instead of the full deterministic text,
// with the model name and bearer token wired to the endpoint.
func TestSlackifierDigestsLongSummary(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "Open question: pin Go 1.26?\n1. Fix the flake \u2014 no deps\nNext: review and !submit"
	f.mu.Unlock()
	long := strings.Repeat("analysis of the widget path ", 40) // 1,240 runes
	section := slackifierSection(t, long, llmConfig(llm.URL+"/v1", "test-model"), func(c *Config) {
		c.SlackLlmToken = "sk-secret"
	})
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1", f.numCalls())
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.model != "test-model" {
		t.Errorf("model = %q, want test-model", f.model)
	}
	if f.authSeen != "Bearer sk-secret" {
		t.Errorf("Authorization = %q", f.authSeen)
	}
	if !strings.Contains(f.userMsg, "widget path") {
		t.Errorf("user message missing the raw summary: %q", f.userMsg[:min(len(f.userMsg), 120)])
	}
	if !strings.Contains(section, "Open question: pin Go 1.26?") || !strings.Contains(section, "!submit") {
		t.Errorf("section missing the digest: %q", section)
	}
	if strings.Contains(section, "analysis of the widget path") {
		t.Errorf("raw long summary leaked into the section: %q", section[:200])
	}
	// The shared tail always survives: session line + Open session link.
	if !strings.Contains(section, "*Session:* s1") {
		t.Errorf("section missing session line: %q", section)
	}
}

// TestSlackifierDigestsDraftBearingShortSummary: a short summary carrying an
// issue-draft block still triggers the digest (draft content is signal).
func TestSlackifierDigestsDraftBearingShortSummary(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "1. Bump CI Go version\nNext: !submit queue"
	f.mu.Unlock()
	summary := "Done.\n<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version\n<!-- END issue-draft -->"
	// full_text carries the same text: the draft fan-out reads full_text
	// only (PR #651 review), so it makes the second LLM call.
	section := slackifierSectionFull(t, summary, summary, llmConfig(llm.URL, "m"))
	// Two LLM calls (issue #647): the overview digest plus the per-index
	// draft gloss fan-out call.
	waitForLLMCalls(t, f, 2)
	if f.numCalls() != 2 {
		t.Fatalf("LLM calls = %d, want 2", f.numCalls())
	}
	if !strings.Contains(section, "Bump CI Go version") || !strings.Contains(section, "!submit queue") {
		t.Errorf("section missing the digest: %q", section)
	}
	if strings.Contains(section, "issue-draft") {
		t.Errorf("raw draft marker leaked into the section: %q", section)
	}
}

// TestSlackifierFallsBackOnLLMFailures: HTTP 500, client timeout, malformed
// JSON, empty content, and an over-cap digest each fall back to the exact
// current plannerSlackText render (byte-for-byte the unconfigured output).
func TestSlackifierFallsBackOnLLMFailures(t *testing.T) {
	summary := "Investigated the widget race.\n<!-- BEGIN issue-draft -->\nTitle: Fix widget race\n## Problem\nthe path races\n<!-- END issue-draft -->\nOpen question: pin Go 1.26 now?"
	baseline := plannerTurnSection(t, summary) // no LLM configured: deterministic render
	if baseline == "" {
		t.Fatal("empty baseline section")
	}
	// Build each failure mode against its own fake.
	t.Run("http 500", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.status = http.StatusInternalServerError
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("timeout", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.hang = true
		f.mu.Unlock()
		assertFallback(t, summary, baseline, func(c *Config) {
			c.SlackLlmEndpoint = llm.URL
			c.SlackLlmModel = "m"
			c.SlackLlmClient = &http.Client{Timeout: 50 * time.Millisecond}
		})
	})
	t.Run("malformed json", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.rawBody = "<html>gateway error</html>"
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("empty content", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "   "
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("over-cap digest", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = strings.Repeat("x", slackifierDigestMaxRunes+1)
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
	// Issue #641: a multi-line digest past the 2000-rune soft cap still
	// falls back (only the 1200–2000 band is softly truncated).
	t.Run("digest over soft cap", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = strings.Repeat("digest line with plenty of content here\n", 70) // ~2520 runes, multi-line
		f.mu.Unlock()
		assertFallback(t, summary, baseline, llmConfig(llm.URL, "m"))
	})
}

// assertFallback posts the event with cfg and requires the section to match
// the deterministic baseline byte-for-byte.
func assertFallback(t *testing.T, summary, baseline string, cfg func(*Config)) {
	t.Helper()
	section := slackifierSection(t, summary, cfg)
	if section != baseline {
		t.Errorf("fallback section differs from the deterministic render:\n got: %q\nwant: %q", section, baseline)
	}
}

// TestSlackifierVerdictMakesShortSummaryCandidate (issue #639): a payload
// carrying a verdict makes even a short, marker-free summary a digest
// candidate — the audit digest replaces the summary render and the
// verdict-keyed prompt is used.
func TestSlackifierVerdictMakesShortSummaryCandidate(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "*Verdict:* READY\nNo blocking findings since v0.4.0.\nNext: cut the v0.4.1 release"
	f.mu.Unlock()
	summary := "Audited the unreleased diff. 3 commits, nothing blocking." // <800 runes, no draft markers
	section := slackifierAuditSection(t, summary, "READY", llmConfig(llm.URL, "m"))
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1 (verdict must make the short summary a candidate)", f.numCalls())
	}
	f.mu.Lock()
	userMsg := f.userMsg
	f.mu.Unlock()
	if !strings.Contains(userMsg, "/audit") {
		t.Errorf("verdict turn did not use the audit prompt: %q", userMsg[:min(len(userMsg), 160)])
	}
	if !strings.Contains(section, "cut the v0.4.1 release") {
		t.Errorf("section missing the audit digest: %q", section)
	}
	if strings.Contains(section, "Audited the unreleased diff") {
		t.Errorf("raw summary leaked into the section: %q", section[:200])
	}
	if !strings.HasPrefix(section, "*Verdict:* READY") {
		t.Errorf("digest does not lead with the verdict: %q", section)
	}
}

// TestSlackifierAuditDigestAnchoredVerdict (PR #642 review, reworked by
// issue #646): the audit digest is composed in Go — the "*Verdict:* …"
// line is anchored deterministically (no re-anchoring regex: the model
// never supplies the verdict), exactly once, whatever the gloss says.
func TestSlackifierAuditDigestAnchoredVerdict(t *testing.T) {
	t.Run("verdict line is anchored exactly once above the gloss", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "No blocking findings since v0.4.0.\nNext: cut the v0.4.1 release"
		f.mu.Unlock()
		summary := "Audited the unreleased diff. 3 commits, nothing blocking." // <800 runes, no draft markers
		section := slackifierAuditSection(t, summary, "READY", llmConfig(llm.URL, "m"))
		if !strings.HasPrefix(section, "*Verdict:* READY\n") {
			t.Errorf("section does not lead with the anchored verdict line: %q", section)
		}
		if n := strings.Count(section, "*Verdict:*"); n != 1 {
			t.Errorf("verdict line appears %d times, want exactly 1: %q", n, section)
		}
		if !strings.Contains(section, "cut the v0.4.1 release") {
			t.Errorf("digest body lost from the section: %q", section)
		}
	})
	t.Run("gloss rewording the verdict still gets the deterministic anchor", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "The release is not ready: CI Go version is the blocker.\nNext: !submit the follow-up issues"
		f.mu.Unlock()
		summary := strings.Repeat("audit prose ", 100) // >800 runes so the digest path runs
		section := slackifierAuditSection(t, summary, "HOLD", llmConfig(llm.URL, "m"))
		if !strings.HasPrefix(section, "*Verdict:* HOLD\n") {
			t.Errorf("section does not lead with the anchored verdict line: %q", section)
		}
		if n := strings.Count(section, "*Verdict:*"); n != 1 {
			t.Errorf("verdict line appears %d times, want exactly 1: %q", n, section)
		}
		if !strings.Contains(section, "!submit the follow-up issues") {
			t.Errorf("gloss body lost from the section: %q", section)
		}
	})
	t.Run("verdict only inside other words does not suppress the anchor", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		// "ALREADY" contains READY and "THRESHOLD" contains HOLD as raw
		// substrings; only the Go-rendered anchor matters now, so ordinary
		// English prose can never suppress the verdict.
		f.content = "The release threshold is already met, but CI is red.\nNext: review the blockers."
		f.mu.Unlock()
		summary := "Audited the unreleased diff. 1 commit, blocking."
		section := slackifierAuditSection(t, summary, "HOLD", llmConfig(llm.URL, "m"))
		if !strings.HasPrefix(section, "*Verdict:* HOLD\n") {
			t.Errorf("section does not lead with the anchored verdict line: %q", section)
		}
		if n := strings.Count(section, "*Verdict:*"); n != 1 {
			t.Errorf("verdict line appears %d times, want exactly 1: %q", n, section)
		}
		if !strings.Contains(section, "threshold") {
			t.Errorf("digest body lost from the section: %q", section)
		}
	})
}

// TestSlackifierDeterministicFactsVerbatim (issue #646): the exact draft
// facts never round-trip through the LLM — even when the gloss retitles a
// draft, drops its "Depends on" line, or never mentions it, the digest
// carries the verbatim titles and dependency lines (and the !submit hint
// on audit turns) rendered by Go.
func TestSlackifierDeterministicFactsVerbatim(t *testing.T) {
	t.Run("audit turn: titles and deps survive a gloss that mangles them", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		// The gloss paraphrases the titles and mentions none of the deps —
		// a model doing this used to silently corrupt the digest facts.
		f.content = "Two follow-ups drafted: something with CI, and something with the widget.\nNext: !submit both"
		f.mu.Unlock()
		summary := "Release audit: 1 blocker.\n" +
			"<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version to 1.26\n## Problem\nCI is pinned to 1.24\n<!-- END issue-draft -->\n" +
			"<!-- BEGIN issue-draft -->\nTitle: Fix widget data race\nDepends on: Bump CI Go version to 1.26\n- Blocked by: the CI bump\n<!-- END issue-draft -->"
		section := slackifierAuditSection(t, summary, "HOLD", llmConfig(llm.URL, "m"))
		if !strings.HasPrefix(section, "*Verdict:* HOLD\n") {
			t.Errorf("section does not lead with the anchored verdict line: %q", section)
		}
		for _, fact := range []string{
			"Bump CI Go version to 1.26",
			"Fix widget data race",
			"Depends on: Bump CI Go version to 1.26",
			"Blocked by: the CI bump",
		} {
			if !strings.Contains(section, fact) {
				t.Errorf("section missing the exact draft fact %q: %q", fact, section)
			}
		}
		if n := strings.Count(section, "reply `!submit` to create this issue"); n != 2 {
			t.Errorf("!submit hint appears %d times, want one per draft: %q", n, section)
		}
		if !strings.Contains(section, "!submit both") {
			t.Errorf("gloss lost from the section: %q", section)
		}
	})
	t.Run("non-audit turn: facts render without the !submit-ready hint", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "One issue drafted about the exporter.\nNext: queue solve"
		f.mu.Unlock()
		summary := "<!-- BEGIN issue-draft -->\nTitle: Tighten exporter timeouts\nDepends on: nothing\n<!-- END issue-draft -->"
		section := slackifierSection(t, summary, llmConfig(llm.URL, "m"))
		if !strings.Contains(section, "Tighten exporter timeouts") || !strings.Contains(section, "Depends on: nothing") {
			t.Errorf("section missing the exact draft facts: %q", section)
		}
		if strings.Contains(section, "reply `!submit` to create this issue") {
			t.Errorf("non-audit digest gained an audit-only !submit hint: %q", section)
		}
		if strings.Contains(section, "issue-draft") {
			t.Errorf("raw draft marker leaked into the section: %q", section)
		}
	})
}

// TestSlackifierDigestHidesDraftFactsWhenFanOutActive (issue #672 review):
// when the draft fan-out is active (full_text carries the drafts) the
// composed digest skips the deterministic draft-fact block — the "*Draft
// i/N*" replies are the canonical title/depends rendering, so the overview
// digest must not repeat the exact titles, the "Depends on" lines, or the
// audit "reply `!submit`" suffixes. The verdict anchor and gloss are
// unaffected. The summary-only counterpart (no fan-out) keeps the fact
// block, pinned by TestSlackifierDeterministicFactsVerbatim.
func TestSlackifierDigestHidesDraftFactsWhenFanOutActive(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	// Gloss mentions neither draft title nor any dependency line.
	f.content = "No blockers; two follow-ups drafted.\nNext: review and !submit"
	f.mu.Unlock()
	summary := "Release audit: 2 follow-ups.\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version to 1.26\n<!-- END issue-draft -->\n" +
		"<!-- BEGIN issue-draft -->\nTitle: Fix widget data race\nDepends on: Bump CI Go version to 1.26\n<!-- END issue-draft -->"
	// full_text present: plannerDraftFanOut extracts 2 drafts, so the
	// digest must hide its fact block and the fan-out posts per-draft
	// replies (one batched draft-gloss LLM call lands after the overview).
	section := slackifierAuditSectionFull(t, summary, "HOLD", llmConfig(llm.URL, "m"))
	waitForLLMCalls(t, f, 2)
	if f.numCalls() != 2 {
		t.Fatalf("LLM calls = %d, want 2", f.numCalls())
	}
	if !strings.HasPrefix(section, "*Verdict:* HOLD\n") {
		t.Errorf("digest does not lead with the anchored verdict line: %q", section)
	}
	if !strings.Contains(section, "two follow-ups drafted") {
		t.Errorf("digest lost the gloss: %q", section)
	}
	for _, gone := range []string{
		"Bump CI Go version to 1.26",           // exact draft title
		"Fix widget data race",                 // exact draft title
		"Depends on:",                          // fact-block dependency sub-line
		"reply `!submit` to create this issue", // audit fact-block suffix
	} {
		if strings.Contains(section, gone) {
			t.Errorf("digest repeated the fan-out-rendered draft fact %q: %q", gone, section)
		}
	}
}

// TestSlackifierAbsentVerdictKeepsTrigger (issue #639): without a verdict
// the existing trigger is unchanged — a short, marker-free summary is not
// a digest candidate and no LLM call is made.
func TestSlackifierAbsentVerdictKeepsTrigger(t *testing.T) {
	f, llm := newLLMFake(t)
	summary := "Short plan turn, nothing to digest." // <800 runes, no draft markers
	baseline := plannerTurnSection(t, summary)
	section := slackifierSection(t, summary, llmConfig(llm.URL, "m"))
	if f.numCalls() != 0 {
		t.Errorf("LLM calls = %d for a marker-free short summary, want 0", f.numCalls())
	}
	if section != baseline {
		t.Errorf("no-verdict render changed:\n got: %q\nwant: %q", section, baseline)
	}
}

// TestSlackifierAuditFallsBackVerdictFirst (issue #639): on every LLM
// failure mode the verdict-bearing event falls back to the verdict-first
// deterministic render (the fail-open matrix from #595, audit-shaped).
func TestSlackifierAuditFallsBackVerdictFirst(t *testing.T) {
	summary := "Release audit: 1 blocker.\n<!-- BEGIN issue-draft -->\nTitle: Bump CI Go version\n<!-- END issue-draft -->\nHold until CI is bumped."
	baseline := auditTurnSection(t, summary, "HOLD") // deterministic, verdict-first
	if !strings.HasPrefix(baseline, "*Verdict:* HOLD") {
		t.Fatalf("baseline is not verdict-first: %q", baseline)
	}
	t.Run("http 500", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.status = http.StatusInternalServerError
		f.mu.Unlock()
		assertAuditFallback(t, summary, "HOLD", baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("timeout", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.hang = true
		f.mu.Unlock()
		assertAuditFallback(t, summary, "HOLD", baseline, func(c *Config) {
			c.SlackLlmEndpoint = llm.URL
			c.SlackLlmModel = "m"
			c.SlackLlmClient = &http.Client{Timeout: 50 * time.Millisecond}
		})
	})
	t.Run("malformed json", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.rawBody = "<html>gateway error</html>"
		f.mu.Unlock()
		assertAuditFallback(t, summary, "HOLD", baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("empty content", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "   "
		f.mu.Unlock()
		assertAuditFallback(t, summary, "HOLD", baseline, llmConfig(llm.URL, "m"))
	})
	t.Run("over-cap digest", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = strings.Repeat("x", slackifierDigestMaxRunes+1)
		f.mu.Unlock()
		assertAuditFallback(t, summary, "HOLD", baseline, llmConfig(llm.URL, "m"))
	})
}

// assertAuditFallback posts a verdict-bearing event with cfg and requires
// the section to match the verdict-first deterministic baseline
// byte-for-byte.
func assertAuditFallback(t *testing.T, summary, verdict, baseline string, cfg func(*Config)) {
	t.Helper()
	section := slackifierAuditSection(t, summary, verdict, cfg)
	if section != baseline {
		t.Errorf("fallback section differs from the deterministic render:\n got: %q\nwant: %q", section, baseline)
	}
}

// TestSlackifierDisabledWithoutConfig: empty endpoint, or an endpoint
// without a model, disables the feature: the deterministic render is
// unchanged and no outbound call reaches the (would-be) endpoint.
func TestSlackifierDisabledWithoutConfig(t *testing.T) {
	f, llm := newLLMFake(t)
	summary := strings.Repeat("long turn prose ", 100) // >800 runes
	baseline := plannerTurnSection(t, summary)
	cases := []struct {
		name string
		cfg  func(*Config)
	}{
		{"nothing configured", func(c *Config) {}},
		{"endpoint without model", llmConfig(llm.URL, "   ")},
		{"blank endpoint with model", llmConfig("   ", "m")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			section := slackifierSection(t, summary, tc.cfg)
			if section != baseline {
				t.Error("deterministic render changed while the Slackifier is disabled")
			}
			if f.numCalls() != 0 {
				t.Errorf("LLM calls = %d while disabled, want 0", f.numCalls())
			}
		})
	}
}

// TestSlackifierDigestEscapesForgedMrkdwn: model output is untrusted \u2014
// forged links, mentions, and angle brackets are escaped before posting.
// syncLog is a log.Logger writer safe for concurrent use (the notifier
// logs from worker goroutines).
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) get() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestSlackifierDigestEscapesForgedMrkdwn(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "see <https://evil.example|click> and <@U123456> <!channel> here"
	f.mu.Unlock()
	section := slackifierSection(t, strings.Repeat("turn ", 500), llmConfig(llm.URL, "m"))
	for _, forged := range []string{"<https://evil.example|click>", "<@U123456>", "<!channel>"} {
		if strings.Contains(section, forged) {
			t.Errorf("forged mrkdwn %q reached the section unescaped: %q", forged, section)
		}
	}
	if !strings.Contains(section, "&lt;https://evil.example") {
		t.Errorf("escaped link shape missing: %q", section)
	}
}

// TestSlackifierTokenNeverLogged: a failing digest call logs the failure
// but never the bearer token (headers never reach log output).
func TestSlackifierTokenNeverLogged(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.status = http.StatusInternalServerError
	f.mu.Unlock()
	orig := log.Writer()
	capture := &syncLog{}
	log.SetOutput(capture)
	t.Cleanup(func() { log.SetOutput(orig) })
	section := slackifierSection(t, strings.Repeat("turn ", 500), llmConfig(llm.URL, "m"), func(c *Config) {
		c.SlackLlmToken = "sk-super-secret-token"
	})
	logged := capture.get()
	if strings.Contains(logged, "sk-super-secret-token") {
		t.Fatalf("LLM token leaked into log output: %q", logged)
	}
	if !strings.Contains(logged, "slackifier") {
		t.Errorf("expected a slackifier fallback log line, got %q", logged)
	}
	if strings.Contains(section, "sk-super-secret-token") {
		t.Errorf("token leaked into the section: %q", section)
	}
}

// TestSlackifierComposedDigestBudget: the composed digest (verdict line +
// fact block + gloss) is budgeted as one total (PR #648 review): when the
// composition crosses slackifierTotalMaxRunes, the digest fails open to the
// deterministic render instead of posting a section Slack would reject with
// invalid_blocks.
//
// The budget is only crossed with BOTH large parts near their independent
// caps (gloss <= 1200 after soft truncation, fact block <= 1200, verdict
// line <= 76), so the test constructs exactly that reachable window with
// exact arithmetic:
//
//	"*Verdict:* HOLD"                    15 runes
//	+ "\n\n"                              2
//	+ fact block (12 audit title lines) 1200 runes — at its own cap but NOT
//	  over it, so no soft truncation fires on the block
//	+ "\n\n"                              2
//	+ gloss (30 x 40-rune lines)        1229 raw => 1189 after the
//	  line-boundary soft truncation (last newline within the first 1200
//	  runes sits at index 1188)
//	= 2408 > 2400 => the composed-budget branch must fire.
//
// The gloss is MULTI-LINE on purpose: a single over-cap line fails open in
// slackifierDigest (no line boundary within the cap) BEFORE composition
// ever happens, which would verify the wrong path. The log assertion pins
// the fallback to this exact branch.
//
// The event carries summary only (no full_text): with the draft fan-out
// active (issue #672 review) the composed digest skips the fact block, so
// the over-budget window — verdict + fact block + gloss — is only reachable
// on the summary-only digest path (plannerDraftFanOut fails closed without
// full_text, so there is no fan-out and the fact block still composes).
func TestSlackifierComposedDigestBudget(t *testing.T) {
	// Digest input: >800 runes (candidate) + 12 audit drafts. Eleven
	// titles are 57 runes ("Draft-NN " + 48 x) so each rendered audit
	// bullet is "• " + title + the !submit suffix = 98 runes; the
	// twelfth is 70 runes (111-rune bullet) landing the fact block at
	// 11*98 + 111 + 11 newlines = exactly 1200 runes.
	var input strings.Builder
	input.WriteString(strings.Repeat("long turn prose ", 100)) // >800 runes: candidate
	for i := range 12 {
		pad := 48
		if i == 11 {
			pad = 61
		}
		fmt.Fprintf(&input, "\n<!-- BEGIN issue-draft -->\nTitle: Draft-%02d %s\n<!-- END issue-draft -->\n", i, strings.Repeat("x", pad))
	}
	in := input.String()

	// Gloss: 30 lines of 40 runes (1229 total) — over the 1200-rune cap so
	// softTruncateDigest cuts at the newline at index 1188 => 1189 runes,
	// comfortably surviving composition into the budget check.
	var gloss strings.Builder
	for i := range 30 {
		if i > 0 {
			gloss.WriteByte('\n')
		}
		fmt.Fprintf(&gloss, "g%02d %s", i, strings.Repeat("x", 36))
	}

	// Deterministic baseline: the same summary-only event without the LLM
	// configured (the budget fallback must render byte-for-byte identically).
	baseline := slackifierAuditSection(t, in, "HOLD")
	if baseline == "" {
		t.Fatal("empty deterministic baseline")
	}
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = gloss.String()
	f.mu.Unlock()
	orig := log.Writer()
	capture := &syncLog{}
	log.SetOutput(capture)
	t.Cleanup(func() { log.SetOutput(orig) })
	section := slackifierAuditSection(t, in, "HOLD", llmConfig(llm.URL, "m"))
	// One LLM call: the overview digest. No fan-out (summary only), so no
	// per-index draft gloss call lands.
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1", f.numCalls())
	}
	if section != baseline {
		t.Errorf("over-budget composed digest did not fall back to the deterministic render:\n got: %q\nwant: %q", section[:min(len(section), 200)], baseline[:min(len(baseline), 200)])
	}
	// Pin the fallback to the composed-budget branch itself: without this
	// assertion the test could pass through an earlier fail-open path (e.g.
	// the gloss soft-truncation line-boundary miss) without ever composing.
	if !strings.Contains(capture.get(), "composed digest exceeded") {
		t.Errorf("fallback did not go through the composed-budget branch; log:\n%s", capture.get())
	}
}

// TestSlackifierMalformedEndpointDegradesOnly: a malformed SlackLlmEndpoint
// disables just the slackifier digest (with a startup warning) and New still
// succeeds — one bad endpoint typo must not silence every outbound Slack
// alert (issue #595 review).
func TestSlackifierMalformedEndpointDegradesOnly(t *testing.T) {
	cfg := Config{
		EventLog:         events.NewMemoryEventLog(16),
		SlackWebhookURL:  "https://hooks.slack.com/services/T0/B0/xyz",
		SlackLlmEndpoint: "not a url",
		SlackLlmModel:    "m",
	}
	orig := log.Writer()
	capture := &syncLog{}
	log.SetOutput(capture)
	t.Cleanup(func() { log.SetOutput(orig) })
	n, err := New(cfg)
	if err != nil {
		t.Fatalf("New with malformed SlackLlmEndpoint: %v, want degraded (no error)", err)
	}
	if n == nil || n.llmURL != "" || n.llmModel != "" {
		t.Fatalf("slackifier should be disabled, got notifier=%+v", n)
	}
	if !strings.Contains(capture.get(), "slackifier disabled") {
		t.Errorf("missing degradation warning log: %q", capture.get())
	}
}

// slackifierSectionFull posts one planner_turn_end event carrying both the
// summary and the hub-enriched full_text (issue #641).
func slackifierSectionFull(t *testing.T, summary, fullText string, mut ...func(*Config)) string {
	b, _ := json.Marshal(map[string]any{
		"type":       "planner_turn_end",
		"repo":       "o/r",
		"session_id": "s1",
		"summary":    summary,
		"full_text":  fullText,
	})
	return slackifierSectionPayload(t, b, mut...)
}

// TestSlackifierDigestsFromFullText: a >2 KB multi-draft turn is digested
// from the hub-enriched FULL text (issue #641) — the late draft title,
// which the 2 KB summary excerpt cannot contain, reaches the LLM and digest.
func TestSlackifierDigestsFromFullText(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "Open question: none\n1. Issue One\n2. Issue Two\n3. LATE DRAFT TITLE ZULU\nDepends on chains resolved\nNext: !submit all"
	f.mu.Unlock()
	var b strings.Builder
	b.WriteString("Investigated. Drafting three issues:\n")
	for i, title := range []string{"Issue One", "Issue Two", "LATE DRAFT TITLE ZULU"} {
		fmt.Fprintf(&b, "\n<!-- BEGIN issue-draft -->\nTitle: %s\nDepends on: Issue %d\n## Problem\n%s\n<!-- END issue-draft -->\n",
			title, i, strings.Repeat("problem prose ", 60))
	}
	full := strings.TrimRight(b.String(), "\n")
	if len(full) <= 2<<10 {
		t.Fatalf("test bug: full text = %d bytes, want > 2 KB", len(full))
	}
	// The summary stands in for the daemon's 2 KB excerpt: a prefix cut
	// before the late draft, so only full_text can carry it.
	runes := []rune(full)
	summary := string(runes[:min(len(runes), 1500)])
	if strings.Contains(summary, "LATE DRAFT TITLE ZULU") {
		t.Fatal("test bug: summary prefix contains the late draft title")
	}
	section := slackifierSectionFull(t, summary, full, llmConfig(llm.URL, "m"))
	// Two LLM calls (issue #647): the overview digest plus the per-index
	// draft gloss fan-out call.
	waitForLLMCalls(t, f, 2)
	if f.numCalls() != 2 {
		t.Fatalf("LLM calls = %d, want 2", f.numCalls())
	}
	f.mu.Lock()
	userMsg := f.userMsg
	f.mu.Unlock()
	if !strings.Contains(userMsg, "LATE DRAFT TITLE ZULU") {
		t.Errorf("digest input missed the late draft title (fed %d bytes, full text is %d)", len(userMsg), len(full))
	}
	if !strings.Contains(section, "LATE DRAFT TITLE ZULU") || !strings.Contains(section, "!submit all") {
		t.Errorf("section missing the digest: %q", section)
	}
}

// TestSlackifierSoftTruncatesOverCapDigest: a digest over 1200 but under
// 2000 runes is truncated on a line boundary and POSTED as the digest —
// never discarded in favor of the deterministic render (issue #641).
func TestSlackifierSoftTruncatesOverCapDigest(t *testing.T) {
	f, llm := newLLMFake(t)
	var lines []string
	for i := range 30 { // ~57 runes/line => ~1710 runes total: over the 1200 cap, under the 2000 soft cap
		lines = append(lines, fmt.Sprintf("digest line %03d %s", i, strings.Repeat("x", 40)))
	}
	f.mu.Lock()
	f.content = strings.Join(lines, "\n") + "\nTRUNCATED-AWAY-LINE"
	f.mu.Unlock()
	summary := strings.Repeat("turn prose ", 200) // >800 runes: digest candidate
	baseline := plannerTurnSection(t, summary)
	if baseline == "" {
		t.Fatal("empty baseline section")
	}
	section := slackifierSection(t, summary, llmConfig(llm.URL, "m"))
	if section == baseline {
		t.Fatal("over-cap digest fell back to the deterministic render; want a line-boundary-truncated digest")
	}
	if !strings.Contains(section, "digest line 000") || !strings.Contains(section, "digest line 020") {
		t.Errorf("truncated digest missing the kept head lines: %q", section[:min(len(section), 300)])
	}
	for _, gone := range []string{"TRUNCATED-AWAY-LINE", "digest line 025", "digest line 029"} {
		if strings.Contains(section, gone) {
			t.Errorf("truncated digest leaked %q past the line boundary", gone)
		}
	}
}

// TestSlackifierTruncatesEscapedDigest: escaping pushes a sub-1200-rune
// digest past the cap but under the soft cap — the escaped text is
// line-boundary-truncated and still posted (issue #641).
func TestSlackifierTruncatesEscapedDigest(t *testing.T) {
	f, llm := newLLMFake(t)
	var lines []string
	for i := range 20 { // raw ~48 runes/line (960 total), escaped ~81 (1620): only the escaped pass overflows
		lines = append(lines, fmt.Sprintf("escaped line %03d %s", i, strings.Repeat("<a> ", 8)))
	}
	f.mu.Lock()
	f.content = strings.Join(lines, "\n") + "\nESCAPED-TRUNCATED-AWAY"
	f.mu.Unlock()
	section := slackifierSection(t, strings.Repeat("turn prose ", 200), llmConfig(llm.URL, "m"))
	if !strings.Contains(section, "escaped line 000") {
		t.Errorf("escaped digest missing the kept head: %q", section[:min(len(section), 300)])
	}
	for _, gone := range []string{"ESCAPED-TRUNCATED-AWAY", "escaped line 019"} {
		if strings.Contains(section, gone) {
			t.Errorf("escaped digest leaked %q past the line boundary", gone)
		}
	}
}

// TestSlackifierSendsTemperatureZero (issue #646): the digest request pins
// temperature 0 — the model contributes only a short reasoning gloss, and
// deterministic sampling keeps repeated digests stable.
func TestSlackifierSendsTemperatureZero(t *testing.T) {
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.content = "Nothing blocking.\nNext: ship"
	f.mu.Unlock()
	section := slackifierSection(t, strings.Repeat("turn prose ", 200), llmConfig(llm.URL, "m"))
	if !strings.Contains(section, "Nothing blocking.") {
		t.Fatalf("digest missing from the section: %q", section)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.temperature == nil || *f.temperature != 0 {
		t.Errorf("temperature = %v, want 0", f.temperature)
	}
}

// TestExtractSlackifierDraftFacts: the deterministic draft-fact extraction
// (issue #646) — verbatim titles and "Depends on"/"Blocked by" lines,
// fence-immune marker scanning, unterminated blocks and titleless blocks
// skipped.
func TestExtractSlackifierDraftFacts(t *testing.T) {
	t.Run("titles and dependency lines are extracted verbatim", func(t *testing.T) {
		text := "prose\n<!-- BEGIN issue-draft -->\nTitle: First issue\nDepends on: nothing\n## Problem\np1\n<!-- END issue-draft -->\nmiddle\n" +
			"<!-- BEGIN issue-draft -->\nTitle: Second issue\n- Blocked by: First issue\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 2 {
			t.Fatalf("facts = %d (%+v), want 2", len(facts), facts)
		}
		if facts[0].title != "First issue" || len(facts[0].deps) != 1 || facts[0].deps[0] != "Depends on: nothing" {
			t.Errorf("fact 0 = %+v", facts[0])
		}
		if facts[1].title != "Second issue" || len(facts[1].deps) != 1 || facts[1].deps[0] != "Blocked by: First issue" {
			t.Errorf("fact 1 = %+v", facts[1])
		}
	})
	t.Run("markers inside fenced code blocks are ignored", func(t *testing.T) {
		text := "Here is an example format:\n```text\n<!-- BEGIN issue-draft -->\nTitle: Fake Fenced Draft\n<!-- END issue-draft -->\n```\n" +
			"<!-- BEGIN issue-draft -->\nTitle: Real Draft\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 1 || facts[0].title != "Real Draft" {
			t.Fatalf("facts = %+v, want only the Real Draft", facts)
		}
	})
	t.Run("unterminated blocks end the scan and titleless blocks are skipped", func(t *testing.T) {
		text := "<!-- BEGIN issue-draft -->\nDepends on: no title here\n<!-- END issue-draft -->\n" +
			"<!-- BEGIN issue-draft -->\nTitle: Kept Draft\n<!-- END issue-draft -->\n" +
			"<!-- BEGIN issue-draft -->\nTitle: After unterminated\n" // no END marker
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 1 || facts[0].title != "Kept Draft" {
			t.Fatalf("facts = %+v, want only the Kept Draft", facts)
		}
	})
	t.Run("title-less blocks consume their hub ordinal without rendering", func(t *testing.T) {
		// Hub parity (issue #647 review): pkg/hub extractMarkedDrafts counts
		// every non-empty marked block, so a title-less block still consumes
		// its index in SubmitPlannerDraftsSelected's space — the rendered
		// fact's ordinal must skip that slot instead of closing ranks.
		text := "<!-- BEGIN issue-draft -->\nDepends on: no title\n<!-- END issue-draft -->\n" +
			"<!-- BEGIN issue-draft -->\nTitle: Second slot\n<!-- END issue-draft -->\n" +
			"<!-- BEGIN issue-draft -->\n\n<!-- END issue-draft -->\n" + // empty: skipped, uncounted
			"<!-- BEGIN issue-draft -->\nTitle: Third slot\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 2 {
			t.Fatalf("facts = %d (%+v), want 2 titled facts", len(facts), facts)
		}
		if facts[0].title != "Second slot" || facts[0].ordinal != 1 {
			t.Errorf("fact 0 = %+v, want 'Second slot' at hub ordinal 1", facts[0])
		}
		if facts[1].title != "Third slot" || facts[1].ordinal != 2 {
			t.Errorf("fact 1 = %+v, want 'Third slot' at hub ordinal 2", facts[1])
		}
	})
	t.Run("a heading-only draft falls back to the # Heading title like extractIssueDraft", func(t *testing.T) {
		// The hub submit path accepts a leading "# Heading" as the draft title
		// when no "Title:" line exists (draftHeadingRegex fallback), so the
		// heading-only draft is !submit-able and must render with its exact
		// title and dependency lines (PR #648 review).
		text := "<!-- BEGIN issue-draft -->\n# Fix the exporter\nDepends on: exporter config\n## Problem\nprose\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 1 || facts[0].title != "Fix the exporter" || len(facts[0].deps) != 1 || facts[0].deps[0] != "Depends on: exporter config" {
			t.Fatalf("facts = %+v, want one 'Fix the exporter' fact with the verbatim dep", facts)
		}
	})
	t.Run("a Title: line wins over a later heading line", func(t *testing.T) {
		text := "<!-- BEGIN issue-draft -->\nTitle: Chosen title\n# Not the title\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 1 || facts[0].title != "Chosen title" {
			t.Fatalf("facts = %+v, want the Title: line to win", facts)
		}
	})
	t.Run("no drafts yields no facts", func(t *testing.T) {
		if facts := extractSlackifierDraftFacts("plain prose, no markers"); facts != nil {
			t.Errorf("facts = %+v, want nil", facts)
		}
	})
	t.Run("colon-less dependency lines match the hub regex", func(t *testing.T) {
		// pkg/hub draftDepLineRegex makes the colon optional, so a line like
		// "Depends on Foo" is a dependency at submit time and must render.
		text := "<!-- BEGIN issue-draft -->\nTitle: No-colon draft\nDepends on Other issue\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 1 || len(facts[0].deps) != 1 || facts[0].deps[0] != "Depends on Other issue" {
			t.Fatalf("facts = %+v, want one 'Depends on Other issue' dep", facts)
		}
	})
	t.Run("fenced dependency examples are skipped like parseDependencyLines", func(t *testing.T) {
		text := "<!-- BEGIN issue-draft -->\nTitle: Fence draft\nDepends on: Real dep\n```text\nDepends on: Fenced example\n```\n<!-- END issue-draft -->"
		facts := extractSlackifierDraftFacts(text)
		if len(facts) != 1 || len(facts[0].deps) != 1 || facts[0].deps[0] != "Depends on: Real dep" {
			t.Fatalf("facts = %+v, want only the unfenced 'Depends on: Real dep'", facts)
		}
	})
}

// TestSlackifierDefaultTimeoutIsFifteenSeconds (issue #652): the default
// bound for one digest LLM call is 15s (up from 8s, which was tight for a
// real LLM behind a gateway).
func TestSlackifierDefaultTimeoutIsFifteenSeconds(t *testing.T) {
	if DefaultSlackifierTimeout != 15*time.Second {
		t.Fatalf("DefaultSlackifierTimeout = %s, want 15s", DefaultSlackifierTimeout)
	}
}

// TestSlackifierTimeoutResolution (issue #652): Config.SlackLlmTimeout
// resolves once in New — zero/negative → DefaultSlackifierTimeout — and
// bounds both the default digest LLM client and the per-call deadlines
// (n.llmTimeout).
func TestSlackifierTimeoutResolution(t *testing.T) {
	base := func(c *Config) {
		c.EventLog = events.NewMemoryEventLog(8)
		c.SlackWebhookURL = "http://127.0.0.1:1/hook"
		c.SlackLlmEndpoint = "http://127.0.0.1:1/v1"
		c.SlackLlmModel = "m"
	}
	for _, tc := range []struct {
		name string
		cfg  time.Duration
		want time.Duration
	}{
		{"zero falls back to the default", 0, DefaultSlackifierTimeout},
		{"negative falls back to the default", -time.Second, DefaultSlackifierTimeout},
		{"positive overrides", 3 * time.Second, 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := Config{}
			base(&c)
			c.SlackLlmTimeout = tc.cfg
			n, err := New(c)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if n.llmTimeout != tc.want {
				t.Errorf("llmTimeout = %s, want %s", n.llmTimeout, tc.want)
			}
			if n.llmClient == nil || n.llmClient.Timeout != tc.want {
				t.Errorf("default llmClient.Timeout = %v, want %s", n.llmClient, tc.want)
			}
		})
	}
}

// TestSlackifierTimeoutBoundsDigestCall (issue #652): a configured
// SlackLlmTimeout bounds the per-call digest deadline — a slow (hanging)
// LLM fails open to the deterministic render well before the 15s default
// would fire, because the per-call context deadline uses the custom
// timeout.
func TestSlackifierTimeoutBoundsDigestCall(t *testing.T) {
	summary := strings.Repeat("Investigated the widget race with a very long planner turn. ", 40)
	baseline := plannerTurnSection(t, summary)
	if baseline == "" {
		t.Fatal("empty baseline section")
	}
	f, llm := newLLMFake(t)
	f.mu.Lock()
	f.hang = true
	f.mu.Unlock()
	start := time.Now()
	section := slackifierSection(t, summary, func(c *Config) {
		c.SlackLlmEndpoint = llm.URL
		c.SlackLlmModel = "m"
		c.SlackLlmTimeout = 150 * time.Millisecond
	})
	elapsed := time.Since(start)
	if section != baseline {
		t.Errorf("hung LLM did not fail open to the deterministic render:\n got: %q\nwant: %q", section, baseline)
	}
	// The 150ms per-call deadline must fire well before the 15s default
	// would; a generous 5s bound proves the custom timeout applies (a
	// regression to the default would still pass this bound only if the
	// call somehow succeeded, which the hang fake makes impossible).
	if elapsed > 5*time.Second {
		t.Errorf("digest call took %s; SlackLlmTimeout=150ms did not bound it", elapsed)
	}
	waitForLLMCalls(t, f, 1)
}
