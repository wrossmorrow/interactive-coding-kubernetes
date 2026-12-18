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
	mu       sync.Mutex
	calls    int
	authSeen string
	model    string
	userMsg  string
	content  string
	status   int    // non-zero => serve this status instead of 200
	rawBody  string // non-empty => serve verbatim instead of the JSON envelope
	hang     bool   // block until the client cancels (timeout path)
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
			Model    string `json:"model"`
			Messages []struct {
				Content string `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(body, &req)
		if len(req.Messages) > 0 {
			f.userMsg = req.Messages[len(req.Messages)-1].Content
		}
		f.model = req.Model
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
	section := slackifierSection(t, summary, llmConfig(llm.URL, "m"))
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1", f.numCalls())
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

// TestSlackifierAuditDigestAnchoredVerdict (PR #642 review): the audit
// success path never posts a digest without the verdict — a compliant
// model output that drops (or never mentions) the verdict gets the
// controlled "*Verdict:* …" line anchored on top, and a compliant digest
// that already carries it is not doubled.
func TestSlackifierAuditDigestAnchoredVerdict(t *testing.T) {
	t.Run("digest missing the verdict gets the controlled line anchored", func(t *testing.T) {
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
	t.Run("compliant digest is not doubled", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "*Verdict:* HOLD\n1 blocker: CI Go version.\nNext: !submit the follow-up issues"
		f.mu.Unlock()
		summary := strings.Repeat("audit prose ", 100) // >800 runes so the digest path runs
		section := slackifierAuditSection(t, summary, "HOLD", llmConfig(llm.URL, "m"))
		if n := strings.Count(section, "*Verdict:*"); n != 1 {
			t.Errorf("verdict line appears %d times, want exactly 1: %q", n, section)
		}
		if !strings.HasPrefix(section, "*Verdict:* HOLD\n1 blocker") {
			t.Errorf("compliant digest was altered: %q", section)
		}
	})
	t.Run("lowercase verdict mentioned in passing still counts", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		f.content = "verdict: hold — CI Go version is the blocker.\nNext: !submit the follow-up issues"
		f.mu.Unlock()
		summary := "Audited the unreleased diff. 1 commit, blocking."
		section := slackifierAuditSection(t, summary, "HOLD", llmConfig(llm.URL, "m"))
		// Containment (not strict precedence) is deliberate: a digest that
		// carries the verdict in passing is not doubled with the controlled
		// line, whatever case the model used. "HOLD" here is a standalone
		// word, so the word-boundary match counts it.
		if n := strings.Count(section, "*Verdict:*"); n != 0 {
			t.Errorf("compliant-in-passing digest got an anchored verdict line (appears %d times): %q", n, section)
		}
		if !strings.Contains(section, "verdict: hold") {
			t.Errorf("digest body lost from the section: %q", section)
		}
	})
	t.Run("verdict only inside other words does not suppress the anchor", func(t *testing.T) {
		f, llm := newLLMFake(t)
		f.mu.Lock()
		// "ALREADY" contains READY and "THRESHOLD" contains HOLD as raw
		// substrings; only word-boundary matches count, so the mandatory
		// verdict anchor must survive ordinary English prose.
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
		t.Error("LLM token leaked into the Slack section")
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
	if f.numCalls() != 1 {
		t.Fatalf("LLM calls = %d, want 1", f.numCalls())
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
